package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/ianfoxdev/incident-mcp/internal/audit"
	"github.com/ianfoxdev/incident-mcp/internal/config"
	"github.com/ianfoxdev/incident-mcp/internal/mask"
	"github.com/ianfoxdev/incident-mcp/internal/server"
)

func TestShape(t *testing.T) {
	cmd := raw(t, bson.D{
		{Key: "find", Value: "carts"},
		{Key: "filter", Value: bson.D{{Key: "email", Value: "jane@example.com"}, {Key: "total", Value: bson.D{{Key: "$gt", Value: 4111111111111111}}}}},
		{Key: "projection", Value: bson.D{{Key: "user", Value: 1}}},
		{Key: "sort", Value: bson.A{"a", 1}},
		{Key: "lsid", Value: bson.D{{Key: "id", Value: "x"}}},
		{Key: "$db", Value: "shop"},
	})
	want := `{"find":"carts","filter":{"email":"?","total":{"$gt":"?"}},"projection":{"user":"?"},"sort":["?","?"]}`
	if got := Shape(cmd); got != want {
		t.Fatalf("%s\nwant %s", got, want)
	}
	if got := KeyPattern(raw(t, bson.D{{Key: "user", Value: 1}, {Key: "at", Value: int32(-1)}, {Key: "body", Value: "text"}})); got != `{"user":1,"at":-1,"body":"text"}` {
		t.Fatal(got)
	}
}

// lab is a deployment with a busy collection, a slow operation and a
// transaction left open.
type lab struct {
	root *mongo.Client
	ro   string
}

func newLab(t *testing.T) *lab {
	t.Helper()
	admin := adminURL(t)
	root, err := mongo.Connect(options.Client().ApplyURI(admin.String()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Disconnect(context.Background()) })
	shop := root.Database("imcp_shop")
	_ = shop.Drop(t.Context())
	docs := make([]any, 20000)
	for i := range docs {
		docs[i] = bson.D{{Key: "user", Value: fmt.Sprintf("u%d", i)}, {Key: "email", Value: fmt.Sprintf("u%d@example.com", i)}, {Key: "total", Value: i}}
	}
	if _, err := shop.Collection("carts").InsertMany(t.Context(), docs); err != nil {
		t.Fatal(err)
	}
	if _, err := shop.Collection("carts").Indexes().CreateOne(t.Context(), mongo.IndexModel{Keys: bson.D{{Key: "user", Value: 1}}}); err != nil {
		t.Fatal(err)
	}
	return &lab{root: root, ro: user(t, admin, "imcp_ro", bson.A{"readAnyDatabase", "clusterMonitor"})}
}

// slowScan runs a lookup by email with a server-side sleep per document, the
// way a query without an index on a large collection holds a thread.
func (l *lab) slowScan(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		cur, err := l.root.Database("imcp_shop").Collection("carts").Find(ctx, bson.D{
			{Key: "email", Value: bson.D{{Key: "$ne", Value: "jane.doe@example.com"}}},
			{Key: "$where", Value: "sleep(5) || false"},
		})
		if err == nil {
			_ = cur.Close(ctx)
		}
	}()
	t.Cleanup(func() { cancel(); <-done })
}

// openTransaction updates a cart in a transaction and leaves it open.
func (l *lab) openTransaction(t *testing.T) {
	sess, err := l.root.StartSession()
	if err != nil {
		t.Fatal(err)
	}
	if err := sess.StartTransaction(); err != nil {
		t.Fatal(err)
	}
	ctx := mongo.NewSessionContext(t.Context(), sess)
	if _, err := l.root.Database("imcp_shop").Collection("carts").UpdateOne(ctx, bson.D{{Key: "user", Value: "u1"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "total", Value: -1}}}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = sess.AbortTransaction(context.Background())
		sess.EndSession(context.Background())
	})
}

func serve(t *testing.T, uri string) *mcp.ClientSession {
	t.Helper()
	d, err := open(t, uri)
	if err != nil {
		t.Fatal(err)
	}
	m, err := mask.New(mask.Rules{})
	if err != nil {
		t.Fatal(err)
	}
	s := server.New("test", config.Defaults, audit.New(&bytes.Buffer{}), m, nil)
	Register(s, []*Deployment{d})
	st, ct := mcp.NewInMemoryTransports()
	ss, err := s.MCP().Connect(t.Context(), st, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ss.Close() })
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil).Connect(t.Context(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

// call returns the answer as text and decodes it into out, or fails.
func call(t *testing.T, cs *mcp.ClientSession, tool string, args map[string]any, out any) string {
	t.Helper()
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatal(err)
	}
	var text string
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			text += tc.Text
		}
	}
	if res.IsError {
		t.Fatalf("%s: %s", tool, text)
	}
	if err := json.Unmarshal([]byte(text), out); err != nil {
		t.Fatalf("%s: %v", text, err)
	}
	return text
}

func TestTools(t *testing.T) {
	l := newLab(t)
	l.slowScan(t)
	l.openTransaction(t)
	cs := serve(t, l.ro)
	time.Sleep(time.Second)

	var ops OpsResult
	text := call(t, cs, "mongo_ops", nil, &ops)
	if strings.Contains(text, "jane.doe") || strings.Contains(text, "u1") {
		t.Fatalf("values reached the agent:\n%s", text)
	}
	scan := slices.IndexFunc(ops.Ops, func(o Op) bool { return o.NS == "imcp_shop.carts" && o.Type == "op" })
	idle := slices.IndexFunc(ops.Ops, func(o Op) bool { return o.Type == "idleSession" })
	if scan < 0 || idle < 0 {
		t.Fatalf("ops %+v", ops.Ops)
	}
	if o := ops.Ops[scan]; o.PlanSummary != "COLLSCAN" || o.Seconds < 0.5 || !strings.Contains(o.Command, `"filter":{"email":{"$ne":"?"},"$where":"?"}`) {
		t.Fatalf("scan %+v", o)
	}
	if o := ops.Ops[idle]; o.TransactionSeconds < 0.5 || o.Seconds != o.TransactionSeconds {
		t.Fatalf("idle transaction %+v", o)
	}
	call(t, cs, "mongo_ops", map[string]any{"min_seconds": 3600}, &ops)
	if len(ops.Ops) != 0 {
		t.Fatalf("ops older than an hour: %+v", ops.Ops)
	}

	// Lookups by user during the window, through the index.
	go func() {
		for i := range 50 {
			_ = l.root.Database("imcp_shop").Collection("carts").FindOne(context.Background(), bson.D{{Key: "user", Value: fmt.Sprintf("u%d", i)}}).Err()
		}
	}()
	var top TopResult
	call(t, cs, "mongo_top", map[string]any{"window_seconds": 1.5}, &top)
	i := slices.IndexFunc(top.Collections, func(b Busy) bool { return b.NS == "imcp_shop.carts" })
	if i < 0 || top.Collections[i].Queries < 1 {
		t.Fatalf("top %+v", top)
	}
	for _, b := range top.Collections {
		if isInternal(b.NS) {
			t.Fatalf("internal namespace %s", b.NS)
		}
	}

	var rep ReplicationResult
	call(t, cs, "mongo_replication", nil, &rep)
	if rep.Set == "" || len(rep.Members) != 1 || rep.Members[0].State != "PRIMARY" || !rep.Members[0].Self || rep.Note != "" {
		t.Fatalf("replication %+v", rep)
	}

	var idx IndexesResult
	call(t, cs, "mongo_indexes", map[string]any{"database": "imcp_shop", "collection": "carts"}, &idx)
	u := slices.IndexFunc(idx.Indexes, func(x Index) bool { return x.Name == "user_1" })
	if idx.Documents != 20000 || len(idx.Indexes) != 2 || u < 0 || idx.Indexes[u].Key != `{"user":1}` || idx.Indexes[u].Uses < 1 || idx.Indexes[u].SizeBytes == 0 || idx.Note != "" {
		t.Fatalf("indexes %+v", idx)
	}
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "mongo_indexes", Arguments: map[string]any{"database": "imcp_shop", "collection": "nothing"}})
	if err != nil || !res.IsError {
		t.Fatalf("a missing collection: %v %+v", err, res)
	}

	// The snapshot shows what has run for 10 seconds or more.
	time.Sleep(10 * time.Second)
	var snap struct {
		Parts []struct {
			Kind  string
			Error string
			Data  Snapshot
		}
	}
	call(t, cs, "incident_snapshot", nil, &snap)
	if len(snap.Parts) != 1 || snap.Parts[0].Kind != "mongodb" || len(snap.Parts[0].Data.Ops) < 2 || len(snap.Parts[0].Data.Lagging) != 0 {
		t.Fatalf("snapshot %+v", snap)
	}
	if s := snap.Parts[0].Data; s.BusyNote != "" || s.SampleSeconds <= 0 ||
		!slices.Contains(s.Scans, Scan{NS: "imcp_shop.carts", Ops: 1}) {
		t.Fatalf("snapshot %+v", s)
	}
}

func TestScans(t *testing.T) {
	ops := []Op{
		{NS: "a.x", PlanSummary: "COLLSCAN"}, {NS: "b.y", PlanSummary: "COLLSCAN"}, {NS: "b.y", PlanSummary: "COLLSCAN"},
		{NS: "a.x", PlanSummary: "IXSCAN { user: 1 }"}, {PlanSummary: "COLLSCAN"},
	}
	if got := scans(ops); !slices.Equal(got, []Scan{{"b.y", 2}, {"a.x", 1}}) {
		t.Errorf("scans %+v", got)
	}
	busy := []Busy{{NS: "a", TimeMS: 900}, {NS: "b", TimeMS: 30}, {NS: "c", TimeMS: 29}}
	if got := notable(busy, 3*time.Second); len(got) != 2 || got[1].NS != "b" {
		t.Errorf("notable %+v", got)
	}
}

// Without clusterMonitor the tools that need it say what is missing.
func TestToolsWithoutMonitoring(t *testing.T) {
	admin := adminURL(t)
	cs := serve(t, user(t, admin, "imcp_reader", bson.A{bson.D{{Key: "role", Value: "read"}, {Key: "db", Value: "imcp_shop"}}}))
	for _, tool := range []string{"mongo_ops", "mongo_top", "mongo_replication"} {
		res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: tool})
		if err != nil {
			t.Fatal(err)
		}
		if text := res.Content[0].(*mcp.TextContent).Text; !res.IsError || !strings.Contains(text, "clusterMonitor") {
			t.Errorf("%s: %s", tool, text)
		}
	}
}
