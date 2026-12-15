package mongodb

import (
	"context"
	"net/url"
	"os"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/ianfoxdev/incident-mcp/internal/config"
)

func raw(t *testing.T, d bson.D) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(d)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestNotRead(t *testing.T) {
	agg := func(stage string) bson.D {
		return bson.D{{Key: "aggregate", Value: "orders"}, {Key: "pipeline", Value: bson.A{bson.D{{Key: "$match", Value: bson.D{}}}, bson.D{{Key: stage, Value: "x"}}}}}
	}
	for name, c := range map[string]struct {
		cmd  string
		doc  bson.D
		want string
	}{
		"find":             {"find", bson.D{{Key: "find", Value: "orders"}}, ""},
		"currentOp":        {"currentOp", bson.D{{Key: "currentOp", Value: 1}}, ""},
		"insert":           {"insert", bson.D{{Key: "insert", Value: "orders"}}, "insert"},
		"killOp":           {"killOp", bson.D{{Key: "killOp", Value: 1}}, "killOp"},
		"aggregate":        {"aggregate", agg("$group"), ""},
		"aggregate out":    {"aggregate", agg("$out"), "aggregate with $out"},
		"aggregate merge":  {"aggregate", agg("$merge"), "aggregate with $merge"},
		"explain find":     {"explain", bson.D{{Key: "explain", Value: bson.D{{Key: "find", Value: "orders"}}}}, ""},
		"explain update":   {"explain", bson.D{{Key: "explain", Value: bson.D{{Key: "update", Value: "orders"}}}}, "explain of update"},
		"explain merge":    {"explain", bson.D{{Key: "explain", Value: agg("$merge")}}, "explain of aggregate with $merge"},
		"explain no inner": {"explain", bson.D{{Key: "explain", Value: 1}}, "explain"},
	} {
		if got := notRead(c.cmd, raw(t, c.doc)); got != c.want {
			t.Errorf("%s: %q, want %q", name, got, c.want)
		}
	}
}

func TestGuard(t *testing.T) {
	g := &guard{}
	g.started(context.Background(), &event.CommandStartedEvent{CommandName: "find", Command: raw(t, bson.D{{Key: "find", Value: "x"}})})
	if g.err() != nil {
		t.Fatal(g.err())
	}
	for range 2 {
		g.started(context.Background(), &event.CommandStartedEvent{CommandName: "delete", Command: raw(t, bson.D{{Key: "delete", Value: "x"}})})
	}
	if err := g.err(); err == nil || !strings.Contains(err.Error(), "(delete)") {
		t.Fatalf("%v", err)
	}
}

func str(s string) *string { return &s }

func TestWriteProblem(t *testing.T) {
	user := []bson.Raw{raw(t, bson.D{{Key: "user", Value: "ro"}})}
	p := func(db, coll *string, cluster, anyRes bool, acts ...string) privilege {
		var pr privilege
		pr.Resource.DB, pr.Resource.Collection, pr.Resource.Cluster, pr.Resource.AnyResource = db, coll, cluster, anyRes
		pr.Actions = acts
		return pr
	}
	for name, c := range map[string]struct {
		a    auth
		want string
	}{
		"no user":     {auth{}, "without a user"},
		"read only":   {auth{Users: user, Privileges: []privilege{p(str(""), str(""), false, false, "find", "listIndexes"), p(nil, nil, true, false, "inprog", "top", "killCursors")}}, ""},
		"one db":      {auth{Users: user, Privileges: []privilege{p(str("shop"), str(""), false, false, "find", "insert", "update")}}, "insert on database shop, update on database shop"},
		"collection":  {auth{Users: user, Privileges: []privilege{p(str("shop"), str("carts"), false, false, "remove")}}, "remove on shop.carts"},
		"every db":    {auth{Users: user, Privileges: []privilege{p(str(""), str(""), false, false, "dropCollection")}}, "dropCollection on every database"},
		"cluster":     {auth{Users: user, Privileges: []privilege{p(nil, nil, true, false, "inprog", "killop")}}, "killop on the cluster"},
		"anyResource": {auth{Users: user, Privileges: []privilege{p(nil, nil, false, true, "anyAction", "insert")}}, "insert on any resource"},
	} {
		got := c.a.writeProblem()
		if c.want == "" && got != "" || c.want != "" && !strings.Contains(got, c.want) {
			t.Errorf("%s: %q, want %q", name, got, c.want)
		}
	}
}

// adminURL is a user who can create users on a throwaway deployment, from
// INCIDENT_MCP_TEST_MONGO. Without it the tests that need a server are skipped,
// or fail when INCIDENT_MCP_REQUIRE_MONGO is set, as in CI.
func adminURL(t *testing.T) *url.URL {
	t.Helper()
	s := os.Getenv("INCIDENT_MCP_TEST_MONGO")
	if s == "" {
		if os.Getenv("INCIDENT_MCP_REQUIRE_MONGO") != "" {
			t.Fatal("INCIDENT_MCP_TEST_MONGO is not set")
		}
		t.Skip("INCIDENT_MCP_TEST_MONGO is not set")
	}
	u, err := url.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

// user creates a user with roles and returns its URI.
func user(t *testing.T, admin *url.URL, name string, roles bson.A) string {
	t.Helper()
	cl, err := mongo.Connect(options.Client().ApplyURI(admin.String()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cl.Disconnect(context.Background()) }()
	db := cl.Database("admin")
	_ = db.RunCommand(t.Context(), bson.D{{Key: "dropUser", Value: name}}).Err()
	if err := db.RunCommand(t.Context(), bson.D{{Key: "createUser", Value: name}, {Key: "pwd", Value: name}, {Key: "roles", Value: roles}}).Err(); err != nil {
		t.Fatal(err)
	}
	u := *admin
	u.User = url.UserPassword(name, name)
	q := u.Query()
	q.Set("authSource", "admin")
	u.RawQuery = q.Encode()
	return u.String()
}

func open(t *testing.T, uri string) (*Deployment, error) {
	t.Helper()
	d, err := Open(t.Context(), config.MongoDB{Name: "carts", URI: uri})
	if err == nil {
		t.Cleanup(d.Close)
	}
	return d, err
}

func TestOpen(t *testing.T) {
	admin := adminURL(t)

	ro := user(t, admin, "imcp_ro", bson.A{"readAnyDatabase", "clusterMonitor"})
	d, err := open(t, ro)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(d.Checks()[0], "connected to MongoDB ") || len(d.Notes()) != 0 {
		t.Fatalf("checks %q notes %q", d.Checks(), d.Notes())
	}

	reader := user(t, admin, "imcp_reader", bson.A{bson.D{{Key: "role", Value: "read"}, {Key: "db", Value: "shop"}}})
	d, err = open(t, reader)
	if err != nil {
		t.Fatal(err)
	}
	if notes := strings.Join(d.Notes(), "\n"); !strings.Contains(notes, "lacks inprog") || !strings.Contains(notes, "lacks top") {
		t.Fatalf("notes %q", d.Notes())
	}

	for name, roles := range map[string]bson.A{
		"imcp_rw":     {"clusterMonitor", bson.D{{Key: "role", Value: "readWrite"}, {Key: "db", Value: "shop"}}},
		"imcp_killer": {"readAnyDatabase", "clusterMonitor", "hostManager"},
	} {
		if _, err := open(t, user(t, admin, name, roles)); err == nil || !strings.Contains(err.Error(), "the user can write") {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := open(t, admin.String()); err == nil || !strings.Contains(err.Error(), "the user can write") {
		t.Errorf("admin: %v", err)
	}
}
