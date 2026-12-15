package mongodb

import (
	"bytes"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.yaml.in/yaml/v3"

	"github.com/ianfoxdev/incident-mcp/internal/audit"
	"github.com/ianfoxdev/incident-mcp/internal/config"
	"github.com/ianfoxdev/incident-mcp/internal/mask"
	"github.com/ianfoxdev/incident-mcp/internal/server"
)

func query(t *testing.T, src string) config.MongoQuery {
	t.Helper()
	q := config.MongoQuery{Name: "q", Description: "x", Database: "imcp_shop", Collection: "carts"}
	if err := yaml.Unmarshal([]byte(src), &q); err != nil {
		t.Fatal(err)
	}
	return q
}

func TestPrepare(t *testing.T) {
	l := newLab(t)
	if err := l.root.Database("imcp_other").Collection("x").Drop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := l.root.Database("imcp_other").Collection("x").InsertOne(t.Context(), bson.D{{Key: "a", Value: 1}}); err != nil {
		t.Fatal(err)
	}
	d, err := open(t, l.ro)
	if err != nil {
		t.Fatal(err)
	}
	byUser := `
filter: {user: {$param: user}}
projection: {_id: 0, user: 1, total: 1}
sort: {user: 1, total: -1}
params: [{name: user, type: string}]`
	byEmail := `
filter: {email: {$param: email}}
params: [{name: email, type: string}]`

	for _, ok := range []string{
		byUser,
		`pipeline: [{$match: {user: {$param: user}}}, {$group: {_id: $user, n: {$sum: 1}}}]
params: [{name: user, type: string}]`,
	} {
		n, err := d.Prepare(t.Context(), []config.MongoQuery{query(t, ok)}, 1000)
		if err != nil || len(n[0].Scans) != 0 {
			t.Fatalf("%s: %v %+v", ok, err, n)
		}
	}
	allowed := query(t, byEmail+"\nallow_scan: the test says so")
	if n, err := d.Prepare(t.Context(), []config.MongoQuery{allowed}, 1000); err != nil || len(n[0].Scans) != 1 {
		t.Fatalf("allowed: %v %+v", err, n)
	}
	if _, err := d.Prepare(t.Context(), []config.MongoQuery{query(t, byEmail)}, 100000); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct{ name, src, want string }{
		{"scan", byEmail, "reads imcp_shop.carts (about 20000 documents) whole (COLLSCAN), more than max_scan_docs 1000"},
		{"where", `filter: {$where: "sleep(100)"}`, "$where runs JavaScript"},
		{"function", `filter: {$expr: {$function: {body: "x", args: [], lang: js}}}`, "$function runs JavaScript"},
		{"out", `pipeline: [{$match: {user: x}}, {$out: copy}]`, "$out writes"},
		{"merge in lookup", `pipeline: [{$lookup: {from: x, as: y, pipeline: [{$merge: z}]}}]`, "$merge writes"},
		{"undeclared", `filter: {user: {$param: nobody}}`, "$param nobody is not declared"},
		{"unused", "filter: {user: u1}\nparams: [{name: user, type: string}]", "param user is declared and not used"},
		{"param with company", "filter: {user: {$param: user, $ne: x}}\nparams: [{name: user, type: string}]", "must be alone"},
		{"no collection", "collection: nothing\nfilter: {user: u1}", "no collection imcp_shop.nothing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := d.Prepare(t.Context(), []config.MongoQuery{query(t, tc.src)}, 1000)
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "query q:") {
				t.Fatalf("error %v, want %q", err, tc.want)
			}
		})
	}

	// Joins must use an index on the other collection, whatever the engine.
	for src, want := range map[string]string{
		"pipeline: [{$match: {user: u1}}, {$lookup: {from: carts, localField: email, foreignField: user, as: same}}]":                             "",
		"pipeline: [{$match: {user: u1}}, {$lookup: {from: carts, localField: user, foreignField: email, as: same}}]":                             "reads imcp_shop.carts",
		"pipeline: [{$match: {user: u1}}, {$lookup: {from: carts, as: all, pipeline: [{$match: {total: 1}}]}}]":                                   "reads imcp_shop.carts",
		"pipeline: [{$match: {user: u1}}, {$graphLookup: {from: carts, startWith: $user, connectFromField: user, connectToField: email, as: g}}]": "reads imcp_shop.carts",
		"pipeline: [{$match: {user: u1}}, {$unionWith: carts}]":                                                                                   "reads imcp_shop.carts",
		"pipeline: [{$match: {user: u1}}, {$facet: {a: [{$lookup: {from: carts, localField: user, foreignField: email, as: x}}]}}]":               "reads imcp_shop.carts",
	} {
		_, err := d.Prepare(t.Context(), []config.MongoQuery{query(t, src)}, 1000)
		if (want == "" && err != nil) || (want != "" && (err == nil || !strings.Contains(err.Error(), want))) {
			t.Errorf("%s: %v, want %q", src, err, want)
		}
	}

	// A user who may not read the database is refused at start.
	reader, err := open(t, user(t, adminURL(t), "imcp_reader", bson.A{bson.D{{Key: "role", Value: "read"}, {Key: "db", Value: "imcp_shop"}}}))
	if err != nil {
		t.Fatal(err)
	}
	other := query(t, "database: imcp_other\ncollection: x\nfilter: {a: 1}")
	if _, err := reader.Prepare(t.Context(), []config.MongoQuery{other}, 1000); err == nil || !strings.Contains(err.Error(), "not authorized") {
		t.Fatalf("other database: %v", err)
	}
}

func TestNamed(t *testing.T) {
	l := newLab(t)
	var cart struct {
		ID bson.ObjectID `bson:"_id"`
	}
	if err := l.root.Database("imcp_shop").Collection("carts").FindOne(t.Context(), bson.D{{Key: "user", Value: "u42"}}).Decode(&cart); err != nil {
		t.Fatal(err)
	}
	d, err := open(t, l.ro)
	if err != nil {
		t.Fatal(err)
	}
	named, err := d.Prepare(t.Context(), []config.MongoQuery{
		func() config.MongoQuery {
			q := query(t, "filter: {_id: {$param: cart_id}}\nparams: [{name: cart_id, type: objectid}]")
			q.Name, q.Description = "cart_by_id", "One cart by id."
			return q
		}(),
		func() config.MongoQuery {
			q := query(t, "pipeline: [{$match: {total: {$gte: {$param: min}}}}, {$sort: {total: 1}}, {$project: {_id: 0, user: 1, total: 1}}]\n"+
				"params: [{name: min, type: int}]\nallow_scan: test")
			q.Name = "carts_over"
			return q
		}(),
	}, 1000)
	if err != nil {
		t.Fatal(err)
	}
	m, err := mask.New(mask.Rules{})
	if err != nil {
		t.Fatal(err)
	}
	s := server.New("test", config.Defaults, audit.New(&bytes.Buffer{}), m, nil)
	RegisterNamed(s, named)
	st, ct := mcp.NewInMemoryTransports()
	ss, err := s.MCP().Connect(t.Context(), st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ss.Close() }()
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil).Connect(t.Context(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cs.Close() }()

	var r struct {
		Documents []map[string]any `json:"documents"`
		More      bool             `json:"more"`
	}
	call(t, cs, "cart_by_id", map[string]any{"cart_id": cart.ID.Hex()}, &r)
	if len(r.Documents) != 1 || r.Documents[0]["_id"] != cart.ID.Hex() || r.Documents[0]["user"] != "u42" ||
		r.Documents[0]["total"] != float64(42) || !strings.HasPrefix(r.Documents[0]["email"].(string), "[masked:") {
		t.Fatalf("cart: %+v", r)
	}
	call(t, cs, "carts_over", map[string]any{"min": 100}, &r)
	if len(r.Documents) != config.Defaults.Rows || !r.More || r.Documents[0]["total"] != float64(100) {
		t.Fatalf("over 100: %d documents, more %v, first %v", len(r.Documents), r.More, r.Documents[0])
	}
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "cart_by_id", Arguments: map[string]any{"cart_id": "nope"}})
	if err != nil || !res.IsError {
		t.Fatalf("a bad id: %v %+v", err, res)
	}
}
