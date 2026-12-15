package postgres

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ianfoxdev/incident-mcp/internal/audit"
	"github.com/ianfoxdev/incident-mcp/internal/config"
	"github.com/ianfoxdev/incident-mcp/internal/mask"
	"github.com/ianfoxdev/incident-mcp/internal/server"
)

func TestPrepare(t *testing.T) {
	l := newLab(t)
	l.exec(`CREATE TABLE ` + l.schema + `.secrets (id int)`) // not granted
	d, err := Open(t.Context(), "orders", l.url(l.role))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	s := l.schema
	byID := config.Query{Name: "order_by_id", Description: "x", SQL: "SELECT id, email, total FROM " + s + ".orders WHERE id = $1",
		Params: []config.Param{{Name: "order_id", Type: "int"}}}
	byEmail := config.Query{Name: "order_by_email", Description: "x", SQL: "SELECT id FROM " + s + ".orders WHERE email = $1",
		Params: []config.Param{{Name: "email", Type: "string"}}}

	n, err := d.Prepare(t.Context(), []config.Query{byID}, 1000)
	if err != nil || len(n) != 1 || len(n[0].Scans) != 0 {
		t.Fatalf("by id: %v %+v", err, n)
	}
	allowed := byEmail
	allowed.AllowScan = "the test says so"
	if n, err := d.Prepare(t.Context(), []config.Query{allowed}, 1000); err != nil || len(n[0].Scans) != 1 {
		t.Fatalf("allowed scan: %v %+v", err, n)
	}
	// The table has 5000 rows: under the limit the scan is no problem.
	if _, err := d.Prepare(t.Context(), []config.Query{byEmail}, 10000); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		q    config.Query
		want string
	}{
		{"scan", byEmail, "reads " + s + ".orders (about 5000 rows) whole, more than max_scan_rows 1000"},
		{"declared type", config.Query{SQL: byEmail.SQL, Params: []config.Param{{Name: "email", Type: "int"}}}, "param email is declared int, and the sql uses $1 as text"},
		{"string for a number", config.Query{SQL: byID.SQL, Params: []config.Param{{Name: "order_id", Type: "string"}}}, "declared string, and the sql uses $1 as int4"},
		{"param count", config.Query{SQL: byID.SQL}, "the sql uses 1 params ($1..$1) and 0 are declared"},
		{"update", config.Query{SQL: "UPDATE " + s + ".orders SET total = 0"}, "must start with SELECT"},
		{"comment then delete", config.Query{SQL: "/* select */ DELETE FROM " + s + ".orders"}, "must start with SELECT"},
		{"writable cte", config.Query{SQL: "WITH d AS (DELETE FROM " + s + ".orders RETURNING id) SELECT id FROM d"}, "permission denied"},
		{"for update", config.Query{SQL: "SELECT id FROM " + s + ".orders WHERE id = 1 FOR UPDATE"}, "permission denied"},
		{"two statements", config.Query{SQL: "SELECT 1; SELECT 2"}, "multiple commands"},
		{"not granted", config.Query{SQL: "SELECT id FROM " + s + ".secrets"}, "permission denied"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.q.Name = "q"
			_, err := d.Prepare(t.Context(), []config.Query{tc.q}, 1000)
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "query q:") {
				t.Fatalf("error %v, want %q", err, tc.want)
			}
		})
	}
}

func TestNamed(t *testing.T) {
	l := newLab(t)
	d, err := Open(t.Context(), "orders", l.url(l.role))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	s := l.schema
	named, err := d.Prepare(t.Context(), []config.Query{
		{Name: "order_by_id", Description: "One order by id.", SQL: "SELECT id, email, total, id::bigint AS big FROM " + s + ".orders WHERE id = $1;",
			Params: []config.Param{{Name: "order_id", Type: "int", Description: "the order id"}}},
		{Name: "orders_by_ref", Description: "Orders by reference.", SQL: "SELECT id FROM " + s + ".orders WHERE email = $1 || '@example.com' OR total > $2",
			Params: []config.Param{{Name: "ref", Type: "string", Pattern: "^customer[0-9]+$"}, {Name: "min_total", Type: "number"}}, AllowScan: "test"},
	}, 1000)
	if err != nil {
		t.Fatal(err)
	}
	m, err := mask.New(mask.Rules{})
	if err != nil {
		t.Fatal(err)
	}
	srv := server.New("test", config.Defaults, audit.New(&bytes.Buffer{}), m, nil)
	RegisterNamed(srv, named)
	st, ct := mcp.NewInMemoryTransports()
	ss, err := srv.MCP().Connect(t.Context(), st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ss.Close() }()
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil).Connect(t.Context(), ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cs.Close() }()

	tools, err := cs.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(tools.Tools, func(x *mcp.Tool) bool { return x.Name == "order_by_id" })
	if i < 0 || !strings.HasPrefix(tools.Tools[i].Description, "One order by id. A query on PostgreSQL database orders") || !tools.Tools[i].Annotations.ReadOnlyHint {
		t.Fatalf("tools %+v", tools.Tools)
	}
	if schema, _ := json.Marshal(tools.Tools[i].InputSchema); !strings.Contains(string(schema), `"required":["order_id"]`) {
		t.Fatalf("schema %s", schema)
	}

	var one struct {
		Source string           `json:"source"`
		Rows   []map[string]any `json:"rows"`
		More   bool             `json:"more"`
	}
	if text := call(t, cs, "order_by_id", map[string]any{"order_id": 42}, &one); text != "" {
		t.Fatal(text)
	}
	if len(one.Rows) != 1 || one.Rows[0]["id"] != float64(42) || one.Rows[0]["total"] != "42" || one.Rows[0]["big"] != "42" ||
		!strings.HasPrefix(one.Rows[0]["email"].(string), "[masked:") {
		t.Fatalf("order 42: %+v", one)
	}
	if text := call(t, cs, "orders_by_ref", map[string]any{"ref": "customer7", "min_total": 10}, &one); text != "" {
		t.Fatal(text)
	}
	if len(one.Rows) != config.Defaults.Rows || !one.More {
		t.Fatalf("limit: %d rows, more %v", len(one.Rows), one.More)
	}
	for _, tc := range []struct {
		tool string
		args map[string]any
		want string
	}{
		{"orders_by_ref", map[string]any{"ref": "x' OR 1=1 --", "min_total": 1}, "does not match regular expression"},
		{"order_by_id", map[string]any{"order_id": 1.5}, `want "integer"`},
		{"order_by_id", map[string]any{}, "order_id"},
	} {
		if text := call(t, cs, tc.tool, tc.args, &one); !strings.Contains(text, tc.want) {
			t.Errorf("%s %v: %q, want %q", tc.tool, tc.args, text, tc.want)
		}
	}
}
