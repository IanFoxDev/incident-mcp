package postgres

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ianfoxdev/incident-mcp/internal/audit"
	"github.com/ianfoxdev/incident-mcp/internal/config"
	"github.com/ianfoxdev/incident-mcp/internal/mask"
	"github.com/ianfoxdev/incident-mcp/internal/server"
)

// lab is a schema with a table and a read-only role, made for one test by a
// superuser connection.
type lab struct {
	t      *testing.T
	admin  string // superuser URL
	schema string
	role   string // read-only role, set up the way docs/postgres.md says
}

// newLab needs INCIDENT_MCP_TEST_PG, the URL of a superuser on a throwaway
// server with pg_stat_statements loaded. Without it the test is skipped, or fails
// when INCIDENT_MCP_REQUIRE_DB is set, as in CI.
func newLab(t *testing.T) *lab {
	t.Helper()
	admin := os.Getenv("INCIDENT_MCP_TEST_PG")
	if admin == "" {
		if os.Getenv("INCIDENT_MCP_REQUIRE_DB") != "" {
			t.Fatal("INCIDENT_MCP_TEST_PG is not set")
		}
		t.Skip("INCIDENT_MCP_TEST_PG is not set")
	}
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	id := hex.EncodeToString(b)
	l := &lab{t: t, admin: admin, schema: "lab_" + id, role: "ro_" + id}
	l.exec(`CREATE EXTENSION IF NOT EXISTS pg_stat_statements`)
	// PostgreSQL 14 lets every role create in public; 15 and later do not.
	l.exec(`REVOKE CREATE ON SCHEMA public FROM PUBLIC`)
	l.exec(fmt.Sprintf(`
		CREATE SCHEMA %[1]s;
		CREATE TABLE %[1]s.orders (id int PRIMARY KEY, email text NOT NULL, total numeric NOT NULL);
		INSERT INTO %[1]s.orders SELECT i, 'customer' || i || '@example.com', i FROM generate_series(1, 5000) i;
		ANALYZE %[1]s.orders`, l.schema))
	l.role = l.newRole("")
	t.Cleanup(func() { l.exec(fmt.Sprintf(`DROP SCHEMA %s CASCADE`, l.schema)) })
	return l
}

// newRole creates a login role with the grants docs/postgres.md gives, plus extra,
// in which {r} is the role and {s} the schema.
func (l *lab) newRole(extra string) string {
	l.t.Helper()
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	role := "ro_" + hex.EncodeToString(b)
	l.exec(fmt.Sprintf(`
		CREATE ROLE %[1]s LOGIN PASSWORD 'ro';
		GRANT pg_monitor TO %[1]s;
		GRANT USAGE ON SCHEMA %[2]s TO %[1]s;
		GRANT SELECT ON ALL TABLES IN SCHEMA %[2]s TO %[1]s`, role, l.schema))
	if extra != "" {
		l.exec(strings.NewReplacer("{r}", role, "{s}", l.schema).Replace(extra))
	}
	l.t.Cleanup(func() { l.exec(fmt.Sprintf(`DROP OWNED BY %[1]s CASCADE; DROP ROLE %[1]s`, role)) })
	return role
}

func (l *lab) exec(sql string) {
	l.t.Helper()
	c := l.conn("")
	defer func() { _ = c.Close(context.Background()) }()
	if _, err := c.Exec(context.Background(), sql, pgx.QueryExecModeSimpleProtocol); err != nil {
		l.t.Fatalf("%s: %v", sql, err)
	}
}

// conn connects as the superuser with an application name to find it by.
func (l *lab) conn(app string) *pgx.Conn {
	l.t.Helper()
	cfg, err := pgx.ParseConfig(l.admin)
	if err != nil {
		l.t.Fatal(err)
	}
	if app != "" {
		cfg.RuntimeParams["application_name"] = app
	}
	c, err := pgx.ConnectConfig(context.Background(), cfg)
	if err != nil {
		l.t.Fatal(err)
	}
	return c
}

// url is the admin URL with role as the user.
func (l *lab) url(role string) string {
	u, err := url.Parse(l.admin)
	if err != nil {
		l.t.Fatal(err)
	}
	u.User = url.UserPassword(role, "ro")
	return u.String()
}

func TestOpenChecksTheRole(t *testing.T) {
	l := newLab(t)
	d, err := Open(t.Context(), "orders", l.url(l.role))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if len(d.Checks()) < 5 || !strings.Contains(d.Checks()[0], "connected as "+l.role) {
		t.Fatalf("checks %q", d.Checks())
	}
	for _, n := range d.Notes() {
		if strings.Contains(n, "pg_monitor") || strings.Contains(n, "not installed") {
			t.Fatalf("note %q for a role set up as the docs say", n)
		}
	}
}

func TestOpenRefusesWrites(t *testing.T) {
	l := newLab(t)
	for _, tc := range []struct{ name, grant, want string }{
		{"superuser", "ALTER ROLE {r} SUPERUSER", "is a superuser"},
		{"create databases", "ALTER ROLE {r} CREATEDB", "can create databases"},
		{"create roles", "ALTER ROLE {r} CREATEROLE", "can create roles"},
		{"bypass rls", "ALTER ROLE {r} BYPASSRLS", "bypasses row security"},
		{"insert", "GRANT INSERT ON {s}.orders TO {r}", "INSERT on {s}.orders"},
		{"update one column", "GRANT UPDATE (email) ON {s}.orders TO {r}", "UPDATE on {s}.orders"},
		{"delete", "GRANT DELETE ON {s}.orders TO {r}", "DELETE on {s}.orders"},
		{"truncate", "GRANT TRUNCATE ON {s}.orders TO {r}", "TRUNCATE on {s}.orders"},
		{"owns a table", "CREATE TABLE {s}.mine (id int); ALTER TABLE {s}.mine OWNER TO {r}", "INSERT on {s}.mine"},
		{"sequence", "CREATE SEQUENCE {s}.seq; GRANT USAGE ON SEQUENCE {s}.seq TO {r}", "USAGE on sequence {s}.seq"},
		{"create in schema", "GRANT CREATE ON SCHEMA {s} TO {r}", "CREATE in schema {s}"},
		{"create in database", "GRANT CREATE ON DATABASE postgres TO {r}", "CREATE in database postgres"},
		{"write all data", "GRANT pg_write_all_data TO {r}", "member of pg_write_all_data"},
		{"signal backends", "GRANT pg_signal_backend TO {r}", "member of pg_signal_backend"},
		{"superuser group", "CREATE ROLE {r}_su SUPERUSER NOLOGIN; GRANT {r}_su TO {r}", "SET ROLE {r}_su"},
		{"writer not inherited", "CREATE ROLE {r}_w NOLOGIN; GRANT INSERT ON {s}.orders TO {r}_w; ALTER ROLE {r} NOINHERIT; GRANT {r}_w TO {r}", "SET ROLE {r}_w"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			role := l.newRole(tc.grant)
			t.Cleanup(func() {
				for _, extra := range []string{role + "_su", role + "_w"} {
					l.exec(fmt.Sprintf(`DO $$ BEGIN
						IF EXISTS (SELECT FROM pg_roles WHERE rolname = '%[1]s') THEN DROP OWNED BY %[1]s; DROP ROLE %[1]s; END IF;
					END $$`, extra))
				}
			})
			d, err := Open(t.Context(), "orders", l.url(role))
			if err == nil {
				d.Close()
				t.Fatal("started with a role that can write")
			}
			want := strings.NewReplacer("{r}", role, "{s}", l.schema).Replace(tc.want)
			if !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), "refusing to start") {
				t.Fatalf("error %q, want one that mentions %q", err, want)
			}
		})
	}
}

// serve opens the lab as the read-only role and returns an MCP client session.
func serve(t *testing.T, l *lab) (*mcp.ClientSession, *DB) {
	t.Helper()
	d, err := Open(t.Context(), "orders", l.url(l.role))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d.Close)
	m, err := mask.New(mask.Rules{})
	if err != nil {
		t.Fatal(err)
	}
	limits := config.Defaults
	limits.Timeout = config.Duration(5 * time.Second)
	s := server.New("test", limits, audit.New(&bytes.Buffer{}), m, nil)
	Register(s, []*DB{d})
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
	return cs, d
}

// call runs a tool and decodes its result into out, or returns the error text.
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
		return text
	}
	if err := json.Unmarshal([]byte(text), out); err != nil {
		t.Fatalf("%s: %v", text, err)
	}
	return ""
}

func pid(t *testing.T, c *pgx.Conn) int32 {
	t.Helper()
	var p int32
	if err := c.QueryRow(t.Context(), "SELECT pg_backend_pid()").Scan(&p); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestLockChain is the migration that takes the site down: a transaction left
// open after an UPDATE, an ALTER waiting for it, and every read waiting behind the
// ALTER.
func TestLockChain(t *testing.T) {
	l := newLab(t)
	cs, _ := serve(t, l)
	ctx := context.Background()

	a, b, c := l.conn("lab-a"), l.conn("lab-b"), l.conn("lab-c")
	pa, pb, pc := pid(t, a), pid(t, b), pid(t, c)
	bDone, cDone := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() {
		l.exec(fmt.Sprintf("SELECT pg_terminate_backend(p) FROM unnest(ARRAY[%d, %d, %d]) p", pa, pb, pc))
		<-bDone
		<-cDone
		for _, x := range []*pgx.Conn{a, b, c} {
			_ = x.Close(ctx)
		}
	})
	if _, err := a.Exec(ctx, "BEGIN; UPDATE "+l.schema+".orders SET email = 'jane.doe@example.com' WHERE id = 4111", pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatal(err)
	}
	go func() {
		defer close(bDone)
		_, _ = b.Exec(ctx, "ALTER TABLE "+l.schema+".orders ADD COLUMN note text", pgx.QueryExecModeSimpleProtocol)
	}()
	waitLocks(t, l, 1)
	go func() {
		defer close(cDone)
		_, _ = c.Exec(ctx, "SELECT count(*) FROM "+l.schema+".orders WHERE email = 'john@example.com'", pgx.QueryExecModeSimpleProtocol)
	}()
	waitLocks(t, l, 2)

	var act ActivityResult
	if e := call(t, cs, "pg_activity", nil, &act); e != "" {
		t.Fatal(e)
	}
	byPID := map[int32]Session{}
	for _, s := range act.Sessions {
		byPID[s.PID] = s
	}
	sa, sb := byPID[pa], byPID[pb]
	if sa.State != "idle in transaction" || !strings.Contains(sa.Query, "SET email = $1 WHERE id = $2") {
		t.Errorf("session a %+v", sa)
	}
	if sb.Wait != "Lock:relation" || len(sb.BlockedBy) != 1 || sb.BlockedBy[0] != pa {
		t.Errorf("session b %+v", sb)
	}

	var bl BlockingResult
	if e := call(t, cs, "pg_blocking", nil, &bl); e != "" {
		t.Fatal(e)
	}
	got := bl.Sessions
	if bl.Waiting != 2 || len(got) != 3 ||
		got[0].PID != pa || got[0].Depth != 0 || got[1].PID != pb || got[1].Depth != 1 || got[2].PID != pc || got[2].Depth != 2 {
		t.Fatalf("blocking %+v", bl)
	}
	if want := "AccessExclusiveLock on relation " + l.schema + ".orders"; got[1].WaitingFor != want {
		t.Errorf("b waits for %q, want %q", got[1].WaitingFor, want)
	}

	var snap struct {
		Parts []struct {
			Kind string
			Data Snapshot
		}
	}
	if e := call(t, cs, "incident_snapshot", nil, &snap); e != "" {
		t.Fatal(e)
	}
	if s := snap.Parts[0].Data; snap.Parts[0].Kind != "postgres" || s.Waiting != 2 || len(s.LockChains) != 3 || s.LockChains[0].PID != pa {
		t.Errorf("snapshot %+v", snap)
	}

	raw, _ := json.Marshal([]any{act, bl, snap})
	for _, leak := range []string{"jane", "john", "4111"} {
		if strings.Contains(string(raw), leak) {
			t.Errorf("results show %q: %s", leak, raw)
		}
	}
}

func waitLocks(t *testing.T, l *lab, n int) {
	t.Helper()
	c := l.conn("")
	defer func() { _ = c.Close(context.Background()) }()
	for range 100 {
		var waiting int
		if err := c.QueryRow(t.Context(), "SELECT count(*) FROM pg_stat_activity WHERE application_name LIKE 'lab-%' AND wait_event_type = 'Lock'").Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting >= n {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("fewer than %d sessions wait on a lock", n)
}

func TestTopStatementsAndExplain(t *testing.T) {
	l := newLab(t)
	cs, d := serve(t, l)
	l.exec("SELECT pg_stat_statements_reset()")
	c := l.conn("lab-app")
	defer func() { _ = c.Close(context.Background()) }()
	for i := range 5 {
		if _, err := c.Exec(t.Context(), fmt.Sprintf("SELECT * FROM %s.orders WHERE email = 'customer%d@example.com'", l.schema, i), pgx.QueryExecModeSimpleProtocol); err != nil {
			t.Fatal(err)
		}
	}
	l.exec("ANALYZE " + l.schema + ".orders")

	var top TopResult
	if e := call(t, cs, "pg_top_statements", map[string]any{"order_by": "calls"}, &top); e != "" {
		t.Fatal(e)
	}
	var sel, analyze Statement
	for _, s := range top.Statements {
		switch {
		case strings.Contains(s.Query, l.schema+".orders WHERE email = $1"):
			sel = s
		case strings.HasPrefix(s.Query, "ANALYZE "+l.schema):
			analyze = s
		}
	}
	if sel.Calls != 5 || sel.QueryID == "" || top.Since == "" {
		t.Fatalf("select %+v in %+v", sel, top)
	}
	if e := call(t, cs, "pg_top_statements", map[string]any{"order_by": "fun"}, &top); !strings.Contains(e, "total_time") {
		t.Errorf("bad order_by: %q", e)
	}

	var plan ExplainResult
	e := call(t, cs, "pg_explain", map[string]any{"query_id": sel.QueryID}, &plan)
	if d.version < 160000 {
		if !strings.Contains(e, "came in 16") {
			t.Fatalf("explain on %d: %q", d.version, e)
		}
		return
	}
	if e != "" {
		t.Fatal(e)
	}
	if len(plan.Plan) == 0 || !strings.Contains(plan.Plan[0], "Seq Scan on orders") {
		t.Fatalf("plan %q", plan.Plan)
	}
	if analyze.QueryID != "" {
		if e := call(t, cs, "pg_explain", map[string]any{"query_id": analyze.QueryID}, &plan); !strings.Contains(e, "EXPLAIN plans only") {
			t.Errorf("explain ANALYZE: %q", e)
		}
	}
	if e := call(t, cs, "pg_explain", map[string]any{"query_id": "123"}, &plan); !strings.Contains(e, "no statement") {
		t.Errorf("unknown query_id: %q", e)
	}
}

func TestChains(t *testing.T) {
	s := func(pid int32, by ...int32) Blocker { return Blocker{Session: Session{PID: pid, BlockedBy: by}} }
	// 1 blocks 2 and 3, 3 blocks 4; 5 and 6 wait for each other.
	r := chains([]Blocker{s(1), s(2, 1), s(3, 1), s(4, 3), s(5, 6), s(6, 5)}, 50)
	var order []string
	for _, b := range r.Sessions {
		order = append(order, fmt.Sprintf("%d@%d", b.PID, b.Depth))
	}
	if got := strings.Join(order, " "); got != "1@0 2@1 3@1 4@2 5@0 6@1" || r.Waiting != 5 || r.More != 0 {
		t.Fatalf("order %s, result %+v", got, r)
	}
	if r := chains([]Blocker{s(1), s(2, 1), s(3, 1), s(4, 3)}, 2); r.Rows() != 2 || r.More != 2 {
		t.Fatalf("limited %+v", r)
	}
}
