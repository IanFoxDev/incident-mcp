// Package e2e breaks the incident lab one way at a time and checks that an
// agent, calling incident-mcp over HTTP as any MCP client would, finds the cause.
//
//	cd examples/incident-lab && docker compose up -d --build --wait
//	INCIDENT_MCP_LAB=1 go test -count=1 ./examples/incident-lab/e2e
package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ianfoxdev/incident-mcp/internal/config"
	"github.com/ianfoxdev/incident-mcp/internal/postgres"
)

func env(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

var (
	apiURL = "http://127.0.0.1:" + env("LAB_API_PORT", "58081")
	mcpURL = "http://127.0.0.1:" + env("LAB_MCP_PORT", "58080") + "/mcp"
	// templateURL serves the same Loki with text: template.
	templateURL = "http://127.0.0.1:" + env("LAB_TEMPLATE_PORT", "58082") + "/mcp"
	pgURL  = "postgres://careless:careless@127.0.0.1:" + env("LAB_PG_PORT", "55433") + "/orders"
	token  = env("LAB_TOKEN", "lab-token-0123456789abcdef0123456789")
)

type bearer struct{}

func (bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+token)
	return http.DefaultTransport.RoundTrip(r)
}

// agent is an MCP client the way an agent would hold one.
type agent struct {
	t  *testing.T
	cs *mcp.ClientSession
}

func connect(t *testing.T) *agent { return connectTo(t, mcpURL) }

func connectTo(t *testing.T, url string) *agent {
	if os.Getenv("INCIDENT_MCP_LAB") == "" {
		t.Skip("set INCIDENT_MCP_LAB=1 with the lab running")
	}
	c := mcp.NewClient(&mcp.Implementation{Name: "lab-e2e", Version: "1"}, nil)
	cs, err := c.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: url, HTTPClient: &http.Client{Transport: bearer{}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return &agent{t: t, cs: cs}
}

// call returns the tool's answer as text and decodes it into out.
func (a *agent) call(tool string, args map[string]any, out any) string {
	a.t.Helper()
	res, err := a.cs.CallTool(a.t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		a.t.Fatalf("%s: %v", tool, err)
	}
	var text string
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			text += tc.Text
		}
	}
	if res.IsError {
		a.t.Fatalf("%s: %s", tool, text)
	}
	if out != nil {
		if err := json.Unmarshal([]byte(text), out); err != nil {
			a.t.Fatalf("%s: %v\n%s", tool, err, text)
		}
	}
	return text
}

// eventually retries check until it passes or 40 seconds go by: logs and spans
// reach Loki and Tempo a second or two after they happen.
func eventually(t *testing.T, what string, check func() error) {
	t.Helper()
	var err error
	for deadline := time.Now().Add(40 * time.Second); time.Now().Before(deadline); time.Sleep(time.Second) {
		if err = check(); err == nil {
			return
		}
	}
	t.Fatalf("%s: %v", what, err)
}

// scenario breaks the lab and mends it when the test ends.
func scenario(t *testing.T, name string) map[string]any {
	t.Helper()
	post := func(name string) map[string]any {
		req, _ := http.NewRequestWithContext(context.WithoutCancel(t.Context()), http.MethodPost, apiURL+"/_lab/scenario/"+name, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("scenario %s: %s %s", name, resp.Status, body)
		}
		var out map[string]any
		_ = json.Unmarshal(body, &out)
		return out
	}
	post("reset")
	t.Cleanup(func() { post("reset") })
	return post(name)
}

func TestLock(t *testing.T) {
	a := connect(t)
	scenario(t, "lock")
	var b struct {
		Sessions []struct {
			Depth       int
			PID         int32
			State       string
			Application string
			Query       string
		}
		Waiting int
	}
	eventually(t, "pg_blocking", func() error {
		a.call("pg_blocking", nil, &b)
		if b.Waiting < 2 {
			return fmt.Errorf("waiting %d", b.Waiting)
		}
		return nil
	})
	root := b.Sessions[0]
	if root.Depth != 0 || root.State != "idle in transaction" || root.Application != "orders-api" || !strings.Contains(root.Query, "UPDATE orders SET status = $1") {
		t.Fatalf("head of the chain %+v", root)
	}

	var snap struct {
		Parts []struct {
			Kind string
			Data struct {
				LockChains []struct{ PID int32 } `json:"lock_chains"`
				Waiting    int
			}
		}
	}
	a.call("incident_snapshot", nil, &snap)
	if p := part(t, snap.Parts, "postgres"); p.Data.Waiting < 2 || p.Data.LockChains[0].PID != root.PID {
		t.Fatalf("snapshot %+v", p)
	}
}

func TestLag(t *testing.T) {
	a := connect(t)
	var l struct {
		Groups []struct {
			Group             string
			Lag               int64
			ConsumedPerSecond float64 `json:"consumed_per_second"`
		}
	}
	// Orders left from an earlier run are handled at once after a reset, and
	// their offsets committed up to 5 seconds later: wait for them to be.
	scenario(t, "reset")
	eventually(t, "billing to catch up", func() error {
		a.call("kafka_lag", map[string]any{"group": "billing", "window_seconds": 0}, &l)
		if len(l.Groups) == 1 && l.Groups[0].Lag > 0 {
			return fmt.Errorf("lag %d", l.Groups[0].Lag)
		}
		return nil
	})
	scenario(t, "lag")
	a.call("kafka_lag", map[string]any{"group": "billing", "window_seconds": 3}, &l)
	if len(l.Groups) != 1 || l.Groups[0].Lag < 20 || l.Groups[0].ConsumedPerSecond > 2 {
		t.Fatalf("kafka_lag %+v", l)
	}

	var e struct {
		Groups []struct{ Service, Template string }
	}
	eventually(t, "logs_errors", func() error {
		a.call("logs_errors", map[string]any{"since_minutes": 5}, &e)
		for _, g := range e.Groups {
			if g.Service == "billing" && strings.HasPrefix(g.Template, "psp call failed: timeout after") {
				return nil
			}
		}
		return fmt.Errorf("no psp timeouts in %+v", e.Groups)
	})

	var snap struct {
		Parts []struct {
			Kind string
			Data struct {
				Lagging []struct{ Group string }
				Errors  []struct{ Template string }
			}
		}
	}
	a.call("incident_snapshot", map[string]any{"since_minutes": 5}, &snap)
	if p := part(t, snap.Parts, "kafka"); !slices.ContainsFunc(p.Data.Lagging, func(g struct{ Group string }) bool { return g.Group == "billing" }) {
		t.Fatalf("kafka part %+v", p)
	}
	if p := part(t, snap.Parts, "loki"); len(p.Data.Errors) == 0 {
		t.Fatalf("loki part %+v", p)
	}
}

func TestPoison(t *testing.T) {
	a := connect(t)
	out := scenario(t, "poison")
	traceID, _ := out["trace_id"].(string)

	var peek struct {
		Messages []struct {
			Headers map[string]string
			Body    map[string]any
		}
	}
	var text string
	eventually(t, "kafka_peek", func() error {
		text = a.call("kafka_peek", map[string]any{"topic": "orders.dlq"}, &peek)
		if !strings.Contains(text, traceID) {
			return fmt.Errorf("the poison message is not in the dead letter topic yet")
		}
		return nil
	})
	for _, leak := range []string{"4111", "jane.doe"} {
		if strings.Contains(text, leak) {
			t.Fatalf("%q reached the agent:\n%s", leak, text)
		}
	}
	m := peek.Messages[len(peek.Messages)-1]
	if m.Body["card_number"] != "[masked:card_number]" || !strings.HasPrefix(m.Headers["error"], "amount_cents is not a number") {
		t.Fatalf("message %+v", m)
	}

	// The trace crossed Kafka: the api published, billing consumed and failed.
	var tr struct {
		Services []string
		Errors   int
		Spans    []struct{ Service, Name, Error string }
	}
	eventually(t, "trace_get", func() error {
		a.call("trace_get", map[string]any{"trace_id": traceID}, &tr)
		if !slices.Contains(tr.Services, "billing") || tr.Errors == 0 {
			return fmt.Errorf("trace %+v", tr)
		}
		return nil
	})
	if !slices.Contains(tr.Services, "orders-api") || !slices.ContainsFunc(tr.Spans, func(s struct{ Service, Name, Error string }) bool {
		return s.Service == "billing" && strings.Contains(s.Error, "amount_cents")
	}) {
		t.Fatalf("trace %+v", tr)
	}

	var snap struct {
		Parts []struct {
			Kind string
			Data struct {
				Trace    []struct{ Service string }
				Services []string
			}
		}
	}
	eventually(t, "snapshot by trace", func() error {
		a.call("incident_snapshot", map[string]any{"since_minutes": 5, "trace_id": traceID}, &snap)
		if p := part(t, snap.Parts, "loki"); len(p.Data.Trace) < 2 {
			return fmt.Errorf("log lines of the trace: %+v", p.Data.Trace)
		}
		return nil
	})
	if p := part(t, snap.Parts, "tempo"); !slices.Contains(p.Data.Services, "billing") {
		t.Fatalf("tempo part %+v", p)
	}
}

func TestSlowQuery(t *testing.T) {
	a := connect(t)
	scenario(t, "slow-query")
	// The first call an agent makes names the statement, and its plan is one more.
	type partOf struct {
		Kind string
		Data struct {
			Costly []struct {
				QueryID string `json:"query_id"`
				Calls   int64
				Query   string
			}
		}
	}
	var snap struct{ Parts []partOf }
	text := a.call("incident_snapshot", nil, &snap)
	costly := part(t, snap.Parts, "postgres").Data.Costly
	if len(costly) == 0 || !strings.Contains(costly[0].Query, "WHERE customer_email = $1") {
		t.Fatalf("lookup by email is not the costliest statement of the snapshot: %s", text)
	}
	var plan struct{ Plan []string }
	a.call("pg_explain", map[string]any{"query_id": costly[0].QueryID}, &plan)
	if !strings.Contains(strings.Join(plan.Plan, "\n"), "Seq Scan on orders") {
		t.Fatalf("plan %v", plan.Plan)
	}
}

// The order is published twice and billing charges it twice. The named
// queries show it from both stores: two succeeded charges in PostgreSQL, two
// charge events in MongoDB, with different PSP references.
func TestDoubleCharge(t *testing.T) {
	a := connect(t)
	out := scenario(t, "double-charge")
	id := fmt.Sprint(int64(out["order_id"].(float64)))
	type charge struct {
		OrderID      string `json:"order_id"`
		Status       string
		ChargeStatus string `json:"charge_status"`
		PSPRef       string `json:"psp_ref"`
		Attempt      int32
	}
	var order struct{ Rows []charge }
	eventually(t, "find_order", func() error {
		a.call("find_order", map[string]any{"any_id": id}, &order)
		if len(order.Rows) != 2 {
			return fmt.Errorf("%d charges: %+v", len(order.Rows), order.Rows)
		}
		return nil
	})
	first, second := order.Rows[0], order.Rows[1]
	if first.OrderID != id || first.ChargeStatus != "succeeded" || second.ChargeStatus != "succeeded" ||
		first.PSPRef == second.PSPRef || first.Attempt != 1 || second.Attempt != 2 {
		t.Fatalf("charges %+v", order.Rows)
	}
	// The PSP reference a customer quotes finds the same order.
	a.call("find_order", map[string]any{"any_id": second.PSPRef}, &order)
	if len(order.Rows) != 2 || order.Rows[0].OrderID != id {
		t.Fatalf("by psp_ref: %+v", order.Rows)
	}

	var timeline struct {
		Documents []struct {
			Type   string
			PSPRef string `json:"psp_ref"`
		}
	}
	n, _ := strconv.Atoi(id)
	a.call("order_timeline", map[string]any{"order_id": n}, &timeline)
	var types []string
	for _, d := range timeline.Documents {
		types = append(types, d.Type)
	}
	if strings.Join(types, ",") != "order_created,charge_succeeded,charge_succeeded" {
		t.Fatalf("timeline %v", types)
	}

	// The api's log for the request says why: the publish was retried.
	var logs struct{ Lines []struct{ Line any } }
	eventually(t, "logs_query", func() error {
		a.call("logs_query", map[string]any{"trace_id": out["trace_id"], "since_minutes": 5}, &logs)
		for _, l := range logs.Lines {
			if strings.Contains(fmt.Sprint(l.Line), "publish timed out, retrying") {
				return nil
			}
		}
		return fmt.Errorf("no retry in the log of the request: %+v", logs.Lines)
	})
}

// Lookups by a field without an index show as collection scans in mongo_ops,
// and mongo_indexes shows the index that is missing.
func TestMongoScan(t *testing.T) {
	a := connect(t)
	scenario(t, "mongo-scan")
	type op struct {
		NS          string
		PlanSummary string `json:"plan_summary"`
		App         string
		Command     string
	}
	var ops struct{ Ops []op }
	eventually(t, "mongo_ops", func() error {
		a.call("mongo_ops", nil, &ops)
		if !slices.ContainsFunc(ops.Ops, func(o op) bool {
			return o.NS == "shop.order_events" && o.PlanSummary == "COLLSCAN" && o.App == "orders-api" && strings.Contains(o.Command, `"psp_ref":"?"`)
		}) {
			return fmt.Errorf("no scan of order_events: %+v", ops.Ops)
		}
		return nil
	})
	// The snapshot points at the collection without a filter or a lookup.
	type mongoPart struct {
		Kind string
		Data struct {
			Scans []struct {
				NS  string
				Ops int
			} `json:"collscans"`
			Busy []struct{ NS string }
		}
	}
	eventually(t, "incident_snapshot", func() error {
		var snap struct{ Parts []mongoPart }
		text := a.call("incident_snapshot", nil, &snap)
		p := part(t, snap.Parts, "mongodb").Data
		if len(p.Scans) == 0 || p.Scans[0].NS != "shop.order_events" || len(p.Busy) == 0 || p.Busy[0].NS != "shop.order_events" {
			return fmt.Errorf("order_events is not first in collscans and busy: %s", text)
		}
		return nil
	})
	var idx struct{ Indexes []struct{ Key string } }
	a.call("mongo_indexes", map[string]any{"database": "shop", "collection": "order_events"}, &idx)
	for _, i := range idx.Indexes {
		if strings.Contains(i.Key, "psp_ref") {
			t.Fatalf("an index on psp_ref: %+v", idx.Indexes)
		}
	}
}

// Billing names the cardholder in the line it logs. The full server shows the
// names; the template server shows the same group with the names taken out.
func TestDeclined(t *testing.T) {
	full, tpl := connect(t), connectTo(t, templateURL)
	scenario(t, "declined")
	names := []string{"Maria Lopez", "Ana Silva", "Tom Hardy"}
	type group struct {
		Service  string
		Template string
		Count    int
	}
	eventually(t, "logs_errors on the full server", func() error {
		text := full.call("logs_errors", map[string]any{"since_minutes": 5}, nil)
		for _, n := range names {
			if !strings.Contains(text, "charge declined for "+n) {
				return fmt.Errorf("no %q: %s", n, text)
			}
		}
		return nil
	})
	var errs struct{ Groups []group }
	text := tpl.call("logs_errors", map[string]any{"since_minutes": 5}, &errs)
	if !slices.ContainsFunc(errs.Groups, func(g group) bool {
		return g.Service == "billing" && g.Template == "charge declined for <w> <w>: card expired" && g.Count >= 3
	}) {
		t.Fatalf("no group of declines: %s", text)
	}
	text += tpl.call("logs_query", map[string]any{"query": `{service_name="billing"} |= "declined"`, "since_minutes": 5}, nil)
	text += tpl.call("incident_snapshot", nil, nil)
	for _, n := range names {
		for _, w := range strings.Fields(n) {
			if strings.Contains(text, w) {
				t.Fatalf("the template server returns %q: %s", w, text)
			}
		}
	}
	if !strings.Contains(text, `"decline_code":"expired_card"`) || !strings.Contains(text, `"cardholder":"\u003cv\u003e"`) {
		t.Fatalf("want decline_code kept and cardholder out: %s", text)
	}
	res, err := tpl.cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "logs_query", Arguments: map[string]any{"query": `{service_name="billing"} | json`}})
	if err != nil || !res.IsError {
		t.Fatalf("a parser stage passed: %v %+v", err, res)
	}
}

// A named query that would read orders whole stops the start.
func TestRefusesNamedScan(t *testing.T) {
	if os.Getenv("INCIDENT_MCP_LAB") == "" {
		t.Skip("set INCIDENT_MCP_LAB=1 with the lab running")
	}
	db, err := postgres.Open(t.Context(), "orders", strings.Replace(pgURL, "careless:careless", "incident_ro:incident_ro", 1))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Prepare(t.Context(), []config.Query{{Name: "orders_by_email", Description: "x",
		SQL: "SELECT id FROM orders WHERE customer_email = $1", Params: []config.Param{{Name: "email", Type: "string"}}}}, config.DefaultMaxScanRows)
	if err == nil || !strings.Contains(err.Error(), "reads public.orders (about 300") || !strings.Contains(err.Error(), "rows) whole") {
		t.Fatalf("a scan of orders was accepted: %v", err)
	}
}

// A role that can write is refused before any tool is served.
func TestRefusesRoleThatWrites(t *testing.T) {
	if os.Getenv("INCIDENT_MCP_LAB") == "" {
		t.Skip("set INCIDENT_MCP_LAB=1 with the lab running")
	}
	db, err := postgres.Open(t.Context(), "orders", pgURL)
	if err == nil {
		db.Close()
		t.Fatal("a role with INSERT was accepted")
	}
	if !strings.Contains(err.Error(), "INSERT") {
		t.Fatalf("the refusal does not say why: %v", err)
	}
}

func part[P any](t *testing.T, parts []P, kind string) P {
	t.Helper()
	i := slices.IndexFunc(parts, func(p P) bool {
		raw, _ := json.Marshal(p)
		var k struct{ Kind string }
		_ = json.Unmarshal(raw, &k)
		return k.Kind == kind
	})
	if i < 0 {
		t.Fatalf("no %s part", kind)
	}
	return parts[i]
}
