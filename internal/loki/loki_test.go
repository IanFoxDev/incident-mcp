package loki

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ianfoxdev/incident-mcp/internal/audit"
	"github.com/ianfoxdev/incident-mcp/internal/config"
	"github.com/ianfoxdev/incident-mcp/internal/mask"
	"github.com/ianfoxdev/incident-mcp/internal/server"
)

// fake answers like Loki 3.7: testdata/query_range.json is a real answer to
// {service_name="billing"} over the lines pushed in TestLive.
type fake struct {
	mu      sync.Mutex
	queries []map[string]string
}

func newFake(t *testing.T) *httptest.Server {
	t.Helper()
	answer, err := os.ReadFile("testdata/query_range.json")
	if err != nil {
		t.Fatal(err)
	}
	f := &fake{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case pathBuild:
			_, _ = w.Write([]byte(`{"version":"3.7.11"}`))
		case pathQuery:
			q := map[string]string{}
			for k := range r.URL.Query() {
				q[k] = r.URL.Query().Get(k)
			}
			f.mu.Lock()
			f.queries = append(f.queries, q)
			f.mu.Unlock()
			switch {
			case strings.Contains(q["query"], "count_over_time"):
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[1797274752,"3"]]}]}}`))
			case strings.Count(q["query"], "{") > strings.Count(q["query"], "}"):
				http.Error(w, "parse error at line 1, col 24: syntax error", http.StatusBadRequest)
			default:
				_, _ = w.Write(answer)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	fakes[srv.URL] = f
	return srv
}

var fakes = map[string]*fake{}

func serve(t *testing.T, url string) *mcp.ClientSession {
	t.Helper()
	return serveStore(t, config.Loki{HTTP: config.HTTP{Name: "logs", URL: url}, Selector: `{service_name=~".+"}`})
}

func serveStore(t *testing.T, c config.Loki) *mcp.ClientSession {
	t.Helper()
	s, err := Open(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(s.Checks()[0], "connected to Loki 3.") {
		t.Fatalf("checks %q", s.Checks())
	}
	m, err := mask.New(mask.Rules{})
	if err != nil {
		t.Fatal(err)
	}
	srv := server.New("test", config.Defaults, audit.New(&bytes.Buffer{}), m, nil)
	Register(srv, []*Store{s})
	st, ct := mcp.NewInMemoryTransports()
	ss, err := srv.MCP().Connect(t.Context(), st, nil)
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

func TestQuery(t *testing.T) {
	srv := newFake(t)
	cs := serve(t, srv.URL)

	var r QueryResult
	if e := call(t, cs, "logs_query", map[string]any{"trace_id": "4BF92F3577B34DA6A3CE929D0E0E4736", "since_minutes": 600, "end": "2026-12-14T10:30:00Z"}, &r); e != "" {
		t.Fatal(e)
	}
	q := fakes[srv.URL].queries[0]
	if q["query"] != `{service_name=~".+"} |= "4bf92f3577b34da6a3ce929d0e0e4736"` || q["direction"] != "backward" || q["limit"] != "51" {
		t.Fatalf("query %v", q)
	}
	start, _ := strconv.ParseInt(q["start"], 10, 64)
	end, _ := strconv.ParseInt(q["end"], 10, 64)
	if time.Duration(end-start) != time.Hour || r.From != "2026-12-14T09:30:00Z" {
		t.Fatalf("window %s, from %s: want the one hour limit", time.Duration(end-start), r.From)
	}
	if len(r.Lines) != 3 || !strings.HasSuffix(r.Lines[0].Time, "569Z") {
		t.Fatalf("lines %+v", r.Lines)
	}
	second, ok := r.Lines[1].Line.(map[string]any)
	if !ok || second["email"] != "[masked:email]" || second["msg"] != "charge failed: timeout after 1200ms" {
		t.Fatalf("json line %v", r.Lines[1].Line)
	}
	if r.Lines[0].Labels["service_name"] != "billing" {
		t.Fatalf("labels %v", r.Lines[0].Labels)
	}

	for args, want := range map[string]string{
		`{"trace_id":"xyz"}`: "not 16 or 32 hex digits",
		`{}`:                 "pass query or trace_id",
		`{"query":"sum(count_over_time({service_name=\"b\"}[1m]))"}`: "returns matrix, not log lines",
		`{"query":"{service_name=\"b\""}`:                            "400 Bad Request: parse error",
		`{"query":"{a=\"b\"}","end":"yesterday"}`:                    "not RFC 3339",
	} {
		var a map[string]any
		_ = json.Unmarshal([]byte(args), &a)
		if e := call(t, cs, "logs_query", a, &r); !strings.Contains(e, want) {
			t.Errorf("%s: %q, want %q", args, e, want)
		}
	}
}

func TestErrors(t *testing.T) {
	srv := newFake(t)
	cs := serve(t, srv.URL)
	var r ErrorsResult
	if e := call(t, cs, "logs_errors", map[string]any{"query": `{service_name="billing"}`}, &r); e != "" {
		t.Fatal(e)
	}
	if q := fakes[srv.URL].queries[0]; q["query"] != `{service_name="billing"}`+errorFilter || q["limit"] != strconv.Itoa(scan) {
		t.Fatalf("query %v", q)
	}
	// The fake ignores the filter: the info line comes back as a group of its own.
	if len(r.Groups) != 2 || r.Scanned != 3 {
		t.Fatalf("groups %+v", r)
	}
	g := r.Groups[0]
	if g.Count != 2 || g.Template != "charge failed: timeout after <n>ms" || g.Service != "billing" ||
		!strings.HasSuffix(g.Last, "569Z") || !strings.HasSuffix(g.First, "568Z") {
		t.Fatalf("group %+v", g)
	}
	raw, _ := json.Marshal(r)
	if strings.Contains(string(raw), "jane@") {
		t.Fatalf("result shows an email: %s", raw)
	}
}

// snapshotOf calls incident_snapshot and returns the part of kind as JSON.
func snapshotOf(t *testing.T, cs *mcp.ClientSession, args map[string]any, kind string) json.RawMessage {
	t.Helper()
	var r struct {
		Parts []struct {
			Kind  string
			Error string
			Data  json.RawMessage
		}
	}
	if e := call(t, cs, "incident_snapshot", args, &r); e != "" {
		t.Fatal(e)
	}
	for _, p := range r.Parts {
		if p.Kind == kind {
			if p.Error != "" {
				t.Fatalf("%s part: %s", kind, p.Error)
			}
			return p.Data
		}
	}
	return nil
}

func TestSnapshot(t *testing.T) {
	cs := serve(t, newFake(t).URL)
	var s Snapshot
	if err := json.Unmarshal(snapshotOf(t, cs, map[string]any{"trace_id": fixtureTrace}, "loki"), &s); err != nil {
		t.Fatal(err)
	}
	if len(s.Errors) != 2 || s.Errors[0].Example != nil || s.Errors[0].Count != 2 || len(s.Trace) != 3 {
		t.Fatalf("snapshot %+v", s)
	}
}

const fixtureTrace = "4bf92f3577b34da6a3ce929d0e0e4736"

func TestTemplate(t *testing.T) {
	for in, want := range map[string]string{
		"timeout after 1200ms": "timeout after <n>ms",
		"order 42 failed for user 7f3c2a1e-9b4d-4c2e-8f1a-2b3c4d5e6f70": "order <n> failed for user <uuid>",
		"span 00f067aa0ba902b7 dead cafe":                               "span <hex> dead cafe",
		"retry 3 of 5, took 1.25s":                                      "retry <n> of <n>, took <n>s",
		"  spaces   collapse ":                                          "spaces collapse",
	} {
		if got := Template(in); got != want {
			t.Errorf("Template(%q) = %q, want %q", in, got, want)
		}
	}
	for line, want := range map[string]string{
		`{"level":"error","msg":"charge \"x\" failed","code":7}`: `charge "x" failed`,
		`level=error msg="charge \"y\" failed" id=4`:             `charge "y" failed`,
		`level=error msg="charge failed" id=4`:                   "charge failed",
		`level=error msg=failed id=4`:                            "failed",
		`plain text line`:                                        "plain text line",
	} {
		if got := message(line); got != want {
			t.Errorf("message(%q) = %q, want %q", line, got, want)
		}
	}
}

// TestLive pushes lines to the Loki in INCIDENT_MCP_TEST_LOKI and reads them
// back with both tools.
func TestLive(t *testing.T) {
	url := os.Getenv("INCIDENT_MCP_TEST_LOKI")
	if url == "" {
		t.Skip("INCIDENT_MCP_TEST_LOKI is not set; the fake covers the tools")
	}
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	trace := hex.EncodeToString(b)
	service := "lab-" + trace[:8]
	now := time.Now()
	lines := [][2]string{
		{strconv.FormatInt(now.Add(-3*time.Second).UnixNano(), 10), fmt.Sprintf(`{"level":"info","msg":"order created","trace_id":%q}`, trace)},
		{strconv.FormatInt(now.Add(-2*time.Second).UnixNano(), 10), fmt.Sprintf(`{"level":"error","msg":"charge failed: timeout after 1200ms","email":"jane@example.com","trace_id":%q}`, trace)},
		{strconv.FormatInt(now.Add(-1*time.Second).UnixNano(), 10), `level=error msg="charge failed: timeout after 900ms" card=4111111111111111`},
	}
	body, _ := json.Marshal(map[string]any{"streams": []any{map[string]any{"stream": map[string]string{"service_name": service}, "values": lines}}})
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, url+"/loki/api/v1/push", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("push: %d", resp.StatusCode)
	}

	cs := serve(t, url)
	var q QueryResult
	for range 20 {
		if e := call(t, cs, "logs_query", map[string]any{"trace_id": trace}, &q); e != "" {
			t.Fatal(e)
		}
		if len(q.Lines) == 2 {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	if len(q.Lines) != 2 || q.Lines[0].Line.(map[string]any)["email"] != "[masked:email]" {
		t.Fatalf("by trace id: %+v", q)
	}
	var e ErrorsResult
	if msg := call(t, cs, "logs_errors", map[string]any{"query": fmt.Sprintf(`{service_name=%q}`, service)}, &e); msg != "" {
		t.Fatal(msg)
	}
	if len(e.Groups) != 1 || e.Groups[0].Count != 2 || e.Groups[0].Template != "charge failed: timeout after <n>ms" {
		t.Fatalf("errors %+v", e)
	}
	raw, _ := json.Marshal(e)
	if strings.Contains(string(raw), "4111111111111111") || strings.Contains(string(raw), "jane@") {
		t.Fatalf("errors show data: %s", raw)
	}
}

// Loki returns structured metadata with the stream labels; a template store
// takes the names out of both, and out of the line.
func TestLiveTemplate(t *testing.T) {
	url := os.Getenv("INCIDENT_MCP_TEST_LOKI")
	if url == "" {
		t.Skip("INCIDENT_MCP_TEST_LOKI is not set; the fake covers the tools")
	}
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	trace := hex.EncodeToString(b)
	service := "lab-" + trace[:8]
	ts := strconv.FormatInt(time.Now().Add(-time.Second).UnixNano(), 10)
	line := fmt.Sprintf(`{"level":"error","msg":"charge declined for Maria Lopez","customer":"Maria Lopez","order_id":42,"trace_id":%q}`, trace)
	body, _ := json.Marshal(map[string]any{"streams": []any{map[string]any{
		"stream": map[string]string{"service_name": service},
		"values": []any{[]any{ts, line, map[string]string{"payer": "Maria Lopez"}}},
	}}})
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, url+"/loki/api/v1/push", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("push: %d", resp.StatusCode)
	}

	cs := serveStore(t, config.Loki{HTTP: config.HTTP{Name: "logs", URL: url}, Selector: `{service_name=~".+"}`, Text: "template"})
	var q QueryResult
	for range 20 {
		if e := call(t, cs, "logs_query", map[string]any{"trace_id": trace}, &q); e != "" {
			t.Fatal(e)
		}
		if len(q.Lines) == 1 {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	var e ErrorsResult
	if msg := call(t, cs, "logs_errors", map[string]any{"query": fmt.Sprintf(`{service_name=%q}`, service)}, &e); msg != "" {
		t.Fatal(msg)
	}
	raw, _ := json.Marshal([]any{q, e})
	if len(q.Lines) != 1 || len(e.Groups) != 1 || e.Groups[0].Template != "charge declined for <w> <w>" ||
		strings.Contains(string(raw), "Maria") || strings.Contains(string(raw), "Lopez") {
		t.Fatalf("template store: %s", raw)
	}
	if l := q.Lines[0]; l.Labels["service_name"] != service || l.Labels["payer"] != "<v>" || l.Line.(map[string]any)["order_id"] != float64(42) {
		t.Fatalf("line %+v: want the service and the order id kept, the payer out", l)
	}
}
