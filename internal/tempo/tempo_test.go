package tempo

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
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ianfoxdev/incident-mcp/internal/audit"
	"github.com/ianfoxdev/incident-mcp/internal/config"
	"github.com/ianfoxdev/incident-mcp/internal/mask"
	"github.com/ianfoxdev/incident-mcp/internal/server"
)

const fixtureID = "4bf92f3577b34da6a3ce929d0e0e4736"

// newFake answers like Tempo 3.1: testdata/trace.json is its real answer for the
// trace that TestLive pushes, and an unknown id gets an empty trace.
func newFake(t *testing.T) *httptest.Server {
	t.Helper()
	trace, err := os.ReadFile("testdata/trace.json")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case pathBuild:
			_, _ = w.Write([]byte(`{"version":"v3.1.2"}`))
		case pathTrace + fixtureID:
			_, _ = w.Write(trace)
		case pathTrace + "000000000000000000000000000000ff":
			http.NotFound(w, r)
		default:
			_, _ = w.Write([]byte(`{"trace":{},"metrics":{}}`))
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func serve(t *testing.T, url string) *mcp.ClientSession {
	t.Helper()
	s, err := Open(t.Context(), config.HTTP{Name: "traces", URL: url})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(s.Checks()[0], "connected to Tempo v3.") {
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

func call(t *testing.T, cs *mcp.ClientSession, args map[string]any, out any) string {
	t.Helper()
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "trace_get", Arguments: args})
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

// shape is the tree as "depth name [critical] [error]" lines.
func shape(r GetResult) string {
	var b strings.Builder
	for _, s := range r.Spans {
		fmt.Fprintf(&b, "%d %s", s.Depth, s.Name)
		if s.Critical {
			b.WriteString(" critical")
		}
		if s.Error != "" {
			b.WriteString(" error")
		}
		b.WriteString("\n")
	}
	return b.String()
}

const wantShape = `0 POST /orders critical
1 INSERT orders
1 publish orders critical
2 process orders critical error
3 POST psp /charge critical
`

func TestTrace(t *testing.T) {
	cs := serve(t, newFake(t).URL)
	var r GetResult
	if e := call(t, cs, map[string]any{"trace_id": strings.ToUpper(fixtureID)}, &r); e != "" {
		t.Fatal(e)
	}
	checkFixture(t, r)

	for id, want := range map[string]string{
		"xyz":                              "not 16 or 32 hex digits",
		"00000000000000000000000000000001": "not found",
		"000000000000000000000000000000ff": "not found",
	} {
		if e := call(t, cs, map[string]any{"trace_id": id}, &r); !strings.Contains(e, want) {
			t.Errorf("%s: %q, want %q", id, e, want)
		}
	}
}

func checkFixture(t *testing.T, r GetResult) {
	t.Helper()
	if got := shape(r); got != wantShape {
		t.Fatalf("tree\n%s\nwant\n%s", got, wantShape)
	}
	if r.Total != 5 || r.Errors != 1 || r.DurationMS != 1500 || strings.Join(r.Services, ",") != "billing,orders-api" {
		t.Errorf("summary %+v", r)
	}
	root, process := r.Spans[0], r.Spans[3]
	if root.SpanID != "00f067aa0ba902b7" || root.Kind != "server" || root.Attributes["user.email"] != "[masked:email]" || root.Attributes["http.route"] != "/orders" {
		t.Errorf("root %+v", root)
	}
	if process.Service != "billing" || process.Kind != "consumer" || process.Error != "card declined" ||
		process.Exception != "card [masked:pan] declined" || process.StartMS != 100 || process.Duration != 1390 {
		t.Errorf("process %+v", process)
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
	if e := callTool(t, cs, "incident_snapshot", args, &r); e != "" {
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

func callTool(t *testing.T, cs *mcp.ClientSession, tool string, args map[string]any, out any) string {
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

func TestSnapshot(t *testing.T) {
	cs := serve(t, newFake(t).URL)
	if d := snapshotOf(t, cs, nil, "tempo"); d != nil {
		t.Fatalf("a part without a trace id: %s", d)
	}
	var r GetResult
	if err := json.Unmarshal(snapshotOf(t, cs, map[string]any{"trace_id": fixtureID}, "tempo"), &r); err != nil {
		t.Fatal(err)
	}
	if got := shape(r); got != wantShape {
		t.Fatalf("tree in the snapshot\n%s", got)
	}
}

func TestTreeKeepsErrorsAndCriticalPathFirst(t *testing.T) {
	raw, err := os.ReadFile("testdata/trace.json")
	if err != nil {
		t.Fatal(err)
	}
	var a otlpAnswer
	if err := json.Unmarshal(raw, &a); err != nil {
		t.Fatal(err)
	}
	m, _ := mask.New(mask.Rules{})
	r := tree(flatten(a.Trace.ResourceSpans), 3, m)
	if got := shape(r); got != "0 POST /orders critical\n1 publish orders critical\n2 process orders critical error\n" || r.More != 2 {
		t.Fatalf("limited tree, more %d:\n%s", r.More, got)
	}
}

// TestLive pushes the fixture's trace with a new id to the Tempo in
// INCIDENT_MCP_TEST_TEMPO (its OTLP HTTP receiver in INCIDENT_MCP_TEST_OTLP) and
// reads it back.
func TestLive(t *testing.T) {
	url, otlp := os.Getenv("INCIDENT_MCP_TEST_TEMPO"), os.Getenv("INCIDENT_MCP_TEST_OTLP")
	if url == "" || otlp == "" {
		t.Skip("INCIDENT_MCP_TEST_TEMPO and INCIDENT_MCP_TEST_OTLP are not set; the fake covers the tool")
	}
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	id := hex.EncodeToString(b)
	push(t, otlp, id)

	cs := serve(t, url)
	var r GetResult
	for range 40 {
		e := call(t, cs, map[string]any{"trace_id": id}, &r)
		if e == "" && r.Total == 5 {
			break
		}
		if e != "" && !strings.Contains(e, "not found") {
			t.Fatal(e)
		}
		time.Sleep(250 * time.Millisecond)
	}
	checkFixture(t, r)
}

// push sends the fixture's spans under trace id, as OTLP JSON with hex ids.
func push(t *testing.T, otlp, id string) {
	t.Helper()
	raw, err := os.ReadFile("testdata/trace.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	trace := doc["trace"].(map[string]any)
	shift := time.Now().Add(-5 * time.Second).UnixNano()
	var base int64 = -1
	for _, rs := range trace["resourceSpans"].([]any) {
		for _, ss := range rs.(map[string]any)["scopeSpans"].([]any) {
			for _, s := range ss.(map[string]any)["spans"].([]any) {
				sp := s.(map[string]any)
				sp["traceId"] = id
				for _, k := range []string{"spanId", "parentSpanId"} {
					if v, ok := sp[k].(string); ok {
						sp[k] = hexOf(v)
					}
				}
				for _, k := range []string{"startTimeUnixNano", "endTimeUnixNano"} {
					var ns int64
					_, _ = fmt.Sscan(sp[k].(string), &ns)
					if base < 0 {
						base = ns
					}
					sp[k] = fmt.Sprint(ns - base + shift)
				}
			}
		}
	}
	body, _ := json.Marshal(trace)
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, otlp+"/v1/traces", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("push: %d", resp.StatusCode)
	}
}
