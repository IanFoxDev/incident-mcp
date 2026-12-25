package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ianfoxdev/incident-mcp/internal/audit"
	"github.com/ianfoxdev/incident-mcp/internal/config"
	"github.com/ianfoxdev/incident-mcp/internal/mask"
)

func newServer(t *testing.T, limits config.Limits, log *audit.Log, sources []Source) *Server {
	t.Helper()
	m, err := mask.New(mask.Rules{})
	if err != nil {
		t.Fatal(err)
	}
	return New("test", limits, log, m, sources)
}

// connect runs s in memory and returns a client session, the way an MCP client
// would see it.
func connect(t *testing.T, s *Server) *mcp.ClientSession {
	t.Helper()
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

func call(t *testing.T, cs *mcp.ClientSession, tool string, args map[string]any) *mcp.CallToolResult {
	t.Helper()
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func text(res *mcp.CallToolResult) string {
	var b strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			b.WriteString(tc.Text)
		}
	}
	return b.String()
}

func entries(t *testing.T, buf *bytes.Buffer) []audit.Entry {
	t.Helper()
	var out []audit.Entry
	for line := range strings.SplitSeq(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var e audit.Entry
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatal(err)
		}
		out = append(out, e)
	}
	return out
}

func TestToolsAreMarkedReadOnly(t *testing.T) {
	s := newServer(t, config.Defaults, audit.New(&bytes.Buffer{}), nil)
	res, err := connect(t, s).ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Tools) != 1 || res.Tools[0].Name != "sources" {
		t.Fatalf("tools %v", res.Tools)
	}
	a := res.Tools[0].Annotations
	if a == nil || !a.ReadOnlyHint || a.DestructiveHint == nil || *a.DestructiveHint {
		t.Fatalf("annotations %+v", a)
	}
}

func TestSourcesIsAudited(t *testing.T) {
	var log bytes.Buffer
	sources := []Source{{Name: "main", Kind: "postgres", Checks: []string{"role has no write privileges"}}}
	s := newServer(t, config.Defaults, audit.New(&log), sources)
	res := call(t, connect(t, s), "sources", nil)
	if res.IsError {
		t.Fatal(text(res))
	}
	var got SourcesResult
	if err := json.Unmarshal([]byte(text(res)), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Sources) != 1 || got.Sources[0].Kind != "postgres" || got.Limits.Rows != config.Defaults.Rows || got.Limits.TimeoutSeconds != 10 {
		t.Fatalf("result %+v", got)
	}
	es := entries(t, &log)
	if len(es) != 1 {
		t.Fatalf("%d audit entries, want 1", len(es))
	}
	if e := es[0]; e.Tool != "sources" || e.Client != "stdio" || e.Agent != "test 0" || e.Rows != 1 || e.Bytes == 0 || e.Error != "" || e.Time.IsZero() {
		t.Fatalf("entry %+v", e)
	}
}

type broken struct{}

func (broken) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestNoAuditNoResult(t *testing.T) {
	s := newServer(t, config.Defaults, audit.New(broken{}), []Source{{Name: "secret-db", Kind: "postgres"}})
	res := call(t, connect(t, s), "sources", nil)
	if !res.IsError || strings.Contains(text(res), "secret-db") || !strings.Contains(text(res), "could not be recorded") {
		t.Fatalf("result %v: %s", res.IsError, text(res))
	}
}

type rowsInput struct {
	N int `json:"n,omitempty"`
}

type rowsResult struct {
	Lines []string `json:"lines"`
}

func (r rowsResult) Rows() int { return len(r.Lines) }
func (rowsResult) Masked() int { return 0 }

func TestLimits(t *testing.T) {
	var log bytes.Buffer
	limits := config.Limits{Rows: 50, Bytes: 200, Text: 100, Timeout: config.Duration(100 * time.Millisecond)}
	s := newServer(t, limits, audit.New(&log), nil)
	Add(s, &mcp.Tool{Name: "lines"}, func(_ context.Context, in rowsInput) (rowsResult, error) {
		return rowsResult{Lines: make([]string, in.N)}, nil
	})
	Add(s, &mcp.Tool{Name: "hang"}, func(ctx context.Context, _ rowsInput) (rowsResult, error) {
		<-ctx.Done()
		return rowsResult{}, ctx.Err()
	})
	cs := connect(t, s)

	if res := call(t, cs, "lines", map[string]any{"n": 3}); res.IsError {
		t.Fatal(text(res))
	}
	res := call(t, cs, "lines", map[string]any{"n": 100})
	if !res.IsError || !strings.Contains(text(res), "over the limit of 200") {
		t.Fatalf("large result: %s", text(res))
	}
	res = call(t, cs, "hang", nil)
	if !res.IsError || !strings.Contains(text(res), "longer than the limit of 100ms") {
		t.Fatalf("slow tool: %s", text(res))
	}

	es := entries(t, &log)
	if len(es) != 3 || es[0].Rows != 3 || es[1].Error == "" || es[1].Bytes <= 200 || es[2].Error == "" {
		t.Fatalf("entries %+v", es)
	}
	if string(es[0].Args) != `{"n":3}` {
		t.Fatalf("args %s", es[0].Args)
	}
}

type message struct {
	Offset int64  `json:"offset"`
	Key    string `json:"key"`
	Body   any    `json:"body"`
}

type peekResult struct {
	Messages []message `json:"messages"`
	Cut      int       `json:"cut,omitempty"`
	masked   int
}

func (r peekResult) Rows() int   { return len(r.Messages) }
func (r peekResult) Masked() int { return r.masked }

func TestResultsAreMasked(t *testing.T) {
	var log bytes.Buffer
	limits := config.Defaults
	limits.Text = 40
	s := newServer(t, limits, audit.New(&log), nil)
	Add(s, &mcp.Tool{Name: "peek"}, func(context.Context, struct{}) (peekResult, error) {
		// The tool masks the body by key; Add masks the rest as text.
		body, n := s.Masker().Body([]byte(`{"order":7,"card_number":"4111111111111111","cvv":"123"}`))
		msgs, cut := Cut([]message{
			{Offset: 4111111111111111, Key: "jane@example.com", Body: body},
			{Offset: 2, Key: "order-8", Body: "declined 5555 5555 5555 4444 " + strings.Repeat("x", 100)},
			{Offset: 3, Key: "order-9"},
		}, 2)
		return peekResult{Messages: msgs, Cut: cut, masked: n}, nil
	})
	Add(s, &mcp.Tool{Name: "fail"}, func(context.Context, struct{}) (peekResult, error) {
		return peekResult{}, errors.New(`duplicate key value: Key (email)=(jane@example.com) already exists`)
	})
	cs := connect(t, s)

	res := call(t, cs, "peek", nil)
	if res.IsError {
		t.Fatal(text(res))
	}
	got := text(res)
	for _, leak := range []string{"jane@", "4111111111111111\"", "5555", `"123"`} {
		if strings.Contains(got, leak) {
			t.Errorf("result has %q: %s", leak, got)
		}
	}
	var r peekResult
	if err := json.Unmarshal([]byte(got), &r); err != nil {
		t.Fatal(err)
	}
	if r.Cut != 1 || len(r.Messages) != 2 {
		t.Fatalf("rows %d, cut %d", len(r.Messages), r.Cut)
	}
	// A number stays a number: the output schema says so, and an offset is not a card.
	if r.Messages[0].Offset != 4111111111111111 || r.Messages[0].Key != "[masked:email]" {
		t.Errorf("first message %+v", r.Messages[0])
	}
	if b := r.Messages[1].Body.(string); !strings.HasPrefix(b, "declined [masked:pan] xxx") || !strings.HasSuffix(b, "...[cut 82 bytes]") {
		t.Errorf("long body %q", b)
	}

	res = call(t, cs, "fail", nil)
	if !res.IsError || strings.Contains(text(res), "jane@") || !strings.Contains(text(res), "[masked:email]") {
		t.Fatalf("error %s", text(res))
	}

	es := entries(t, &log)
	if len(es) != 2 {
		t.Fatalf("%d entries", len(es))
	}
	// card_number and cvv by the tool, the email and the PAN by Add.
	if es[0].Masked != 4 || es[0].Rows != 2 {
		t.Errorf("entry %+v", es[0])
	}
	if es[1].Masked != 1 || strings.Contains(es[1].Error, "jane@") {
		t.Errorf("error entry %+v", es[1])
	}
}

func TestCut(t *testing.T) {
	for _, tc := range []struct{ in, n, keep, dropped int }{{3, 5, 3, 0}, {5, 5, 5, 0}, {7, 5, 5, 2}, {0, 5, 0, 0}} {
		rows, dropped := Cut(make([]int, tc.in), tc.n)
		if len(rows) != tc.keep || dropped != tc.dropped {
			t.Errorf("Cut(%d, %d) = %d, %d", tc.in, tc.n, len(rows), dropped)
		}
	}
	if got := cut("abcdef", 3); got != "abc...[cut 3 bytes]" {
		t.Errorf("cut %q", got)
	}
	if got := cut("a\u00e9", 2); got != "a...[cut 2 bytes]" {
		t.Errorf("cut splits a character: %q", got)
	}
}

type idResult struct {
	QueryID string   `json:"query_id"`
	Other   string   `json:"other"`
	IDs     []string `json:"query_ids"`
}

func (idResult) IDKeys() []string { return []string{"query_id", "query_ids"} }

func TestIDsAreNotCards(t *testing.T) {
	s := newServer(t, config.Defaults, audit.New(&bytes.Buffer{}), nil)
	// -4111111111111111 passes the Luhn check as a card number would.
	Add(s, &mcp.Tool{Name: "ids"}, func(context.Context, struct{}) (idResult, error) {
		return idResult{QueryID: "-4111111111111111", Other: "-4111111111111111", IDs: []string{"4111111111111111", "card 4111111111111111"}}, nil
	})
	var got idResult
	if err := json.Unmarshal([]byte(text(call(t, connect(t, s), "ids", nil))), &got); err != nil {
		t.Fatal(err)
	}
	if got.QueryID != "-4111111111111111" || got.IDs[0] != "4111111111111111" {
		t.Errorf("ids masked: %+v", got)
	}
	if got.Other != "-[masked:pan]" || got.IDs[1] != "card [masked:pan]" {
		t.Errorf("not masked: %+v", got)
	}
}

type pgPart struct {
	QueryID string `json:"query_id"`
	Query   string `json:"query"`
}

func (pgPart) Rows() int        { return 1 }
func (pgPart) Masked() int      { return 2 }
func (pgPart) IDKeys() []string { return []string{"query_id"} }

func TestSnapshot(t *testing.T) {
	var log bytes.Buffer
	s := newServer(t, config.Defaults, audit.New(&log), nil)
	var got Window
	var mu sync.Mutex
	s.AddPart(Part{Source: "orders", Kind: "postgres", Read: func(_ context.Context, w Window) (any, error) {
		mu.Lock()
		got = w
		mu.Unlock()
		return pgPart{QueryID: "-4111111111111111", Query: "card 4111111111111111 " + strings.Repeat("x", 400)}, nil
	}})
	s.AddPart(Part{Source: "events", Kind: "kafka", Read: func(context.Context, Window) (any, error) {
		return nil, errors.New("dial tcp: connection refused")
	}})
	s.AddPart(Part{Source: "traces", Kind: "tempo", Read: func(context.Context, Window) (any, error) { return nil, nil }})
	cs := connect(t, s)

	tools, err := cs.ListTools(t.Context(), nil)
	if err != nil || len(tools.Tools) != 2 {
		t.Fatalf("tools %v %v", tools, err)
	}
	res := call(t, cs, "incident_snapshot", map[string]any{"since_minutes": 600, "trace_id": "4BF92F3577B34DA6A3CE929D0E0E4736"})
	if res.IsError {
		t.Fatal(text(res))
	}
	var r struct {
		TraceID string `json:"trace_id"`
		Parts   []struct {
			Source, Error string
			Data          pgPart
		}
	}
	if err := json.Unmarshal([]byte(text(res)), &r); err != nil {
		t.Fatal(err)
	}
	if got.To.Sub(got.From) != time.Hour || got.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" || r.TraceID != got.TraceID {
		t.Fatalf("window %+v", got)
	}
	if len(r.Parts) != 2 || r.Parts[1].Error != "dial tcp: connection refused" {
		t.Fatalf("parts %+v", r.Parts)
	}
	d := r.Parts[0].Data
	if d.QueryID != "-4111111111111111" || !strings.HasPrefix(d.Query, "card [masked:pan] xxx") || !strings.HasSuffix(d.Query, "bytes]") || len(d.Query) > SnapshotText+30 {
		t.Fatalf("data %+v", d)
	}
	es := entries(t, &log)
	if e := es[len(es)-1]; e.Tool != "incident_snapshot" || e.Rows != 1 || e.Masked != 3 {
		t.Fatalf("entry %+v", e)
	}
	if res := call(t, cs, "incident_snapshot", map[string]any{"trace_id": "nope"}); !res.IsError {
		t.Fatal("bad trace id accepted")
	}
}

// Sources that each wait for a sample wait at the same time.
func TestSnapshotReadsSourcesTogether(t *testing.T) {
	s := newServer(t, config.Defaults, audit.New(io.Discard), nil)
	for _, name := range []string{"orders", "events", "shop"} {
		s.AddPart(Part{Source: name, Kind: "postgres", Read: func(context.Context, Window) (any, error) {
			time.Sleep(s.SampleWindow())
			return pgPart{QueryID: "1"}, nil
		}})
	}
	cs := connect(t, s)
	start := time.Now()
	if res := call(t, cs, "incident_snapshot", nil); res.IsError {
		t.Fatal(text(res))
	}
	if took := time.Since(start); took > s.SampleWindow()+time.Second {
		t.Errorf("three sources took %v", took)
	}
}

func TestSampleWindow(t *testing.T) {
	short := config.Defaults
	short.Timeout = config.Duration(4 * time.Second)
	for _, c := range []struct {
		limits config.Limits
		want   time.Duration
	}{{config.Defaults, 3 * time.Second}, {short, 2 * time.Second}} {
		if got := newServer(t, c.limits, audit.New(io.Discard), nil).SampleWindow(); got != c.want {
			t.Errorf("timeout %v: window %v, want %v", c.limits.Timeout, got, c.want)
		}
	}
}

// Templates reach the agent as written, and clients that read structured
// content still get the same value.
func TestTextIsNotHTMLEscaped(t *testing.T) {
	s := newServer(t, config.Defaults, audit.New(&bytes.Buffer{}), nil)
	Add(s, &mcp.Tool{Name: "lines"}, func(context.Context, rowsInput) (rowsResult, error) {
		return rowsResult{Lines: []string{"timeout after <n>ms & retry"}}, nil
	})
	res := call(t, connect(t, s), "lines", nil)
	if got := text(res); got != `{"lines":["timeout after <n>ms & retry"]}` {
		t.Fatalf("text %s", got)
	}
	raw, _ := json.Marshal(res.StructuredContent)
	var out rowsResult
	if err := json.Unmarshal(raw, &out); err != nil || out.Lines[0] != "timeout after <n>ms & retry" {
		t.Fatalf("structured %s: %v", raw, err)
	}
}
