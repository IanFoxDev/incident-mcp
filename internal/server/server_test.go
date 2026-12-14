package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ianfoxdev/incident-mcp/internal/audit"
	"github.com/ianfoxdev/incident-mcp/internal/config"
)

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
	s := New("test", config.Defaults, audit.New(&bytes.Buffer{}), nil)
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
	s := New("test", config.Defaults, audit.New(&log), sources)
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
	if e := es[0]; e.Tool != "sources" || e.Client != "stdio" || e.Rows != 1 || e.Bytes == 0 || e.Error != "" || e.Time.IsZero() {
		t.Fatalf("entry %+v", e)
	}
}

type broken struct{}

func (broken) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestNoAuditNoResult(t *testing.T) {
	s := New("test", config.Defaults, audit.New(broken{}), []Source{{Name: "secret-db", Kind: "postgres"}})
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
	limits := config.Limits{Rows: 50, Bytes: 200, Timeout: config.Duration(100 * time.Millisecond)}
	s := New("test", limits, audit.New(&log), nil)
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
