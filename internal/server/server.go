// Package server is the MCP server: every tool goes through Add, which bounds the
// call, masks its result, records it in the audit log and marks it read-only for
// the client.
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ianfoxdev/incident-mcp/internal/audit"
	"github.com/ianfoxdev/incident-mcp/internal/config"
	"github.com/ianfoxdev/incident-mcp/internal/mask"
)

// instructions are sent to the client when it connects; most clients put them in
// the agent's context.
const instructions = `incident-mcp reads production systems during an incident. Every tool only
reads: the server refused to start with credentials that can write. Call
sources first to see which systems are configured. Values that look like
personal or card data are replaced with [masked:<rule>] before you see them;
do not try to recover them. Results are capped in rows and bytes: narrow the
time window or filter when a result says it was cut.`

// Source is a configured system and what was checked about it at start.
type Source struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
	// Checks are what the server verified before it started, such as "role has no
	// write privileges on any table".
	Checks []string `json:"checks"`
	// Notes are what the source cannot do with the access it has, such as "queries
	// of other roles are hidden".
	Notes []string `json:"notes,omitempty"`
}

// Server holds the MCP server and what every tool call needs.
type Server struct {
	mcp     *mcp.Server
	audit   *audit.Log
	mask    *mask.Masker
	limits  config.Limits
	sources []Source

	partsMu      sync.Mutex
	parts        []Part
	snapshotOnce sync.Once
}

// New builds a server with the sources tool. Sources register their own tools
// with Add.
func New(version string, limits config.Limits, log *audit.Log, m *mask.Masker, sources []Source) *Server {
	s := &Server{
		mcp: mcp.NewServer(&mcp.Implementation{Name: "incident-mcp", Version: version},
			&mcp.ServerOptions{Instructions: instructions}),
		audit:   log,
		mask:    m,
		limits:  limits,
		sources: sources,
	}
	Add(s, &mcp.Tool{
		Name:        "sources",
		Description: "Lists the systems this server can read, what was checked about each at start, and the limits on every result. Call it first.",
	}, s.listSources)
	return s
}

// MCP returns the server to run on a transport.
func (s *Server) MCP() *mcp.Server { return s.mcp }

// Masker is for tools that read payloads with keys, such as message bodies and
// span attributes: Add masks every string of a result as text, but only the tool
// knows which strings were JSON with keys like card_number.
func (s *Server) Masker() *mask.Masker { return s.mask }

// Limits are the caps a tool applies while it reads, such as LIMIT in a query.
func (s *Server) Limits() config.Limits { return s.limits }

// SampleWindow is how long a snapshot waits between two readings of counters:
// 3 seconds, or half the call timeout when that is shorter.
func (s *Server) SampleWindow() time.Duration {
	return min(3*time.Second, time.Duration(s.limits.Timeout)/2)
}

// Cut keeps the first n rows and says how many it dropped, for a result to tell
// the agent it was cut.
func Cut[T any](rows []T, n int) ([]T, int) {
	if len(rows) <= n {
		return rows, 0
	}
	return rows[:n], len(rows) - n
}

// Counted is implemented by results that hold rows or masked values, so the audit
// log can say how much the agent got. Masked counts what the tool masked itself;
// Add adds what it masked on top.
type Counted interface {
	Rows() int
	Masked() int
}

// Add registers a tool. The handler gets a context that ends after the call's
// timeout. Every string in its result, and its error, is masked as text and cut
// to the text limit, whatever the tool did itself. The result is refused when it
// is larger than the byte limit, and is returned only after the call is recorded
// in the audit log.
func Add[In, Out any](s *Server, t *mcp.Tool, h func(context.Context, In) (Out, error)) {
	no := false
	t.Annotations = &mcp.ToolAnnotations{
		ReadOnlyHint:    true,
		DestructiveHint: &no,
		IdempotentHint:  true,
		OpenWorldHint:   &no,
	}
	mcp.AddTool(s.mcp, t, func(ctx context.Context, req *mcp.CallToolRequest, in In) (*mcp.CallToolResult, Out, error) {
		start := time.Now()
		ctx, cancel := context.WithTimeout(ctx, time.Duration(s.limits.Timeout))
		defer cancel()

		out, err := h(ctx, in)
		e := audit.Entry{Time: start.UTC(), Client: client(req), Agent: agent(req), Tool: t.Name, Args: req.Params.Arguments}
		if err == nil {
			// Counts come from the tool's own value: the cleaned copy goes through
			// JSON and keeps only exported fields.
			if c, ok := any(out).(Counted); ok {
				e.Rows, e.Masked = c.Rows(), c.Masked()
			}
			var n int
			out, n, err = clean(s, out)
			e.Masked += n
		}
		if err == nil {
			err = s.measure(&e, out)
		}
		if errors.Is(err, context.DeadlineExceeded) {
			err = fmt.Errorf("%s took longer than the limit of %s", t.Name, time.Duration(s.limits.Timeout))
		}
		if err != nil {
			msg, n := s.mask.Text(err.Error())
			err = errors.New(msg)
			e.Masked += n
		}
		e.DurationMS = time.Since(start).Milliseconds()
		if err != nil {
			e.Error = err.Error()
		}
		if werr := s.audit.Write(e); werr != nil {
			var zero Out
			return nil, zero, fmt.Errorf("result withheld, the call could not be recorded: %w", werr)
		}
		if err != nil {
			var zero Out
			return nil, zero, err
		}
		text, err := plain(out)
		if err != nil {
			var zero Out
			return nil, zero, err
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: text}}}, out, nil
	})
}

// plain is the result as the agent reads it: JSON without the HTML escapes
// json.Marshal adds, so <n> and <w> in templates arrive as written and not as
// \u003cn\u003e.
func plain(v any) (string, error) {
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return "", err
	}
	return strings.TrimSuffix(b.String(), "\n"), nil
}

// clean masks every string in out as text and cuts it to the text limit. It goes
// through JSON, so it sees every string the agent will, and returns a value of
// the same type, so the result still fits the tool's output schema.
func clean[Out any](s *Server, out Out) (Out, int, error) {
	ids := map[string]bool{}
	if i, ok := any(out).(Identified); ok {
		for _, k := range i.IDKeys() {
			ids[k] = true
		}
	}
	tree, n, err := s.maskTree(out, ids, s.limits.Text)
	if err != nil {
		return out, 0, err
	}
	raw, err := json.Marshal(tree)
	if err != nil {
		return out, 0, err
	}
	var clean Out
	if err := json.Unmarshal(raw, &clean); err != nil {
		return out, 0, err
	}
	return clean, n, nil
}

// maskTree turns v into decoded JSON with every string masked as text and cut to
// limit bytes, except whole numbers under the keys in ids.
func (s *Server) maskTree(v any, ids map[string]bool, limit int) (any, int, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, 0, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var tree any
	if err := dec.Decode(&tree); err != nil {
		return nil, 0, err
	}
	n := 0
	tree = eachString(tree, "", func(key, v string) string {
		if ids[key] && integer.MatchString(v) {
			return v
		}
		v, c := s.mask.Text(v)
		n += c
		return cut(v, limit)
	})
	return tree, n, nil
}

// Identified is implemented by results that hold 64-bit identifiers as strings,
// such as a query_id: JSON numbers that large lose digits in JavaScript clients,
// and one id in a few dozen looks like a card number. A string under one of these
// keys is left as it is when it is a whole number, and masked as usual when it is
// anything else.
type Identified interface {
	IDKeys() []string
}

var integer = regexp.MustCompile(`^-?[0-9]{1,20}$`)

// eachString applies f to every string in a decoded JSON value, with the key it
// is under; strings in an array get the array's key.
func eachString(v any, key string, f func(key, v string) string) any {
	switch v := v.(type) {
	case map[string]any:
		for k, x := range v {
			v[k] = eachString(x, k, f)
		}
	case []any:
		for i, x := range v {
			v[i] = eachString(x, key, f)
		}
	case string:
		return f(key, v)
	}
	return v
}

// cut shortens s to at most n bytes on a character boundary and says how much
// was dropped.
func cut(s string, n int) string {
	if len(s) <= n {
		return s
	}
	i := n
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return fmt.Sprintf("%s...[cut %d bytes]", s[:i], len(s)-i)
}

// measure fills the entry's size and checks the result against the byte limit.
func (s *Server) measure(e *audit.Entry, out any) error {
	raw, err := json.Marshal(out)
	if err != nil {
		return err
	}
	e.Bytes = len(raw)
	if e.Bytes > s.limits.Bytes {
		return fmt.Errorf("result is %d bytes, over the limit of %d: narrow the window or ask for fewer rows", e.Bytes, s.limits.Bytes)
	}
	return nil
}

// agent is what the MCP client said it is when it connected.
func agent(req *mcp.CallToolRequest) string {
	if req.Session == nil {
		return ""
	}
	p := req.Session.InitializeParams()
	if p == nil || p.ClientInfo == nil {
		return ""
	}
	return strings.TrimSpace(p.ClientInfo.Name + " " + p.ClientInfo.Version)
}

// client names the caller in the audit log.
func client(req *mcp.CallToolRequest) string {
	if req.Extra != nil && req.Extra.TokenInfo != nil && req.Extra.TokenInfo.UserID != "" {
		return req.Extra.TokenInfo.UserID
	}
	return "stdio"
}

type sourcesInput struct{}

// SourcesResult is the answer of the sources tool.
type SourcesResult struct {
	Sources []Source `json:"sources"`
	Limits  struct {
		Rows           int     `json:"rows"`
		Bytes          int     `json:"bytes"`
		TimeoutSeconds float64 `json:"timeout_seconds"`
	} `json:"limits"`
}

// Rows is the number of sources.
func (r SourcesResult) Rows() int { return len(r.Sources) }

// Masked is always zero: the list holds no data from the systems.
func (SourcesResult) Masked() int { return 0 }

func (s *Server) listSources(context.Context, sourcesInput) (SourcesResult, error) {
	r := SourcesResult{Sources: s.sources}
	if r.Sources == nil {
		r.Sources = []Source{}
	}
	r.Limits.Rows = s.limits.Rows
	r.Limits.Bytes = s.limits.Bytes
	r.Limits.TimeoutSeconds = time.Duration(s.limits.Timeout).Seconds()
	return r, nil
}
