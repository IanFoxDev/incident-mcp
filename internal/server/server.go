// Package server is the MCP server: every tool goes through Add, which bounds the
// call, records it in the audit log and marks it read-only for the client.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ianfoxdev/incident-mcp/internal/audit"
	"github.com/ianfoxdev/incident-mcp/internal/config"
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
}

// Server holds the MCP server and what every tool call needs.
type Server struct {
	mcp     *mcp.Server
	audit   *audit.Log
	limits  config.Limits
	sources []Source
}

// New builds a server with the sources tool. Sources register their own tools
// with Add.
func New(version string, limits config.Limits, log *audit.Log, sources []Source) *Server {
	s := &Server{
		mcp: mcp.NewServer(&mcp.Implementation{Name: "incident-mcp", Version: version},
			&mcp.ServerOptions{Instructions: instructions}),
		audit:   log,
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

// Counted is implemented by results that hold rows or masked values, so the audit
// log can say how much the agent got.
type Counted interface {
	Rows() int
	Masked() int
}

// Add registers a tool. The handler gets a context that ends after the call's
// timeout. Its result is refused when it is larger than the byte limit, and is
// returned only after the call is recorded in the audit log.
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
		e := audit.Entry{Time: start.UTC(), Client: client(req), Tool: t.Name, Args: req.Params.Arguments}
		if err == nil {
			err = s.measure(&e, out)
		}
		if errors.Is(err, context.DeadlineExceeded) {
			err = fmt.Errorf("%s took longer than the limit of %s: %w", t.Name, time.Duration(s.limits.Timeout), err)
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
		return nil, out, nil
	})
}

// measure fills the entry's counts and checks the result against the byte limit.
func (s *Server) measure(e *audit.Entry, out any) error {
	raw, err := json.Marshal(out)
	if err != nil {
		return err
	}
	e.Bytes = len(raw)
	if c, ok := out.(Counted); ok {
		e.Rows, e.Masked = c.Rows(), c.Masked()
	}
	if e.Bytes > s.limits.Bytes {
		return fmt.Errorf("result is %d bytes, over the limit of %d: narrow the window or ask for fewer rows", e.Bytes, s.limits.Bytes)
	}
	return nil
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
