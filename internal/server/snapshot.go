package server

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Window is the time and trace a snapshot is about.
type Window struct {
	From, To time.Time
	// TraceID is the request the incident is about, in lower case hex, or "".
	TraceID string
}

// Part is one source's share of incident_snapshot: the few things worth seeing
// first, such as lock chains or error groups. Read returns nil when the source
// has nothing to say for the window, such as a trace store without a trace id.
type Part struct {
	Source string
	Kind   string
	Read   func(ctx context.Context, w Window) (any, error)
}

// SnapshotText is the most bytes of one string in a snapshot: it gathers every
// source in one answer, so each line is shorter than in the source's own tools.
const SnapshotText = 300

// AddPart adds a source to incident_snapshot, which is registered with the
// first part.
func (s *Server) AddPart(p Part) {
	s.partsMu.Lock()
	defer s.partsMu.Unlock()
	s.parts = append(s.parts, p)
	s.snapshotOnce.Do(func() {
		Add(s, &mcp.Tool{
			Name: "incident_snapshot",
			Description: "Every configured source at once over the last since_minutes: PostgreSQL lock chains, long " +
				"transactions and the statements that take the most time right now (costly: busy_sessions is how many " +
				"sessions did nothing else, slower_x compares with the statement's own past and is left out when it " +
				"has none, first_seen minutes ago means it is new and may have come with the incident), Kafka groups that lag and topics that are unhealthy, Loki error groups, and with " +
				"trace_id the trace and its log lines. The first call in an incident; then use each source's own " +
				"tools for detail. A source that fails says why and the others still answer.",
		}, s.snapshot)
	})
}

// SnapshotInput is the window.
type SnapshotInput struct {
	SinceMinutes int    `json:"since_minutes,omitempty" jsonschema:"how far back to look, default 15; capped by the server's window limit"`
	TraceID      string `json:"trace_id,omitempty" jsonschema:"trace id in hex of a request that failed, to follow it across services"`
}

// PartResult is one source in a snapshot.
type PartResult struct {
	Source string `json:"source"`
	Kind   string `json:"kind"`
	Error  string `json:"error,omitempty"`
	Data   any    `json:"data,omitempty"`
}

// SnapshotResult is the answer of incident_snapshot.
type SnapshotResult struct {
	From    string       `json:"from"`
	To      string       `json:"to"`
	TraceID string       `json:"trace_id,omitempty"`
	Parts   []PartResult `json:"parts"`
	rows    int
	masked  int
	ids     []string
}

// Rows is the rows of every part.
func (r SnapshotResult) Rows() int { return r.rows }

// Masked is what every part masked.
func (r SnapshotResult) Masked() int { return r.masked }

// IDKeys are the id keys of every part.
func (r SnapshotResult) IDKeys() []string { return r.ids }

var hexTrace = regexp.MustCompile(`^[0-9a-fA-F]{16}$|^[0-9a-fA-F]{32}$`)

func (s *Server) snapshot(ctx context.Context, in SnapshotInput) (SnapshotResult, error) {
	since := time.Duration(in.SinceMinutes) * time.Minute
	if since <= 0 {
		since = 15 * time.Minute
	}
	since = min(since, time.Duration(s.limits.Window))
	if in.TraceID != "" && !hexTrace.MatchString(in.TraceID) {
		return SnapshotResult{}, fmt.Errorf("trace_id %q is not 16 or 32 hex digits", in.TraceID)
	}
	to := time.Now().UTC()
	w := Window{From: to.Add(-since), To: to, TraceID: strings.ToLower(in.TraceID)}

	s.partsMu.Lock()
	parts := append([]Part(nil), s.parts...)
	s.partsMu.Unlock()
	data := make([]any, len(parts))
	errs := make([]error, len(parts))
	var wg sync.WaitGroup
	for i, p := range parts {
		wg.Go(func() { data[i], errs[i] = p.Read(ctx, w) })
	}
	wg.Wait()

	r := SnapshotResult{From: w.From.Format(time.RFC3339), To: w.To.Format(time.RFC3339), TraceID: w.TraceID, Parts: []PartResult{}, ids: []string{"trace_id"}}
	for i, p := range parts {
		pr := PartResult{Source: p.Source, Kind: p.Kind}
		switch {
		case errs[i] != nil:
			pr.Error = errs[i].Error()
		case data[i] == nil:
			continue
		default:
			ids := map[string]bool{}
			if c, ok := data[i].(Counted); ok {
				r.rows += c.Rows()
				r.masked += c.Masked()
			}
			if idf, ok := data[i].(Identified); ok {
				for _, k := range idf.IDKeys() {
					ids[k] = true
					r.ids = append(r.ids, k)
				}
			}
			// Masked before it is cut, so a card number is never cut in half.
			tree, n, err := s.maskTree(data[i], ids, min(SnapshotText, s.limits.Text))
			if err != nil {
				pr.Error = err.Error()
				break
			}
			pr.Data = tree
			r.masked += n
		}
		r.Parts = append(r.Parts, pr)
	}
	return r, nil
}
