// Package tempo reads one trace by id and gives it back as a tree of spans with
// the errors and the path that took the time marked, not as raw OTLP JSON: a
// trace of a few hundred spans would fill the agent's context and say less.
package tempo

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ianfoxdev/incident-mcp/internal/config"
	"github.com/ianfoxdev/incident-mcp/internal/httpget"
	"github.com/ianfoxdev/incident-mcp/internal/mask"
	"github.com/ianfoxdev/incident-mcp/internal/server"
)

const (
	pathTrace = "/api/v2/traces/"
	pathBuild = "/api/status/buildinfo"
)

// Store is one configured Tempo.
type Store struct {
	Name   string
	http   *httpget.Client
	checks []string
}

// Open connects and reads Tempo's version, which also checks the credentials.
func Open(ctx context.Context, c config.HTTP) (*Store, error) {
	h, err := httpget.New(c, pathTrace, pathBuild)
	if err != nil {
		return nil, fmt.Errorf("tempo %s: %w", c.Name, err)
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var build struct{ Version string }
	if err := h.Get(ctx, pathBuild, nil, &build); err != nil {
		return nil, fmt.Errorf("tempo %s: %w", c.Name, err)
	}
	return &Store{
		Name: c.Name, http: h,
		checks: []string{
			"connected to Tempo " + build.Version,
			"the client sends only GET requests, to " + pathTrace + "<trace id> and " + pathBuild,
		},
	}, nil
}

// Checks are what was verified at start.
func (s *Store) Checks() []string { return s.checks }

// Register adds trace_get for stores.
func Register(srv *server.Server, stores []*Store) {
	if len(stores) == 0 {
		return
	}
	t := &tools{s: srv, stores: stores}
	var names []string
	for _, s := range stores {
		names = append(names, s.Name)
	}
	server.Add(srv, &mcp.Tool{
		Name: "trace_get",
		Description: "One trace by trace_id as a tree of spans in start order, each with its depth, service, duration, " +
			"error and exception. critical marks the chain of spans that decided the trace's duration. Large traces " +
			"keep errors and the critical path first. Trace stores: " + strings.Join(names, ", ") + ".",
	}, t.get)
	for _, s := range stores {
		srv.AddPart(server.Part{Source: s.Name, Kind: "tempo", Read: func(ctx context.Context, w server.Window) (any, error) {
			if w.TraceID == "" {
				return nil, nil
			}
			return t.getN(ctx, s, w.TraceID, snapshotSpans)
		}})
	}
}

// snapshotSpans is how many spans of the trace incident_snapshot shows: errors
// and the critical path come first.
const snapshotSpans = 15

type tools struct {
	s      *server.Server
	stores []*Store
}

func (t *tools) store(name string) (*Store, error) {
	var names []string
	for _, s := range t.stores {
		if s.Name == name || name == "" && len(t.stores) == 1 {
			return s, nil
		}
		names = append(names, s.Name)
	}
	if name == "" {
		return nil, fmt.Errorf("more than one trace store is configured: pass source, one of %s", strings.Join(names, ", "))
	}
	return nil, fmt.Errorf("no trace store %q: pass one of %s", name, strings.Join(names, ", "))
}

// GetInput names the trace.
type GetInput struct {
	Source  string `json:"source,omitempty" jsonschema:"trace store name; may be left out when only one is configured"`
	TraceID string `json:"trace_id" jsonschema:"trace id in hex, 32 digits (16 are padded)"`
}

// Span is one span of the tree.
type Span struct {
	Depth    int     `json:"depth"`
	SpanID   string  `json:"span_id"`
	Service  string  `json:"service"`
	Name     string  `json:"name"`
	Kind     string  `json:"kind,omitempty"`
	StartMS  float64 `json:"start_ms"`
	Duration float64 `json:"duration_ms"`
	// Error is the status message of a span that failed, or "error" when it
	// has none.
	Error     string `json:"error,omitempty"`
	Exception string `json:"exception,omitempty"`
	// Critical marks the spans whose end decided their parent's end.
	Critical bool `json:"critical,omitempty"`
	// Attributes are up to 12 of the span's attributes, protocol ones first.
	Attributes map[string]string `json:"attributes,omitempty"`
	// Orphan marks a span whose parent is not in the trace.
	Orphan bool `json:"orphan,omitempty"`
}

// GetResult is the answer of trace_get.
type GetResult struct {
	Source     string   `json:"source"`
	TraceID    string   `json:"trace_id"`
	Start      string   `json:"start"`
	DurationMS float64  `json:"duration_ms"`
	Services   []string `json:"services"`
	Total      int      `json:"spans_total"`
	Errors     int      `json:"errors"`
	Spans      []Span   `json:"spans"`
	// More is how many spans were left out to stay within the row limit.
	More   int `json:"more,omitempty"`
	masked int
}

// Rows is the number of spans returned.
func (r GetResult) Rows() int { return len(r.Spans) }

// Masked is what was masked by key in attributes.
func (r GetResult) Masked() int { return r.masked }

// IDKeys keeps trace and span ids out of card masking: a hex id can be all digits.
func (GetResult) IDKeys() []string { return []string{"trace_id", "span_id"} }

var hexID = regexp.MustCompile(`^[0-9a-fA-F]{16}$|^[0-9a-fA-F]{32}$`)

func (t *tools) get(ctx context.Context, in GetInput) (GetResult, error) {
	s, err := t.store(in.Source)
	if err != nil {
		return GetResult{}, err
	}
	if !hexID.MatchString(in.TraceID) {
		return GetResult{}, fmt.Errorf("trace_id %q is not 16 or 32 hex digits", in.TraceID)
	}
	return t.getN(ctx, s, in.TraceID, t.s.Limits().Rows)
}

// getN reads a trace and keeps at most limit spans.
func (t *tools) getN(ctx context.Context, s *Store, traceID string, limit int) (GetResult, error) {
	id := strings.ToLower(fmt.Sprintf("%032s", traceID))
	var answer otlpAnswer
	err := s.http.Get(ctx, pathTrace+id, nil, &answer)
	var se *httpget.StatusError
	if errors.As(err, &se) && se.Code == http.StatusNotFound || err == nil && len(answer.Trace.ResourceSpans) == 0 {
		return GetResult{}, fmt.Errorf("trace %s not found: Tempo keeps traces for its retention, and a new one can take a few seconds to appear", id)
	}
	if err != nil {
		return GetResult{}, err
	}
	spans := flatten(answer.Trace.ResourceSpans)
	r := tree(spans, limit, t.s.Masker())
	r.Source, r.TraceID = s.Name, id
	return r, nil
}

// otlpAnswer is Tempo's /api/v2/traces answer: OTLP JSON with ids in base64.
type otlpAnswer struct {
	Trace struct {
		ResourceSpans []resourceSpans `json:"resourceSpans"`
	} `json:"trace"`
}

type resourceSpans struct {
	Resource struct {
		Attributes []attr `json:"attributes"`
	} `json:"resource"`
	ScopeSpans []struct {
		Spans []otlpSpan `json:"spans"`
	} `json:"scopeSpans"`
}

type otlpSpan struct {
	SpanID       string `json:"spanId"`
	ParentSpanID string `json:"parentSpanId"`
	Name         string `json:"name"`
	Kind         any    `json:"kind"`
	Start        string `json:"startTimeUnixNano"`
	End          string `json:"endTimeUnixNano"`
	Attributes   []attr `json:"attributes"`
	Status       struct {
		Code    any    `json:"code"`
		Message string `json:"message"`
	} `json:"status"`
	Events []struct {
		Name       string `json:"name"`
		Attributes []attr `json:"attributes"`
	} `json:"events"`
}

type attr struct {
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

// text is an OTLP AnyValue as text: {"stringValue":"x"} is x, {"intValue":"5"}
// is 5, anything else is its JSON.
func (a attr) text() string {
	var v map[string]json.RawMessage
	if json.Unmarshal(a.Value, &v) != nil || len(v) != 1 {
		return string(a.Value)
	}
	for _, raw := range v {
		var s string
		if json.Unmarshal(raw, &s) == nil {
			return s
		}
		return string(raw)
	}
	return ""
}

func find(attrs []attr, key string) string {
	for _, a := range attrs {
		if a.Key == key {
			return a.text()
		}
	}
	return ""
}

type span struct {
	id, parent, service, name, kind string
	start, end                      int64
	err, exception                  string
	attrs                           []attr
}

// hexOf turns an id from Tempo, base64 in its JSON, into hex. An id that is
// already hex is kept.
func hexOf(id string) string {
	if hexID.MatchString(id) {
		return strings.ToLower(id)
	}
	b, err := base64.StdEncoding.DecodeString(id)
	if err != nil {
		return id
	}
	return hex.EncodeToString(b)
}

// flatten reads the spans of every resource, with the service of each.
func flatten(rs []resourceSpans) []span {
	var out []span
	for _, r := range rs {
		service := find(r.Resource.Attributes, "service.name")
		for _, ss := range r.ScopeSpans {
			for _, o := range ss.Spans {
				sp := span{
					id: hexOf(o.SpanID), service: service, name: o.Name, kind: kind(o.Kind), attrs: o.Attributes,
				}
				if o.ParentSpanID != "" {
					sp.parent = hexOf(o.ParentSpanID)
				}
				sp.start, _ = strconv.ParseInt(o.Start, 10, 64)
				sp.end, _ = strconv.ParseInt(o.End, 10, 64)
				if code := fmt.Sprint(o.Status.Code); code == "STATUS_CODE_ERROR" || code == "2" {
					sp.err = o.Status.Message
					if sp.err == "" {
						sp.err = "error"
					}
				}
				for _, e := range o.Events {
					if e.Name == "exception" {
						sp.exception = strings.TrimSpace(find(e.Attributes, "exception.type") + ": " + find(e.Attributes, "exception.message"))
						sp.exception = strings.TrimPrefix(sp.exception, ": ")
					}
				}
				out = append(out, sp)
			}
		}
	}
	return out
}

func kind(k any) string {
	switch v := k.(type) {
	case string:
		return strings.ToLower(strings.TrimPrefix(v, "SPAN_KIND_"))
	case float64:
		return [...]string{"unspecified", "internal", "server", "client", "producer", "consumer"}[min(max(int(v), 0), 5)]
	}
	return ""
}

// protocol are attribute prefixes that say what a span did; they are kept first
// when a span has more attributes than fit.
var protocol = []string{"http.", "url.", "db.", "messaging.", "rpc.", "server.", "peer.", "error.", "exception."}

const maxAttributes = 12

// tree orders spans depth first by start time, marks the critical path and
// keeps at most limit spans: errors, the critical path and their ancestors
// first, then the rest in tree order.
func tree(spans []span, limit int, m *mask.Masker) GetResult {
	r := GetResult{Total: len(spans), Spans: []Span{}, Services: []string{}}
	if len(spans) == 0 {
		return r
	}
	byID := map[string]int{}
	for i, s := range spans {
		byID[s.id] = i
	}
	children := map[string][]int{}
	var roots []int
	var first, last int64 = math.MaxInt64, 0
	services := map[string]bool{}
	for i, s := range spans {
		if _, ok := byID[s.parent]; s.parent != "" && ok {
			children[s.parent] = append(children[s.parent], i)
		} else {
			roots = append(roots, i)
		}
		first, last = min(first, s.start), max(last, s.end)
		services[s.service] = true
		if s.err != "" {
			r.Errors++
		}
	}
	for s := range services {
		r.Services = append(r.Services, s)
	}
	sort.Strings(r.Services)
	byStart := func(ids []int) {
		sort.SliceStable(ids, func(a, b int) bool { return spans[ids[a]].start < spans[ids[b]].start })
	}
	byStart(roots)
	for _, c := range children {
		byStart(c)
	}
	r.Start = time.Unix(0, first).UTC().Format(time.RFC3339Nano)
	r.DurationMS = ms(last - first)

	// The critical path runs from the root that ends last down through the child
	// that ends last, the one its parent waited for.
	critical := map[int]bool{}
	if len(roots) > 0 {
		at := roots[0]
		for _, root := range roots {
			if spans[root].end > spans[at].end {
				at = root
			}
		}
		for {
			critical[at] = true
			kids := children[spans[at].id]
			if len(kids) == 0 {
				break
			}
			next := kids[0]
			for _, k := range kids {
				if spans[k].end > spans[next].end {
					next = k
				}
			}
			at = next
		}
	}

	// Depth-first order and depths.
	var order []int
	depth := map[int]int{}
	var walk func(i, d int)
	walk = func(i, d int) {
		order = append(order, i)
		depth[i] = d
		for _, c := range children[spans[i].id] {
			walk(c, d+1)
		}
	}
	for _, root := range roots {
		walk(root, 0)
	}

	keep := map[int]bool{}
	add := func(i int) {
		for !keep[i] && len(keep) < limit {
			keep[i] = true
			p, ok := byID[spans[i].parent]
			if !ok || spans[i].parent == "" {
				return
			}
			i = p
		}
	}
	for _, i := range order {
		if spans[i].err != "" || critical[i] {
			add(i)
		}
	}
	for _, i := range order {
		if len(keep) >= limit {
			break
		}
		add(i)
	}

	for _, i := range order {
		if !keep[i] {
			continue
		}
		s := spans[i]
		out := Span{
			Depth: depth[i], SpanID: s.id, Service: s.service, Name: s.name, Kind: s.kind,
			StartMS: ms(s.start - first), Duration: ms(s.end - s.start),
			Error: s.err, Exception: s.exception, Critical: critical[i],
			Orphan: s.parent != "" && !hasParent(byID, s.parent),
		}
		var n int
		out.Attributes, n = attributes(s.attrs, m)
		r.masked += n
		r.Spans = append(r.Spans, out)
	}
	r.More = len(spans) - len(r.Spans)
	return r
}

func hasParent(byID map[string]int, id string) bool {
	_, ok := byID[id]
	return ok
}

func ms(ns int64) float64 { return math.Round(float64(ns)/1e5) / 10 }

// attributes keeps up to maxAttributes, protocol ones first, with values under
// keys such as user.email masked whole.
func attributes(attrs []attr, m *mask.Masker) (map[string]string, int) {
	if len(attrs) == 0 {
		return nil, 0
	}
	sorted := append([]attr(nil), attrs...)
	rank := func(k string) int {
		for _, p := range protocol {
			if strings.HasPrefix(k, p) {
				return 0
			}
		}
		return 1
	}
	sort.SliceStable(sorted, func(a, b int) bool {
		ra, rb := rank(sorted[a].Key), rank(sorted[b].Key)
		if ra != rb {
			return ra < rb
		}
		return sorted[a].Key < sorted[b].Key
	})
	out := map[string]string{}
	n := 0
	for _, a := range sorted[:min(len(sorted), maxAttributes)] {
		if rule, ok := m.Key(a.Key); ok {
			out[a.Key] = "[masked:" + rule + "]"
			n++
			continue
		}
		out[a.Key] = a.text()
	}
	return out, n
}
