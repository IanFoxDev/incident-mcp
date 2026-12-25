// Package loki searches logs: by LogQL or trace id, and errors grouped by what
// they say. Loki has no writes in its query API; the server bounds what a query
// costs by the time window and the number of lines.
package loki

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ianfoxdev/incident-mcp/internal/config"
	"github.com/ianfoxdev/incident-mcp/internal/httpget"
	"github.com/ianfoxdev/incident-mcp/internal/server"
)

const (
	pathQuery = "/loki/api/v1/query_range"
	pathBuild = "/loki/api/v1/status/buildinfo"
)

// scan is how many of the newest matching lines logs_errors groups.
const scan = 2000

// Store is one configured Loki.
type Store struct {
	Name     string
	selector string
	http     *httpget.Client
	checks   []string
	// shape is set when lines leave as templates.
	shape *shape
}

// Open connects and reads Loki's version, which also checks the credentials.
func Open(ctx context.Context, c config.Loki) (*Store, error) {
	h, err := httpget.New(c.HTTP, pathQuery, pathBuild)
	if err != nil {
		return nil, fmt.Errorf("loki %s: %w", c.Name, err)
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var build struct{ Version string }
	if err := h.Get(ctx, pathBuild, nil, &build); err != nil {
		return nil, fmt.Errorf("loki %s: %w", c.Name, err)
	}
	s := &Store{
		Name: c.Name, selector: c.Selector, http: h,
		checks: []string{
			"connected to Loki " + build.Version,
			"the client sends only GET requests, to " + strings.Join(h.Paths(), " and "),
		},
	}
	if c.Text == "template" {
		s.shape = newShape(c.KeepKeys, c.AllowWords)
		s.checks = append(s.checks, "lines leave as templates: field values only of kept keys, queries only with line filters")
	}
	return s, nil
}

// check refuses a query a store with templates cannot answer safely.
func (s *Store) check(q string) error {
	if s.shape == nil {
		return nil
	}
	return lineFilters(q)
}

// template is what an error group is called: Template, or the template of a
// store with text: template.
func (s *Store) template(text string) string {
	if s.shape == nil {
		return Template(text)
	}
	return s.shape.text(text)
}

// Checks are what was verified at start.
func (s *Store) Checks() []string { return s.checks }

// Register adds the Loki tools for stores.
func Register(srv *server.Server, stores []*Store) {
	if len(stores) == 0 {
		return
	}
	t := &tools{s: srv, stores: stores}
	var names []string
	for _, s := range stores {
		names = append(names, s.Name)
	}
	src := " Log stores: " + strings.Join(names, ", ") + "."
	server.Add(srv, &mcp.Tool{
		Name: "logs_query",
		Description: "Log lines, newest first, for a LogQL log query or for a trace_id, over the last since_minutes " +
			"before end. JSON lines come back as JSON. Use trace_id to follow one request across services." + src,
	}, t.query)
	server.Add(srv, &mcp.Tool{
		Name: "logs_errors",
		Description: "Error lines over the window grouped by what they say, with numbers and ids taken out: count, " +
			"service, first and last time, and the newest example. The first call to see what is failing." + src,
	}, t.errors)
	for _, s := range stores {
		srv.AddPart(server.Part{Source: s.Name, Kind: "loki", Read: func(ctx context.Context, w server.Window) (any, error) {
			return t.snapshot(ctx, s, w)
		}})
	}
}

// Snapshot is what incident_snapshot shows of a log store over the window.
type Snapshot struct {
	// Errors are the 10 largest error groups, without examples.
	Errors  []ErrorGroup `json:"errors"`
	Scanned int          `json:"scanned"`
	// Trace are the newest 20 lines that hold the trace id, when one was given.
	Trace  []Line `json:"trace,omitempty"`
	masked int
}

// Rows is the number of groups and lines.
func (s Snapshot) Rows() int { return len(s.Errors) + len(s.Trace) }

// Masked is what was masked by key.
func (s Snapshot) Masked() int { return s.masked }

func (t *tools) snapshot(ctx context.Context, s *Store, w server.Window) (Snapshot, error) {
	e, err := t.errorsIn(ctx, s, s.selector, w.From, w.To)
	if err != nil {
		return Snapshot{}, err
	}
	out := Snapshot{Errors: []ErrorGroup{}, Scanned: e.Scanned}
	for _, g := range e.Groups[:min(len(e.Groups), 10)] {
		g.Example = nil
		out.Errors = append(out.Errors, g)
	}
	if w.TraceID != "" {
		q, err := t.queryIn(ctx, s, s.selector+` |= "`+w.TraceID+`"`, w.From, w.To, 20)
		if err != nil {
			return Snapshot{}, err
		}
		out.Trace, out.masked = q.Lines, q.masked
	}
	return out, nil
}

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
		return nil, fmt.Errorf("more than one log store is configured: pass source, one of %s", strings.Join(names, ", "))
	}
	return nil, fmt.Errorf("no log store %q: pass one of %s", name, strings.Join(names, ", "))
}

// Window is the time range of a search.
type Window struct {
	Source       string `json:"source,omitempty" jsonschema:"log store name; may be left out when only one is configured"`
	SinceMinutes int    `json:"since_minutes,omitempty" jsonschema:"how far back from end to search, default 15; capped by the server's window limit"`
	End          string `json:"end,omitempty" jsonschema:"end of the window as RFC 3339, such as 2026-12-14T10:30:00Z; now when left out"`
}

// span turns the window into times, capped by the server's limit.
func (t *tools) span(w Window) (time.Time, time.Time, error) {
	end := time.Now()
	if w.End != "" {
		var err error
		if end, err = time.Parse(time.RFC3339, w.End); err != nil {
			return end, end, fmt.Errorf("end %q is not RFC 3339, such as 2026-12-14T10:30:00Z", w.End)
		}
	}
	since := time.Duration(w.SinceMinutes) * time.Minute
	if since <= 0 {
		since = 15 * time.Minute
	}
	since = min(since, time.Duration(t.s.Limits().Window))
	return end.Add(-since), end, nil
}

type stream struct {
	Stream map[string]string `json:"stream"`
	Values [][2]string       `json:"values"`
}

// answer is a query_range answer. Result is decoded only when it holds streams:
// a metric query returns a matrix, whose values do not fit.
type answer struct {
	Data struct {
		ResultType string          `json:"resultType"`
		Result     json.RawMessage `json:"result"`
	} `json:"data"`
}

type entry struct {
	at     time.Time
	labels map[string]string
	line   string
}

// read runs a log query and returns its lines, newest first.
func (s *Store) read(ctx context.Context, query string, from, to time.Time, limit int) ([]entry, error) {
	q := url.Values{
		"query":     {query},
		"start":     {strconv.FormatInt(from.UnixNano(), 10)},
		"end":       {strconv.FormatInt(to.UnixNano(), 10)},
		"limit":     {strconv.Itoa(limit)},
		"direction": {"backward"},
	}
	var a answer
	if err := s.http.Get(ctx, pathQuery, q, &a); err != nil {
		return nil, err
	}
	if a.Data.ResultType != "streams" {
		return nil, fmt.Errorf("the query returns %s, not log lines: pass a log query such as {service_name=\"orders\"} |= \"timeout\"", a.Data.ResultType)
	}
	var streams []stream
	if err := json.Unmarshal(a.Data.Result, &streams); err != nil {
		return nil, err
	}
	var out []entry
	for _, st := range streams {
		for _, v := range st.Values {
			ns, err := strconv.ParseInt(v[0], 10, 64)
			if err != nil {
				continue
			}
			out = append(out, entry{at: time.Unix(0, ns).UTC(), labels: st.Stream, line: v[1]})
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].at.After(out[j].at) })
	return out, nil
}

var traceID = regexp.MustCompile(`^[0-9a-fA-F]{16}$|^[0-9a-fA-F]{32}$`)

// QueryInput is what logs_query searches for.
type QueryInput struct {
	Window
	Query   string `json:"query,omitempty" jsonschema:"LogQL log query, such as {service_name=\"billing\"} |= \"declined\""`
	TraceID string `json:"trace_id,omitempty" jsonschema:"trace id in hex; lines that contain it"`
	Limit   int    `json:"limit,omitempty" jsonschema:"most lines to return; capped by the server limit"`
}

// Line is one log line.
type Line struct {
	Time   string            `json:"time"`
	Labels map[string]string `json:"labels"`
	// Line is the line: JSON as JSON, anything else as text.
	Line any `json:"line"`
}

// QueryResult is the answer of logs_query.
type QueryResult struct {
	Source string `json:"source"`
	Query  string `json:"query"`
	From   string `json:"from"`
	To     string `json:"to"`
	Lines  []Line `json:"lines"`
	// More says there are more lines in the window than were returned.
	More   bool `json:"more,omitempty"`
	masked int
}

// Rows is the number of lines.
func (r QueryResult) Rows() int { return len(r.Lines) }

// Masked is what was masked by key in JSON lines and labels.
func (r QueryResult) Masked() int { return r.masked }

func (t *tools) query(ctx context.Context, in QueryInput) (QueryResult, error) {
	s, err := t.store(in.Source)
	if err != nil {
		return QueryResult{}, err
	}
	from, to, err := t.span(in.Window)
	if err != nil {
		return QueryResult{}, err
	}
	q := strings.TrimSpace(in.Query)
	if in.TraceID != "" {
		if !traceID.MatchString(in.TraceID) {
			return QueryResult{}, fmt.Errorf("trace_id %q is not 16 or 32 hex digits", in.TraceID)
		}
		if q == "" {
			q = s.selector
		}
		q += ` |= "` + strings.ToLower(in.TraceID) + `"`
	}
	if q == "" {
		return QueryResult{}, fmt.Errorf("pass query or trace_id")
	}
	if err := s.check(q); err != nil {
		return QueryResult{}, err
	}
	limit := in.Limit
	if limit <= 0 || limit > t.s.Limits().Rows {
		limit = t.s.Limits().Rows
	}
	return t.queryIn(ctx, s, q, from, to, limit)
}

// queryIn returns up to limit lines of a log query, newest first.
func (t *tools) queryIn(ctx context.Context, s *Store, q string, from, to time.Time, limit int) (QueryResult, error) {
	entries, err := s.read(ctx, q, from, to, limit+1)
	if err != nil {
		return QueryResult{}, err
	}
	r := QueryResult{Source: s.Name, Query: q, From: from.Format(time.RFC3339), To: to.Format(time.RFC3339), Lines: []Line{}}
	if len(entries) > limit {
		entries, r.More = entries[:limit], true
	}
	for _, e := range entries {
		l, n := t.line(s, e)
		r.masked += n
		r.Lines = append(r.Lines, l)
	}
	return r, nil
}

func (t *tools) line(s *Store, e entry) (Line, int) {
	m := t.s.Masker()
	body, n := m.Body([]byte(e.line))
	labels := map[string]string{}
	for k, v := range e.labels {
		if rule, ok := m.Key(k); ok {
			v = "[masked:" + rule + "]"
			n++
		}
		labels[k] = v
	}
	if s.shape != nil {
		body, labels = s.shape.line(body), s.shape.labels(labels)
	}
	return Line{Time: e.at.Format(time.RFC3339Nano), Labels: labels, Line: body}, n
}

// ErrorsInput narrows logs_errors.
type ErrorsInput struct {
	Window
	Query string `json:"query,omitempty" jsonschema:"LogQL to narrow the search, such as {service_name=\"billing\"}; every service when left out"`
}

// ErrorGroup is the lines that say the same thing.
type ErrorGroup struct {
	Service  string `json:"service,omitempty"`
	Template string `json:"template"`
	Count    int    `json:"count"`
	First    string `json:"first"`
	Last     string `json:"last"`
	Example  *Line  `json:"example,omitempty"`
}

// ErrorsResult is the answer of logs_errors.
type ErrorsResult struct {
	Source string       `json:"source"`
	Query  string       `json:"query"`
	From   string       `json:"from"`
	To     string       `json:"to"`
	Groups []ErrorGroup `json:"groups"`
	// Scanned is how many lines were grouped; when it reaches the scan cap the
	// counts are of the newest lines only.
	Scanned int  `json:"scanned"`
	Capped  bool `json:"capped,omitempty"`
	More    int  `json:"more,omitempty"`
	masked  int
}

// Rows is the number of groups.
func (r ErrorsResult) Rows() int { return len(r.Groups) }

// Masked is what was masked by key in the examples.
func (r ErrorsResult) Masked() int { return r.masked }

// errorFilter keeps lines that report a failure.
const errorFilter = ` |~ "(?i)\\b(error|exception|fatal|panic|fail(ed|ure)?)\\b"`

func (t *tools) errors(ctx context.Context, in ErrorsInput) (ErrorsResult, error) {
	s, err := t.store(in.Source)
	if err != nil {
		return ErrorsResult{}, err
	}
	from, to, err := t.span(in.Window)
	if err != nil {
		return ErrorsResult{}, err
	}
	q := strings.TrimSpace(in.Query)
	if q == "" {
		q = s.selector
	}
	if err := s.check(q); err != nil {
		return ErrorsResult{}, err
	}
	return t.errorsIn(ctx, s, q, from, to)
}

// errorsIn groups the error lines of the streams q selects.
func (t *tools) errorsIn(ctx context.Context, s *Store, q string, from, to time.Time) (ErrorsResult, error) {
	q += errorFilter
	entries, err := s.read(ctx, q, from, to, scan)
	if err != nil {
		return ErrorsResult{}, err
	}
	r := ErrorsResult{
		Source: s.Name, Query: q, From: from.Format(time.RFC3339), To: to.Format(time.RFC3339),
		Groups: []ErrorGroup{}, Scanned: len(entries), Capped: len(entries) >= scan,
	}
	m := t.s.Masker()
	byKey := map[string]*ErrorGroup{}
	var order []string
	for _, e := range entries {
		service := e.labels["service_name"]
		if service == "" {
			service = e.labels["job"]
		}
		text, _ := m.Text(message(e.line))
		tpl := s.template(text)
		key := service + "\x00" + tpl
		g, ok := byKey[key]
		if !ok {
			// Entries are newest first: the first line of a group is its newest.
			ex, n := t.line(s, e)
			r.masked += n
			g = &ErrorGroup{Service: service, Template: tpl, Last: e.at.Format(time.RFC3339Nano), Example: &ex}
			byKey[key] = g
			order = append(order, key)
		}
		g.Count++
		g.First = e.at.Format(time.RFC3339Nano)
	}
	for _, k := range order {
		r.Groups = append(r.Groups, *byKey[k])
	}
	sort.SliceStable(r.Groups, func(i, j int) bool { return r.Groups[i].Count > r.Groups[j].Count })
	r.Groups, r.More = server.Cut(r.Groups, t.s.Limits().Rows)
	return r, nil
}

var (
	jsonMessage   = regexp.MustCompile(`"(?:msg|message|error|err)"\s*:\s*"((?:[^"\\]|\\.)*)"`)
	logfmtMessage = regexp.MustCompile(`\bmsg=(?:"((?:[^"\\]|\\.)*)"|(\S+))`)
)

// message is the part of a line that says what happened: the msg of a JSON or
// logfmt line, unescaped, or the whole line.
func message(line string) string {
	if m := jsonMessage.FindStringSubmatch(line); m != nil {
		var msg string
		if json.Unmarshal([]byte(`"`+m[1]+`"`), &msg) == nil {
			return msg
		}
		return m[1]
	}
	if m := logfmtMessage.FindStringSubmatch(line); m != nil {
		if msg, err := strconv.Unquote(`"` + m[1] + `"`); err == nil && m[1] != "" {
			return msg
		}
		return m[1] + m[2]
	}
	return line
}

var templateParts = []struct {
	re   *regexp.Regexp
	with string
}{
	{regexp.MustCompile(`\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b`), "<uuid>"},
	{regexp.MustCompile(`\b[0-9a-fA-F]*[0-9][0-9a-fA-F]*[a-fA-F][0-9a-fA-F]*\b|\b[0-9a-fA-F]*[a-fA-F][0-9a-fA-F]*[0-9][0-9a-fA-F]*\b`), "<hex>"},
	{regexp.MustCompile(`\d+(\.\d+)?`), "<n>"},
}

// Template takes the parts that differ between lines out of a message: uuids,
// hex ids and numbers, so "timeout after 1200ms" and "timeout after 900ms" are
// one group. A hex word must mix digits and letters, so words such as "dead"
// or "cafe" stay.
func Template(msg string) string {
	for _, p := range templateParts {
		msg = p.re.ReplaceAllString(msg, p.with)
	}
	return strings.Join(strings.Fields(msg), " ")
}
