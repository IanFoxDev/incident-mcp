package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/ianfoxdev/incident-mcp/internal/server"
)

// Register adds the PostgreSQL tools for dbs. With no databases it adds none.
func Register(s *server.Server, dbs []*DB) {
	if len(dbs) == 0 {
		return
	}
	t := &tools{s: s, dbs: dbs}
	var names []string
	for _, d := range dbs {
		names = append(names, d.Name)
	}
	src := " Databases: " + strings.Join(names, ", ") + "."
	server.Add(s, &mcp.Tool{
		Name: "pg_activity",
		Description: "Sessions that are running or in a transaction, oldest transaction first: state, what they wait on, " +
			"how long the transaction and the query have run, which sessions block them, and the query with its values " +
			"replaced by $n. Look for idle in transaction and long transactions." + src,
	}, t.activity)
	server.Add(s, &mcp.Tool{
		Name: "pg_blocking",
		Description: "Lock chains: each session that blocks others and is not blocked itself, with the sessions waiting " +
			"behind it in tree order with their depth, and the lock each one waits for. Empty when nothing waits on a lock." + src,
	}, t.blocking)
	server.Add(s, &mcp.Tool{
		Name: "pg_top_statements",
		Description: "The statements that cost the most since pg_stat_statements was last reset: calls, total and mean " +
			"time, rows, cache hits and reads. With window_seconds, only what ran in the next few seconds, and how many " +
			"times slower than before each statement is (slower_x), and busy_sessions: how many sessions on average did " +
			"nothing but this statement. first_seen (PostgreSQL 17+) minutes before now means the statement is new, " +
			"or its statistics were reset: compare it with when the incident began. The way to see what costs the most now. Pass a " +
			"query_id to pg_explain to see its plan." + src,
	}, t.topStatements)
	server.Add(s, &mcp.Tool{
		Name: "pg_explain",
		Description: "The generic plan of a statement from pg_top_statements or pg_activity, by query_id, built with " +
			"EXPLAIN (GENERIC_PLAN): the statement is not run. PostgreSQL 16 or later." + src,
	}, t.explain)
	for _, d := range dbs {
		s.AddPart(server.Part{Source: d.Name, Kind: "postgres", Read: func(ctx context.Context, _ server.Window) (any, error) {
			return t.snapshot(ctx, d.Name)
		}})
	}
}

// Snapshot is what incident_snapshot shows of a database: what holds locks,
// what has been open too long and what costs the most, as it is now; the
// snapshot's since_minutes does not apply.
type Snapshot struct {
	LockChains []Blocker `json:"lock_chains"`
	Waiting    int       `json:"waiting"`
	// LongTransactions are the 10 oldest transactions open for 30 seconds or more.
	LongTransactions []Session `json:"long_transactions"`
	// SampleSeconds is the time Costly was measured over.
	SampleSeconds float64 `json:"sample_seconds,omitempty"`
	// Costly are the 5 statements that took the most time in the sample. Those
	// that took less than 1% of it are left out.
	Costly []Statement `json:"costly"`
	// CostlyNote is why Costly could not be measured.
	CostlyNote string `json:"costly_note,omitempty"`
}

// Rows is the number of sessions and statements.
func (s Snapshot) Rows() int { return len(s.LockChains) + len(s.LongTransactions) + len(s.Costly) }

// Masked is zero, as for the tools it comes from.
func (Snapshot) Masked() int { return 0 }

// IDKeys keeps query ids out of masking.
func (Snapshot) IDKeys() []string { return []string{"query_id"} }

func (t *tools) snapshot(ctx context.Context, source string) (Snapshot, error) {
	d, err := t.db(source)
	if err != nil {
		return Snapshot{}, err
	}
	// The sample is taken while the locks are read, not after.
	window := t.s.SampleWindow()
	var costly []Statement
	costErr := errors.New("pg_stat_statements is not installed in this database")
	done := make(chan struct{})
	go func() {
		defer close(done)
		if d.statements != "" {
			costly, costErr = d.statementsInWindow(ctx, window, "total_time", snapshotStatements)
		}
	}()
	defer func() { <-done }()

	b, err := t.blocking(ctx, BlockingInput{Source: source})
	if err != nil {
		return Snapshot{}, err
	}
	a, err := t.activity(ctx, ActivityInput{Source: source, MinSeconds: 30, Limit: 10})
	if err != nil {
		return Snapshot{}, err
	}
	s := Snapshot{LockChains: b.Sessions, Waiting: b.Waiting, LongTransactions: a.Sessions, Costly: []Statement{}}
	<-done
	if costErr != nil {
		// The locks are known: they are worth more than the cost.
		s.CostlyNote = costErr.Error()
		return s, nil
	}
	s.SampleSeconds = window.Seconds()
	s.Costly = notable(costly, window)
	return s, nil
}

const snapshotStatements = 5

// notable drops statements that took less than 1% of the window.
func notable(all []Statement, window time.Duration) []Statement {
	least := float64(window.Milliseconds()) / 100
	return slices.DeleteFunc(all, func(s Statement) bool { return s.TotalMS < least })
}

type tools struct {
	s   *server.Server
	dbs []*DB
}

func (t *tools) db(name string) (*DB, error) {
	if name == "" {
		if len(t.dbs) == 1 {
			return t.dbs[0], nil
		}
		return nil, fmt.Errorf("more than one database is configured: pass source, one of %s", t.names())
	}
	for _, d := range t.dbs {
		if d.Name == name {
			return d, nil
		}
	}
	return nil, fmt.Errorf("no database %q: pass one of %s", name, t.names())
}

func (t *tools) names() string {
	var n []string
	for _, d := range t.dbs {
		n = append(n, d.Name)
	}
	return strings.Join(n, ", ")
}

// rows is the number of rows to ask for: what the agent asked, at most the limit.
func (t *tools) rows(asked int) int {
	if asked <= 0 || asked > t.s.Limits().Rows {
		return t.s.Limits().Rows
	}
	return asked
}

// Session is a row of pg_stat_activity.
type Session struct {
	PID         int32  `json:"pid"`
	Database    string `json:"database,omitempty"`
	User        string `json:"user,omitempty"`
	Application string `json:"application,omitempty"`
	Client      string `json:"client,omitempty"`
	State       string `json:"state,omitempty"`
	// Wait is the wait event, such as Lock:transactionid or IO:DataFileRead.
	Wait string `json:"wait,omitempty"`
	// TransactionSeconds is how long the open transaction has run.
	TransactionSeconds float64 `json:"transaction_seconds,omitempty"`
	// QuerySeconds is how long the current or last query has run.
	QuerySeconds float64 `json:"query_seconds,omitempty"`
	// StateSeconds is how long the session has been in its state: for idle in
	// transaction, how long it has held its locks doing nothing.
	StateSeconds float64 `json:"state_seconds,omitempty"`
	BlockedBy    []int32 `json:"blocked_by,omitempty"`
	QueryID      string  `json:"query_id,omitempty"`
	Query        string  `json:"query,omitempty"`
}

const sessionColumns = `
	a.pid, coalesce(a.datname, ''), coalesce(a.usename, ''), coalesce(a.application_name, ''),
	coalesce(host(a.client_addr), ''), coalesce(a.state, ''),
	coalesce(a.wait_event_type || ':' || a.wait_event, ''),
	coalesce(extract(epoch FROM now() - a.xact_start), 0)::float8,
	coalesce(extract(epoch FROM now() - a.query_start), 0)::float8,
	coalesce(extract(epoch FROM now() - a.state_change), 0)::float8,
	pg_blocking_pids(a.pid), coalesce(a.query_id::text, ''), coalesce(a.query, '')`

// scan reads sessionColumns and then extra columns into s.
func scan(row pgx.CollectableRow, s *Session, extra ...any) error {
	err := row.Scan(append([]any{&s.PID, &s.Database, &s.User, &s.Application, &s.Client, &s.State, &s.Wait,
		&s.TransactionSeconds, &s.QuerySeconds, &s.StateSeconds, &s.BlockedBy, &s.QueryID, &s.Query}, extra...)...)
	s.TransactionSeconds = round(s.TransactionSeconds)
	s.QuerySeconds = round(s.QuerySeconds)
	s.StateSeconds = round(s.StateSeconds)
	s.Query = Strip(s.Query)
	return err
}

func round(v float64) float64 { return math.Round(v*10) / 10 }

// ActivityInput are the filters of pg_activity.
type ActivityInput struct {
	Source string `json:"source,omitempty" jsonschema:"database name; may be left out when only one is configured"`
	// MinSeconds hides sessions whose transaction, or query outside a
	// transaction, is younger.
	MinSeconds float64 `json:"min_seconds,omitempty" jsonschema:"hide sessions whose transaction or query is younger than this"`
	Limit      int     `json:"limit,omitempty" jsonschema:"most sessions to return; capped by the server limit"`
}

// ActivityResult is the answer of pg_activity.
type ActivityResult struct {
	Source   string    `json:"source"`
	Sessions []Session `json:"sessions"`
	// More is how many sessions matched beyond the limit.
	More int `json:"more,omitempty"`
}

// Rows is the number of sessions.
func (r ActivityResult) Rows() int { return len(r.Sessions) }

// Masked is zero: query text is stripped of values, the server masks the rest.
func (ActivityResult) Masked() int { return 0 }

// IDKeys keeps query ids out of masking: they are 64-bit numbers.
func (ActivityResult) IDKeys() []string { return []string{"query_id"} }

func (t *tools) activity(ctx context.Context, in ActivityInput) (ActivityResult, error) {
	d, err := t.db(in.Source)
	if err != nil {
		return ActivityResult{}, err
	}
	limit := t.rows(in.Limit)
	r := ActivityResult{Source: d.Name, Sessions: []Session{}}
	err = d.read(ctx, func(tx pgx.Tx) error {
		rows, _ := tx.Query(ctx, `
			SELECT `+sessionColumns+`, count(*) OVER ()
			FROM pg_stat_activity a
			WHERE a.pid <> pg_backend_pid() AND a.backend_type = 'client backend'
			  AND a.state IS DISTINCT FROM 'idle'
			  AND now() - coalesce(a.xact_start, a.query_start) >= make_interval(secs => $1)
			ORDER BY coalesce(a.xact_start, a.query_start)
			LIMIT $2`, in.MinSeconds, limit)
		var total int
		s, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Session, error) {
			var s Session
			err := scan(row, &s, &total)
			return s, err
		})
		if err != nil {
			return err
		}
		r.Sessions = append(r.Sessions, s...)
		r.More = max(total-len(s), 0)
		return nil
	})
	return r, err
}

// Blocker is a session in a lock chain.
type Blocker struct {
	// Depth is 0 for the session at the head of a chain, 1 for those waiting on
	// it, and so on.
	Depth int `json:"depth"`
	Session
	// WaitingFor is the lock this session waits for, such as
	// "AccessExclusiveLock on relation public.orders".
	WaitingFor string `json:"waiting_for,omitempty"`
}

// BlockingInput selects the database.
type BlockingInput struct {
	Source string `json:"source,omitempty" jsonschema:"database name; may be left out when only one is configured"`
}

// BlockingResult is the answer of pg_blocking.
type BlockingResult struct {
	Source string `json:"source"`
	// Sessions are the chains in tree order: a session at depth 0, then the
	// sessions behind it, each followed by those behind it.
	Sessions []Blocker `json:"sessions"`
	// Waiting is how many sessions wait on a lock held or asked for by another.
	Waiting int `json:"waiting"`
	// More is how many sessions were left out to stay within the row limit.
	More int `json:"more,omitempty"`
}

// Rows is the number of sessions in the chains.
func (r BlockingResult) Rows() int { return len(r.Sessions) }

// Masked is zero, as for pg_activity.
func (BlockingResult) Masked() int { return 0 }

// IDKeys keeps query ids out of masking: they are 64-bit numbers.
func (BlockingResult) IDKeys() []string { return []string{"query_id"} }

func (t *tools) blocking(ctx context.Context, in BlockingInput) (BlockingResult, error) {
	d, err := t.db(in.Source)
	if err != nil {
		return BlockingResult{}, err
	}
	var all []Blocker
	err = d.read(ctx, func(tx pgx.Tx) error {
		rows, _ := tx.Query(ctx, `
			WITH waiting AS (
				SELECT pid, pg_blocking_pids(pid) AS by FROM pg_stat_activity WHERE cardinality(pg_blocking_pids(pid)) > 0
			)
			SELECT `+sessionColumns+`,
			       coalesce((SELECT l.mode || ' on ' || l.locktype ||
			                        coalesce(' ' || l.relation::regclass::text, '')
			                 FROM pg_locks l WHERE l.pid = a.pid AND NOT l.granted LIMIT 1), '')
			FROM pg_stat_activity a
			WHERE a.pid IN (SELECT pid FROM waiting UNION SELECT unnest(by) FROM waiting)
			ORDER BY a.xact_start NULLS LAST, a.pid`)
		var err error
		all, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (Blocker, error) {
			var b Blocker
			err := scan(row, &b.Session, &b.WaitingFor)
			return b, err
		})
		return err
	})
	if err != nil {
		return BlockingResult{}, err
	}
	r := chains(all, t.s.Limits().Rows)
	r.Source = d.Name
	return r, nil
}

// chains orders sessions into trees by the pids that block them. A head blocks
// others and waits for no one; sessions in a cycle, which PostgreSQL breaks as a
// deadlock within deadlock_timeout, start a chain of their own. At most limit
// sessions are placed. The trees are flat, with a depth, because tool output
// schemas cannot be recursive.
func chains(all []Blocker, limit int) BlockingResult {
	byPID := map[int32]Blocker{}
	children := map[int32][]int32{}
	r := BlockingResult{Sessions: []Blocker{}}
	for _, b := range all {
		byPID[b.PID] = b
		if len(b.BlockedBy) > 0 {
			r.Waiting++
		}
	}
	for _, b := range all {
		for _, p := range b.BlockedBy {
			children[p] = append(children[p], b.PID)
		}
	}
	placed := map[int32]bool{}
	var place func(pid int32, depth int)
	place = func(pid int32, depth int) {
		if placed[pid] || len(r.Sessions) >= limit {
			return
		}
		placed[pid] = true
		b := byPID[pid]
		b.Depth = depth
		r.Sessions = append(r.Sessions, b)
		for _, c := range children[pid] {
			place(c, depth+1)
		}
	}
	var roots []int32
	for _, b := range all {
		if len(b.BlockedBy) == 0 {
			roots = append(roots, b.PID)
		}
	}
	for _, b := range all {
		roots = append(roots, b.PID)
	}
	for _, pid := range roots {
		place(pid, 0)
	}
	r.More = len(byPID) - len(r.Sessions)
	return r
}

// Statement is a row of pg_stat_statements.
type Statement struct {
	QueryID     string  `json:"query_id"`
	Database    string  `json:"database,omitempty"`
	User        string  `json:"user,omitempty"`
	Calls       int64   `json:"calls"`
	TotalMS     float64 `json:"total_ms"`
	MeanMS      float64 `json:"mean_ms"`
	Rows        int64   `json:"rows"`
	BlocksHit   int64   `json:"shared_blocks_hit"`
	BlocksRead  int64   `json:"shared_blocks_read"`
	TempWritten int64   `json:"temp_blocks_written,omitempty"`
	// BusySessions is the time the statement took in the window divided by the
	// window: how many sessions on average did nothing else.
	BusySessions float64 `json:"busy_sessions,omitempty"`
	// FirstSeen is when pg_stat_statements began counting the statement, on
	// PostgreSQL 17 and later.
	FirstSeen string `json:"first_seen,omitempty"`
	// EarlierMeanMS is the mean before the window and SlowerX how many times the
	// mean in the window is that. Both need a window and enough earlier calls,
	// counted from 10 minutes or more before the window when that is known.
	EarlierMeanMS float64 `json:"earlier_mean_ms,omitempty"`
	SlowerX       float64 `json:"slower_x,omitempty"`
	Query         string  `json:"query"`
}

// TopInput are the options of pg_top_statements.
type TopInput struct {
	Source  string `json:"source,omitempty" jsonschema:"database name; may be left out when only one is configured"`
	OrderBy string `json:"order_by,omitempty" jsonschema:"total_time (default), mean_time, calls, rows or shared_blocks_read"`
	Limit   int    `json:"limit,omitempty" jsonschema:"most statements to return; capped by the server limit"`
	// WindowSeconds is 0 for the totals since the last reset.
	WindowSeconds float64 `json:"window_seconds,omitempty" jsonschema:"measure twice this many seconds apart and return only what ran in between; default 0, the totals since the last reset; at most half the call timeout"`
}

// TopResult is the answer of pg_top_statements.
type TopResult struct {
	Source string `json:"source"`
	// Since is when the statistics were last reset. Without a window the numbers
	// are totals since.
	Since string `json:"since,omitempty"`
	// WindowSeconds is the time between two readings the numbers are for.
	WindowSeconds float64     `json:"window_seconds,omitempty"`
	OrderBy       string      `json:"order_by"`
	Statements    []Statement `json:"statements"`
}

// Rows is the number of statements.
func (r TopResult) Rows() int { return len(r.Statements) }

// Masked is zero: pg_stat_statements keeps no values for most statements, and
// Strip removes the rest.
func (TopResult) Masked() int { return 0 }

// IDKeys keeps query ids out of masking: they are 64-bit numbers.
func (TopResult) IDKeys() []string { return []string{"query_id"} }

var orderBy = map[string]string{
	"total_time":         "s.total_exec_time",
	"mean_time":          "s.mean_exec_time",
	"calls":              "s.calls",
	"rows":               "s.rows",
	"shared_blocks_read": "s.shared_blks_read",
}

func (t *tools) topStatements(ctx context.Context, in TopInput) (TopResult, error) {
	d, err := t.db(in.Source)
	if err != nil {
		return TopResult{}, err
	}
	if d.statements == "" {
		return TopResult{}, errors.New("pg_stat_statements is not installed in this database")
	}
	if in.OrderBy == "" {
		in.OrderBy = "total_time"
	}
	col, ok := orderBy[in.OrderBy]
	if !ok {
		keys := slices.Sorted(func(yield func(string) bool) {
			for k := range orderBy {
				if !yield(k) {
					return
				}
			}
		})
		return TopResult{}, fmt.Errorf("order_by %q: use one of %s", in.OrderBy, strings.Join(keys, ", "))
	}
	if half := time.Duration(t.s.Limits().Timeout).Seconds() / 2; in.WindowSeconds > half || in.WindowSeconds < 0 {
		return TopResult{}, fmt.Errorf("window_seconds must be between 0 and %g, half the call timeout", half)
	}
	r := TopResult{Source: d.Name, OrderBy: in.OrderBy, WindowSeconds: in.WindowSeconds, Statements: []Statement{}}
	schema := pgx.Identifier{d.statements}.Sanitize()
	err = d.read(ctx, func(tx pgx.Tx) error {
		_ = tx.QueryRow(ctx, `SELECT to_char(stats_reset AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') FROM `+schema+`.pg_stat_statements_info`).Scan(&r.Since)
		if in.WindowSeconds > 0 {
			return nil
		}
		rows, _ := tx.Query(ctx, `
			SELECT s.queryid::text, coalesce(db.datname, ''), coalesce(s.userid::regrole::text, ''), s.calls,
			       round(s.total_exec_time::numeric, 1)::float8, round(s.mean_exec_time::numeric, 2)::float8, s.rows,
			       s.shared_blks_hit, s.shared_blks_read, s.temp_blks_written, coalesce(s.query, '')
			FROM `+schema+`.pg_stat_statements s
			LEFT JOIN pg_database db ON db.oid = s.dbid
			WHERE s.queryid IS NOT NULL
			ORDER BY `+col+` DESC
			LIMIT $1`, t.rows(in.Limit))
		s, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Statement, error) {
			var s Statement
			err := row.Scan(&s.QueryID, &s.Database, &s.User, &s.Calls, &s.TotalMS, &s.MeanMS, &s.Rows,
				&s.BlocksHit, &s.BlocksRead, &s.TempWritten, &s.Query)
			s.Query = Strip(s.Query)
			return s, err
		})
		r.Statements = append(r.Statements, s...)
		return err
	})
	if err == nil && in.WindowSeconds > 0 {
		window := time.Duration(in.WindowSeconds * float64(time.Second))
		r.Statements, err = d.statementsInWindow(ctx, window, in.OrderBy, t.rows(in.Limit))
	}
	return r, err
}

// ExplainInput names the statement.
type ExplainInput struct {
	Source  string `json:"source,omitempty" jsonschema:"database name; may be left out when only one is configured"`
	QueryID string `json:"query_id" jsonschema:"query_id from pg_top_statements or pg_activity"`
}

// ExplainResult is the answer of pg_explain.
type ExplainResult struct {
	Source  string   `json:"source"`
	QueryID string   `json:"query_id"`
	Query   string   `json:"query"`
	Plan    []string `json:"plan"`
	Note    string   `json:"note"`
}

// Rows is the number of plan lines.
func (r ExplainResult) Rows() int { return len(r.Plan) }

// Masked is zero: a generic plan holds no values.
func (ExplainResult) Masked() int { return 0 }

// IDKeys keeps query ids out of masking: they are 64-bit numbers.
func (ExplainResult) IDKeys() []string { return []string{"query_id"} }

// explainable are the statements EXPLAIN plans without running them.
var explainable = []string{"select", "with", "insert", "update", "delete", "merge", "values", "table"}

func (t *tools) explain(ctx context.Context, in ExplainInput) (ExplainResult, error) {
	d, err := t.db(in.Source)
	if err != nil {
		return ExplainResult{}, err
	}
	id, err := strconv.ParseInt(strings.TrimSpace(in.QueryID), 10, 64)
	if err != nil {
		return ExplainResult{}, fmt.Errorf("query_id %q is not a number from pg_top_statements", in.QueryID)
	}
	if d.statements == "" {
		return ExplainResult{}, errors.New("pg_stat_statements is not installed in this database")
	}
	if d.version < 160000 {
		return ExplainResult{}, fmt.Errorf("PostgreSQL %d has no EXPLAIN (GENERIC_PLAN), it came in 16", d.version/10000)
	}
	r := ExplainResult{
		Source: d.Name, QueryID: in.QueryID, Plan: []string{},
		Note: "generic plan, built without parameter values: a particular value can get a different plan",
	}
	schema := pgx.Identifier{d.statements}.Sanitize()
	err = d.read(ctx, func(tx pgx.Tx) error {
		var here bool
		var db string
		err := tx.QueryRow(ctx, `
			SELECT s.query, s.dbid = (SELECT oid FROM pg_database WHERE datname = current_database()), coalesce(db.datname, '')
			FROM `+schema+`.pg_stat_statements s LEFT JOIN pg_database db ON db.oid = s.dbid
			WHERE s.queryid = $1
			ORDER BY 2 DESC, s.calls DESC LIMIT 1`, id).Scan(&r.Query, &here, &db)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("no statement with query_id %d in pg_stat_statements", id)
		}
		if err != nil {
			return err
		}
		if !here {
			return fmt.Errorf("statement %d ran in database %s, not in %s: configure that database as a source", id, db, d.Name)
		}
		if r.Query == "<insufficient privilege>" {
			return errors.New("the role cannot see the text of this statement: grant it pg_read_all_stats")
		}
		text := Strip(r.Query)
		word, more := statement(text)
		if more || !slices.Contains(explainable, word) {
			return fmt.Errorf("statement %d is %q, EXPLAIN plans only %s", id, word, strings.Join(explainable, ", "))
		}
		r.Query = text
		// The simple query protocol, below pgx: the $n in the text are left for
		// GENERIC_PLAN, not taken as parameters of the EXPLAIN itself. The text was
		// checked above to be one statement.
		results, err := tx.Conn().PgConn().Exec(ctx, "EXPLAIN (GENERIC_PLAN) "+text).ReadAll()
		if err != nil {
			return err
		}
		for _, res := range results {
			if res.Err != nil {
				return res.Err
			}
			for _, row := range res.Rows {
				r.Plan = append(r.Plan, string(row[0]))
			}
		}
		return nil
	})
	return r, err
}
