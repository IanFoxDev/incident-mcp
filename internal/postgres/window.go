package postgres

import (
	"cmp"
	"context"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

// minEarlierCalls is how many calls a statement needs before the window for its
// earlier mean to be worth comparing with.
const minEarlierCalls = 10

// minPast is how long before the window a statement must have been counted for
// its earlier mean to be its past and not the incident itself.
const minPast = 10 * time.Minute

// statementKey is what pg_stat_statements counts by. Calls from inside functions
// are added to the top-level ones.
type statementKey struct {
	User, DB, QueryID string
}

// counters are the totals of one statement since the last reset.
type counters struct {
	Calls, Rows, Hit, Read, Temp int64
	TotalMS                      float64
	// FirstSeen is when the entry was created, or zero when unknown.
	FirstSeen time.Time
}

func (c counters) mean() float64 {
	if c.Calls == 0 {
		return 0
	}
	return c.TotalMS / float64(c.Calls)
}

// since is what was added after b. Fewer calls than before means the statistics
// were reset or the entry was evicted in between: then c is all there is.
func (c counters) since(b counters) (delta, earlier counters) {
	if c.Calls < b.Calls {
		return c, counters{}
	}
	return counters{
		Calls: c.Calls - b.Calls, Rows: c.Rows - b.Rows, Hit: c.Hit - b.Hit,
		Read: c.Read - b.Read, Temp: c.Temp - b.Temp, TotalMS: c.TotalMS - b.TotalMS, FirstSeen: c.FirstSeen,
	}, b
}

// countersOnce reads the totals of every statement but the server's own. It does
// not ask for the query texts, which PostgreSQL keeps in a file.
func countersOnce(ctx context.Context, tx pgx.Tx, schema string, statsSince bool) (map[statementKey]counters, error) {
	since := "NULL::timestamptz"
	if statsSince {
		since = "min(stats_since)"
	}
	rows, err := tx.Query(ctx, `
		SELECT userid::text, dbid::text, queryid::text, sum(calls)::int8, sum(rows)::int8, sum(shared_blks_hit)::int8,
		       sum(shared_blks_read)::int8, sum(temp_blks_written)::int8, sum(total_exec_time)::float8, `+since+`
		FROM `+schema+`.pg_stat_statements(false)
		WHERE queryid IS NOT NULL AND userid <> (SELECT oid FROM pg_roles WHERE rolname = current_user)
		GROUP BY userid, dbid, queryid`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[statementKey]counters{}
	for rows.Next() {
		var k statementKey
		var c counters
		var first *time.Time
		if err := rows.Scan(&k.User, &k.DB, &k.QueryID, &c.Calls, &c.Rows, &c.Hit, &c.Read, &c.Temp, &c.TotalMS, &first); err != nil {
			return nil, err
		}
		if first != nil {
			c.FirstSeen = first.UTC()
		}
		out[k] = c
	}
	return out, rows.Err()
}

// windowOrder is orderBy for a window.
var windowOrder = map[string]func(counters) float64{
	"total_time":         func(c counters) float64 { return c.TotalMS },
	"mean_time":          counters.mean,
	"calls":              func(c counters) float64 { return float64(c.Calls) },
	"rows":               func(c counters) float64 { return float64(c.Rows) },
	"shared_blocks_read": func(c counters) float64 { return float64(c.Read) },
}

// statementsInWindow reads the totals twice, window apart, and returns the
// statements that finished in between, costliest first. No transaction is open
// while it waits.
func (d *DB) statementsInWindow(ctx context.Context, window time.Duration, order string, limit int) ([]Statement, error) {
	schema := pgx.Identifier{d.statements}.Sanitize()
	var before map[statementKey]counters
	err := d.read(ctx, func(tx pgx.Tx) (err error) {
		before, err = countersOnce(ctx, tx, schema, d.statsSince)
		return err
	})
	if err != nil {
		return nil, err
	}
	start := time.Now()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(window):
	}

	type change struct {
		key            statementKey
		delta, earlier counters
	}
	out := []Statement{}
	err = d.read(ctx, func(tx pgx.Tx) error {
		after, err := countersOnce(ctx, tx, schema, d.statsSince)
		if err != nil {
			return err
		}
		var changes []change
		for k, a := range after {
			if delta, earlier := a.since(before[k]); delta.Calls > 0 {
				changes = append(changes, change{k, delta, earlier})
			}
		}
		by := windowOrder[order]
		slices.SortFunc(changes, func(a, b change) int {
			return cmp.Or(cmp.Compare(by(b.delta), by(a.delta)), cmp.Compare(a.key.QueryID, b.key.QueryID),
				cmp.Compare(a.key.DB, b.key.DB), cmp.Compare(a.key.User, b.key.User))
		})
		changes = changes[:min(limit, len(changes))]
		ids := make([]string, len(changes))
		for i, c := range changes {
			ids[i] = c.key.QueryID
		}
		names, err := describe(ctx, tx, schema, ids)
		if err != nil {
			return err
		}
		for _, c := range changes {
			s := names[c.key] // empty when the entry was evicted a moment ago
			s.QueryID = c.key.QueryID
			s.Calls, s.Rows = c.delta.Calls, c.delta.Rows
			s.TotalMS, s.MeanMS = roundTo(c.delta.TotalMS, 1), roundTo(c.delta.mean(), 2)
			s.BlocksHit, s.BlocksRead, s.TempWritten = c.delta.Hit, c.delta.Read, c.delta.Temp
			s.BusySessions = roundTo(c.delta.TotalMS/float64(window.Milliseconds()), 1)
			if !c.delta.FirstSeen.IsZero() {
				s.FirstSeen = c.delta.FirstSeen.Format(time.RFC3339)
			}
			if hasPast(c.earlier, c.delta.FirstSeen, start) {
				s.EarlierMeanMS = roundTo(c.earlier.mean(), 2)
				s.SlowerX = roundTo(c.delta.mean()/c.earlier.mean(), 1)
			}
			out = append(out, s)
		}
		return nil
	})
	return out, err
}

// hasPast says whether the calls before the window are worth comparing with:
// enough of them, and, when the entry's age is known, from before the incident
// that may have started just before the window.
func hasPast(earlier counters, firstSeen, start time.Time) bool {
	if earlier.Calls < minEarlierCalls || earlier.mean() <= 0 {
		return false
	}
	return firstSeen.IsZero() || start.Sub(firstSeen) >= minPast
}

// describe reads the database, user and text of statements, all in one query:
// each read of the texts makes PostgreSQL load the whole file they are in.
func describe(ctx context.Context, tx pgx.Tx, schema string, ids []string) (map[statementKey]Statement, error) {
	rows, err := tx.Query(ctx, `
		SELECT s.userid::text, s.dbid::text, s.queryid::text, coalesce(db.datname, ''), coalesce(s.userid::regrole::text, ''),
		       coalesce(s.query, '')
		FROM `+schema+`.pg_stat_statements s
		LEFT JOIN pg_database db ON db.oid = s.dbid
		WHERE s.queryid::text = ANY($1::text[])`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[statementKey]Statement{}
	for rows.Next() {
		var k statementKey
		var s Statement
		if err := rows.Scan(&k.User, &k.DB, &k.QueryID, &s.Database, &s.User, &s.Query); err != nil {
			return nil, err
		}
		s.Query = Strip(s.Query)
		out[k] = s
	}
	return out, rows.Err()
}

func roundTo(x float64, digits int) float64 {
	p := math.Pow10(digits)
	return math.Round(x*p) / p
}
