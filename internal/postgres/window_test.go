package postgres

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestCountersSince(t *testing.T) {
	b := counters{Calls: 10, TotalMS: 100, Rows: 10, Hit: 5}
	delta, earlier := counters{Calls: 12, TotalMS: 500, Rows: 14, Hit: 8}.since(b)
	if want := (counters{Calls: 2, TotalMS: 400, Rows: 4, Hit: 3}); delta != want || earlier != b {
		t.Errorf("delta %+v, earlier %+v", delta, earlier)
	}
	// Reset between the readings.
	now := counters{Calls: 3, TotalMS: 6}
	if delta, earlier := now.since(b); delta != now || earlier != (counters{}) {
		t.Errorf("after a reset: delta %+v, earlier %+v", delta, earlier)
	}
}

func TestNotable(t *testing.T) {
	got := notable([]Statement{{QueryID: "1", TotalMS: 900}, {QueryID: "2", TotalMS: 30}, {QueryID: "3", TotalMS: 29.9}}, 3*time.Second)
	if len(got) != 2 || got[1].QueryID != "2" {
		t.Errorf("%+v", got)
	}
}

func TestSnapshotShowsCostlyStatements(t *testing.T) {
	l := newLab(t)
	cs, _ := serve(t, l)
	// PostgreSQL 18 counts the same statement on tables of the same name in
	// different schemas as one, so another test's calls would show here.
	l.exec("SELECT pg_stat_statements_reset()")
	c := l.conn("lab-app")
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			_, _ = c.Exec(ctx, "SELECT pg_sleep(0.1) FROM "+l.schema+".orders WHERE id = 1", pgx.QueryExecModeSimpleProtocol)
		}
	}()
	defer func() { stop(); <-done; _ = c.Close(context.Background()) }()

	var snap struct {
		Parts []struct{ Data Snapshot }
	}
	start := time.Now()
	if e := call(t, cs, "incident_snapshot", nil, &snap); e != "" {
		t.Fatal(e)
	}
	// One sample, read while the rest is: not the sample plus the rest.
	if took := time.Since(start); took > 3*time.Second+time.Second {
		t.Errorf("the snapshot took %v", took)
	}
	s := snap.Parts[0].Data
	if s.CostlyNote != "" || s.SampleSeconds <= 0 || len(s.Costly) == 0 || len(s.Costly) > snapshotStatements {
		t.Fatalf("snapshot %+v", s)
	}
	if top := s.Costly[0]; !strings.Contains(top.Query, "FROM "+l.schema+".orders WHERE id = $") || top.Calls < 5 || top.QueryID == "" {
		t.Errorf("costliest %+v", top)
	}
}

func TestHasPast(t *testing.T) {
	start := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	many := counters{Calls: 50, TotalMS: 500}
	for _, c := range []struct {
		earlier counters
		first   time.Time
		want    bool
	}{
		{many, time.Time{}, true},
		{many, start.Add(-time.Hour), true},
		{many, start.Add(-5 * time.Second), false},
		{counters{Calls: 3, TotalMS: 30}, time.Time{}, false},
	} {
		if got := hasPast(c.earlier, c.first, start); got != c.want {
			t.Errorf("%+v first seen %v: %v", c.earlier, c.first, got)
		}
	}
}

func TestTopStatementsInAWindow(t *testing.T) {
	l := newLab(t)
	cs, d := serve(t, l)
	// PostgreSQL 18 counts the same statement on tables of the same name in
	// different schemas as one, so another test's calls would show here.
	l.exec("SELECT pg_stat_statements_reset()")
	c := l.conn("lab-app")
	defer func() { _ = c.Close(context.Background()) }()
	run := func(sql string) error {
		_, err := c.Exec(t.Context(), sql, pgx.QueryExecModeSimpleProtocol)
		return err
	}
	sleep := func(s string) string {
		return fmt.Sprintf("SELECT pg_sleep(%s) FROM %s.orders WHERE id = 1", s, l.schema)
	}
	for range 12 {
		if err := run(sleep("0.001")); err != nil {
			t.Fatal(err)
		}
	}
	// Costs more than anything in the window, but ended before it.
	if err := run(fmt.Sprintf("SELECT pg_sleep(1), count(*) FROM %s.orders", l.schema)); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		time.Sleep(500 * time.Millisecond)
		for range 3 {
			if err := run(sleep("0.1")); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	var top TopResult
	if e := call(t, cs, "pg_top_statements", map[string]any{"window_seconds": 2}, &top); e != "" {
		t.Fatal(e)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var slow Statement
	for _, s := range top.Statements {
		if strings.Contains(s.Query, "count(*) FROM "+l.schema) {
			t.Errorf("a statement from before the window: %+v", s)
		}
		if s.User == l.role {
			t.Errorf("the server's own statement: %+v", s)
		}
		if strings.Contains(s.Query, "FROM "+l.schema+".orders WHERE id = $") {
			slow = s
		}
	}
	if slow.Calls != 3 || slow.TotalMS < 300 || slow.MeanMS < 100 || slow.BusySessions < 0.1 || slow.Database == "" {
		t.Fatalf("slow %+v in %+v", slow, top)
	}
	// The statement was first counted a second before the window: its past is
	// the test, so it has none to compare with where PostgreSQL says so.
	if d.version >= 170000 {
		if slow.FirstSeen == "" || slow.SlowerX != 0 || slow.EarlierMeanMS != 0 {
			t.Errorf("a new statement compared with its past: %+v", slow)
		}
	} else if slow.SlowerX < 5 || slow.EarlierMeanMS <= 0 {
		t.Errorf("slower_x before PostgreSQL 17: %+v", slow)
	}
	if top.WindowSeconds != 2 {
		t.Errorf("window %v", top.WindowSeconds)
	}

	if e := call(t, cs, "pg_top_statements", map[string]any{"window_seconds": 60}, &top); !strings.Contains(e, "half the call timeout") {
		t.Errorf("a window over the limit: %q", e)
	}
}
