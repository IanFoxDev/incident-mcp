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

func TestTopStatementsInAWindow(t *testing.T) {
	l := newLab(t)
	cs, _ := serve(t, l)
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
	if slow.Calls != 3 || slow.TotalMS < 300 || slow.MeanMS < 100 || slow.SlowerX < 5 || slow.EarlierMeanMS <= 0 || slow.Database == "" {
		t.Fatalf("slow %+v in %+v", slow, top)
	}
	if top.WindowSeconds != 2 {
		t.Errorf("window %v", top.WindowSeconds)
	}

	if e := call(t, cs, "pg_top_statements", map[string]any{"window_seconds": 60}, &top); !strings.Contains(e, "half the call timeout") {
		t.Errorf("a window over the limit: %q", e)
	}
}
