package postgres

import "testing"

func TestStrip(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"SELECT * FROM orders WHERE id = 42", "SELECT * FROM orders WHERE id = $1"},
		{"UPDATE customers SET name = 'Jane O''Neil', email = 'jane@example.com' WHERE id = 7",
			"UPDATE customers SET name = $1, email = $2 WHERE id = $3"},
		{"SELECT * FROM t WHERE a = $1 AND b = 'x'", "SELECT * FROM t WHERE a = $1 AND b = $2"},
		{"SELECT E'it\\'s', B'101', X'ff', N'n', U&'d\\0061t'", "SELECT $1, $2, $3, $4, $5"},
		{"SELECT $$Jane's$$, $body$x$$y$body$", "SELECT $1, $2"},
		{"SELECT 3.14, .5, 1e-3, 1_000, -2", "SELECT $1, $2, $3, $4, -$5"},
		{`SELECT "col 'x'", col1, t2.v3 FROM "Orders"`, `SELECT "col 'x'", col1, t2.v3 FROM "Orders"`},
		{"SELECT 1 -- card 4111111111111111\nFROM t", "SELECT $1 \nFROM t"},
		{"SELECT /* jane@example.com /* nested */ */ 1", "SELECT $1"},
		{"SELECT 'x'::text, now() - interval '5 minutes'", "SELECT $1::text, now() - interval $2"},
		{"INSERT INTO t VALUES ('cut short by track_activity_query_si", "INSERT INTO t VALUES ($1"},
		{"select e, x, n, b from t where e='a'", "select e, x, n, b from t where e=$1"},
		{"SELECT * FROM t WHERE id IN (1, 2, 3)", "SELECT * FROM t WHERE id IN ($1, $2, $3)"},
	} {
		if got := Strip(tc.in); got != tc.want {
			t.Errorf("Strip(%q)\n got  %q\n want %q", tc.in, got, tc.want)
		}
	}
}

func TestStatement(t *testing.T) {
	for _, tc := range []struct {
		in, word string
		more     bool
	}{
		{"SELECT 1", "select", false},
		{"select 1;", "select", false},
		{"(SELECT 1) UNION (SELECT 2)", "select", false},
		{"WITH x AS (SELECT 1) SELECT * FROM x", "with", false},
		{"SELECT 1; DROP TABLE t", "select", true},
		{`SELECT "a;b" FROM t`, "select", false},
		{"  update t set a = $1", "update", false},
		{"", "", false},
	} {
		word, more := statement(Strip(tc.in))
		if word != tc.word || more != tc.more {
			t.Errorf("statement(%q) = %q, %v; want %q, %v", tc.in, word, more, tc.word, tc.more)
		}
	}
}

func FuzzStrip(f *testing.F) {
	for _, s := range []string{"SELECT 'a'", "$$x$$", "E'\\'", "/* /*", "--", "$1"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		once := Strip(s)
		if twice := Strip(once); twice != once {
			t.Fatalf("Strip is not stable: %q -> %q -> %q", s, once, twice)
		}
	})
}
