// Package postgres reads the statistics views of a PostgreSQL database: sessions,
// locks, statements and their plans. The role is checked at start and must not be
// able to write; every query runs in a READ ONLY transaction with a timeout.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// MinVersion is the oldest server supported: pg_stat_activity has query_id since 14.
const MinVersion = 140000

// DB is one configured database.
type DB struct {
	Name string
	pool *pgxpool.Pool
	// version is server_version_num, such as 180001.
	version int
	// statements is the schema of pg_stat_statements, or "" when the extension is
	// not installed in this database.
	statements string
	// statsSince says pg_stat_statements has stats_since, the time each entry
	// was created: version 1.11 of the extension, PostgreSQL 17 and later.
	statsSince bool
	checks     []string
	notes      []string
}

// Open connects with at most two connections, so the server never takes more
// than a small share of a database that is already in trouble, and runs the
// checks of docs/adr/0001-read-only-is-checked-not-configured.md. A role that can
// write is an error.
func Open(ctx context.Context, name, url string) (*DB, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("postgres %s: %w", name, err)
	}
	cfg.MaxConns = 2
	cfg.ConnConfig.RuntimeParams["application_name"] = "incident-mcp"
	cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("postgres %s: %w", name, err)
	}
	d := &DB{Name: name, pool: pool}
	if err := d.check(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres %s: %w", name, err)
	}
	return d, nil
}

// Close closes the connections.
func (d *DB) Close() { d.pool.Close() }

// Checks are what was verified at start.
func (d *DB) Checks() []string { return d.checks }

// Notes are what the role cannot see.
func (d *DB) Notes() []string { return d.notes }

// read runs f in a READ ONLY transaction. statement_timeout and lock_timeout are
// what is left of the call's time, so a query that waits on the lock the incident
// is about gives up instead of joining the queue.
func (d *DB) read(ctx context.Context, f func(pgx.Tx) error) error {
	tx, err := d.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	left := 10 * time.Second
	if dl, ok := ctx.Deadline(); ok {
		left = time.Until(dl)
	}
	ms := strconv.FormatInt(max(left.Milliseconds(), 1), 10)
	if _, err := tx.Exec(ctx, "SELECT set_config('statement_timeout', $1, true), set_config('lock_timeout', $1, true)", ms); err != nil {
		return err
	}
	return f(tx)
}

// writePredefined are the predefined roles that change data or act on other
// sessions. pg_maintain can LOCK TABLE, pg_signal_backend can cancel queries.
var writePredefined = []string{
	"pg_write_all_data", "pg_write_server_files", "pg_execute_server_program",
	"pg_signal_backend", "pg_checkpoint", "pg_maintain", "pg_create_subscription",
}

// check fills checks and notes, or says every way the role can write.
func (d *DB) check(ctx context.Context) error {
	var fails []string
	fail := func(format string, args ...any) { fails = append(fails, fmt.Sprintf(format, args...)) }

	err := d.read(ctx, func(tx pgx.Tx) error {
		var role string
		var super, bypass, createRole, createDB bool
		if err := tx.QueryRow(ctx, `
			SELECT current_setting('server_version_num')::int, rolname, rolsuper, rolbypassrls, rolcreaterole, rolcreatedb
			FROM pg_roles WHERE rolname = current_user`,
		).Scan(&d.version, &role, &super, &bypass, &createRole, &createDB); err != nil {
			return err
		}
		if d.version < MinVersion {
			return fmt.Errorf("PostgreSQL %d is not supported, 14 or later is", d.version/10000)
		}
		for _, a := range []struct {
			on   bool
			what string
		}{{super, "is a superuser"}, {bypass, "bypasses row security"}, {createRole, "can create roles"}, {createDB, "can create databases"}} {
			if a.on {
				fail("role %s %s", role, a.what)
			}
		}

		rows, _ := tx.Query(ctx, `
			SELECT rolname FROM pg_roles
			WHERE rolname = ANY($1::text[]) AND pg_has_role(current_user, oid, 'MEMBER')
			ORDER BY rolname`,
			writePredefined)
		names, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		for _, n := range names {
			fail("role %s is a member of %s", role, n)
		}

		// Privileges of a role that is not inherited, or attributes such as
		// superuser that never are, are not seen by the checks below, but SET ROLE
		// gets them.
		rows, _ = tx.Query(ctx, `
			SELECT rolname FROM pg_roles
			WHERE rolname <> current_user AND pg_has_role(current_user, oid, 'MEMBER')
			  AND (NOT pg_has_role(current_user, oid, 'USAGE') OR rolsuper OR rolbypassrls OR rolcreaterole OR rolcreatedb)
			  AND NOT rolname = ANY($1::text[])
			ORDER BY rolname`, writePredefined)
		if names, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
			return err
		}
		for _, n := range names {
			fail("role %s can SET ROLE %s, whose privileges were not checked", role, n)
		}

		rows, _ = tx.Query(ctx, `
			SELECT p.priv || ' on ' || c.oid::regclass::text
			FROM pg_class c
			JOIN pg_namespace n ON n.oid = c.relnamespace
			CROSS JOIN unnest(ARRAY['INSERT', 'UPDATE', 'DELETE', 'TRUNCATE']) p(priv)
			WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f')
			  AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname NOT LIKE 'pg\_toast%'
			  AND CASE WHEN p.priv IN ('INSERT', 'UPDATE') THEN has_any_column_privilege(c.oid, p.priv)
			           ELSE has_table_privilege(c.oid, p.priv) END
			UNION ALL
			SELECT p.priv || ' on sequence ' || c.oid::regclass::text
			FROM pg_class c
			JOIN pg_namespace n ON n.oid = c.relnamespace
			CROSS JOIN unnest(ARRAY['USAGE', 'UPDATE']) p(priv)
			WHERE c.relkind = 'S' AND n.nspname NOT IN ('pg_catalog', 'information_schema')
			  AND has_sequence_privilege(c.oid, p.priv)
			ORDER BY 1 LIMIT 6`)
		if names, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
			return err
		}
		for i, n := range names {
			if i == 5 {
				fail("and more")
				break
			}
			fail("role %s has %s", role, n)
		}

		rows, _ = tx.Query(ctx, `
			SELECT 'schema ' || quote_ident(nspname) FROM pg_namespace
			WHERE has_schema_privilege(oid, 'CREATE') AND nspname NOT LIKE 'pg\_temp\_%' AND nspname NOT LIKE 'pg\_toast%'
			UNION ALL
			SELECT 'database ' || quote_ident(current_database()) WHERE has_database_privilege(current_database(), 'CREATE')
			ORDER BY 1`)
		if names, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
			return err
		}
		for _, n := range names {
			fail("role %s can CREATE in %s", role, n)
		}

		var stats bool
		if err := tx.QueryRow(ctx, `
			SELECT pg_has_role(current_user, 'pg_read_all_stats', 'USAGE'),
			       coalesce((SELECT extnamespace::regnamespace::text FROM pg_extension WHERE extname = 'pg_stat_statements'), '')`,
		).Scan(&stats, &d.statements); err != nil {
			return err
		}
		if !stats {
			d.notes = append(d.notes, "role is not in pg_monitor or pg_read_all_stats: queries of other roles are hidden")
		}
		if d.statements != "" {
			if err := tx.QueryRow(ctx, `
				SELECT EXISTS (SELECT 1 FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
				               WHERE c.relnamespace = $1::regnamespace AND c.relname = 'pg_stat_statements' AND a.attname = 'stats_since')`,
				d.statements).Scan(&d.statsSince); err != nil {
				return err
			}
		}
		if d.statements == "" {
			d.notes = append(d.notes, "pg_stat_statements is not installed in this database: pg_top_statements and pg_explain are off")
		} else if d.version < 160000 {
			d.notes = append(d.notes, "PostgreSQL before 16 has no EXPLAIN (GENERIC_PLAN): pg_explain is off")
		}
		d.checks = []string{
			"connected as " + role + " to PostgreSQL " + strconv.Itoa(d.version/10000),
			"role is not a superuser, does not bypass row security, cannot create roles or databases",
			"role is in no predefined role that writes, locks or signals: " + strings.Join(writePredefined, ", "),
			"role can SET ROLE only to roles whose privileges it inherits",
			"role has no INSERT, UPDATE, DELETE or TRUNCATE on any table and no USAGE or UPDATE on any sequence",
			"role cannot CREATE in any schema or in the database",
			"every query runs in a READ ONLY transaction with statement_timeout and lock_timeout",
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(fails) > 0 {
		return errors.New("the role can write, refusing to start:\n  " + strings.Join(fails, "\n  "))
	}
	return nil
}
