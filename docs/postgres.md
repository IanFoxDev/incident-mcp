# PostgreSQL

The server reads statistics views: `pg_stat_activity`, `pg_locks` and
`pg_stat_statements`. It does not take SQL from the agent (see
[ADR 0002](adr/0002-the-agent-writes-no-sql.md)); application tables are read
only through [named queries](named-queries.md) you write. PostgreSQL
14 to 18 are tested in CI; `pg_explain` needs 16 or later.

## The role

Create a role that can only read, once, before an incident:

```sql
CREATE ROLE incident_ro LOGIN PASSWORD '...';
-- Sessions and statements of every role, not only its own.
GRANT pg_monitor TO incident_ro;
-- pg_explain plans statements on these tables, so it needs to read them.
GRANT USAGE ON SCHEMA app TO incident_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA app TO incident_ro;
-- PostgreSQL 14 only: every role can create in public there.
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
```

and give it a configuration file:

```yaml
postgres:
  - name: orders
    url: postgres://incident_ro:${ORDERS_PG_PASSWORD}@db.internal:5432/orders
```

`incident-mcp check -config incident-mcp.yaml` connects and prints what it checked.

## What is checked at start

The server refuses to start, and lists every reason, when the role:

- is a superuser, bypasses row security, or can create roles or databases;
- is a member of a predefined role that writes, locks or signals:
  `pg_write_all_data`, `pg_write_server_files`, `pg_execute_server_program`,
  `pg_signal_backend` (cancel other queries), `pg_checkpoint`, `pg_maintain`
  (`LOCK TABLE`), `pg_create_subscription`;
- can `SET ROLE` to a role whose privileges it does not inherit, or to one with
  the attributes above: privileges of such a role are not seen by the checks below;
- has INSERT, UPDATE (on any column), DELETE or TRUNCATE on any table, view or
  foreign table, or USAGE or UPDATE on any sequence; owning a table counts;
- can CREATE in any schema or in the database.

Every query then runs in a READ ONLY transaction, with `statement_timeout` and
`lock_timeout` set to what is left of the tool call's time, and the connections
have `default_transaction_read_only` on. A function with side effects that the
role can execute still cannot write.

The server opens at most two connections and names them `incident-mcp` in
`application_name`.

Notes in `sources`, which do not stop the start:

- without `pg_monitor` (or `pg_read_all_stats`), sessions and statements of other
  roles show no query text;
- without the `pg_stat_statements` extension in the database, `pg_top_statements`
  and `pg_explain` are off;
- before PostgreSQL 16, `pg_explain` is off.

## Tools

All tools take `source`, the name from the configuration, which may be left out
when there is one database.

| Tool | Answers |
|---|---|
| `pg_activity` | Who is running what. Sessions that are active or in a transaction, oldest transaction first, with state, wait event, transaction and query age, time in the current state, and the pids that block them. `min_seconds` hides young ones. |
| `pg_blocking` | Who blocks whom. Lock chains in tree order: the session at the head (often `idle in transaction`), then the sessions behind it with their depth and the lock each waits for. |
| `pg_top_statements` | What costs the most. `pg_stat_statements` ordered by `total_time`, `mean_time`, `calls`, `rows` or `shared_blocks_read`, since the last reset, or with `window_seconds` only what ran in the window. |
| `pg_explain` | Why it is slow. `EXPLAIN (GENERIC_PLAN)` of a statement by its `query_id`: the plan without running the statement and without parameter values. |

### What is slow now

`pg_stat_statements` counts since its last reset, so a statement that became slow
five minutes ago can sit far down the list. With `window_seconds` the tool reads
the counters twice and returns the difference: the calls, time and blocks of that
window only. `busy_sessions` is the time in the window divided by the window:
how many sessions on average ran nothing else. `slower_x` is the mean time in
the window divided by the mean before it, for statements with at least 10
earlier calls. On PostgreSQL 17 and later, where `pg_stat_statements` says when
it began counting a statement (`first_seen`), `slower_x` also needs that to be
10 minutes or more before the window. Before 17 a statement that is new since a
recent reset still gets a `slower_x`, made of the incident itself.

A statement is counted when it ends, so one that is still running is not in the
window: `pg_activity` shows it. Statements of the server's own role are left out.

### Query text

`pg_stat_activity` shows the query a session sent, with its values: names,
amounts, emails in a WHERE clause. Before the text leaves the server, string and
number constants are replaced with `$n` and comments are dropped, the way
`pg_stat_statements` normalizes a statement, and then [masking](masking.md) runs.

```
UPDATE customers SET email = 'jane@example.com' WHERE id = 7
UPDATE customers SET email = $1 WHERE id = $2
```

The table and column names stay: they are what the agent needs to read the plan.

### Query ids

A `query_id` is a 64-bit number. Results carry it as a string, because JSON
numbers that large lose digits in JavaScript clients. It is the only value exempt
from card masking, and only while it is a whole number.

## Limits

- `pg_blocking_pids()` takes a short lock on the lock manager for each session it
  is called for. That is fine for a call made by a person or an agent during an
  incident; do not poll these tools in a loop.
- A generic plan can differ from the plan a particular value gets. The result
  says so.
- `pg_explain` plans only SELECT, INSERT, UPDATE, DELETE, MERGE, VALUES and TABLE,
  and only in the database it is connected to: a statement from another database
  needs that database configured as a source. Planning an UPDATE needs the UPDATE
  privilege, which the role does not have, so only reads can be explained.
