# 0002. The agent writes no SQL

Date: 2026-12-14. Status: accepted.

## Context

Postgres MCP servers usually give the agent a tool that runs any SQL, made safe by a
read-only transaction. That stops writes, but not the other ways a query hurts a
database in trouble: a join over two large tables, a scan that evicts the cache,
a query that waits on the same lock the incident is about. An agent under pressure
writes exactly these queries, because it is looking for something it cannot find.

The questions asked during an incident are few and known in advance: who is
running what, who blocks whom, which statements cost the most, what plan a slow
statement gets.

## Decision

The PostgreSQL tools are fixed queries over the statistics views
(`pg_stat_activity`, `pg_locks`, `pg_stat_statements`). The agent chooses filters
and limits, never SQL text.

`pg_explain` takes a `queryid` from `pg_top_statements` and runs
`EXPLAIN (GENERIC_PLAN)` on the normalized text that `pg_stat_statements` keeps.
The plan is built without running the statement and without its parameter values,
which are not stored anywhere. `GENERIC_PLAN` exists since PostgreSQL 16; on older
servers the other tools work and `pg_explain` says why it cannot.

LogQL for Loki is accepted from the agent: Loki has no writes, and the cost of a
query is bounded by the time window and the line limit the server enforces.

## Consequences

- The agent cannot look at application tables. A question like "what is the state
  of order 123" is out of scope for v0.1; named queries written by the operator
  came in v0.2, see [0003](0003-named-queries-are-checked-at-start.md).
- A generic plan can differ from the plan of a particular parameter value. The tool
  says so in its result.
- Fixed queries are tested against each supported PostgreSQL version in CI, so a
  change in a statistics view breaks a test rather than an incident.
