# Tools

Every tool reads; none of them writes, and the server refuses to start when a
source's credentials could (see [postgres.md](postgres.md), [kafka.md](kafka.md)).
Each result is masked ([masking.md](masking.md)), bounded by the limits in the
config, and written to the audit log ([serving.md](serving.md)) before it is
returned.

A tool for a kind of source appears only when one is configured. `source` may be
left out when only one source of that kind is configured.

## Start here

| Tool | Arguments | What it returns |
|---|---|---|
| `sources` | | the configured systems, what was checked about each at start, and the limits on every result |
| `incident_snapshot` | `since_minutes`, `trace_id` | every source at once: lock chains and long transactions, lagging groups and unhealthy topics, error groups, and with `trace_id` the trace and its log lines ([snapshot.md](snapshot.md)) |

## PostgreSQL

| Tool | Arguments | What it returns |
|---|---|---|
| `pg_activity` | `min_seconds`, `limit` | sessions running or in a transaction, oldest transaction first: state, wait, how long the transaction and the query have run, who blocks them, the query with its values replaced by `$n` |
| `pg_blocking` | | lock chains: each session that blocks others and is not blocked itself, with the sessions behind it and the lock each one waits for |
| `pg_top_statements` | `order_by` (`total_time`, `mean_time`, `calls`, `rows`, `shared_blocks_read`), `limit`, `window_seconds` | the costliest statements from `pg_stat_statements`, since the last reset or in a window of a few seconds |
| `pg_explain` | `query_id` | the generic plan of a statement, without running it (PostgreSQL 16+) |

## Named queries

Tools you define in the configuration, one per query, with the params you
declare. See [named-queries.md](named-queries.md).

## MongoDB

| Tool | Arguments | What it returns |
|---|---|---|
| `mongo_ops` | `min_seconds`, `limit` | operations running and transactions left open, longest first, with the plan and the command without its values |
| `mongo_top` | `window_seconds`, `limit` | time and operations per collection between two readings |
| `mongo_replication` | | members, lag behind the primary, the oplog window |
| `mongo_indexes` | `database`, `collection` | indexes with size and use, the collection's size |

See [mongodb.md](mongodb.md).

## Kafka

| Tool | Arguments | What it returns |
|---|---|---|
| `kafka_topics` | `pattern` | partitions, replication, under-replicated and leaderless partitions, message counts |
| `kafka_lag` | `group`, `window_seconds` | lag measured twice: how it changed, how fast the group consumes, how fast the topics grow; per partition and member with `group` |
| `kafka_peek` | `topic`, `limit`, `partition` | the newest messages of a topic listed under `peek` in the config, such as a dead letter topic; off without that list |

## Loki and Tempo

| Tool | Arguments | What it returns |
|---|---|---|
| `logs_errors` | `query`, `since_minutes`, `end` | error lines grouped by what they say, with numbers and ids taken out: count, service, first and last time, an example |
| `logs_query` | `query` or `trace_id`, `since_minutes`, `end`, `limit` | log lines, newest first; JSON lines as JSON; templates on a store with `text: template` |
| `trace_get` | `trace_id` | the trace as a tree of spans with errors, exceptions and the critical path; large traces keep those first |

## What there is no tool for

- Running SQL the agent wrote. Statements come from `pg_stat_statements` and
  sessions; `pg_explain` takes a `query_id`, not text.
- `EXPLAIN ANALYZE`, which runs the statement.
- MongoDB queries the agent wrote, and `killOp`.
- Consuming with a group, committing offsets, resetting them, producing.
- Anything that changes Loki or Tempo, or reads them outside the allowed paths.
