# incident_snapshot

The first call in an incident. It asks every configured source for the few
things worth seeing first, at once, and returns them in one answer:

| Source | What it shows |
|---|---|
| PostgreSQL | lock chains as they are now, the 10 oldest transactions open for 30 seconds or more, and in `costly` the 5 statements that took the most time over 3 seconds |
| MongoDB | the 10 longest operations and open transactions of 10 seconds or more, how many wait for a lock, members more than 10 seconds behind or unhealthy, in `collscans` the collections that running operations read whole, and in `busy` the 5 collections that took the most time over 3 seconds |
| Kafka | the 10 consumer groups furthest behind, measured once, and topics with under-replicated or leaderless partitions |
| Loki | the 10 largest error groups over the window, and with `trace_id` the newest 20 lines that hold it |
| Tempo | with `trace_id`, the trace as a tree: errors and the critical path first, at most 15 spans |

```json
{"since_minutes": 30, "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736"}
```

Sources are read in parallel within the call's timeout. A source that fails, a
broker that does not answer or a store that times out, says why in its part and
the others still answer: during an incident some source is often the one that
is down.

## What is slow right now

An incident is not always an error. `costly` is measured inside the call: the
counters of `pg_stat_statements` are read twice, `sample_seconds` apart, and the
difference is what ran in between. So the snapshot takes at least 3 seconds
(half of `limits.timeout` when that is less). The reasons are in
[ADR 0004](adr/0004-cost-is-measured-inside-the-call.md).

- `busy_sessions` is the load: `total_ms` divided by the sample. 2 means two
  sessions did nothing but this statement for the whole sample, whatever each
  call took.
- `slower_x` is the mean time now divided by the statement's mean before. 8 means
  something changed: a plan, a lock, the size of a table. Near 1 with a high
  `busy_sessions`, the statement has always been this slow or is called more
  often.
- `slower_x` is left out when the statement has no past to compare with: fewer
  than 10 calls before the sample, or, on PostgreSQL 17 and later, first counted
  less than 10 minutes before it (`first_seen`). A statement that a new code
  path started sending a minute ago has only the incident for a past, and 1
  would read as "as usual".
- `first_seen` a few minutes before the incident began says the statement is
  new: a deploy, a feature flag, a new code path. It also moves after
  `pg_stat_statements_reset()`, so check that nobody reset the statistics.
- Pass the `query_id` to `pg_explain` for the plan.

Statements that took less than 1% of the sample are left out, so `costly` is
empty on a quiet database. When it cannot be measured, `costly_note` says why.

MongoDB keeps no statistics by statement, only by collection, so its part
says where the time goes, not what got slower:

- `busy` is `top` read twice over the same sample: time and operations per
  collection, the 5 busiest that took 1% of the sample or more.
- `collscans` counts the operations running now that read a collection whole,
  however young. A lookup that takes 100 ms never shows among the long
  operations, but eight of them at a time do show here.

`top` needs `clusterMonitor` and a `mongod`: through `mongos`, `busy_note` says
so and the rest of the part still answers. Like `pg_stat_statements`, `top`
counts an operation when it ends.

## Size

Strings in a snapshot are cut to 300 bytes, after masking, so that every source
fits in one answer. Each source's own tools give the detail: `pg_activity` for
every session, `kafka_lag` with a window for the trend, `logs_errors` with
examples, `trace_get` with every span that fits.
