# incident_snapshot

The first call in an incident. It asks every configured source for the few
things worth seeing first, at once, and returns them in one answer:

| Source | What it shows |
|---|---|
| PostgreSQL | lock chains as they are now, and the 10 oldest transactions open for 30 seconds or more |
| MongoDB | the 10 longest operations and open transactions of 10 seconds or more, how many wait for a lock, and members more than 10 seconds behind or unhealthy |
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

Strings in a snapshot are cut to 300 bytes, after masking, so that every source
fits in one answer. Each source's own tools give the detail: `pg_activity` for
every session, `kafka_lag` with a window for the trend, `logs_errors` with
examples, `trace_get` with every span that fits.
