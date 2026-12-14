# Logs and traces

Loki and Tempo are read over their HTTP query APIs. Neither API can change
anything, and the server makes sure of more than that: its HTTP client sends
only GET requests, only to the paths below, and follows no redirects. Any other
request fails before it leaves the process.

| Source | Paths |
|---|---|
| Loki | `/loki/api/v1/query_range`, `/loki/api/v1/status/buildinfo` |
| Tempo | `/api/v2/traces/<trace id>`, `/api/status/buildinfo` |

Tested against Loki 3.7 and Tempo 3.1 in CI, and against fakes built from their
real answers in every test run.

## Configuration

```yaml
loki:
  - name: logs
    url: http://loki:3100            # a path is kept: https://gateway/loki
    tenant: prod                     # X-Scope-OrgID, when multi-tenant
    bearer_token: ${LOKI_TOKEN}      # or username and password
    # Streams to search when the agent passes a trace id without a query.
    selector: '{service_name=~".+"}'
tempo:
  - name: traces
    url: http://tempo:3200
limits:
  window: 1h     # the longest time range a log search may cover
```

At start the server reads each store's build info, which checks the address and
the credentials. A store that does not answer stops the start.

## Tools

| Tool | Answers |
|---|---|
| `logs_errors` | What is failing. Lines that say error, exception, fatal, panic or fail over the window, grouped by service and by what they say with numbers and ids taken out: `charge failed: timeout after 1200ms` and `... 900ms` are one group. Count, first and last time, and the newest line as an example. |
| `logs_query` | What happened to this request. Lines for a LogQL log query, or for a `trace_id` across every service, newest first. JSON lines come back as JSON, with keys such as `email` masked. |
| `trace_get` | Where the time went. One trace as a tree of spans in start order with depth, service, duration, error and exception. `critical` marks the chain the trace waited for: from the root, the child that ended last, down to a leaf. |

Both log tools take `since_minutes` (15 by default) and `end` (RFC 3339, now by
default), and the window is cut to `limits.window`.

### Why a tree and not OTLP

Tempo answers with OTLP JSON: ids in base64, every attribute wrapped in a typed
value, the same resource repeated per batch. For a trace of a few hundred spans
that is more than the agent can hold, and the answer to "where did the time go"
is not in it directly. `trace_get` returns at most `limits.rows` spans, up to 12
attributes each with protocol ones (`http.`, `db.`, `messaging.`) first. When a
trace is larger, spans with errors and the critical path, with their ancestors,
are kept first and the rest fill what is left in tree order.

### LogQL from the agent

`logs_query` takes LogQL written by the agent ([ADR 0002](adr/0002-the-agent-writes-no-sql.md)):
Loki cannot be changed through it, and its cost is bounded by the window and
the line limit. Metric queries are refused: the tool returns log lines.
`logs_errors` reads at most 2000 of the newest matching lines; the result says
when it reached that, and the counts are then of those lines only.

## Limits

- Error lines are found by words, not by a level label, because services name
  levels differently. A line that reports a failure without one of the words is
  not counted.
- Grouping takes the `msg`, `message`, `error` or `err` field of a JSON line and
  `msg=` of a logfmt line; other lines are grouped whole.
- `critical` follows the child that ended last. A message published and handled
  later counts as waited for when it ends last, which is what a trace across
  Kafka usually shows.
