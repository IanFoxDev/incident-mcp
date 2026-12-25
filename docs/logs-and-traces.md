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

## Log text as templates

Masking finds data by key and by shape. A name inside a sentence has neither, and
log messages are where such sentences are. With `text: template` a store sends
the shape of each line instead of its words
([ADR 0005](adr/0005-log-text-can-stay-on-the-server.md)):

```yaml
loki:
  - name: logs
    url: http://loki:3100
    text: template                  # full by default
    keep_keys: [psp, "order_*"]     # added to the keys whose values are kept
    allow_words: [Stripe]           # capitalized words to keep
```

The same line from the [lab](../examples/incident-lab) with `text: full` and with
`text: template`:

```json
{"level": "ERROR", "msg": "charge declined for Tom Hardy: card expired", "cardholder": "Tom Hardy",
 "decline_code": "expired_card", "order_id": 300065, "trace_id": "e7f1b9a74170387afb1336304e50a6f2"}

{"level": "ERROR", "msg": "charge declined for <w> <w>: card expired", "cardholder": "<v>",
 "decline_code": "expired_card", "order_id": 300065, "trace_id": "e7f1b9a74170387afb1336304e50a6f2"}
```

What a template keeps:

- The value of a field or a label whose key is kept: time, level, service, job,
  namespace, pod, host, topic, status, code and `*_code`, method, route, type,
  event, `id` and `*_id`, keys in camel case that end in `Id`. Numbers, booleans
  and null are kept under any key. Any other value becomes `<v>`; its key stays.
- The text of `msg`, `message`, `error`, `err`, `exception` and `reason`, and of
  a line that is neither JSON nor logfmt, as a template: uuids, hex ids and
  numbers as in `logs_errors`, quoted strings as `<s>`, and a word with a capital
  letter as `<w>`, unless it starts the message, is in capitals (`ETIMEDOUT`), has a
  capital inside (`PostgreSQL`), or is in `allow_words` (with a few built in:
  system names and the words of HTTP status texts).
- Masking runs first, so `[masked:email]` stays as it is.

Queries to such a store may have a stream selector and line filters
(`|=`, `!=`, `|~`, `!~`) and nothing else. `| json` would turn fields into
labels, and `| line_format` a field into the line.

There are fewer error groups: `charge declined for <w> <w>: card expired` is one
group, where `text: full` has one group per cardholder.

What still passes, so you know what it is for:

- A name in lower case, or as the first word of a message.
- A value under a key you keep.
- Whether a word is in the logs: `|= "Lopez"` finds the lines even though it
  does not show the name. The mode keeps text out of answers by accident; it
  does not stop an agent that probes on purpose, and every query is in the
  audit log.

The reliable fix is in the code that logs: put what varies in fields, keep the
message constant. A template of such a line loses nothing the agent needs.

## Limits

- Error lines are found by words, not by a level label, because services name
  levels differently. A line that reports a failure without one of the words is
  not counted.
- Grouping takes the `msg`, `message`, `error` or `err` field of a JSON line and
  `msg=` of a logfmt line; other lines are grouped whole.
- A template follows the shape of the line and knows no names, so it can cut a
  word that is not one, such as a product name. Add such words to `allow_words`.
- `critical` follows the child that ended last. A message published and handled
  later counts as waited for when it ends last, which is what a trace across
  Kafka usually shows.
