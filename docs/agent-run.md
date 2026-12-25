# An agent against the lab

The e2e tests check that each tool returns what it should. They do not check
that an agent, given the tools and a vague question, calls the right ones and
reaches the right answer. This page is one manual run of that, on 2026-12-15,
with the misses left in.

## Setup

- The [incident lab](../examples/incident-lab) at the commit of this page.
- Claude Code 2.1 in print mode (`claude -p`), model Claude Opus 5.5, from an
  empty directory, so it could not read the lab's source and see what each
  scenario does.
- incident-mcp over HTTP as its only tools: `--strict-mcp-config`,
  `--tools ""` (no shell, no file reading), no user settings or memory.
- A fresh session per scenario, started a few seconds after the scenario.
- The same question every time, with nothing about the scenario in it:

  > You are on call for an online shop. Something is wrong with the orders
  > service right now. You have read-only access to its databases, queues,
  > logs and traces through the incident tools. Find what is broken and why.
  > Finish with three short parts: the cause in one or two sentences; the
  > evidence, as which tool showed what; and what you would do next. Do not
  > claim more than the evidence shows.

- For `double-charge`, also a second session with the question as support
  would forward it: "I was charged twice for order N, please refund one".

The first six sessions ran one after another on the same lab, as on a day
with several incidents. The two misses were run again, each on a freshly
started lab.

## Results

| Scenario | Found | Tool calls | Time | Cost |
|---|---|---|---|---|
| `lock` | yes | 10 | 21 s | $0.13 |
| `lag` | yes | 13 | 35 s | $0.13 |
| `poison` | yes | 14 | 32 s | $0.22 |
| `slow-query`, after the others | **no** | 11 | 30 s | $0.17 |
| `slow-query`, fresh lab | yes | 12 | 33 s | $0.11 |
| `double-charge` | yes | 10 | 21 s | $0.19 |
| `double-charge`, support ticket | yes, and a second order | 13 | 26 s | $0.16 |
| `mongo-scan`, after the others | **no** | 10 | 21 s | $0.16 |
| `mongo-scan`, fresh lab | yes | 11 | 67 s | $0.12 |

104 tool calls, $1.39 in all. No call failed, none was refused, and nothing
masked reached the answers: the card number in the `poison` message came back
as `[masked:card_number]`, emails as `[masked:email]`.

Every session began with `incident_snapshot`.

### What it found

- **lock.** `pg_blocking` gave the chain: an `orders-api` session `idle in
  transaction` at the head, two updates of the same row behind it, waits
  growing between calls. It proposed `pg_terminate_backend` for someone with
  write access and `idle_in_transaction_session_timeout` to stop a repeat, and
  said it could not see which row was locked.
- **lag.** `kafka_lag` twice, `logs_errors`, then `trace_get` on two orders:
  every PSP call times out at 1.5 s and the consumer handles one order at a
  time. It also noticed what the lab does wrong on purpose: billing logs
  "retrying", the trace has no second PSP call, and a charge is recorded as
  succeeded anyway. It flagged that as a double-charge risk without claiming
  one.
- **poison.** `kafka_peek orders.dlq` gave the order with `"amount_cents":
  "twelve"` and the reason in the header; `find_order` showed it stuck in
  `new` with amount 0. It also reported the PSP timeouts from the `lag`
  session before it, correctly as over.
- **double-charge, vague question.** Nothing is slow and no error is logged,
  only a WARN. It found the order anyway: the billing log had two "order
  charged" lines for one order, `trace_get` showed one request with two
  publishes at offsets 28 and 29, `find_order` two succeeded charges with
  different PSP references, `order_timeline` two `charge_succeeded` events.
- **double-charge, ticket.** It confirmed the ticket with `find_order`,
  searched the log for `publish timed out` across all orders and found a
  second customer charged twice, read the charge insert in
  `pg_top_statements` and pointed at `count(*) + 1` with no check for an
  earlier success. It suggested a query over `charges` for every affected
  order, and left refunds to people with write access.
- **slow-query, fresh lab.** `pg_top_statements`, then `pg_explain`: the
  lookup by email is a `Parallel Seq Scan on orders`, about 3,400 pages a call.
  It called it "a strong lead rather than a confirmed root cause", since there
  were no errors and no figures from before.
- **mongo-scan, fresh lab.** `mongo_top` showed `shop.order_events` taking 40
  s of read time in a 5 s window; `mongo_ops` eight lookups by `{"psp_ref":
  "?"}` from `orders-api`, all `COLLSCAN`; `mongo_indexes` no index on
  `psp_ref`.

### What it missed, and why

`slow-query` and `mongo-scan` after the other scenarios: both sessions found
the double charge and the PSP timeouts from the sessions before, which were
still in the last hour of logs, explained them well, and stopped. Neither
called `pg_top_statements` or `mongo_top`. The snapshot did not point at the
real problem: it shows errors, lag, lock chains and operations of 10 seconds
or more, and a query that takes 10 ms or 1 s on every call is none of these.

On a fresh lab, with nothing else to explain, the agent went through every
source and found both. So the tools are enough; the snapshot is not. When
several things are wrong, the loudest one in the snapshot gets the attention,
and a cost that grew without failing anything does not show there at all.

### Other things worth knowing

- The lab gave answers away. The first trial of `lock` cited a log line the
  lab wrote, `lab: transaction left open on order 1`. Those lines were removed
  from `lock` and `mongo-scan` before the runs above; the `lock` session still
  quoted the one from the trial, which was in the last hour of logs. Its
  answer rests on `pg_blocking` either way.
- The agent kept to the evidence. Every answer had a "what I could not
  establish" part: the PSP's own records, which row is locked, how slow the
  service is for customers without a trace id.
- It treated the tools' limits as limits: when `logs_query` said there were
  more lines than returned, it said its search might be incomplete.

## What changes

- `incident_snapshot` should show cost, not only failure: the statements
  whose mean time grew, and the collections with the most time in a short
  `top` window. Planned for the next version.
- A runbook line for agents: when the snapshot shows an incident that is
  over, check the statements and collections before stopping.

## Second run, with cost in the snapshot

On 2026-12-23, after `incident_snapshot` learned to show cost
([ADR 0004](adr/0004-cost-is-measured-inside-the-call.md)): `costly` for
PostgreSQL, `busy` and `collscans` for MongoDB. Same setup, same question, same
model. This time all seven sessions ran one after another on one lab, the hard
case from the first run, with no fresh-lab retries.

Two things differ from the first run, so the comparison is not exact:

- `slow-query` now runs for a minute. Before, it was a burst of 20 lookups that
  was over before the agent's first call, so only totals since the reset could
  show it.
- The support ticket was worded again from the description above; the first
  run's exact text was not kept.

| Scenario, in order | Found | Tool calls | Time | Cost |
|---|---|---|---|---|
| `lock` | yes | 9 | 34 s | $0.14 |
| `lag` | yes | 16 | 52 s | $0.16 |
| `poison` | yes | 14 | 43 s | $0.18 |
| `slow-query` | **seen, not called the cause** | 14 | 46 s | $0.19 |
| `double-charge` | yes | 12 | 39 s | $0.20 |
| `double-charge`, support ticket | yes | 6 | 24 s | $0.08 |
| `mongo-scan` | yes | 15 | 39 s | $0.21 |

86 tool calls, $1.16 in all, no call failed. In the first run the same order
found 5 of 7.

**mongo-scan** is the clear change. The snapshot said it before any other
call: `shop.order_events` first in `busy` with 25.7 s of read time in a 3 s
sample, 8 operations on it in `collscans`. The agent still put the double charge
from the session before first, as the more serious problem, and listed the scan
as the third, with `mongo_ops` and `mongo_indexes` behind it and an index on
`psp_ref` as the fix.

**slow-query** is half a result. The snapshot showed the lookup by email as the
only entry in `costly`, and the agent went straight to `pg_explain` and read
the full scan. Then it wrote the lookup up as "a side finding, not the cause",
about 10 ms a call and "no slower than before", and spent the rest of the
session on the PSP timeouts left in the logs. That reading came from the
snapshot:

```json
{"calls": 589, "total_ms": 5876.4, "mean_ms": 9.98, "earlier_mean_ms": 10.4, "slower_x": 1}
```

`slower_x` was 1 because the scenario had started five seconds before the
snapshot, and the statement had never run before the scenario: its whole past
was the incident. A new code path without an index looks like this in
production too. The number that mattered was `total_ms`: 5.9 s of work in a 3 s
sample, two sessions doing nothing else. The agent did not do that division,
and the snapshot did not do it for it.

### What changes after the second run

- `costly` should say the load in a word the agent cannot read as "fine": the
  average number of sessions busy with the statement over the sample (here
  2.0), next to `slower_x`.
- `slower_x` should be left out when the statement has no past from before the
  incident, rather than shown as 1. PostgreSQL 17 keeps when each entry was
  first seen (`stats_since`), which tells a statement that is new from one that
  is old.

### After the change

`busy_sessions` and the rule for `slower_x` went in, and `slow-query` was run
once more the same way: a fresh lab, `lock`, `lag`, `poison` and
`double-charge` run first without an agent so that their logs were there, then
one session. The snapshot gave:

```json
{"calls": 597, "total_ms": 5866.2, "mean_ms": 9.83, "busy_sessions": 2, "first_seen": "2026-12-24T08:05:47Z"}
```

No `slower_x`: the statement was first counted seconds before. The agent
listed the lookup as a problem this time, "keeps about 2 sessions busy ... it
wastes database capacity", with the plan from `pg_explain` and an index on
`orders(customer_email)` as the fix: 14 calls, 52 s, $0.27. It still put the
double charge from the logs first, and called the lookup one of three smaller
problems. That order is fair: a customer charged twice matters more than two
busy sessions. It did not use `first_seen` to say the lookup had started a
minute ago, which is the fact that makes it the incident of the moment.

With that, all seven scenarios are found in a row, by the rule used for
`mongo-scan` above: named with the right evidence and fix, not necessarily
first.

## Third run, with logs as templates

v0.4.1, the same model, three sessions one after another on one lab. Every
source as in the first two runs, except Loki, set to `text: template`
([logs-and-traces.md](logs-and-traces.md#log-text-as-templates)). The question
for the agent was the same; the lab was not restarted between sessions, so
each one also saw what the earlier ones had left.

| Session | Found | Calls | Cost |
|---|---|---|---|
| `declined` | yes: three orders declined for an expired card, and the orders left at `new` with no attempt recorded | 12 | $0.14 |
| `poison` | yes: `amount_cents: "twelve"` stored as 0 and sent as is, billing dead-letters it | 10 | $0.09 |
| double charge ticket | yes: the retried publish after a timeout that had landed, two succeeded charges, a refund of the second | 6 | $0.08 |

38 calls, $0.40, no tool errors. None of the cardholder names (`Maria Lopez`,
`Ana Silva`, `Tom Hardy`) appears anywhere in the three transcripts.

What the templates did not get in the way of: `order_id`, `trace_id` and
`decline_code` stay, so the agent went from the error group to `find_order` and
`trace_get` as before. `publish timed out, retrying` is a constant message and
arrives whole. In `declined` the agent noticed what had been taken out and
turned it into advice: "Each error line includes the cardholder's name, in
the message text and in a `cardholder` field. The tool masked it, but it is
probably stored in plain text in Loki", and it asked the billing team to stop
logging names.

What it showed that the mode does not cover:

- Templates are for Loki. In `poison` the agent read `"twelve"` from the dead
  letter message (`kafka_peek`) and from the exception on the span
  (`trace_get`). Kafka messages and span attributes are masked by key and
  shape only.
- It also read `"twelve"` in the name of the error group, which should have been
  `<s>`: the group was named after the message still escaped as JSON. Fixed
  after the run.

## Run it yourself

```sh
make lab
curl -X POST localhost:58081/_lab/scenario/double-charge
cat > mcp.json <<'JSON'
{"mcpServers": {"incident": {"type": "http", "url": "http://127.0.0.1:58080/mcp",
  "headers": {"Authorization": "Bearer lab-token-0123456789abcdef0123456789"}}}}
JSON
mkdir -p empty && cd empty
claude -p "Something is wrong with the orders service right now. Find what is broken and why." \
  --mcp-config ../mcp.json --strict-mcp-config --tools "" --allowedTools mcp__incident \
  --setting-sources project
```
