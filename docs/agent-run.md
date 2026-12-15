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
