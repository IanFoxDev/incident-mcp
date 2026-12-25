# incident-mcp

[![go](https://github.com/IanFoxDev/incident-mcp/actions/workflows/go.yml/badge.svg)](https://github.com/IanFoxDev/incident-mcp/actions/workflows/go.yml)

A read-only MCP server for incident triage. It lets an AI agent look at
PostgreSQL, MongoDB, Kafka, Loki and Tempo while something is broken, and
nothing more.
Not related to incident.io.

At 3 a.m. the agent needs the same few things a person on call needs: who holds
the lock, which consumer is behind, what the errors say, where the request
failed, what happened to order 300063. Giving it a database URL and a shell gets those, along with the ability
to run `DELETE`, a password in a transcript and card numbers from a dead letter
topic in a model provider's logs. incident-mcp gives it the few things and makes
the rest impossible to ask for.

| The agent can | The agent cannot |
|---|---|
| see lock chains, long transactions, the statements that cost the most right now and their plans | run SQL it wrote, or `EXPLAIN ANALYZE` |
| see running MongoDB operations and their plans, busy collections, replication lag, unused indexes | run a find or pipeline it wrote, or kill an operation |
| look up your data through queries you wrote, such as an order by any of its ids | run a query of yours that writes or reads a large table whole: the server refuses to start with one |
| see consumer lag and how it changes, unhealthy topics | consume with a group, commit or reset offsets, produce |
| read the last messages of the topics you list, such as `*.dlq` | read any other topic's messages |
| group error logs, follow a trace id through logs and spans | write to Loki or Tempo, or call any other path of theirs |
| get all of it in one call: `incident_snapshot` | see a card number, email, token or password: they are masked first; with `text: template`, the words of log lines either |

The server starts only when the credentials it was given cannot write: a
PostgreSQL role with `INSERT` anywhere, or a MongoDB user with `readWrite` on
any database, is refused, with the reason. Every call
goes to an audit log with who asked, what came back and how much was masked,
before the agent sees the result.

## Quick start

The [incident lab](examples/incident-lab) is an orders service with all five
systems that breaks on request:

```sh
git clone https://github.com/IanFoxDev/incident-mcp && cd incident-mcp/examples/incident-lab
docker compose up -d --build --wait
curl -X POST localhost:58081/_lab/scenario/lock
claude mcp add --transport http incident-lab http://127.0.0.1:58080/mcp \
  --header "Authorization: Bearer lab-token-0123456789abcdef0123456789"
```

Then ask the agent why order updates hang. Its first call, `incident_snapshot`,
returns (cut down here):

```json
{"kind": "postgres", "source": "orders", "data": {
  "waiting": 2,
  "lock_chains": [
    {"depth": 0, "pid": 99, "application": "orders-api", "state": "idle in transaction",
     "transaction_seconds": 14.8, "query": "UPDATE orders SET status = $1 WHERE id = $2"},
    {"depth": 1, "pid": 101, "blocked_by": [99], "wait": "Lock:transactionid",
     "waiting_for": "ShareLock on transactionid"},
    {"depth": 2, "pid": 103, "blocked_by": [101], "wait": "Lock:tuple"}]}}
```

## What is slow right now

Not every incident logs an error. A lookup that reads a whole table on every
call fails nothing; it only keeps sessions busy. So the snapshot also measures
cost: it reads `pg_stat_statements` and MongoDB's `top` twice, 3 seconds
apart, and shows what ran in between. In the lab's `slow-query` scenario:

```json
{"costly": [{"query": "SELECT id, status FROM orders WHERE customer_email = $1",
  "calls": 597, "total_ms": 5866.2, "mean_ms": 9.83, "busy_sessions": 2,
  "first_seen": "2026-12-24T08:05:47Z"}]}
```

10 ms a call looks fine. `busy_sessions: 2` says two database sessions did
nothing else for the whole sample. `slower_x`, the mean now against the
statement's own past, is left out here because the statement has no past: it
was first counted a minute ago. For MongoDB the snapshot shows the busiest
collections and the ones that running operations read whole.

In [agent runs](docs/agent-run.md) on the lab, with the scenarios one after
another, Claude Code found the cause in 5 of 7 sessions before this and in 6 of
7 with it. The seventh, `slow-query`, was found in a run of its own after
`busy_sessions` was added.

## Log text that stays on the server

Masking finds a card number by its check digit and an email by its shape. A
name inside a sentence has neither, and log messages are full of such
sentences. A Loki store with `text: template` sends the shape of each line
instead of its words. From the lab's `declined` scenario:

```json
{"msg": "charge declined for <w> <w>: card expired", "cardholder": "<v>",
 "decline_code": "expired_card", "order_id": 300065, "trace_id": "e7f1b9a74170387afb1336304e50a6f2"}
```

Field values are dropped unless the key is one the agent needs to join with
other sources, such as `order_id`, `trace_id` or `*_code`; capitalized words in
the message become `<w>`. Queries may only filter lines, so a `| json` stage
cannot bring a field back as a label. It is not name detection: a name in lower
case still passes, and [logs-and-traces.md](docs/logs-and-traces.md#log-text-as-templates)
lists what else does. Turn it on when the model runs at a provider and your
logs were written before anyone thought of that.

## Your own queries

The built-in tools read statistics, not your tables. A question like "was order
300063 charged twice" needs a query someone who knows the schema wrote. You put
it in the config; it becomes a tool, and the agent fills in the params:

```yaml
postgres:
  - name: orders
    url: postgres://incident_ro:${ORDERS_PG_PASSWORD}@db:5432/orders
    queries:
      - name: find_order
        description: An order and every attempt to charge it, by order id or PSP reference.
        sql: |
          SELECT o.id AS order_id, o.status, c.attempt, c.psp_ref, c.status AS charge_status
          FROM orders o LEFT JOIN charges c ON c.order_id = o.id
          WHERE o.id = (CASE WHEN $1 ~ '^[0-9]{1,18}$' THEN $1::bigint END)
             OR o.id = (SELECT order_id FROM charges WHERE psp_ref = $1)
        params:
          - {name: any_id, type: string, pattern: '^([0-9]{1,18}|ch_[0-9a-f]{16})$'}
```

At start each query is planned without running it. One that writes, locks rows
or reads a table of more than 100k rows whole stops the start, with the table
and its size, unless it carries `allow_scan` with the reason. In the lab's
`double-charge` scenario the agent called it with the order id from a support
ticket and got (cut down):

```json
{"rows": [
  {"order_id": "300063", "attempt": 1, "psp_ref": "ch_254b69959e5d8553", "charge_status": "succeeded"},
  {"order_id": "300063", "attempt": 2, "psp_ref": "ch_9fe650e5a4353a30", "charge_status": "succeeded"}]}
```

MongoDB queries work the same way, as a find or an aggregate with
`{$param: name}`: [docs/named-queries.md](docs/named-queries.md).

## Your systems

For your own systems, write a config ([docs/config.md](docs/config.md)), create
the read-only role ([docs/postgres.md](docs/postgres.md)) and run
`incident-mcp check` to see what the start checks say:

```sh
docker run --rm -v "$PWD/incident-mcp.yaml:/etc/incident-mcp.yaml:ro" -e ORDERS_PG_PASSWORD \
  ghcr.io/ianfoxdev/incident-mcp:0.4 check -config /etc/incident-mcp.yaml
```

Run it on a laptop over stdio, or next to the systems over HTTP with a token per
person: [docs/serving.md](docs/serving.md), and
[docs/clients.md](docs/clients.md) for Claude Code and Cursor.

## When to use something else

| If you need | Use |
|---|---|
| Grafana dashboards, alerts, Prometheus, and Loki and Tempo with them | [mcp-grafana](https://github.com/grafana/mcp-grafana); its `--disable-write` turns off the write tools, while what the queries can do is left to the token you give it |
| only traces, from Tempo 3 | Tempo's own MCP endpoint (`query_frontend.mcp_server`) |
| MongoDB alone, with the agent's own queries, or Atlas administration | [mongodb-mcp-server](https://github.com/mongodb-js/mongodb-mcp-server); `--readOnly` turns off its write tools |
| PostgreSQL tuning: index advice, health checks, the agent's own SQL in a read-only transaction | [Postgres MCP Pro](https://github.com/crystaldba/postgres-mcp) |
| Kafka administration, with writes when you want them | one of the Kafka MCP servers, such as [kafka-mcp-server](https://github.com/tuannvm/kafka-mcp-server) |

incident-mcp is for the case where one agent should see several of these systems
during an incident, and you need to show that it could not change them or leak
what they hold: read-only is checked at start rather than set by a flag,
masking is on for every result and covered by tests, and every call is in the
audit log.

## Docs

| | |
|---|---|
| [tools.md](docs/tools.md) | every tool, its arguments and what it returns |
| [config.md](docs/config.md) | the configuration file |
| [snapshot.md](docs/snapshot.md) | `incident_snapshot`, and how it measures what is slow |
| [postgres.md](docs/postgres.md), [mongodb.md](docs/mongodb.md), [kafka.md](docs/kafka.md), [logs-and-traces.md](docs/logs-and-traces.md) | the sources: credentials to create, what is checked at start |
| [named-queries.md](docs/named-queries.md) | queries on your own tables and collections, and how they are checked |
| [masking.md](docs/masking.md) | what is masked and how to add rules; log lines as templates are in [logs-and-traces.md](docs/logs-and-traces.md#log-text-as-templates) |
| [serving.md](docs/serving.md), [clients.md](docs/clients.md) | stdio, HTTP with tokens, the audit log, client configs |
| [agent-run.md](docs/agent-run.md) | Claude Code against the lab: what it found, what it missed and why |
| [adr](docs/adr) | why it is built this way |

## Status

v0.4. Until 1.0 a minor version may change tool
names, results or the configuration; such changes are marked **BREAKING** in the
[CHANGELOG](CHANGELOG.md).

## License

MIT
