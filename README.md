# incident-mcp

[![go](https://github.com/IanFoxDev/incident-mcp/actions/workflows/go.yml/badge.svg)](https://github.com/IanFoxDev/incident-mcp/actions/workflows/go.yml)

A read-only MCP server for incident triage. It lets an AI agent look at
PostgreSQL, Kafka, Loki and Tempo while something is broken, and nothing more.
Not related to incident.io.

At 3 a.m. the agent needs the same few things a person on call needs: who holds
the lock, which consumer is behind, what the errors say, where the request
failed. Giving it a database URL and a shell gets those, along with the ability
to run `DELETE`, a password in a transcript and card numbers from a dead letter
topic in a model provider's logs. incident-mcp gives it the few things and makes
the rest impossible to ask for.

| The agent can | The agent cannot |
|---|---|
| see lock chains, long transactions, the costliest statements and their plans | run SQL it wrote, or `EXPLAIN ANALYZE` |
| see consumer lag and how it changes, unhealthy topics | consume with a group, commit or reset offsets, produce |
| read the last messages of the topics you list, such as `*.dlq` | read any other topic's messages |
| group error logs, follow a trace id through logs and spans | write to Loki or Tempo, or call any other path of theirs |
| get all of it in one call: `incident_snapshot` | see a card number, email, token or password: they are masked first |

The server starts only when the credentials it was given cannot write: a
PostgreSQL role with `INSERT` anywhere is refused, with the reason. Every call
goes to an audit log with who asked, what came back and how much was masked,
before the agent sees the result.

## Quick start

The [incident lab](examples/incident-lab) is an orders service with all four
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

For your own systems, write a config ([docs/config.md](docs/config.md)), create
the read-only role ([docs/postgres.md](docs/postgres.md)) and run
`incident-mcp check` to see what the start checks say:

```sh
docker run --rm -v "$PWD/incident-mcp.yaml:/etc/incident-mcp.yaml:ro" -e ORDERS_PG_PASSWORD \
  ghcr.io/ianfoxdev/incident-mcp:0.1 check -config /etc/incident-mcp.yaml
```

Run it on a laptop over stdio, or next to the systems over HTTP with a token per
person: [docs/serving.md](docs/serving.md), and
[docs/clients.md](docs/clients.md) for Claude Code and Cursor.

## When to use something else

| If you need | Use |
|---|---|
| Grafana dashboards, alerts, Prometheus, and Loki and Tempo with them | [mcp-grafana](https://github.com/grafana/mcp-grafana); its `--disable-write` turns off the write tools, while what the queries can do is left to the token you give it |
| only traces, from Tempo 3 | Tempo's own MCP endpoint (`query_frontend.mcp_server`) |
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
| [snapshot.md](docs/snapshot.md) | `incident_snapshot` |
| [postgres.md](docs/postgres.md), [kafka.md](docs/kafka.md), [logs-and-traces.md](docs/logs-and-traces.md) | the sources: credentials to create, what is checked at start |
| [masking.md](docs/masking.md) | what is masked and how to add rules |
| [serving.md](docs/serving.md), [clients.md](docs/clients.md) | stdio, HTTP with tokens, the audit log, client configs |
| [adr](docs/adr) | why it is built this way |

## Status

Not released yet; v0.1.0 is next. Until 1.0 a minor version may change tool
names, results or the configuration; such changes are marked **BREAKING** in the
[CHANGELOG](CHANGELOG.md).

## License

MIT
