# incident-mcp

Read-only MCP server for incident triage: lets an AI agent look at PostgreSQL, Kafka,
Loki and Tempo during an incident, and nothing more. Not related to incident.io.

Status: in development, nothing released yet. See [docs/adr](docs/adr) for the
decisions made so far, [docs/masking.md](docs/masking.md) for what is masked
before the agent sees it, [docs/postgres.md](docs/postgres.md) for the
PostgreSQL tools and the role they need, [docs/kafka.md](docs/kafka.md) for
the Kafka tools and their ACLs, [docs/logs-and-traces.md](docs/logs-and-traces.md)
for Loki and Tempo, [docs/snapshot.md](docs/snapshot.md) for the call that reads
them all at once, and [docs/serving.md](docs/serving.md) for stdio, HTTP with
tokens and the audit log.

To see it work, [examples/incident-lab](examples/incident-lab) is a small orders
service with PostgreSQL, Kafka, Loki and Tempo that breaks on request in four ways
(a held lock, a lagging consumer, a poison message, a slow query), with
incident-mcp next to it.

## License

MIT
