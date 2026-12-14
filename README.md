# incident-mcp

Read-only MCP server for incident triage: lets an AI agent look at PostgreSQL, Kafka,
Loki and Tempo during an incident, and nothing more. Not related to incident.io.

Status: in development, nothing released yet. See [docs/adr](docs/adr) for the
decisions made so far, [docs/masking.md](docs/masking.md) for what is masked
before the agent sees it, [docs/postgres.md](docs/postgres.md) for the
PostgreSQL tools and the role they need, and [docs/kafka.md](docs/kafka.md) for
the Kafka tools and their ACLs.

## License

MIT
