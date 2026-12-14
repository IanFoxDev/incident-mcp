# 0001. Read-only is checked at start, not configured

Date: 2026-12-14. Status: accepted.

## Context

During an incident an agent gets the credentials someone had at hand. Those are
often the credentials of the service that is failing, and services can write.
Existing MCP servers for these systems treat read-only as a setting: a flag that
hides the write tools, or a transaction that rejects writes while the role itself
could do more. The Grafana MCP server's own documentation says that its query tools
can write whenever the data source credentials allow it.

A flag is a promise made by whoever wrote the config. The question during an
incident is what the agent can do with the credentials it actually holds, and the
answer has to come from the system, not from the file.

## Decision

Every source checks, when the server starts, that its credentials cannot change
anything. A source that fails a check stops the start with an error that names the
privilege. There is no setting that skips a check.

- **PostgreSQL.** The role is not a superuser and does not bypass row security. It
  has no INSERT, UPDATE, DELETE or TRUNCATE on any table, and no CREATE on any
  schema of the database. It is in no predefined role that writes, locks or
  cancels queries, and cannot SET ROLE to a role these checks do not cover. The
  full list is in [docs/postgres.md](../postgres.md). Every query also runs in a `READ ONLY` transaction with a
  `statement_timeout`, so a function with side effects cannot write either.
- **Kafka.** Messages are read by assigning partitions, without a consumer group:
  nothing is committed and no group appears on the broker. Every request the
  client sends is watched: one that is not a describe, list or fetch fails every
  later call. A test checks that the group list and the committed offsets are the
  same before and after every tool. The broker reports what the principal may do
  on each topic; write, delete or alter is reported in `sources` but does not stop
  the start, because a cluster without an authorizer allows every client
  everything. See [docs/kafka.md](../kafka.md).
- **Loki and Tempo.** Only GET requests to their query endpoints. The HTTP
  client refuses any other method or path before the request leaves, and
  follows no redirects, so credentials go nowhere else.

`incident-mcp check` runs the same checks and prints what passed, so an operator can
try credentials before giving the server to an agent. The `sources` tool returns the
same list to the agent.

Every tool call is written to the audit log before its result is returned. When the
log cannot be written, the result is withheld and the call fails.

## Consequences

- A team must create a read-only role before it can use the server. That is the
  intended cost: the role is created once, calmly, instead of being skipped during
  an incident.
- Full `pg_stat_activity` needs the `pg_monitor` role. Without it the server starts
  and says in `sources` that queries of other roles are hidden.
- Checks run once, at start. Privileges granted while the server runs are not seen
  until it restarts; the READ ONLY transaction still applies.
- A full disk under the audit log stops the tools, not only the log.
