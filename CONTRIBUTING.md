# Contributing

## Running locally

You need Go 1.26 or later and Docker.

```sh
make check            # go vet, go test -race, golangci-lint (in Docker)
make test-pg PG=14    # the PostgreSQL tests against PostgreSQL 14 to 18
make test-mongo MONGO=6.0   # the MongoDB tests against MongoDB 6.0 to 8.0
make lab lab-test lab-down   # the incident lab and its end-to-end tests
```

Without a database or a broker the tests that need one are skipped, not failed,
so check the output if a run looks fast (`go test -v ./... | grep SKIP`):

| Variable | For |
|---|---|
| `INCIDENT_MCP_TEST_PG` | a superuser URL on a throwaway PostgreSQL with `pg_stat_statements`; `make test-pg` sets it |
| `INCIDENT_MCP_TEST_KAFKA` | a real broker; without it the Kafka tests run on an in-process fake |
| `INCIDENT_MCP_TEST_LOKI`, `INCIDENT_MCP_TEST_TEMPO`, `INCIDENT_MCP_TEST_OTLP` | live Loki and Tempo; without them the tests run on fakes built from real answers |
| `INCIDENT_MCP_TEST_MONGO` | a root URI on a throwaway MongoDB replica set with auth; `make test-mongo` sets it, with `INCIDENT_MCP_REQUIRE_MONGO` to fail instead of skip |
| `INCIDENT_MCP_LAB` | the end-to-end tests against the running lab |
| `INCIDENT_MCP_REQUIRE_DB` | fail instead of skip when `INCIDENT_MCP_TEST_PG` is missing; CI sets it |

## Where things are

| Path | What |
|---|---|
| `cmd/incident-mcp` | commands, stdio and HTTP serving, tokens |
| `internal/server` | registering tools: timeout, masking, cutting, the audit log; `incident_snapshot` |
| `internal/mask` | the masking rules |
| `internal/postgres`, `internal/mongodb`, `internal/kafka`, `internal/loki`, `internal/tempo` | the sources: start checks and tools |
| `internal/httpget` | the GET-only HTTP client for Loki and Tempo |
| `examples/incident-lab` | the lab: an orders service that breaks on request, and the end-to-end tests |
| `docs/adr` | decisions and why |

## Adding a tool

1. Register it with `server.Add` in its source's package. The wrapper masks,
   cuts and audits; do not do it again in the tool.
2. It must not be able to write, whatever the agent passes. If an argument
   reaches a query, explain in the pull request why it cannot change anything.
3. Write the description for the agent: what it returns and when to call it.
4. Test it against the real system in CI, and against something that must be
   masked. Add a line to `docs/tools.md`.

## Adding a source

1. Refuse to start when the credentials can write, and list every reason. When
   the system cannot say what the credentials may do, guard the client instead,
   as the Kafka and HTTP clients do.
2. Add what the source shows to `incident_snapshot` with `AddPart`.
3. Add it to the lab, with a scenario that breaks something it should find.

## Pull requests

- One logical change per pull request.
- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/).
- `make check` passes with the databases up, and `make lab-test` for changes to
  tools. Add a line to `CHANGELOG.md`.
