# Changelog

All notable changes are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.4.2] - 2026-12-26

### Fixed

- Error groups are named after the unescaped message of a JSON or logfmt line.
  With `text: template`, a quoted value in a JSON message, such as
  `not a number: \"twelve\"`, stayed in the group name; now it is `<s>`.

## [0.4.1] - 2026-12-25

### Fixed

- Tool results reach the agent without HTML escapes: `<n>`, `<w>` and `&` arrive
  as written, not as `\u003cn\u003e`. Structured content is unchanged.

## [0.4.0] - 2026-12-25

### Added

- A Loki store can be set to `text: template`: lines leave the server as their
  shape. Field values and labels become `<v>` unless their key is kept (time,
  level, service, codes, `*_id` and `keep_keys`); messages keep their words
  except quoted strings and capitalized words (`allow_words` keeps some).
  Queries to such a store may only have line filters. The default stays
  `text: full`. See ADR 0005.
- Lab: a `declined` scenario that logs the cardholder's name, and a second
  server on port 58082 that reads the same Loki with `text: template`. The e2e
  test checks that no name leaves it.

### Changed

- The descriptions of `incident_snapshot` and `pg_top_statements` say what a
  recent `first_seen` means: the statement is new, or its statistics were
  reset.

## [0.3.0] - 2026-12-24

### Added

- `incident_snapshot` shows what is slow, not only what fails. For PostgreSQL,
  `costly`: the 5 statements that took the most time over a 3 second sample,
  with `busy_sessions` (how many sessions did nothing else) and `slower_x`
  (the mean now against the statement's own past). For MongoDB, `busy`: the 5
  busiest collections over the same sample, and `collscans`: the collections
  that running operations read whole. See ADR 0004.
- `pg_top_statements` takes `window_seconds`: only the statements that ran
  between two readings, with `busy_sessions` and `slower_x`.
- On PostgreSQL 17 and later, windowed statements carry `first_seen`, and
  `slower_x` is left out for a statement first counted less than 10 minutes
  before the sample: its past would be the incident itself.
- A second agent run against the lab in `docs/agent-run.md`: 6 of 7 sessions
  in a row found the cause, against 5 of 7 before; `slow-query` was found in a
  separate run after `busy_sessions` was added.

### Changed

- `incident_snapshot` takes at least 3 seconds, or half of `limits.timeout`
  when that is shorter, because of the sample. Sources still wait at the same
  time.
- The lab's `slow-query` scenario runs for a minute instead of one burst, so
  it is still going when the agent looks.

## [0.2.0] - 2026-12-16

### Added

- MongoDB as a source: a user that can write, kill operations or change the
  server is refused at start, and the client can send only read commands.
- MongoDB tools: `mongo_ops`, `mongo_top`, `mongo_replication`,
  `mongo_indexes`, and MongoDB in `incident_snapshot`.
- Named queries for PostgreSQL: SQL the operator writes in the configuration,
  each a tool with typed params. At start every query is planned without
  running it; one that writes, locks rows or reads a table over `max_scan_rows`
  whole stops the start unless it sets `allow_scan` with the reason.
- Named queries for MongoDB: a find or an aggregate with `{$param: name}`
  values. At start each is explained; a query that writes, runs JavaScript,
  scans a collection over `max_scan_docs` or joins without an index stops the
  start unless it sets `allow_scan`.
- The lab has MongoDB with order events, a `charges` table, the named queries
  `find_order` and `order_timeline`, and two scenarios: `double-charge` and
  `mongo-scan`.

### Fixed

- The lab's billing committed offsets of orders it had fetched but not yet
  charged.

## [0.1.0] - 2026-12-14

### Added

- `sources` and `incident_snapshot`, which reads every configured source at once.
- PostgreSQL: `pg_activity`, `pg_blocking`, `pg_top_statements`, `pg_explain`;
  a role that can write is refused at start.
- Kafka: `kafka_topics`, `kafka_lag`, `kafka_peek` for the topics the config
  lists; the client can send only read requests.
- Loki and Tempo: `logs_errors`, `logs_query`, `trace_get`, over a GET-only client.
- Masking of card numbers, emails, tokens and secrets in every result, with
  keys and patterns of your own.
- An audit log of every call with the client and the agent.
- stdio, and streamable HTTP with a bearer token per client.
- The incident lab: an orders service that breaks in four ways, with
  end-to-end tests through MCP.

[Unreleased]: https://github.com/IanFoxDev/incident-mcp/compare/v0.4.2...HEAD
[0.4.2]: https://github.com/IanFoxDev/incident-mcp/compare/v0.4.1...v0.4.2
[0.4.1]: https://github.com/IanFoxDev/incident-mcp/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/IanFoxDev/incident-mcp/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/IanFoxDev/incident-mcp/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/IanFoxDev/incident-mcp/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/IanFoxDev/incident-mcp/releases/tag/v0.1.0
