# Changelog

All notable changes are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- `pg_top_statements` takes `window_seconds`: the statements that ran between
  two readings, and how many times slower than before each is (`slower_x`).
- `incident_snapshot` shows the PostgreSQL statements that take the most time
  right now (`costly`). It takes at least 3 seconds because of that.
- `busy_sessions` in windowed statements: how many sessions on average did
  nothing but the statement. On PostgreSQL 17 and later, `first_seen`, and no
  `slower_x` for a statement first counted less than 10 minutes before the
  window.
- For MongoDB, `incident_snapshot` shows the 5 busiest collections over the
  same sample (`busy`) and the collections that running operations read whole
  (`collscans`).

### Changed

- The lab's `slow-query` scenario runs for a minute instead of one burst.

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

[Unreleased]: https://github.com/IanFoxDev/incident-mcp/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/IanFoxDev/incident-mcp/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/IanFoxDev/incident-mcp/releases/tag/v0.1.0
