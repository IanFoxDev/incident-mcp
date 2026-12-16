# Security

incident-mcp sits between an AI agent and production systems during an
incident. What it promises:

- **It cannot change the systems it reads.** It refuses to start when a
  PostgreSQL role could write, lock or signal ([docs/postgres.md](docs/postgres.md)),
  runs every query in a `READ ONLY` transaction with a timeout, and never runs
  SQL that the agent wrote. It refuses to start when a MongoDB user could
  write, kill operations or change the server ([docs/mongodb.md](docs/mongodb.md)),
  and its MongoDB client can only send read commands. Named queries are
  written by the operator and checked at start: one that writes, locks rows or
  runs JavaScript stops the start ([docs/named-queries.md](docs/named-queries.md)).
  Its Kafka client can only send read requests. For MongoDB and Kafka, a
  request that is not a read fails every later call. Its Loki and Tempo client
  can only send `GET` requests, to a fixed list of paths.
- **It masks before the agent sees.** Card numbers, emails, tokens, passwords
  and the keys you add are replaced in every result and error
  ([docs/masking.md](docs/masking.md)).
- **It records every call.** Who asked, with what arguments, how much came back
  and how much was masked, before the result is returned
  ([docs/serving.md](docs/serving.md)).

Still give it credentials that can only read what the tools need: the checks
are a second line, not the first.

Over HTTP it accepts only the tokens in its config and speaks plain HTTP: put
TLS in front of it. `/healthz` is the only path that needs no token.

Masking works on what values look like and what their keys are called. A
customer's name in a free-text log line is not masked; add a key or a pattern
for data of your own, and treat the audit log and the agent's transcript as you
treat the logs they were read from.

## Reporting

If you find a way through incident-mcp to change data, to read what the
configuration does not allow, or to get an unmasked card number, secret or
email past it, do not open a public issue. Report it privately through
[GitHub](https://github.com/IanFoxDev/incident-mcp/security/advisories/new), or
write to ianfoxdeveloper@gmail.com.

## Supported versions

Fixes go into the latest release only. Until 1.0 that is the latest `0.x` tag.
