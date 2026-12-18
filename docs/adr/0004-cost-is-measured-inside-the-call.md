# 0004. What costs the most now is measured inside the call

Date: 2026-12-18. Status: accepted.

## Context

`incident_snapshot` shows what fails: lock chains, consumer lag, error groups. It
does not show what is slow. In the [agent runs](../agent-run.md) this cost two
of nine sessions: the agent read errors left in Loki by earlier incidents and
never called `pg_top_statements` or `mongo_top`, where the answer was.

Both servers count cost from a past moment: `pg_stat_statements` since its last
reset, `top` in MongoDB since the server started. A statement that became slow
five minutes ago is hidden behind a nightly report that ran for a month. The
snapshot needs the cost of the last few seconds, and that takes two readings.

There are two ways to get them:

- read in the background, every minute, and keep an hour of readings;
- read twice inside the call, a few seconds apart, as `kafka_lag` and
  `mongo_top` do.

## Decision

Two readings inside the call. The server keeps no history.

Over stdio the process lives as long as the agent's session, so a background
reader would have nothing to compare with at the first call, which is the one
that matters. It would also query production all day for an answer needed a few
times a month.

- The snapshot waits 3 seconds between readings, or half of `limits.timeout`
  when that is shorter. Sources wait at the same time, not one after another.
- A statement is compared with itself: its mean time in the window against its
  mean before the window, since the last reset. `slower_x` is the first divided
  by the second. It is left out when the statement had fewer than 10 calls
  before the window, because a mean of three calls says little.
- The readings leave out statements of the server's own role. Otherwise a quiet
  database would report the snapshot itself as its largest cost.

## Consequences

- The snapshot takes at least 3 seconds.
- `pg_stat_statements` counts a statement when it ends. One that has been
  running for a minute is not in the window; `pg_activity` shows it, and so do
  the long transactions of the snapshot.
- A statement that runs once a minute is usually missed by a 3 second window.
  `pg_top_statements` takes a longer one.
- "Before" is only as good as the statistics. After a fresh reset there is
  nothing to compare with. A statement that has been slow for weeks has a
  `slower_x` near 1, and only its share of the time gives it away.
- MongoDB's `top` has no statements, only collections, so there the snapshot
  shows where the time goes and not what got slower.
