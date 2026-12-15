# 0003. Named queries are written by the operator and checked at start

Date: 2026-12-15. Status: accepted.

## Context

[0002](0002-the-agent-writes-no-sql.md) keeps SQL away from the agent, so the
agent cannot answer "what happened to order 123": the answer is in application
tables, and the statistics views do not have it. During an incident this is
often the first question, and today a person answers it by pasting a query
from a wiki into psql on production.

Those queries are known in advance and few: find an order by any of its ids,
the attempts to charge it, its events. The person who knows the schema can
write them once.

## Decision

The operator writes named queries in the configuration file: a name, a
description for the agent, SQL with `$1`, `$2`, and a type for each param
(string, int, number, bool, uuid, time; strings may have a pattern). Each query
is its own MCP tool. The agent fills in the params and never sees or changes
the SQL.

At start, before the server answers anything, each query is prepared and its
plan is built with the params unknown (`plan_cache_mode = force_generic_plan`,
then `EXPLAIN EXECUTE` with NULLs). Nothing is run. The server refuses to start
when a query:

- does not begin with SELECT, WITH, VALUES or TABLE, or holds more than one
  statement;
- has a plan that writes (`ModifyTable`) or locks rows (`LockRows`);
- reads a table larger than `max_scan_rows` (100000 by default) whole, unless
  the query sets `allow_scan` to the reason, which `check` prints;
- uses a param as a type other than the declared one, or uses a different
  number of params than are declared;
- reads a table the role may not read.

At run time the query runs as every other query does: in a READ ONLY
transaction of a role that cannot write, with `statement_timeout` set to the
call's limit, wrapped in `SELECT * FROM (...) LIMIT n+1`, and its result is
masked.

MongoDB queries are a find or an aggregate in the same file, with
`{$param: name}` where a value goes. At start the server refuses stages and
operators that write or run JavaScript (`$out`, `$merge`, `$where`,
`$function`, `$accumulator`) and `$changeStream`, runs `explain` with
placeholder values and refuses a `COLLSCAN` on a collection over
`max_scan_docs`. A `$lookup` is checked itself, not through the plan: the
classic engine runs it after the plan, so `explain` does not show how it reads
the other collection. It must join on a field the other collection has an
index on.

## Consequences

- A typo or a missing index shows up when the server starts, in `check` or in
  CI, and not while someone waits for an answer.
- The check sees the generic plan. A param value with a skewed distribution can
  get a different plan at run time; the timeout bounds that case.
- A query that reads a large table whole can still be allowed, with a reason
  that stays next to it in the file.
- The tool list grows with each query. Past 20 named queries `check` says so:
  an agent picks among many similar tools less well.
