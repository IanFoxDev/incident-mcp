# Named queries

The built-in tools read statistics views. Questions about your own data, such as
"what happened to order 123", need queries on your tables. You write them in the
configuration file; each becomes a tool the agent can call with params, and the
agent never writes SQL. Why: [ADR 0003](adr/0003-named-queries-are-checked-at-start.md).

```yaml
postgres:
  - name: orders
    url: postgres://incident_ro:${ORDERS_PG_PASSWORD}@db:5432/orders
    max_scan_rows: 100000          # default
    queries:
      - name: find_order
        description: >
          One order by its id, with its status, amount and when it changed.
          Use it first when a ticket names an order.
        sql: |
          SELECT id, status, amount, currency, created_at, updated_at
          FROM orders WHERE id = $1
        params:
          - name: order_id
            type: int
            description: the order id from the ticket
      - name: charges_by_psp_ref
        description: Charge attempts with a PSP reference, oldest first.
        sql: |
          SELECT order_id, attempt, status, amount, created_at
          FROM charges WHERE psp_ref = $1 ORDER BY created_at
        params:
          - name: psp_ref
            type: string
            pattern: '^ch_[A-Za-z0-9]{8,32}$'
```

`$1`, `$2` stand for the params in the order they are listed. Every param is
required.

| Type | JSON the agent sends | PostgreSQL types it may stand for |
|---|---|---|
| `string` | string, matched whole against `pattern` if set | text, varchar and others that are not below |
| `int` | whole number | smallint, integer, bigint, numeric |
| `number` | number | the above, real, double precision |
| `bool` | true or false | boolean |
| `uuid` | string | uuid |
| `time` | RFC 3339 string | timestamptz, timestamp, date |

A tool name must not start with `pg_`, `mongo_`, `kafka_`, `loki_`, `tempo_` or
`incident_`, and must be unique across all databases.

## Checked at start

Each query is prepared and planned with its params unknown; it is not run. The
server does not start when a query writes, locks rows, holds more than one
statement, reads a table its role cannot read, uses a param as another type
than declared, or reads a table of more than `max_scan_rows` rows whole. The
table size is the planner's estimate.

```
$ incident-mcp check
incident-mcp: postgres orders: query orders_by_email: the plan reads
public.orders (about 300000 rows) whole, more than max_scan_rows 100000: add
an index, narrow the query, or set allow_scan with the reason
```

When reading the whole table is fine, say why:

```yaml
        allow_scan: the table holds one day of rows and is truncated nightly
```

`check` then prints the scan and the reason as a note.

## At run time

The query runs in a READ ONLY transaction with `statement_timeout` set to the
call's limit, inside `SELECT * FROM (...) LIMIT` the row limit plus one, so the
server stops early and the answer says when there were more rows. bigint and
numeric values come back as strings, so no digit is lost. The result is masked
like every other: a column named `email` is hidden whatever it holds.

## MongoDB

A query is a find (`filter`, with `projection` and `sort` if needed) or an
aggregate (`pipeline`) on one collection. A value written `{$param: name}` is
replaced with the param.

```yaml
mongodb:
  - name: events
    uri: mongodb://incident_ro:${MONGO_PASSWORD}@db-1,db-2/?replicaSet=rs0&authSource=admin
    max_scan_docs: 100000          # default
    queries:
      - name: order_timeline
        description: Events of one order, oldest first.
        database: shop
        collection: order_events
        filter: {order_id: {$param: order_id}}
        projection: {_id: 0, type: 1, at: 1, status: 1}
        sort: {at: 1}
        params:
          - {name: order_id, type: int}
      - name: refunds_since
        description: Refunds per provider since a time.
        database: shop
        collection: order_events
        pipeline:
          - $match: {type: refund, at: {$gte: {$param: since}}}
          - $group: {_id: $provider, refunds: {$sum: 1}}
        params:
          - {name: since, type: time}
```

Params take the types of the PostgreSQL table above, plus `objectid`, a
24-character hex string. `uuid` becomes BSON binary subtype 4, `time` a BSON
date.

Checked at start, without running the query:

- no `$out`, `$merge`, `$where`, `$function`, `$accumulator` or `$changeStream`
  anywhere, nested pipelines included;
- every `$param` is declared and every declared param is used;
- the collection exists and the user may read it;
- `explain` of the query, with placeholder values, has no `COLLSCAN` on a
  collection over `max_scan_docs` documents (`estimatedDocumentCount`);
- `$lookup` and `$graphLookup` join on a field that starts an index of the
  other collection. A `$lookup` with only a sub-pipeline, and `$unionWith`,
  count as reading the other collection whole.

`allow_scan` with a reason lets a query read a large collection whole, as for
PostgreSQL. At run time the query asks for the row limit plus one document
(`limit` on a find, a final `$limit` on an aggregate) and stops at the call's
timeout. ObjectIDs come back as hex, dates as RFC 3339, `Decimal128` and
integers past 2^53 as strings.
