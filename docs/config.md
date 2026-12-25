# Configuration

One YAML file, given with `-config` or `$INCIDENT_MCP_CONFIG`. Unknown keys are
an error. `${NAME}` is replaced with the environment variable `NAME`; an unset
variable is an error, so a password never turns into an empty string in the
middle of a URL.

`incident-mcp check -config FILE` loads the file, connects to every source, runs
the start checks and prints what passed, without serving.

```yaml
postgres:
  - name: orders                        # what the agent passes as source
    url: postgres://incident_ro:${ORDERS_PG_PASSWORD}@db:5432/orders
    max_scan_rows: 100000               # largest table a query may read whole; the default
    queries:                            # tools you write, see named-queries.md
      - name: find_order
        description: One order by id, with its status and amount.
        sql: SELECT id, status, amount, updated_at FROM orders WHERE id = $1
        params:
          - {name: order_id, type: int}

kafka:
  - name: events
    brokers: [kafka-1:9092, kafka-2:9092]
    tls: true                           # checked against the system's roots
    sasl:
      mechanism: SCRAM-SHA-512          # PLAIN, SCRAM-SHA-256, SCRAM-SHA-512
      username: incident-ro
      password: ${KAFKA_PASSWORD}
    peek: ["*.dlq"]                     # topics kafka_peek may read; off without

mongodb:
  - name: carts
    uri: mongodb://incident_ro:${CARTS_MONGO_PASSWORD}@db-1,db-2/?replicaSet=rs0&authSource=admin
    max_scan_docs: 100000               # largest collection a query may read whole; the default
    queries:
      - name: cart_events
        description: Events of one cart, oldest first.
        database: shop
        collection: cart_events
        filter: {cart_id: {$param: cart_id}}
        sort: {at: 1}
        params:
          - {name: cart_id, type: objectid}

loki:
  - name: logs
    url: http://loki:3100               # a path is kept: https://gateway/loki
    tenant: prod                        # X-Scope-OrgID
    bearer_token: ${LOKI_TOKEN}         # or username and password
    selector: '{service_name=~".+"}'    # streams searched by trace id; this is the default
    text: full                          # or template: lines leave as their shape, see logs-and-traces.md

tempo:
  - name: traces
    url: http://tempo:3200

masking:                                # added to the built-in rules, which stay on
  keys: [customer_ref]
  patterns:
    - name: account
      regexp: '\bACC-\d{8}\b'

limits:                                 # the defaults
  rows: 50                              # rows, messages or lines per result
  bytes: 32768                          # bytes of JSON per result
  text: 2048                            # bytes of one string, cut after masking
  timeout: 10s                          # one tool call, its queries included
  window: 1h                            # the longest time range of a log search

audit:
  file: /var/log/incident-mcp/calls.jsonl   # stderr when left out

http:                                   # only for serve -http
  listen: ":8080"
  tokens:
    - name: oncall-anna                 # the client in the audit log
      token: ${TOKEN_ONCALL_ANNA}       # 32 characters or more
```

Source names are lower case letters, digits, `-` and `_`, and unique across all
kinds. Any section can be left out; a server with no sources still serves
`sources`.

More on each part: [postgres.md](postgres.md) for the role to create,
[named-queries.md](named-queries.md) for queries on your own tables,
[mongodb.md](mongodb.md) for the MongoDB user,
[kafka.md](kafka.md) for ACLs, [logs-and-traces.md](logs-and-traces.md),
[masking.md](masking.md), [serving.md](serving.md).
