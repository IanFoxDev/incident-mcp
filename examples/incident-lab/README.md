# incident-lab

A small orders service that can be broken on purpose, with incident-mcp next to
it. Use it to see what an agent finds before pointing incident-mcp at real
systems, and to try changes to incident-mcp itself.

```
client -> orders-api -> PostgreSQL "orders"
              |
              +-> Kafka "orders" -> billing -> PostgreSQL "charges", "psp"
                                       |
                                       +-> Kafka "orders.dlq" (orders it cannot read)

both services -> MongoDB "order_events" (one event per thing that happens)

both services -> Loki (logs with trace_id), Tempo (spans; the trace context
                 travels from orders-api to billing in Kafka headers)
```

## Start

```sh
docker compose up -d --build --wait
```

| What | Where |
|---|---|
| orders-api | http://127.0.0.1:58081 (`LAB_API_PORT`) |
| incident-mcp | http://127.0.0.1:58080/mcp (`LAB_MCP_PORT`), token `lab-token-0123456789abcdef0123456789` (`LAB_TOKEN`) |
| incident-mcp, logs as templates | http://127.0.0.1:58082/mcp (`LAB_TEMPLATE_PORT`), same token: only Loki, with `text: template` ([incident-mcp-template.yaml](incident-mcp-template.yaml)) |
| PostgreSQL | 127.0.0.1:55433 (`LAB_PG_PORT`), user `postgres`, password `postgres` |
| MongoDB | inside the network only, user `root`, password `root` |

Connect Claude Code to it:

```sh
claude mcp add --transport http incident-lab http://127.0.0.1:58080/mcp \
  --header "Authorization: Bearer lab-token-0123456789abcdef0123456789"
```

## Break it

```sh
curl -X POST localhost:58081/_lab/scenario/lock
```

| Scenario | What breaks | Where the cause shows |
|---|---|---|
| `lock` | a request updates order 1 and never commits; two more updates of it wait | `pg_blocking`: the head of the chain is `idle in transaction`, from `orders-api` |
| `lag` | the payment provider answers in 1.5 s; 60 orders arrive at once | `kafka_lag`: group `billing` behind and consuming under 1 a second; `logs_errors`: `psp call failed: timeout after <n>ms` |
| `poison` | an order with `"amount_cents": "twelve"` and a card number in it | `kafka_peek orders.dlq`: the message with the reason in a header, card and email masked; `trace_get`: the span in billing that failed |
| `slow-query` | for a minute, orders are looked up by email, which has no index | `incident_snapshot`: the lookup is first in `costly`; `pg_explain` by its `query_id`: `Seq Scan on orders` |
| `double-charge` | the publish of an order times out and is retried; billing charges the order once per message | `find_order`: two succeeded charges with different PSP references; `order_timeline`: two `charge_succeeded` events; `logs_query` by the `trace_id` in the response: `publish timed out, retrying` |
| `mongo-scan` | for a minute, order events are looked up by `psp_ref`, which has no index | `incident_snapshot`: `shop.order_events` in `collscans` and first in `busy`; `mongo_ops`: `COLLSCAN` on `shop.order_events` from `orders-api`, the filter as `{"psp_ref": "?"}`; `mongo_indexes`: no index on `psp_ref` |
| `declined` | three orders paid with an expired card; billing logs `charge declined for Maria Lopez: card expired` with the cardholder in a field too | `logs_errors`: one line per cardholder. On port 58082: one group, `charge declined for <w> <w>: card expired`, the field as `"cardholder": "<v>"`, `order_id` and `decline_code` kept |
| `reset` | mends `lock`, `lag`, `slow-query` and `mongo-scan` | |

`find_order` and `order_timeline` are [named queries](../../docs/named-queries.md)
in [incident-mcp.yaml](incident-mcp.yaml): the lab's operator wrote them, the
agent fills in the id. There is no lookup by email among them on purpose:
`customer_email` has no index, and incident-mcp refuses to start with a query
that reads 300k rows whole.

Then ask the agent what is wrong. `incident_snapshot` is the place it should
start; the response to `poison` has a `trace_id` to give it.

## Check it

`go test` in [e2e](e2e) runs each scenario and asks incident-mcp over HTTP, as
an agent would: the cause must be found, and the card number and email in the
poison message must not reach the client, and the cardholder names of
`declined` must not leave the template server. It also checks that incident-mcp
refuses a PostgreSQL role that can insert and a named query that reads
`orders` whole. CI runs it on every change.

```sh
make lab lab-test lab-down    # from the repository root
```

[docs/agent-run.md](../../docs/agent-run.md) is a run of Claude Code against
these scenarios with only the question "what is broken": what it found, what it
missed and why.

## What it is not

The service is written to break: a card number in an event, a name in a log
message, no index on a
column it searches, a provider call that holds the consumer, a charge recorded
without asking whether the order was charged already. Do not copy it.
