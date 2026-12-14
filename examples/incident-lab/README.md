# incident-lab

A small orders service that can be broken on purpose, with incident-mcp next to
it. Use it to see what an agent finds before pointing incident-mcp at real
systems, and to try changes to incident-mcp itself.

```
client -> orders-api -> PostgreSQL
              |
              +-> Kafka "orders" -> billing -> PostgreSQL, "psp"
                                       |
                                       +-> Kafka "orders.dlq" (orders it cannot read)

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
| PostgreSQL | 127.0.0.1:55433 (`LAB_PG_PORT`), user `postgres`, password `postgres` |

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
| `slow-query` | orders are looked up by email, which has no index | `pg_top_statements`, then `pg_explain`: `Seq Scan on orders` |
| `reset` | mends `lock` and `lag` | |

Then ask the agent what is wrong. `incident_snapshot` is the place it should
start; the response to `poison` has a `trace_id` to give it.

## Check it

`go test` in [e2e](e2e) runs each scenario and asks incident-mcp over HTTP, as
an agent would: the cause must be found, and the card number and email in the
poison message must not reach the client. It also checks that incident-mcp
refuses a PostgreSQL role that can insert. CI runs it on every change.

```sh
make lab lab-test lab-down    # from the repository root
```

## What it is not

The service is written to break: a card number in an event, no index on a
column it searches, a provider call that holds the consumer. Do not copy it.
