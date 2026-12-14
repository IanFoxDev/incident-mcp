# Kafka

The server reads topic metadata, offsets, consumer groups and, for the topics
the configuration lists, messages. It never joins a consumer group and never
commits an offset. Tested against Apache Kafka 4.3 in CI and against franz-go's
in-memory cluster in every test run.

## Configuration

```yaml
kafka:
  - name: events
    brokers: [kafka-1:9092, kafka-2:9092]
    tls: true
    sasl:
      mechanism: SCRAM-SHA-512    # or PLAIN, SCRAM-SHA-256
      username: incident-ro
      password: ${KAFKA_PASSWORD}
    # Topics kafka_peek may read. Without this list kafka_peek is off.
    peek: ["*.dlq", "payments.dead-letter"]
```

Message bodies are where personal data lives, so reading them is opted into per
topic: dead letter topics are the usual answer, because the question there is
"what does the broken message look like".

## ACLs

Give the principal only describe and read:

```sh
kafka-acls.sh --bootstrap-server kafka-1:9092 --add --allow-principal User:incident-ro \
  --operation Describe --cluster
kafka-acls.sh --bootstrap-server kafka-1:9092 --add --allow-principal User:incident-ro \
  --operation Describe --topic '*' --operation Describe --group '*'
kafka-acls.sh --bootstrap-server kafka-1:9092 --add --allow-principal User:incident-ro \
  --operation Read --topic '*.dlq' --resource-pattern-type literal
```

Without Read on any group the principal cannot join a group or commit offsets,
even by mistake. `--topic '*.dlq'` above is a literal name; use
`--resource-pattern-type prefixed` with your naming, or one line per topic.

## What is checked at start

- **The broker is reachable** and returns its metadata; otherwise the start fails.
- **What the principal may do.** The broker reports the operations the principal
  has on each topic. When it may write, delete or alter any topic, `sources` says
  so and names them. This is a note, not a refusal: a cluster without an
  authorizer allows every client everything, which is common inside a private
  network, and refusing would leave the server unusable there.
- **What the server sends.** Every request the client writes to a broker is
  watched. The allowed ones are connecting and authenticating, Metadata,
  DescribeCluster, ListOffsets, Fetch, FindCoordinator, DescribeGroups,
  ConsumerGroupDescribe, ListGroups and OffsetFetch. If any other request is ever
  sent, through a bug here or in the client library, every later call to that
  cluster fails. Client metrics (KIP-714), which franz-go pushes to the broker by
  default, are turned off for this reason.

A test runs every tool and checks that the list of groups and every committed
offset are the same before and after.

## Tools

All tools take `source`, the name from the configuration, which may be left out
when there is one cluster.

| Tool | Answers |
|---|---|
| `kafka_topics` | Is the cluster healthy. Topics matching a glob with partitions, replication factor, under-replicated and leaderless partitions, and how many messages each holds. Internal topics only when the pattern asks for them, as `__*`. |
| `kafka_lag` | Is a consumer falling behind. Lag measured twice, `window_seconds` apart (5 by default, at most half the call timeout): lag, how it changed, how fast the group consumes and how fast its topics grow. With `group`, each partition and the member that has it. |
| `kafka_peek` | What do the broken messages look like. The newest messages of a listed topic: partition, offset, time, key, headers and body. JSON bodies stay JSON with keys such as `card_number` masked; other bodies are masked as text. |

Lag growing while `consumed_per_second` is 0 means the group stopped. Lag
growing with `consumed_per_second` above 0 means it is slower than the producers.

## Limits

- `kafka_peek` reads each partition from `limit` messages before its end and
  stops when every partition is read or a poll brings nothing for a second, which
  happens at transaction markers and compacted offsets.
- A body larger than four times `limits.text` is cut before it is decoded, so it
  is masked as text, not as JSON.
- A partition the group has never committed to counts as lagging by everything
  it holds while a member has it, and is not seen at all while the group has no
  members: Kafka knows a group's partitions only from its members and commits.
