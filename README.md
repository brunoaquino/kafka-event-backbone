# kafka-event-backbone

Two services, one topic, a schema, an idempotent consumer.
Integration — not "we stood up Confluent".

`orders` publishes `OrderPlaced`. `fulfillment` consumes it. Both validate
`schema/order-placed.v1.json`. A repeated `event_id` is a no-op. That is
the whole proof.

Author: **Bruno Carvalho de Aquino** — Solutions Architect & Head of Architecture.

## Problem

Kafka is often shown as a platform screenshot: brokers, Schema Registry,
Control Center, three connectors, a "hello world" topic. Recruiters have
seen that slide. It does not answer the questions that fail in production:

- What is the contract between the two services?
- What happens when the consumer sees the same event twice?
- What is a breaking change, and where does it go?

At-least-once delivery is the default. If fulfillment increments stock,
charges a card, or opens a ticket on every record, a rebalance becomes
an incident. Producer `enable.idempotence` does not fix that. It only
stops the producer from writing the same *record* twice on a retry.

## Constraints

- One topic: `orders.order-placed.v1`. Version lives in the name.
- One schema file in this repository. Avro plus a registry is allowed
  later; it is not the demo. See the [ADR](docs/adr/0001-json-schema-not-confluent-registry.md).
- Consumer idempotency is an **inbox** keyed by `event_id`: claim, apply,
  complete. A failed apply releases the claim so the next delivery retries.
- Tests do not need a broker. Compose is for a human who wants to watch
  the Kafka protocol, not for CI theatre.
- Compose runs [Redpanda](https://redpanda.com) (Kafka API, one process,
  no ZooKeeper). Apache Kafka works the same: same topic, same JSON,
  same group id.
- Python 3.11+. `jsonschema` is the only runtime dependency. The broker
  client is an extra.

## Shape

```mermaid
flowchart LR
  subgraph orders
    P[place order]
  end
  subgraph contract
    S[order-placed.v1.json]
    T[orders.order-placed.v1]
  end
  subgraph fulfillment
    V[validate]
    I[inbox claim]
    L[ledger]
  end
  P -->|validate + publish| T
  S -.-> P
  S -.-> V
  T --> V --> I -->|first time| L
  I -->|same event_id| D[no-op]
```

```
orders          Publisher + CLI   builds envelope, validates, publishes
fulfillment     Ledger + CLI      validates, inbox, one row per event_id
schema/         JSON Schema       the contract both sides load
topic           InMemory / Kafka  same name, same bytes
```

Producer and consumer share the file. They do not share a database.
They do not share a class hierarchy. They share a topic and a schema.

## Producer idempotence is not consumer idempotency

| Control | What it stops | What it does not stop |
|---|---|---|
| `enable.idempotence=true` on the producer | Duplicate *writes* from a retried produce | A consumer handling the same `event_id` after a crash or rebalance |
| Inbox on `event_id` | Duplicate *side effects* | A producer that mints a new id for the same business command |

If the business command must be unique (`order_id`), that is a second
key, on the producer, before publish. This lab proves the consumer key.

## What the tests prove

```bash
python -m pip install -e ".[dev]"
pytest
```

- A payload that drops `event_id`, changes the type, or sends
  `total_cents` as a string is rejected. Extra fields are rejected.
- The same envelope delivered twice applies once.
- Two different `event_id`s apply twice.
- A failed apply releases the claim; the retry applies; a third delivery
  is a duplicate.
- `orders` and `fulfillment` talk through one in-memory topic with the
  production name. Two publishes, one ledger row.

No broker. No registry. No invented throughput number.

## Broker (optional)

```bash
docker compose up -d
python -m pip install -e ".[dev,broker]"

# terminal 1
fulfillment-consume

# terminal 2 — same event_id twice
./scripts/replay-duplicate.sh
```

You should see one `applied` and one `duplicate`. Offset commit happens
after a successful handle, including duplicates. A schema error is not
committed: a poison pill parks the partition. Silent skip is how bad
events become "data".

Host clients use `localhost:19092`. That is Redpanda's advertised
external listener, not Confluent Cloud.

Swap the image for Apache Kafka or Bitnami if your platform standard
forbids Redpanda. Do not change the topic name or the schema file to do
it.

## What this does not catch

- **Exactly-once across processes.** The inbox and the ledger must share
  a transaction (or a two-phase status on the same unique key) in
  production. The in-memory store is the algorithm, not the durability.
- **Producer-side command idempotency.** Two `event_id`s for one order
  are two events.
- **Ordering across partitions.** This topic has one partition in
  Compose. Keys are `event_id`. Order-level sequence needs `order_id`
  as the key and a single partitioner story.
- **Schema compatibility as a hosted API.** There is no REST subject.
  The pull request *is* the compatibility check.
- **Outbox.** `orders` publishes after the command is accepted in
  memory. A crash between a real database commit and the produce is a
  different pattern.

## What I would not do

- I would not stand up Confluent Platform to prove two services can talk.
- I would not treat Schema Registry as a substitute for a file in git.
- I would not compact the topic and call that an inbox. Compaction is
  last-write-wins, not "apply once".
- I would not bump a field in place and keep `.v1` on the topic.
- I would not auto-commit offsets and hope the handler is fast.

## Layout

```
schema/order-placed.v1.json
src/kafka_event_backbone/contract.py
src/kafka_event_backbone/handler.py      claim → apply → complete
src/kafka_event_backbone/orders/         producer service
src/kafka_event_backbone/fulfillment/    consumer service
docker-compose.yml                       Redpanda, Kafka protocol
docs/adr/0001-json-schema-not-confluent-registry.md
tests/test_idempotency.py
tests/test_integration.py
```

## License

Apache License 2.0. See [LICENSE](LICENSE).
