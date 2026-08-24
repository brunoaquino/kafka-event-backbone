# ADR 0001 — JSON Schema in the repo, not a Confluent registry

- Status: Accepted
- Date: 2026-08-24
- Decider: Bruno Carvalho de Aquino

## Context

Two services need to agree on what an `OrderPlaced` event is. The usual
demo is to stand up Confluent Platform (or Confluent Cloud), enable Schema
Registry, compile Avro stubs, and call that "event-driven architecture".

That proves you can operate a platform. It does not prove the integration:
one topic, a versioned contract, a consumer that does not double-apply
at-least-once delivery.

## Options considered

1. **Avro + Confluent Schema Registry** — strong evolution rules, extra
   process, extra bill, and the contract lives off-repo unless you also
   export it. Easy to confuse "registry is up" with "services agree".
2. **Protobuf + registry** — same operational weight. Better if you
   already generate stubs for HTTP.
3. **JSON Schema as a file in this repository** — the contract is
   reviewable in the pull request. Both services validate the same file.
   A breaking change is a new topic (`*.v2`), not a silent overwrite.

## Decision

The published contract is `schema/order-placed.v1.json`. The topic name
carries the version: `orders.order-placed.v1`. Producer and consumer both
validate against that file.

Redpanda in Compose exists so a human can watch the same bytes on a Kafka
protocol port. It is not the proof. The tests are.

Producer `enable.idempotence` is enabled when talking to the broker. That
is not consumer idempotency. The inbox keyed by `event_id` is.

## Consequences

- Schema evolution is explicit: additive fields require a schema edit
  and a conversation. Breaking fields require `v2` and a new topic.
- There is no compatibility REST API. CI runs the same validator the
  services use.
- A production deployment that already pays for a registry can keep this
  file as the source and push it there. The inverse — registry first,
  no file — is how the contract disappears from code review.
