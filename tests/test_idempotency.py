from __future__ import annotations

import pytest

from kafka_event_backbone.contract import Event, SchemaError
from kafka_event_backbone.handler import IdempotentHandler, Outcome
from kafka_event_backbone.inbox import InMemoryInbox

from conftest import order_placed


def test_same_event_id_is_applied_once() -> None:
    applied: list[str] = []
    handler = IdempotentHandler(InMemoryInbox(), lambda event: applied.append(event.event_id))

    first = handler.handle(order_placed())
    second = handler.handle(order_placed())

    assert first is Outcome.APPLIED
    assert second is Outcome.DUPLICATE
    assert applied == ["11111111-1111-4111-8111-111111111111"]
    assert handler.applied == 1
    assert handler.duplicates == 1


def test_distinct_event_ids_are_both_applied() -> None:
    applied: list[str] = []
    handler = IdempotentHandler(InMemoryInbox(), lambda event: applied.append(event.event_id))

    handler.handle(order_placed(event_id="11111111-1111-4111-8111-111111111111"))
    handler.handle(order_placed(event_id="22222222-2222-4222-8222-222222222222", order_id="ord-2"))

    assert applied == [
        "11111111-1111-4111-8111-111111111111",
        "22222222-2222-4222-8222-222222222222",
    ]
    assert handler.applied == 2
    assert handler.duplicates == 0


def test_failed_apply_releases_claim_so_retry_works() -> None:
    calls = {"n": 0}

    def flaky(event: Event) -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("warehouse timeout")

    handler = IdempotentHandler(InMemoryInbox(), flaky)
    raw = order_placed()

    with pytest.raises(RuntimeError, match="warehouse timeout"):
        handler.handle(raw)

    assert handler.handle(raw) is Outcome.APPLIED
    assert calls["n"] == 2
    assert handler.applied == 1
    assert handler.handle(raw) is Outcome.DUPLICATE


def test_invalid_payload_never_reaches_apply() -> None:
    applied: list[str] = []
    handler = IdempotentHandler(InMemoryInbox(), lambda event: applied.append(event.event_id))
    raw = order_placed()
    del raw["event_id"]

    with pytest.raises(SchemaError):
        handler.handle(raw)

    assert applied == []
    assert handler.applied == 0
