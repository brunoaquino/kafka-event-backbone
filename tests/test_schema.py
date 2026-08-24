from __future__ import annotations

import pytest

from kafka_event_backbone.contract import SchemaError, parse_event

from conftest import order_placed


def test_valid_event_parses() -> None:
    event = parse_event(order_placed())
    assert event.event_id == "11111111-1111-4111-8111-111111111111"
    assert event.payload.order_id == "ord-1"
    assert event.payload.total_cents == 1990
    assert event.payload.lines[0].sku == "SKU-1"


def test_missing_event_id_is_rejected() -> None:
    raw = order_placed()
    del raw["event_id"]
    with pytest.raises(SchemaError):
        parse_event(raw)


def test_wrong_event_type_is_rejected() -> None:
    raw = order_placed()
    raw["event_type"] = "OrderPaid"
    with pytest.raises(SchemaError):
        parse_event(raw)


def test_string_total_is_rejected() -> None:
    raw = order_placed()
    raw["payload"]["total_cents"] = "1990"
    with pytest.raises(SchemaError):
        parse_event(raw)


def test_empty_lines_are_rejected() -> None:
    raw = order_placed()
    raw["payload"]["lines"] = []
    with pytest.raises(SchemaError):
        parse_event(raw)


def test_unknown_field_is_rejected() -> None:
    raw = order_placed()
    raw["trace_id"] = "should-not-be-here"
    with pytest.raises(SchemaError):
        parse_event(raw)


def test_invalid_currency_is_rejected() -> None:
    raw = order_placed()
    raw["payload"]["currency"] = "brl"
    with pytest.raises(SchemaError):
        parse_event(raw)


def test_invalid_uuid_is_rejected() -> None:
    raw = order_placed(event_id="not-a-uuid")
    with pytest.raises(SchemaError):
        parse_event(raw)
