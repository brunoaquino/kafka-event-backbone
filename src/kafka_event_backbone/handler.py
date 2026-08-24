from __future__ import annotations

from collections.abc import Callable
from enum import Enum
from typing import Never

from kafka_event_backbone.contract import Event, parse_event
from kafka_event_backbone.inbox import ClaimResult, Inbox


class Outcome(Enum):
    APPLIED = "applied"
    DUPLICATE = "duplicate"


Apply = Callable[[Event], None]


def _assert_never(value: Never) -> None:
    raise RuntimeError(f"unhandled claim result: {value}")


class IdempotentHandler:
    """Validate, claim, apply, complete. A repeat event_id is a no-op.

    Claim happens before apply. If apply raises, the claim is released so
    at-least-once redelivery can retry. complete() is what makes the next
    delivery a duplicate.
    """

    def __init__(self, inbox: Inbox, apply: Apply) -> None:
        self._inbox = inbox
        self._apply = apply
        self.applied = 0
        self.duplicates = 0

    def handle(self, raw: object) -> Outcome:
        event = parse_event(raw)
        claim = self._inbox.claim(event.event_id)
        match claim:
            case ClaimResult.DUPLICATE:
                self.duplicates += 1
                return Outcome.DUPLICATE
            case ClaimResult.CLAIMED:
                try:
                    self._apply(event)
                except Exception:
                    self._inbox.release(event.event_id)
                    raise
                self._inbox.complete(event.event_id)
                self.applied += 1
                return Outcome.APPLIED
            case _:
                _assert_never(claim)
