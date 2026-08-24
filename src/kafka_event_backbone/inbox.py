from __future__ import annotations

from enum import Enum
from typing import Protocol, runtime_checkable


class ClaimResult(Enum):
    CLAIMED = "claimed"
    DUPLICATE = "duplicate"


@runtime_checkable
class Inbox(Protocol):
    def claim(self, event_id: str) -> ClaimResult:
        """Reserve event_id. DUPLICATE means it was already claimed or completed."""

    def complete(self, event_id: str) -> None:
        """Mark a claimed id as processed. A later claim is a duplicate."""

    def release(self, event_id: str) -> None:
        """Drop a claim after a failed apply so the next delivery can retry."""


class InMemoryInbox:
    """Process-local inbox. A production store is a unique key in the same
    transaction as the side effect (or a two-phase status on that key).
    """

    def __init__(self) -> None:
        self._claimed: set[str] = set()
        self._done: set[str] = set()

    def claim(self, event_id: str) -> ClaimResult:
        if event_id in self._claimed or event_id in self._done:
            return ClaimResult.DUPLICATE
        self._claimed.add(event_id)
        return ClaimResult.CLAIMED

    def complete(self, event_id: str) -> None:
        self._claimed.discard(event_id)
        self._done.add(event_id)

    def release(self, event_id: str) -> None:
        self._claimed.discard(event_id)

    def seen(self, event_id: str) -> bool:
        return event_id in self._done
