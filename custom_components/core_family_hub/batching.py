"""Dependency-free queue helpers for companion state synchronization."""

from __future__ import annotations

from random import uniform
import re
from typing import TypeVar


T = TypeVar("T")

def selection_ids(value: object) -> frozenset[str] | None:
    """Distinguish an empty household selection from a malformed response."""
    if not isinstance(value, list) or not all(
        isinstance(item, str) and len(item) <= 255 and re.fullmatch(r"[a-z0-9_]+\.[a-z0-9_]+", item)
        for item in value
    ):
        return None
    return frozenset(value)


def state_batch_delay(batch_seconds: float, failures: int, retry_cap: float) -> float:
    """Use the normal cadence until an upload fails, then back off with jitter."""
    if failures == 0:
        return batch_seconds
    ceiling = min(retry_cap, max(5, batch_seconds) * 2 ** min(failures, 6))
    return uniform(0.75 * ceiling, ceiling)


def take_pending_batch(pending: dict[str, T], limit: int) -> list[T]:
    """Remove and return at most ``limit`` values while preserving newer work."""
    keys = list(pending)[:limit]
    return [pending.pop(key) for key in keys]
