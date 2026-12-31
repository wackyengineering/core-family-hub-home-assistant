"""Dependency-free queue helpers for companion state synchronization."""

from __future__ import annotations

from random import uniform
import re
from typing import TypeVar


T = TypeVar("T")

# Never slow down alerts, even if the server has not seen a device class
# change yet. These include CORE's home safety indicators.
ALERT_CLASSES = frozenset({
    "carbon_monoxide", "gas", "moisture", "problem", "safety", "smoke", "tamper",
})


def fast_binary_sensor_ids(value: object) -> frozenset[str] | None:
    """An absent or malformed selection keeps all binary sensors fast."""
    if not isinstance(value, list) or not all(
        isinstance(item, str) and len(item) <= 255 and re.fullmatch(r"binary_sensor\.[a-z0-9_]+", item)
        for item in value
    ):
        return None
    return frozenset(value)


def should_batch_binary_sensor(
    entity_id: str, device_class: object, fast_ids: frozenset[str] | None,
) -> bool:
    """Only coalesce ordinary binary sensors not selected by the household."""
    return (
        fast_ids is not None
        and entity_id not in fast_ids
        and str(device_class).strip().lower() not in ALERT_CLASSES
    )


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
