"""Which consumed messages this instance may apply, and which offsets to commit for them.

A revoke can arrive while a batch is being drained, so a batch may hold messages from a
partition that now belongs to another instance. Applying those would make two writers for the
same documents (implementation_plan.md decision #2), so they are dropped and not committed.
Works on anything with topic()/partition()/offset(), so it is testable without Kafka.
"""

from collections.abc import Iterable


def owned(messages: list, assigned: Iterable[tuple[str, int]]) -> list:
    keep = set(assigned)
    return [m for m in messages if (m.topic(), m.partition()) in keep]


def next_offsets(messages: list) -> dict[tuple[str, int], int]:
    """Per (topic, partition): one past the highest offset applied, i.e. what to commit."""
    positions: dict[tuple[str, int], int] = {}
    for m in messages:
        key = (m.topic(), m.partition())
        positions[key] = max(positions.get(key, 0), m.offset() + 1)
    return positions


def behind_retention(committed: int, low_watermark: int) -> bool:
    """True if the committed offset points at events Kafka has already deleted. A negative
    committed offset means the group has none yet and starts from the beginning instead."""
    return 0 <= committed < low_watermark
