from __future__ import annotations

from typing import Literal

ClockRelation = Literal["EQUAL", "BEFORE", "AFTER", "CONCURRENT"]


def lamport_tick(local_clock: int) -> int:
    """Increment Lamport logical clock on a local event."""
    return local_clock + 1


def lamport_receive(local_clock: int, remote_clock: int) -> int:
    """Update Lamport logical clock on receiving a remote event."""
    return max(local_clock, remote_clock) + 1


def vc_increment(vc: dict[str, int], node_id: str) -> dict[str, int]:
    """Return a copy of the vector clock incremented for node_id."""
    updated = dict(vc)
    updated[node_id] = updated.get(node_id, 0) + 1
    return updated


def vc_merge(vc_a: dict[str, int], vc_b: dict[str, int]) -> dict[str, int]:
    """Component-wise maximum of two vector clocks."""
    merged = dict(vc_a)
    for node_id, count in vc_b.items():
        if count > merged.get(node_id, 0):
            merged[node_id] = count
    return merged


def vc_compare(vc_a: dict[str, int], vc_b: dict[str, int]) -> ClockRelation:
    """Compare two vector clocks to determine causal order or concurrency.

    Returns:
        - "EQUAL": identical clocks
        - "BEFORE": vc_a causally happened before vc_b (vc_a < vc_b)
        - "AFTER": vc_a causally happened after vc_b (vc_a > vc_b)
        - "CONCURRENT": neither dominates the other (concurrent updates)
    """
    keys = set(vc_a.keys()) | set(vc_b.keys())
    a_less = False
    b_less = False
    for k in keys:
        va = vc_a.get(k, 0)
        vb = vc_b.get(k, 0)
        if va < vb:
            a_less = True
        elif va > vb:
            b_less = True
        if a_less and b_less:
            return "CONCURRENT"
    if not a_less and not b_less:
        return "EQUAL"
    return "BEFORE" if a_less else "AFTER"
