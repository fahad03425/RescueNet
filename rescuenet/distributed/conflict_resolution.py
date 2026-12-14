from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from rescuenet.distributed.clocks import ClockRelation, vc_compare

SOS_STATUS_ORDER = {"OPEN": 0, "IN_PROGRESS": 1, "RESOLVED": 2}
PRIORITY_ORDER = {"LOW": 0, "MEDIUM": 1, "HIGH": 2, "CRITICAL": 3}


@dataclass
class ResolutionDecision:
    apply_update: bool
    is_conflict: bool
    relation: ClockRelation
    policy_name: str
    resolved_fields: dict[str, Any]


class ConflictResolver:
    """Entity-specific conflict detection and reconciliation using Vector Clocks (Section 16)."""

    @staticmethod
    def resolve_sos_status(
        existing_vc: dict[str, int],
        incoming_vc: dict[str, int],
        existing_status: str,
        incoming_status: str,
        existing_priority: str,
        incoming_priority: str | None,
    ) -> ResolutionDecision:
        rel = vc_compare(incoming_vc, existing_vc)
        if rel == "AFTER":
            return ResolutionDecision(
                apply_update=True,
                is_conflict=False,
                relation=rel,
                policy_name="causal_sos_transition",
                resolved_fields={
                    "status": incoming_status,
                    "priority": incoming_priority or existing_priority,
                },
            )
        if rel in ("BEFORE", "EQUAL"):
            return ResolutionDecision(
                apply_update=False,
                is_conflict=False,
                relation=rel,
                policy_name="ignore_stale_sos_transition",
                resolved_fields={},
            )
        # CONCURRENT: monotonically advance status and preserve higher emergency priority
        chosen_status = (
            incoming_status
            if SOS_STATUS_ORDER.get(incoming_status, 0) >= SOS_STATUS_ORDER.get(existing_status, 0)
            else existing_status
        )
        chosen_priority = existing_priority
        if incoming_priority and PRIORITY_ORDER.get(incoming_priority, 0) > PRIORITY_ORDER.get(
            existing_priority, 0
        ):
            chosen_priority = incoming_priority
        return ResolutionDecision(
            apply_update=True,
            is_conflict=True,
            relation=rel,
            policy_name="concurrent_sos_monotonic_reconcile",
            resolved_fields={"status": chosen_status, "priority": chosen_priority},
        )

    @staticmethod
    def resolve_resource_update(
        existing_vc: dict[str, int],
        incoming_vc: dict[str, int],
        existing_clock: int,
        incoming_clock: int,
        existing_origin: str,
        incoming_origin: str,
        existing_data: dict[str, Any],
        incoming_data: dict[str, Any],
    ) -> ResolutionDecision:
        rel = vc_compare(incoming_vc, existing_vc)
        if rel == "AFTER":
            return ResolutionDecision(
                apply_update=True,
                is_conflict=False,
                relation=rel,
                policy_name="causal_resource_update",
                resolved_fields=incoming_data,
            )
        if rel in ("BEFORE", "EQUAL"):
            return ResolutionDecision(
                apply_update=False,
                is_conflict=False,
                relation=rel,
                policy_name="ignore_stale_resource_update",
                resolved_fields={},
            )
        # CONCURRENT: do NOT naively sum inventory. Preserve conflict for responder reconciliation,
        # and deterministically select display value via (logical_clock, origin_node) so all nodes converge.
        incoming_wins = (incoming_clock, incoming_origin) > (existing_clock, existing_origin)
        return ResolutionDecision(
            apply_update=incoming_wins,
            is_conflict=True,
            relation=rel,
            policy_name="preserve_concurrent_resource_report",
            resolved_fields=incoming_data if incoming_wins else existing_data,
        )

    @staticmethod
    def resolve_volunteer_update(
        existing_vc: dict[str, int],
        incoming_vc: dict[str, int],
        existing_clock: int,
        incoming_clock: int,
        existing_origin: str,
        incoming_origin: str,
        incoming_data: dict[str, Any],
    ) -> ResolutionDecision:
        rel = vc_compare(incoming_vc, existing_vc)
        if rel == "AFTER":
            return ResolutionDecision(
                apply_update=True,
                is_conflict=False,
                relation=rel,
                policy_name="causal_volunteer_update",
                resolved_fields=incoming_data,
            )
        if rel in ("BEFORE", "EQUAL"):
            return ResolutionDecision(
                apply_update=False,
                is_conflict=False,
                relation=rel,
                policy_name="ignore_stale_volunteer_update",
                resolved_fields={},
            )
        incoming_wins = (incoming_clock, incoming_origin) > (existing_clock, existing_origin)
        return ResolutionDecision(
            apply_update=incoming_wins,
            is_conflict=True,
            relation=rel,
            policy_name="concurrent_volunteer_deterministic_tiebreak",
            resolved_fields=incoming_data if incoming_wins else {},
        )

    @staticmethod
    def resolve_missing_person_update(
        existing_vc: dict[str, int],
        incoming_vc: dict[str, int],
        existing_clock: int,
        incoming_clock: int,
        existing_origin: str,
        incoming_origin: str,
        incoming_data: dict[str, Any],
    ) -> ResolutionDecision:
        rel = vc_compare(incoming_vc, existing_vc)
        if rel == "AFTER":
            return ResolutionDecision(
                apply_update=True,
                is_conflict=False,
                relation=rel,
                policy_name="causal_missing_person_update",
                resolved_fields=incoming_data,
            )
        if rel in ("BEFORE", "EQUAL"):
            return ResolutionDecision(
                apply_update=False,
                is_conflict=False,
                relation=rel,
                policy_name="ignore_stale_missing_person_update",
                resolved_fields={},
            )
        # CONCURRENT: preserve conflicting evidence in conflicts table for human review
        incoming_wins = (incoming_clock, incoming_origin) > (existing_clock, existing_origin)
        return ResolutionDecision(
            apply_update=incoming_wins,
            is_conflict=True,
            relation=rel,
            policy_name="preserve_conflicting_missing_person_evidence",
            resolved_fields=incoming_data if incoming_wins else {},
        )
