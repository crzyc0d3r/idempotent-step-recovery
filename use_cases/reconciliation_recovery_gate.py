"""Ambiguous-write reconciliation and post-restart safety gate.

Demonstrates how an operator reconciles independent workflow and index stores
after ``suppress`` interruptions at ``after-effect`` vs. ``after-start``,
contrasts unsafe unkeyed retries against keyed recovery, and verifies that
plan drift (``Divergence``) and tampered key reuse (``KeyConflict``) are
blocked without corrupting committed state.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import random
from tempfile import TemporaryDirectory
from typing import Any, Sequence

from stepguard.index import Index, KeyConflict
from stepguard.journal import Divergence, Journal, Operation, validate as validate_journal
from stepguard.runner import Crash, Item, POLICIES, Runner
from stepguard.storage import canonical, digest

SLUG = "reconciliation_recovery_gate"
TITLE = "Ambiguous-Write Reconciliation and Replay Safety Gate"
SUMMARY = (
    "Classifies ambiguous suppress interruptions by cross-checking independent "
    "workflow and index stores, exposes unsafe unkeyed retry duplication, and "
    "enforces zero-mutation plan-drift and key-conflict guards."
)

_ROLES = ("ledger_writer", "audit_reader", "payout_approver", "key_custodian")
_REGIONS = ("us-east", "eu-central", "ap-south", "us-west")


def _require_int(value: Any, name: str, *, minimum: int | None = None) -> int:
    if type(value) is not int:
        raise ValueError(f"{name} must be an integer, got {type(value).__name__}")
    if minimum is not None and value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    return value


def _require_nonempty_str(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value


def _entry_matches_canonical(
    entry: dict[str, Any],
    execution: str,
    item_id: str,
    expected_payload: dict[str, Any],
    expected_digest: str,
) -> bool:
    """Verify entry digest and payload using canonical JSON (rejects 1 vs True/1.0)."""
    payload = entry.get("payload")
    if not isinstance(payload, dict):
        return False
    if entry.get("digest") != expected_digest:
        return False
    try:
        return (
            canonical(payload) == canonical(expected_payload)
            and digest([execution, item_id, payload]) == expected_digest
        )
    except (TypeError, ValueError):
        return False


@dataclass(frozen=True)
class EntitlementSpec:
    """Single access-grant write to an independent provisioning index."""

    grant_id: str
    principal: str
    role: str
    region: str
    tier: int

    def to_payload(self) -> dict[str, Any]:
        return {
            "principal": self.principal,
            "region": self.region,
            "role": self.role,
            "tier": self.tier,
        }

    def to_item(self) -> Item:
        return Item(
            item_id=self.grant_id,
            payload=self.to_payload(),
            name="grant_entitlement",
        )


def validate_entitlements(
    entitlements: Sequence[EntitlementSpec],
    *,
    min_count: int = 2,
) -> tuple[EntitlementSpec, ...]:
    """Validate a sequence of entitlement grants with unique IDs."""
    _require_int(min_count, "min_count", minimum=1)
    if not isinstance(entitlements, Sequence) or isinstance(entitlements, (str, bytes)):
        raise ValueError("entitlements must be a sequence of EntitlementSpec")
    if len(entitlements) < min_count:
        raise ValueError(f"entitlements must contain at least {min_count} items")
    seen: set[str] = set()
    validated: list[EntitlementSpec] = []
    for idx, spec in enumerate(entitlements):
        if not isinstance(spec, EntitlementSpec):
            raise ValueError(f"entitlements[{idx}] must be an EntitlementSpec")
        grant_id = _require_nonempty_str(spec.grant_id, f"entitlements[{idx}].grant_id")
        if grant_id in seen:
            raise ValueError(f"Duplicate grant_id: {grant_id!r}")
        seen.add(grant_id)
        principal = _require_nonempty_str(spec.principal, f"entitlements[{idx}].principal")
        role = _require_nonempty_str(spec.role, f"entitlements[{idx}].role")
        region = _require_nonempty_str(spec.region, f"entitlements[{idx}].region")
        tier = _require_int(spec.tier, f"entitlements[{idx}].tier", minimum=1)
        clean = EntitlementSpec(
            grant_id=grant_id,
            principal=principal,
            role=role,
            region=region,
            tier=tier,
        )
        canonical(clean.to_payload())
        validated.append(clean)
    return tuple(validated)


def generate_entitlement_batch(count: int = 4, seed: int = 42) -> list[EntitlementSpec]:
    """Deterministically generate a regulated entitlement provisioning batch."""
    _require_int(count, "count", minimum=2)
    _require_int(seed, "seed")
    rng = random.Random(seed)
    specs: list[EntitlementSpec] = []
    for i in range(count):
        specs.append(
            EntitlementSpec(
                grant_id=f"GRANT-{i + 1:03d}",
                principal=f"svc-agent-{100 + rng.randrange(900)}",
                role=_ROLES[rng.randrange(len(_ROLES))],
                region=_REGIONS[rng.randrange(len(_REGIONS))],
                tier=rng.randint(1, 3),
            )
        )
    return specs


def reconcile_interrupted_store(
    folder: Path,
    items: Sequence[Item],
    execution: str,
    *,
    policy: str = "suppress",
) -> dict[str, Any]:
    """Reconcile workflow.json and index.json independently after an outage.

    Classifies every planned item into one of:
    - ``COMPLETED``: workflow ``DONE`` matches a single verified index entry.
    - ``COMMITTED_UNACKED``: workflow ``INTERRUPTED``/``START``, index already
      holds a verified entry; operator should adopt the receipt, not blindly
      re-dispatch unkeyed.
    - ``NOT_DISPATCHED``: workflow ``INTERRUPTED``/``FAILED``, index holds zero
      entries; safe to schedule a keyed retry.
    - ``PENDING_UNSTARTED``: no workflow event and no index entry.
    - ``INTEGRITY_MISMATCH``: inconsistent digest, foreign entry, or unlogged
      service write requiring manual audit.
    """
    _require_nonempty_str(execution, "execution")
    if policy not in POLICIES:
        raise ValueError(f"Unsupported policy {policy!r}; expected one of {POLICIES}")
    if not isinstance(items, Sequence) or isinstance(items, (str, bytes)) or not items:
        raise ValueError("items must be a non-empty sequence of Item")
    seen_ids: set[str] = set()
    for idx, item in enumerate(items):
        if not isinstance(item, Item):
            raise ValueError(f"items[{idx}] must be an Item")
        _require_nonempty_str(item.item_id, f"items[{idx}].item_id")
        _require_nonempty_str(item.name, f"items[{idx}].name")
        if item.item_id in seen_ids:
            raise ValueError(f"Duplicate item_id: {item.item_id!r}")
        seen_ids.add(item.item_id)
        if not isinstance(item.payload, dict):
            raise ValueError(f"items[{idx}].payload must be a dict")
        try:
            canonical(item.payload)
        except TypeError as exc:
            raise ValueError(f"items[{idx}].payload must be canonicalizable JSON") from exc

    store_dir = Path(folder)
    journal = Journal(store_dir / "workflow.json", policy)
    latest_by_pos = validate_journal(journal.events)
    index = Index(store_dir / "index.json")
    snapshot = index.snapshot()
    entries = snapshot["entries"]

    # Map operation position to item index accounting for keyed predecessor ops.
    op_pos_for_item: list[int] = []
    cursor = 0
    for _ in items:
        if policy == "keyed":
            cursor += 1
        op_pos_for_item.append(cursor)
        cursor += 1
    expected_total_ops = cursor

    entries_by_item: dict[str, list[dict[str, Any]]] = {}
    foreign_entries = 0
    for entry in entries:
        if (
            isinstance(entry, dict)
            and entry.get("execution") == execution
            and isinstance(entry.get("item"), str)
            and entry.get("item") in seen_ids
        ):
            entries_by_item.setdefault(entry["item"], []).append(entry)
        else:
            foreign_entries += 1

    classifications: list[dict[str, Any]] = []
    counts = {
        "COMPLETED": 0,
        "COMMITTED_UNACKED": 0,
        "NOT_DISPATCHED": 0,
        "PENDING_UNSTARTED": 0,
        "INTEGRITY_MISMATCH": 0,
    }

    for idx, item in enumerate(items):
        expected_index_digest = digest([execution, item.item_id, item.payload])
        expected_op_digest = digest([item.item_id, item.name, item.payload])
        step_pos = op_pos_for_item[idx]
        expected_step_op = Operation(execution, step_pos, item.name, expected_op_digest)
        ev = latest_by_pos.get(step_pos)
        ev_kind = ev.kind if ev is not None else None
        ev_value = ev.value if ev is not None else None
        matched = entries_by_item.get(item.item_id, [])
        all_digests_ok = all(
            _entry_matches_canonical(
                e, execution, item.item_id, item.payload, expected_index_digest
            )
            for e in matched
        )
        receipts_ok = all(
            isinstance(e.get("receipt"), str) and bool(e["receipt"].strip())
            for e in matched
        )
        receipts = [e["receipt"] if isinstance(e.get("receipt"), str) else "" for e in matched]

        identity_ok = True
        if ev is not None and ev.op != expected_step_op:
            identity_ok = False
        if policy == "keyed":
            key_pos = 2 * idx
            expected_key_op = Operation(execution, key_pos, "request-key", expected_op_digest)
            key_ev = latest_by_pos.get(key_pos)
            if key_ev is not None:
                if (
                    key_ev.op != expected_key_op
                    or key_ev.kind != "DONE"
                    or not isinstance(key_ev.value, str)
                    or not key_ev.value
                ):
                    identity_ok = False
            elif ev is not None or matched:
                identity_ok = False
            if identity_ok and matched and key_ev is not None:
                if any(e.get("key") != key_ev.value for e in matched):
                    identity_ok = False
        else:
            if any(e.get("key") is not None for e in matched):
                identity_ok = False

        if not all_digests_ok or not identity_ok or not receipts_ok:
            state = "INTEGRITY_MISMATCH"
            action = "halt_for_manual_audit"
        elif ev_kind == "DONE":
            if len(matched) == 1 and receipts[0] == ev_value:
                state = "COMPLETED"
                action = "none"
            else:
                state = "INTEGRITY_MISMATCH"
                action = "halt_for_manual_audit"
        elif ev_kind in {"INTERRUPTED", "START"}:
            if len(matched) == 1:
                state = "COMMITTED_UNACKED"
                action = "adopt_service_receipt"
            elif len(matched) > 1:
                state = "INTEGRITY_MISMATCH"
                action = "halt_for_manual_audit"
            else:
                state = "NOT_DISPATCHED"
                action = "schedule_keyed_retry"
        elif ev_kind == "FAILED":
            if len(matched) == 0:
                state = "NOT_DISPATCHED"
                action = "schedule_keyed_retry"
            else:
                state = "INTEGRITY_MISMATCH"
                action = "halt_for_manual_audit"
        else:
            # No workflow event recorded for this step.
            if len(matched) == 0:
                state = "PENDING_UNSTARTED"
                action = "resume_after_reconciliation"
            else:
                state = "INTEGRITY_MISMATCH"
                action = "halt_for_manual_audit"

        counts[state] += 1
        classifications.append(
            {
                "item_id": item.item_id,
                "workflow_kind": ev_kind,
                "workflow_receipt": ev_value,
                "service_entry_count": len(matched),
                "service_receipts": receipts,
                "classification": state,
                "recommended_action": action,
            }
        )

    unplanned_positions = sorted(pos for pos in latest_by_pos if pos >= expected_total_ops)
    for pos in unplanned_positions:
        extra_ev = latest_by_pos[pos]
        counts["INTEGRITY_MISMATCH"] += 1
        classifications.append(
            {
                "item_id": f"<unplanned-position-{pos}>",
                "workflow_kind": extra_ev.kind,
                "workflow_receipt": extra_ev.value,
                "service_entry_count": 0,
                "service_receipts": [],
                "classification": "INTEGRITY_MISMATCH",
                "recommended_action": "halt_for_manual_audit",
            }
        )

    return {
        "execution": execution,
        "policy": policy,
        "foreign_entries": foreign_entries,
        "extra_journal_ops": len(unplanned_positions),
        "integrity_ok": (
            counts["INTEGRITY_MISMATCH"] == 0
            and foreign_entries == 0
            and len(unplanned_positions) == 0
        ),
        "counts": counts,
        "items": classifications,
    }


def verify_safety_gates(
    folder: Path,
    items: Sequence[Item],
    execution: str,
) -> dict[str, Any]:
    """Run live plan-drift (Divergence) and key-reuse (KeyConflict) probes.

    Expects ``folder`` to hold a ``keyed`` store with at least 2 items already
    recorded in ``workflow.json`` and committed in ``index.json``.
    """
    _require_nonempty_str(execution, "execution")
    if not isinstance(items, Sequence) or isinstance(items, (str, bytes)) or len(items) < 2:
        raise ValueError("verify_safety_gates requires a sequence of at least 2 Item instances")
    seen_ids: set[str] = set()
    for idx, item in enumerate(items):
        if not isinstance(item, Item):
            raise ValueError(f"items[{idx}] must be an Item")
        _require_nonempty_str(item.item_id, f"items[{idx}].item_id")
        if item.item_id in seen_ids:
            raise ValueError(f"Duplicate item_id: {item.item_id!r}")
        seen_ids.add(item.item_id)
        _require_nonempty_str(item.name, f"items[{idx}].name")
        if not isinstance(item.payload, dict):
            raise ValueError(f"items[{idx}].payload must be a dict")
        try:
            canonical(item.payload)
        except TypeError as exc:
            raise ValueError(f"items[{idx}].payload must be canonicalizable JSON") from exc

    store_dir = Path(folder)
    wf_path = store_dir / "workflow.json"
    idx_path = store_dir / "index.json"
    if not wf_path.is_file() or not idx_path.is_file():
        raise ValueError(
            "verify_safety_gates requires existing workflow.json and index.json for a completed keyed store"
        )

    # Validate that the store is a completed keyed workflow matching items before probing.
    journal = Journal(wf_path, "keyed")
    latest_by_pos = validate_journal(journal.events)
    if len(latest_by_pos) != 2 * len(items):
        raise ValueError(
            f"verify_safety_gates requires a completed keyed store with {2 * len(items)} operations, "
            f"found {len(latest_by_pos)}"
        )
    index = Index(idx_path)
    entries = index.snapshot()["entries"]
    entries_by_item: dict[str, list[dict[str, Any]]] = {}
    for entry in entries:
        if (
            isinstance(entry, dict)
            and entry.get("execution") == execution
            and isinstance(entry.get("item"), str)
            and entry.get("item") in seen_ids
        ):
            entries_by_item.setdefault(entry["item"], []).append(entry)
    if len(entries) != len(items):
        raise ValueError(
            f"verify_safety_gates requires {len(items)} committed index entries, found {len(entries)}"
        )
    persisted_key = None
    for idx, item in enumerate(items):
        expected_op_digest = digest([item.item_id, item.name, item.payload])
        expected_idx_digest = digest([execution, item.item_id, item.payload])
        key_ev = latest_by_pos.get(2 * idx)
        step_ev = latest_by_pos.get(2 * idx + 1)
        if (
            key_ev is None
            or key_ev.kind != "DONE"
            or key_ev.op != Operation(execution, 2 * idx, "request-key", expected_op_digest)
            or not isinstance(key_ev.value, str)
            or not key_ev.value
            or step_ev is None
            or step_ev.kind != "DONE"
            or step_ev.op != Operation(execution, 2 * idx + 1, item.name, expected_op_digest)
            or not isinstance(step_ev.value, str)
            or not step_ev.value
        ):
            raise ValueError(
                f"verify_safety_gates requires completed keyed journal checkpoints for item {item.item_id!r}"
            )
        matched = entries_by_item.get(item.item_id, [])
        if (
            len(matched) != 1
            or not _entry_matches_canonical(
                matched[0], execution, item.item_id, item.payload, expected_idx_digest
            )
            or matched[0].get("key") != key_ev.value
            or matched[0].get("receipt") != step_ev.value
        ):
            raise ValueError(
                f"verify_safety_gates requires matching committed index entry for item {item.item_id!r}"
            )
        if idx == 0:
            persisted_key = key_ev.value

    def _raw_bytes() -> tuple[bytes, bytes]:
        return (
            wf_path.read_bytes() if wf_path.exists() else b"",
            idx_path.read_bytes() if idx_path.exists() else b"",
        )

    before_drift = _raw_bytes()
    first = items[0]
    mutated_payload = dict(first.payload)
    probe_key = "__drift_probe__"
    while probe_key in mutated_payload:
        probe_key += "_"
    mutated_payload[probe_key] = True
    renamed_op = f"{first.name}_drifted"

    drift_cases: list[tuple[str, Any]] = [
        ("truncated_plan", lambda: Runner(store_dir, "keyed", execution=execution).run(list(items[:-1]))),
        (
            "reordered_items",
            lambda: Runner(store_dir, "keyed", execution=execution).run(
                [items[1], items[0], *items[2:]]
            ),
        ),
        (
            "mutated_payload",
            lambda: Runner(store_dir, "keyed", execution=execution).run(
                [Item(first.item_id, mutated_payload, first.name), *items[1:]]
            ),
        ),
        (
            "renamed_operation",
            lambda: Runner(store_dir, "keyed", execution=execution).run(
                [Item(first.item_id, dict(first.payload), renamed_op), *items[1:]]
            ),
        ),
        (
            "changed_execution_id",
            lambda: Runner(store_dir, "keyed", execution=f"{execution}-other").run(list(items)),
        ),
        (
            "changed_policy",
            lambda: Runner(store_dir, "naive", execution=execution),
        ),
    ]

    drift_results: list[dict[str, Any]] = []
    drift_blocked = 0
    drift_store_bytes_mutated = 0

    for probe_name, fn in drift_cases:
        blocked = False
        try:
            fn()
        except Divergence:
            blocked = True
        after_probe = _raw_bytes()
        mutated = after_probe != before_drift
        if mutated:
            drift_store_bytes_mutated += 1
        if blocked and not mutated:
            drift_blocked += 1
        drift_results.append(
            {
                "probe": probe_name,
                "divergence_raised": blocked,
                "store_unchanged": not mutated,
            }
        )

    assert persisted_key is not None
    entries_before = index.snapshot()["entries"]
    calls_before = index.metrics()["calls"]

    conflict_cases: list[tuple[str, str, str, dict[str, Any]]] = [
        ("tampered_payload", execution, first.item_id, mutated_payload),
        ("swapped_item_id", execution, items[1].item_id, dict(first.payload)),
        ("swapped_execution_id", f"{execution}-hijack", first.item_id, dict(first.payload)),
    ]

    conflict_results: list[dict[str, Any]] = []
    conflicts_blocked = 0
    entry_mutations = 0
    for probe_name, ex_id, it_id, payload in conflict_cases:
        blocked = False
        try:
            index.append(ex_id, it_id, payload, key=persisted_key)
        except KeyConflict:
            blocked = True
        entries_after = index.snapshot()["entries"]
        unchanged = entries_after == entries_before
        if not unchanged:
            entry_mutations += 1
        if blocked and unchanged:
            conflicts_blocked += 1
        conflict_results.append(
            {
                "probe": probe_name,
                "key_conflict_raised": blocked,
                "entries_unchanged": unchanged,
            }
        )

    calls_after = index.metrics()["calls"]

    return {
        "drift_probes_total": len(drift_cases),
        "drift_attacks_blocked": drift_blocked,
        "drift_store_bytes_mutated": drift_store_bytes_mutated,
        "key_conflict_probes_total": len(conflict_cases),
        "key_conflicts_blocked": conflicts_blocked,
        "key_conflict_entry_mutations": entry_mutations,
        "key_conflict_calls_recorded": calls_after - calls_before,
        "all_guards_passed": (
            drift_blocked == len(drift_cases)
            and drift_store_bytes_mutated == 0
            and conflicts_blocked == len(conflict_cases)
            and entry_mutations == 0
        ),
        "drift_details": drift_results,
        "key_conflict_details": conflict_results,
    }


def run_reconciliation_recovery_gate(
    *,
    entitlements: Sequence[EntitlementSpec] | None = None,
    item_count: int = 4,
    target_index: int = 1,
    seed: int = 42,
    execution: str = "entitlement-sync-1",
    work_dir: Path | None = None,
) -> dict[str, Any]:
    """Run ambiguous-write reconciliation, unsafe-retry comparison, and safety gates."""
    _require_int(seed, "seed")
    _require_nonempty_str(execution, "execution")
    if entitlements is None:
        batch = validate_entitlements(generate_entitlement_batch(count=item_count, seed=seed), min_count=2)
    else:
        batch = validate_entitlements(entitlements, min_count=2)

    _require_int(target_index, "target_index", minimum=0)
    if target_index >= len(batch):
        raise ValueError(
            f"target_index ({target_index}) out of range for {len(batch)} entitlements"
        )

    items = [spec.to_item() for spec in batch]

    def _run_in(root: Path) -> dict[str, Any]:
        for sub in ("suppress_after_effect", "suppress_after_start", "keyed_guarded"):
            sub_dir = root / sub
            if (sub_dir / "workflow.json").exists() or (sub_dir / "index.json").exists():
                raise ValueError(f"work_dir already contains store state in {sub!r}")
        # 1. Suppress crash at after-effect -> COMMITTED_UNACKED
        after_effect_dir = root / "suppress_after_effect"
        after_effect_dir.mkdir(parents=True, exist_ok=True)
        try:
            Runner(after_effect_dir, "suppress", execution=execution, max_attempts=1).run(
                items, failpoint="after-effect", crash_item=target_index
            )
        except Crash:
            pass
        else:
            raise RuntimeError("Expected Crash at after-effect")
        ae_outcome = Runner(after_effect_dir, "suppress", execution=execution, max_attempts=1).run(items)
        ae_reconcile = reconcile_interrupted_store(after_effect_dir, items, execution, policy="suppress")

        # 2. Counterfactual: blindly bumping max_attempts=2 on that interrupted suppress store
        unsafe_retry_outcome = Runner(
            after_effect_dir, "suppress", execution=execution, max_attempts=2
        ).run(items)
        unsafe_retry_metrics = Index(after_effect_dir / "index.json").metrics()

        # 3. Suppress crash at after-start -> NOT_DISPATCHED
        after_start_dir = root / "suppress_after_start"
        after_start_dir.mkdir(parents=True, exist_ok=True)
        try:
            Runner(after_start_dir, "suppress", execution=execution, max_attempts=1).run(
                items, failpoint="after-start", crash_item=target_index
            )
        except Crash:
            pass
        else:
            raise RuntimeError("Expected Crash at after-start")
        as_outcome = Runner(after_start_dir, "suppress", execution=execution, max_attempts=1).run(items)
        as_reconcile = reconcile_interrupted_store(after_start_dir, items, execution, policy="suppress")

        # 4. Keyed recovery across the same after-effect crash, then live safety gates
        keyed_dir = root / "keyed_guarded"
        keyed_dir.mkdir(parents=True, exist_ok=True)
        try:
            Runner(keyed_dir, "keyed", execution=execution, max_attempts=1).run(
                items, failpoint="after-effect", crash_item=target_index
            )
        except Crash:
            pass
        else:
            raise RuntimeError("Expected Crash at after-effect under keyed")
        keyed_outcome = Runner(keyed_dir, "keyed", execution=execution, max_attempts=1).run(items)
        keyed_metrics = Index(keyed_dir / "index.json").metrics()
        guards = verify_safety_gates(keyed_dir, items, execution)

        return {
            "after_effect_outcome_status": ae_outcome.status,
            "after_effect_reconciliation": ae_reconcile,
            "unsafe_suppress_retry": {
                "status": unsafe_retry_outcome.status,
                "calls": unsafe_retry_metrics["calls"],
                "unique_effects": unsafe_retry_metrics["unique_effects"],
                "duplicates": unsafe_retry_metrics["duplicates"],
                "receipts": list(unsafe_retry_outcome.receipts),
            },
            "after_start_outcome_status": as_outcome.status,
            "after_start_reconciliation": as_reconcile,
            "keyed_recovery": {
                "status": keyed_outcome.status,
                "calls": keyed_metrics["calls"],
                "unique_effects": keyed_metrics["unique_effects"],
                "duplicates": keyed_metrics["duplicates"],
                "cache_hits": keyed_outcome.cache_hits,
                "receipts": list(keyed_outcome.receipts),
            },
            "safety_gates": guards,
        }

    if work_dir is not None:
        base_path = Path(work_dir)
        base_path.mkdir(parents=True, exist_ok=True)
        details = _run_in(base_path)
    else:
        with TemporaryDirectory() as tmp:
            details = _run_in(Path(tmp))

    ae_counts = details["after_effect_reconciliation"]["counts"]
    as_counts = details["after_start_reconciliation"]["counts"]
    guards = details["safety_gates"]

    metrics = {
        "entitlement_count": len(batch),
        "target_index": target_index,
        "committed_unacked_detected": ae_counts["COMMITTED_UNACKED"],
        "not_dispatched_detected": as_counts["NOT_DISPATCHED"],
        "pending_unstarted_protected": ae_counts["PENDING_UNSTARTED"],
        "integrity_mismatches": ae_counts["INTEGRITY_MISMATCH"] + as_counts["INTEGRITY_MISMATCH"],
        "unsafe_suppress_retry_duplicates": details["unsafe_suppress_retry"]["duplicates"],
        "keyed_recovery_duplicates": details["keyed_recovery"]["duplicates"],
        "drift_attacks_blocked": guards["drift_attacks_blocked"],
        "drift_probes_total": guards["drift_probes_total"],
        "key_conflicts_blocked": guards["key_conflicts_blocked"],
        "key_conflict_probes_total": guards["key_conflict_probes_total"],
        "drift_store_bytes_mutated": guards["drift_store_bytes_mutated"],
        "key_conflict_entry_mutations": guards["key_conflict_entry_mutations"],
        "key_conflict_calls_recorded": guards["key_conflict_calls_recorded"],
        "committed_entry_or_drift_mutations": (
            guards["drift_store_bytes_mutated"] + guards["key_conflict_entry_mutations"]
        ),
        "all_guards_passed": guards["all_guards_passed"],
    }

    return {
        "slug": SLUG,
        "title": TITLE,
        "summary": SUMMARY,
        "metrics": metrics,
        "result": {
            "execution": execution,
            "entitlements": [
                {
                    "grant_id": s.grant_id,
                    "principal": s.principal,
                    "role": s.role,
                    "region": s.region,
                    "tier": s.tier,
                }
                for s in batch
            ],
            **details,
        },
    }
