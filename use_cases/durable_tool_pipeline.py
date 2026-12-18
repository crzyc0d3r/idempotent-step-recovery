"""Multi-stage agent tool pipeline with transient rejections and cold replay.

Exercises heterogeneous named operations, injectable deterministic nonce
allocation, bounded ``Rejected`` retries, retry-budget exhaustion persistence,
and repeated cold-start replays that rebuild the receipt chain purely from
durable workflow checkpoints with zero downstream calls.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import random
from tempfile import TemporaryDirectory
from typing import Any, Sequence

from stepguard.index import Index
from stepguard.journal import Event, validate as validate_journal
from stepguard.runner import Crash, Item, Outcome, Runner, stable_id
from stepguard.storage import canonical, digest

SLUG = "durable_tool_pipeline"
TITLE = "Multi-Stage Agent Tool Pipeline with Transient Retries and Cold Replay"
SUMMARY = (
    "Runs a multi-stage named tool pipeline through transient service "
    "rejections, mid-pipeline crashes, retry-cap exhaustion, and cold-start "
    "replays that serve cached receipts with zero downstream calls."
)

_DEFAULT_OPERATIONS = (
    ("inspect_schema", "catalog"),
    ("validate_constraints", "validator"),
    ("apply_migration", "ddl_executor"),
    ("rebuild_search_index", "indexer"),
    ("emit_audit_receipt", "audit_sink"),
    ("publish_manifest", "registry"),
    ("verify_checksums", "verifier"),
    ("notify_downstream", "notifier"),
)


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
class StageSpec:
    """Single named tool invocation in a sequential agent pipeline."""

    stage_id: str
    operation: str
    payload: dict[str, Any]

    def to_item(self) -> Item:
        return Item(
            item_id=self.stage_id,
            payload=dict(self.payload),
            name=self.operation,
        )


def validate_stages(stages: Sequence[StageSpec]) -> tuple[StageSpec, ...]:
    """Validate and copy a non-empty sequence of pipeline stages."""
    if not isinstance(stages, Sequence) or isinstance(stages, (str, bytes)):
        raise ValueError("stages must be a sequence of StageSpec")
    if len(stages) == 0:
        raise ValueError("stages must contain at least one stage")
    seen_ids: set[str] = set()
    validated: list[StageSpec] = []
    for idx, st in enumerate(stages):
        if not isinstance(st, StageSpec):
            raise ValueError(f"stages[{idx}] must be a StageSpec")
        stage_id = _require_nonempty_str(st.stage_id, f"stages[{idx}].stage_id")
        if stage_id in seen_ids:
            raise ValueError(f"Duplicate stage_id: {stage_id!r}")
        seen_ids.add(stage_id)
        op = _require_nonempty_str(st.operation, f"stages[{idx}].operation")
        if not isinstance(st.payload, dict):
            raise ValueError(f"stages[{idx}].payload must be a dict")
        # Defensive deep copy via canonical JSON round-trip also rejects NaN/Inf.
        copied_payload = _copy_json_dict(st.payload)
        validated.append(StageSpec(stage_id=stage_id, operation=op, payload=copied_payload))
    return tuple(validated)


def _copy_json_dict(payload: dict[str, Any]) -> dict[str, Any]:
    try:
        return json.loads(canonical(payload))
    except TypeError as exc:
        raise ValueError("Stage payload must be canonicalizable JSON with string keys") from exc


def generate_pipeline_stages(stage_count: int = 5, seed: int = 42) -> list[StageSpec]:
    """Deterministically build a heterogeneous multi-stage agent tool pipeline."""
    _require_int(stage_count, "stage_count", minimum=1)
    _require_int(seed, "seed")
    rng = random.Random(seed)
    release_tag = f"rel-{rng.randint(200, 999)}"
    stages: list[StageSpec] = []
    for i in range(stage_count):
        base_op, subsystem = _DEFAULT_OPERATIONS[i % len(_DEFAULT_OPERATIONS)]
        op_name = base_op if i < len(_DEFAULT_OPERATIONS) else f"{base_op}_{i + 1}"
        stages.append(
            StageSpec(
                stage_id=f"stage-{i + 1:02d}-{op_name}",
                operation=op_name,
                payload={
                    "batch_size": rng.choice((64, 128, 256, 512)),
                    "release": release_tag,
                    "revision": i + 1,
                    "subsystem": subsystem,
                },
            )
        )
    return stages


def audit_pipeline_execution(
    stages: Sequence[StageSpec],
    execution: str,
    keyed_outcome: Outcome,
    keyed_snapshot: dict[str, Any],
    keyed_events: Sequence[Event],
    *,
    nonces_allocated: int,
    cold_replay_outcomes: Sequence[Outcome],
    cold_replay_added_calls: int,
    exhaustion_result: dict[str, Any],
    exhaustion_cap: int,
) -> dict[str, Any]:
    """Independently verify all pipeline durability, replay, and retry-cap invariants."""
    validated = validate_stages(stages)
    _require_nonempty_str(execution, "execution")
    if not isinstance(keyed_outcome, Outcome):
        raise ValueError("keyed_outcome must be a stepguard Outcome")
    if not isinstance(keyed_snapshot, dict) or not isinstance(keyed_snapshot.get("entries"), list):
        raise ValueError("keyed_snapshot must be a dict containing an 'entries' list")
    _require_int(nonces_allocated, "nonces_allocated", minimum=0)
    _require_int(cold_replay_added_calls, "cold_replay_added_calls", minimum=0)
    _require_int(exhaustion_cap, "exhaustion_cap", minimum=1)
    if (
        not isinstance(cold_replay_outcomes, Sequence)
        or isinstance(cold_replay_outcomes, (str, bytes))
        or any(not isinstance(out, Outcome) for out in cold_replay_outcomes)
    ):
        raise ValueError("cold_replay_outcomes must be a sequence of Outcome")
    if not isinstance(exhaustion_result, dict):
        raise ValueError("exhaustion_result must be a dict")

    entries = keyed_snapshot["entries"]
    expected_by_id = {st.stage_id: st for st in validated}
    expected_digests = {
        st.stage_id: digest([execution, st.stage_id, st.payload])
        for st in validated
    }

    entries_by_id: dict[str, list[dict[str, Any]]] = {}
    foreign = 0
    digest_bad = 0
    for entry in entries:
        if not isinstance(entry, dict):
            foreign += 1
            continue
        item_id = entry.get("item")
        entry_exec = entry.get("execution")
        if (
            isinstance(entry_exec, str)
            and isinstance(item_id, str)
            and entry_exec == execution
            and item_id in expected_by_id
        ):
            entries_by_id.setdefault(item_id, []).append(entry)
            if not _entry_matches_canonical(
                entry,
                execution,
                item_id,
                expected_by_id[item_id].payload,
                expected_digests[item_id],
            ):
                digest_bad += 1
        else:
            foreign += 1

    valid_pairs = [
        (e["execution"], e["item"])
        for e in entries
        if isinstance(e, dict)
        and isinstance(e.get("execution"), str)
        and isinstance(e.get("item"), str)
    ]
    duplicate_count = len(valid_pairs) - len(set(valid_pairs))

    journal_valid = True
    keyed_request_keys: dict[str, str] = {}
    try:
        latest = validate_journal(list(keyed_events))
        if len(latest) != 2 * len(validated):
            journal_valid = False
        if any(ev.kind != "DONE" or ev.op.execution != execution for ev in latest.values()):
            journal_valid = False
        if journal_valid:
            step_receipts: list[str] = []
            for idx, st in enumerate(validated):
                expected_op_digest = digest([st.stage_id, st.operation, st.payload])
                key_ev = latest.get(2 * idx)
                step_ev = latest.get(2 * idx + 1)
                if (
                    key_ev is None
                    or key_ev.op.name != "request-key"
                    or key_ev.op.digest != expected_op_digest
                    or not isinstance(key_ev.value, str)
                    or not key_ev.value
                    or step_ev is None
                    or step_ev.op.name != st.operation
                    or step_ev.op.digest != expected_op_digest
                ):
                    journal_valid = False
                    break
                keyed_request_keys[st.stage_id] = key_ev.value
                step_receipts.append(str(step_ev.value))
            if journal_valid and tuple(step_receipts) != keyed_outcome.receipts:
                journal_valid = False
    except Exception:
        journal_valid = False

    all_committed = (
        foreign == 0
        and digest_bad == 0
        and len(entries) == len(validated)
        and all(len(entries_by_id.get(st.stage_id, [])) == 1 for st in validated)
    )
    request_key_binding = (
        journal_valid
        and len(keyed_request_keys) == len(validated)
        and all(
            len(entries_by_id.get(st.stage_id, [])) == 1
            and isinstance(entries_by_id[st.stage_id][0].get("key"), str)
            and entries_by_id[st.stage_id][0].get("key") == keyed_request_keys[st.stage_id]
            for st in validated
        )
    )
    receipts_match = len(keyed_outcome.receipts) == len(validated)
    if receipts_match:
        for st, rec in zip(validated, keyed_outcome.receipts):
            matched = entries_by_id.get(st.stage_id, [])
            if len(matched) != 1 or matched[0].get("receipt") != rec:
                receipts_match = False
                break

    expected_replay_hits = 2 * len(validated)
    cold_replays_identical = (
        len(cold_replay_outcomes) > 0
        and all(
            out.status == "DONE"
            and out.receipts == keyed_outcome.receipts
            and out.cache_hits == expected_replay_hits
            for out in cold_replay_outcomes
        )
    )

    calls_first = exhaustion_result.get("calls_after_first")
    calls_reopen = exhaustion_result.get("calls_after_reopen")
    ex_unique = exhaustion_result.get("unique_effects")
    ex_dups = exhaustion_result.get("duplicates")
    exhaustion_ok = (
        exhaustion_result.get("first_status") == "FAILED"
        and exhaustion_result.get("reopen_status") == "FAILED"
        and type(calls_first) is int
        and calls_first == exhaustion_cap
        and type(calls_reopen) is int
        and calls_reopen == exhaustion_cap
        and type(ex_unique) is int
        and ex_unique == 0
        and type(ex_dups) is int
        and ex_dups == 0
    )

    checks = {
        "keyed_done": keyed_outcome.status == "DONE",
        "keyed_zero_duplicates": duplicate_count == 0,
        "keyed_all_stages_committed_with_matching_digest": all_committed,
        "keyed_request_key_binding": request_key_binding,
        "keyed_receipts_match_index": receipts_match,
        "keyed_nonces_exact": nonces_allocated == len(validated),
        "cold_replays_zero_calls": cold_replay_added_calls == 0,
        "cold_replays_identical_and_cached": cold_replays_identical,
        "exhaustion_enforced_across_restart": exhaustion_ok,
        "journal_valid": journal_valid,
    }
    failures = [name for name, ok in checks.items() if not ok]
    return {
        "passed": len(failures) == 0,
        "checks": checks,
        "failures": failures,
    }


def _forbid_nonce_allocation(execution: str, item_id: str) -> str:
    raise RuntimeError(f"Unexpected nonce allocation during cold replay for {execution}/{item_id}")


def run_cold_replay_pass(
    folder: Path,
    stages: Sequence[StageSpec],
    execution: str,
) -> Outcome:
    """Execute one strict cold-start replay against an already-completed keyed store."""
    validated = validate_stages(stages)
    _require_nonempty_str(execution, "execution")
    items = [st.to_item() for st in validated]
    runner = Runner(Path(folder), "keyed", execution=execution, id_source=_forbid_nonce_allocation)
    return runner.run(items)


def run_durable_tool_pipeline(
    *,
    stages: Sequence[StageSpec] | None = None,
    stage_count: int = 5,
    max_attempts: int = 3,
    reject_attempts: int = 1,
    cold_replays: int = 3,
    exhaustion_cap: int = 2,
    seed: int = 42,
    execution: str = "tool-pipeline-1",
    work_dir: Path | None = None,
) -> dict[str, Any]:
    """Execute a multi-stage tool pipeline with retries, crashes, and cold replays."""
    _require_int(max_attempts, "max_attempts", minimum=1)
    _require_int(reject_attempts, "reject_attempts", minimum=0)
    if reject_attempts >= max_attempts:
        raise ValueError(
            f"reject_attempts ({reject_attempts}) must be < max_attempts ({max_attempts}) "
            "so transient failures can recover within the retry budget"
        )
    _require_int(cold_replays, "cold_replays", minimum=1)
    _require_int(exhaustion_cap, "exhaustion_cap", minimum=1)
    _require_int(seed, "seed")
    _require_nonempty_str(execution, "execution")

    if stages is None:
        validated = validate_stages(generate_pipeline_stages(stage_count=stage_count, seed=seed))
    else:
        validated = validate_stages(stages)

    items = [st.to_item() for st in validated]
    mid_idx = len(validated) // 2
    last_idx = len(validated) - 1

    def _run_in(root: Path) -> dict[str, Any]:
        for sub in ("keyed_pipeline", "naive_pipeline", "retry_exhaustion"):
            sub_dir = root / sub
            if (sub_dir / "workflow.json").exists() or (sub_dir / "index.json").exists():
                raise ValueError(f"work_dir already contains store state in {sub!r}")
        # 1. Keyed resilient execution with injectable deterministic nonce counter
        keyed_dir = root / "keyed_pipeline"
        keyed_dir.mkdir(parents=True, exist_ok=True)
        allocated_nonces: list[tuple[str, str]] = []

        def counting_id_source(ex: str, item_id: str) -> str:
            allocated_nonces.append((ex, item_id))
            return f"{stable_id(ex, item_id)}-{len(allocated_nonces):02d}"

        # Wave 1: transient rejections + mid-pipeline after-effect crash
        try:
            Runner(
                keyed_dir,
                "keyed",
                execution=execution,
                max_attempts=max_attempts,
                id_source=counting_id_source,
            ).run(
                items,
                failpoint="after-effect",
                crash_item=mid_idx,
                reject_attempts=reject_attempts,
            )
        except Crash:
            pass
        else:
            raise RuntimeError("Expected mid-pipeline Crash at after-effect")

        # Wave 2: recover from mid-pipeline crash, crash after-done on final stage
        try:
            Runner(
                keyed_dir,
                "keyed",
                execution=execution,
                max_attempts=max_attempts,
                id_source=counting_id_source,
            ).run(items, failpoint="after-done", crash_item=last_idx)
        except Crash:
            pass
        else:
            raise RuntimeError("Expected post-completion Crash at after-done")

        # Finalize initial execution
        keyed_runner = Runner(
            keyed_dir,
            "keyed",
            execution=execution,
            max_attempts=max_attempts,
            id_source=counting_id_source,
        )
        keyed_outcome = keyed_runner.run(items)
        initial_metrics = keyed_runner.index.metrics()
        calls_before_replays = initial_metrics["calls"]

        # Cold-start replays with strict forbidding id_source
        replay_outcomes: list[Outcome] = []
        for _ in range(cold_replays):
            replay_outcomes.append(run_cold_replay_pass(keyed_dir, validated, execution))

        after_replay_metrics = Index(keyed_dir / "index.json").metrics()
        cold_replay_added_calls = after_replay_metrics["calls"] - calls_before_replays
        transient_rejections_recorded = sum(
            1 for ev in keyed_runner.journal.events if ev.kind == "FAILED"
        )

        # 2. Naive baseline under the exact same faults
        naive_dir = root / "naive_pipeline"
        naive_dir.mkdir(parents=True, exist_ok=True)
        try:
            Runner(naive_dir, "naive", execution=execution, max_attempts=max_attempts).run(
                items,
                failpoint="after-effect",
                crash_item=mid_idx,
                reject_attempts=reject_attempts,
            )
        except Crash:
            pass
        else:
            raise RuntimeError("Expected mid-pipeline Crash at after-effect under naive")
        try:
            Runner(naive_dir, "naive", execution=execution, max_attempts=max_attempts).run(
                items, failpoint="after-done", crash_item=last_idx
            )
        except Crash:
            pass
        else:
            raise RuntimeError("Expected post-completion Crash at after-done under naive")
        naive_runner = Runner(naive_dir, "naive", execution=execution, max_attempts=max_attempts)
        naive_outcome = naive_runner.run(items)
        naive_metrics = naive_runner.index.metrics()

        # 3. Retry-cap exhaustion probe (durable FAILED state across restart)
        exhaust_dir = root / "retry_exhaustion"
        exhaust_dir.mkdir(parents=True, exist_ok=True)
        first_stage_only = [items[0]]
        ex_first = Runner(
            exhaust_dir, "keyed", execution=f"{execution}-exhaust", max_attempts=exhaustion_cap
        ).run(first_stage_only, reject_attempts=exhaustion_cap)
        calls_after_first = Index(exhaust_dir / "index.json").metrics()["calls"]
        ex_reopen = Runner(
            exhaust_dir, "keyed", execution=f"{execution}-exhaust", max_attempts=exhaustion_cap
        ).run(first_stage_only)
        ex_metrics = Index(exhaust_dir / "index.json").metrics()
        exhaustion_summary = {
            "max_attempts": exhaustion_cap,
            "first_status": ex_first.status,
            "reopen_status": ex_reopen.status,
            "calls_after_first": calls_after_first,
            "calls_after_reopen": ex_metrics["calls"],
            "unique_effects": ex_metrics["unique_effects"],
            "duplicates": ex_metrics["duplicates"],
        }

        audit = audit_pipeline_execution(
            stages=validated,
            execution=execution,
            keyed_outcome=keyed_outcome,
            keyed_snapshot=keyed_runner.index.snapshot(),
            keyed_events=keyed_runner.journal.events,
            nonces_allocated=len(allocated_nonces),
            cold_replay_outcomes=replay_outcomes,
            cold_replay_added_calls=cold_replay_added_calls,
            exhaustion_result=exhaustion_summary,
            exhaustion_cap=exhaustion_cap,
        )

        return {
            "keyed": {
                "status": keyed_outcome.status,
                "calls": after_replay_metrics["calls"],
                "initial_calls": calls_before_replays,
                "unique_effects": after_replay_metrics["unique_effects"],
                "duplicates": after_replay_metrics["duplicates"],
                "nonces_allocated": len(allocated_nonces),
                "transient_rejections_recorded": transient_rejections_recorded,
                "receipts": list(keyed_outcome.receipts),
                "cold_replays_executed": len(replay_outcomes),
                "cold_replay_added_calls": cold_replay_added_calls,
                "cold_replay_cache_hits": [o.cache_hits for o in replay_outcomes],
                "receipt_chains_identical": all(
                    o.receipts == keyed_outcome.receipts for o in replay_outcomes
                ),
            },
            "naive": {
                "status": naive_outcome.status,
                "calls": naive_metrics["calls"],
                "unique_effects": naive_metrics["unique_effects"],
                "duplicates": naive_metrics["duplicates"],
                "receipts": list(naive_outcome.receipts),
            },
            "retry_exhaustion": exhaustion_summary,
            "audit": audit,
        }

    if work_dir is not None:
        base_path = Path(work_dir)
        base_path.mkdir(parents=True, exist_ok=True)
        details = _run_in(base_path)
    else:
        with TemporaryDirectory() as tmp:
            details = _run_in(Path(tmp))

    keyed_info = details["keyed"]
    naive_info = details["naive"]
    audit_info = details["audit"]

    metrics = {
        "stage_count": len(validated),
        "max_attempts": max_attempts,
        "reject_attempts": reject_attempts,
        "keyed_unique_effects": keyed_info["unique_effects"],
        "keyed_duplicates": keyed_info["duplicates"],
        "naive_duplicates": naive_info["duplicates"],
        "nonces_allocated": keyed_info["nonces_allocated"],
        "transient_rejections_recovered": keyed_info["transient_rejections_recorded"],
        "cold_replays_executed": keyed_info["cold_replays_executed"],
        "cold_replay_added_calls": keyed_info["cold_replay_added_calls"],
        "cold_replay_cache_hits_per_pass": keyed_info["cold_replay_cache_hits"][0],
        "receipt_chains_identical": keyed_info["receipt_chains_identical"],
        "retry_exhaustion_verified": audit_info["checks"]["exhaustion_enforced_across_restart"],
        "audit_passed": audit_info["passed"],
    }

    return {
        "slug": SLUG,
        "title": TITLE,
        "summary": SUMMARY,
        "metrics": metrics,
        "result": {
            "execution": execution,
            "stages": [
                {
                    "stage_id": st.stage_id,
                    "operation": st.operation,
                    "payload": dict(st.payload),
                }
                for st in validated
            ],
            **details,
        },
    }
