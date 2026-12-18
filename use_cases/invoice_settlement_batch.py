"""Multi-step vendor invoice settlement across mid-batch crash waves.

Compares ``naive``, ``keyed``, and ``suppress`` recovery policies when a
treasury payout workflow is interrupted repeatedly across distinct failure
boundaries, quantifying overpayment cents, stranded funds, replay cache hits,
and full ledger-to-workflow reconciliation integrity.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import random
from tempfile import TemporaryDirectory
from typing import Any, Sequence

from stepguard.index import Index
from stepguard.journal import Event, validate as validate_journal
from stepguard.runner import Crash, FAILPOINTS, Item, Outcome, POLICIES, Runner
from stepguard.storage import canonical, digest

SLUG = "invoice_settlement_batch"
TITLE = "Multi-Step Invoice Settlement Across Crash Waves"
SUMMARY = (
    "Compares naive, keyed, and suppress recovery on a multi-invoice payout "
    "batch with repeated mid-batch crashes, measuring overpayment cents, "
    "stranded payouts, and end-to-end ledger reconciliation."
)

_VENDORS = (
    "Northwind Cloud",
    "Fabrikam Freight",
    "Coho Data Systems",
    "Alpine Compute",
    "Boreal Analytics",
    "Cedar Logistics",
    "Redwood Storage",
    "Cascade Telemetry",
)
_COST_CENTERS = ("infra", "data", "security", "fulfillment")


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
class InvoiceSpec:
    """Single vendor disbursement step in a settlement batch."""

    invoice_id: str
    vendor: str
    amount_cents: int
    currency: str = "USD"
    cost_center: str = "ops"

    def to_payload(self) -> dict[str, Any]:
        return {
            "amount_cents": self.amount_cents,
            "cost_center": self.cost_center,
            "currency": self.currency,
            "vendor": self.vendor,
        }

    def to_item(self) -> Item:
        return Item(
            item_id=self.invoice_id,
            payload=self.to_payload(),
            name="settle_invoice",
        )


@dataclass(frozen=True)
class FaultWave:
    """Scheduled worker crash (and optional transient rejections) on one step."""

    item_index: int
    failpoint: str
    reject_attempts: int = 0


def validate_invoices(invoices: Sequence[InvoiceSpec]) -> tuple[InvoiceSpec, ...]:
    """Validate and freeze a non-empty invoice batch with unique IDs."""
    if not isinstance(invoices, Sequence) or isinstance(invoices, (str, bytes)):
        raise ValueError("invoices must be a sequence of InvoiceSpec")
    if len(invoices) == 0:
        raise ValueError("invoices must contain at least one invoice")
    seen_ids: set[str] = set()
    validated: list[InvoiceSpec] = []
    for idx, inv in enumerate(invoices):
        if not isinstance(inv, InvoiceSpec):
            raise ValueError(f"invoices[{idx}] must be an InvoiceSpec")
        invoice_id = _require_nonempty_str(inv.invoice_id, f"invoices[{idx}].invoice_id")
        if invoice_id in seen_ids:
            raise ValueError(f"Duplicate invoice_id: {invoice_id!r}")
        seen_ids.add(invoice_id)
        vendor = _require_nonempty_str(inv.vendor, f"invoices[{idx}].vendor")
        amount_cents = _require_int(inv.amount_cents, f"invoices[{idx}].amount_cents", minimum=1)
        currency = _require_nonempty_str(inv.currency, f"invoices[{idx}].currency")
        if len(currency) != 3 or not currency.isascii() or not currency.isalpha() or currency != currency.upper():
            raise ValueError(f"invoices[{idx}].currency must be a 3-letter uppercase ISO code")
        cost_center = _require_nonempty_str(inv.cost_center, f"invoices[{idx}].cost_center")
        spec = InvoiceSpec(
            invoice_id=invoice_id,
            vendor=vendor,
            amount_cents=amount_cents,
            currency=currency,
            cost_center=cost_center,
        )
        canonical(spec.to_payload())
        validated.append(spec)
    return tuple(validated)


def validate_fault_waves(fault_waves: Sequence[FaultWave], item_count: int) -> tuple[FaultWave, ...]:
    """Validate a sequence of scheduled fault waves against batch size."""
    _require_int(item_count, "item_count", minimum=1)
    if not isinstance(fault_waves, Sequence) or isinstance(fault_waves, (str, bytes)):
        raise ValueError("fault_waves must be a sequence of FaultWave")
    validated: list[FaultWave] = []
    for idx, wave in enumerate(fault_waves):
        if not isinstance(wave, FaultWave):
            raise ValueError(f"fault_waves[{idx}] must be a FaultWave")
        item_idx = _require_int(wave.item_index, f"fault_waves[{idx}].item_index", minimum=0)
        if item_idx >= item_count:
            raise ValueError(
                f"fault_waves[{idx}].item_index ({item_idx}) out of range for {item_count} invoices"
            )
        if wave.failpoint not in FAILPOINTS:
            raise ValueError(f"fault_waves[{idx}].failpoint must be one of {FAILPOINTS}")
        rejects = _require_int(wave.reject_attempts, f"fault_waves[{idx}].reject_attempts", minimum=0)
        validated.append(FaultWave(item_index=item_idx, failpoint=wave.failpoint, reject_attempts=rejects))
    return tuple(validated)


def generate_invoice_batch(count: int = 6, seed: int = 42) -> list[InvoiceSpec]:
    """Deterministically generate a realistic multi-vendor invoice batch."""
    _require_int(count, "count", minimum=1)
    _require_int(seed, "seed")
    rng = random.Random(seed)
    invoices: list[InvoiceSpec] = []
    for i in range(count):
        vendor = _VENDORS[rng.randrange(len(_VENDORS))]
        cost_center = _COST_CENTERS[rng.randrange(len(_COST_CENTERS))]
        # Realistic dollar-and-cent invoice amounts ($125.00 to $4,950.00).
        amount_cents = rng.randint(125, 4950) * 100 + rng.choice((0, 25, 50, 75))
        invoices.append(
            InvoiceSpec(
                invoice_id=f"INV-{i + 1:04d}",
                vendor=vendor,
                amount_cents=amount_cents,
                currency="USD",
                cost_center=cost_center,
            )
        )
    return invoices


def default_fault_waves(invoice_count: int) -> list[FaultWave]:
    """Build a representative multi-boundary crash schedule for ``invoice_count`` items."""
    _require_int(invoice_count, "invoice_count", minimum=1)
    if invoice_count == 1:
        return [FaultWave(item_index=0, failpoint="after-effect")]
    if invoice_count == 2:
        return [
            FaultWave(item_index=0, failpoint="after-effect"),
            FaultWave(item_index=1, failpoint="after-start"),
        ]
    if invoice_count == 3:
        return [
            FaultWave(item_index=0, failpoint="after-effect"),
            FaultWave(item_index=1, failpoint="before-start-ack"),
            FaultWave(item_index=2, failpoint="after-done"),
        ]
    mid_a = invoice_count // 3
    mid_b = (2 * invoice_count) // 3
    if mid_b == mid_a:
        mid_b = min(invoice_count - 2, mid_a + 1)
    return [
        FaultWave(item_index=0, failpoint="after-effect"),
        FaultWave(item_index=mid_a, failpoint="before-start-ack"),
        FaultWave(item_index=mid_b, failpoint="after-start"),
        FaultWave(item_index=invoice_count - 1, failpoint="after-done"),
    ]


def audit_settlement_ledger(
    invoices: Sequence[InvoiceSpec],
    execution: str,
    outcome: Outcome,
    index_snapshot: dict[str, Any],
    journal_events: Sequence[Event],
    *,
    policy: str | None = None,
) -> dict[str, Any]:
    """Independently verify ledger, journal, and financial reconciliation invariants.

    Performs per-invoice accounting so an overpayment on one invoice can never
    cancel out a missing payment on another invoice.
    """
    validated = validate_invoices(invoices)
    _require_nonempty_str(execution, "execution")
    if policy is not None and policy not in POLICIES:
        raise ValueError(f"Unsupported policy {policy!r}; expected one of {POLICIES}")
    if not isinstance(outcome, Outcome):
        raise ValueError("outcome must be a stepguard Outcome")
    if not isinstance(index_snapshot, dict) or not isinstance(index_snapshot.get("entries"), list):
        raise ValueError("index_snapshot must be a dict containing an 'entries' list")

    entries: list[dict[str, Any]] = index_snapshot["entries"]
    invoice_by_id = {inv.invoice_id: inv for inv in validated}
    expected_payloads = {inv.invoice_id: inv.to_payload() for inv in validated}
    expected_digests = {
        inv.invoice_id: digest([execution, inv.invoice_id, expected_payloads[inv.invoice_id]])
        for inv in validated
    }

    total_scheduled_cents = sum(inv.amount_cents for inv in validated)
    total_disbursed_cents = 0
    overpayment_cents = 0
    missing_cents = 0
    unrecognized_entries = 0
    digest_mismatches = 0
    entries_by_item: dict[str, list[dict[str, Any]]] = {}

    for entry in entries:
        if not isinstance(entry, dict):
            unrecognized_entries += 1
            continue
        payload = entry.get("payload")
        amt = payload.get("amount_cents") if isinstance(payload, dict) else None
        if type(amt) is int and amt > 0:
            total_disbursed_cents += amt
        item_id = entry.get("item")
        entry_exec = entry.get("execution")
        if (
            isinstance(entry_exec, str)
            and isinstance(item_id, str)
            and entry_exec == execution
            and item_id in invoice_by_id
        ):
            entries_by_item.setdefault(item_id, []).append(entry)
            if not _entry_matches_canonical(
                entry,
                execution,
                item_id,
                expected_payloads[item_id],
                expected_digests[item_id],
            ):
                digest_mismatches += 1
        else:
            unrecognized_entries += 1
            if type(amt) is int and amt > 0:
                overpayment_cents += amt

    for inv in validated:
        matched = entries_by_item.get(inv.invoice_id, [])
        if not matched:
            missing_cents += inv.amount_cents
            continue
        paid_for_inv = sum(
            e["payload"]["amount_cents"]
            for e in matched
            if isinstance(e.get("payload"), dict) and type(e["payload"].get("amount_cents")) is int
        )
        if paid_for_inv > inv.amount_cents:
            overpayment_cents += paid_for_inv - inv.amount_cents
        elif paid_for_inv < inv.amount_cents:
            missing_cents += inv.amount_cents - paid_for_inv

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
    is_keyed = policy == "keyed"
    try:
        latest = validate_journal(list(journal_events))
        expected_ops = 2 * len(validated) if policy == "keyed" else len(validated)
        if policy is not None and len(latest) != expected_ops:
            journal_valid = False
        elif len(latest) not in {len(validated), 2 * len(validated)}:
            journal_valid = False
        if any(ev.kind != "DONE" or ev.op.execution != execution for ev in latest.values()):
            journal_valid = False
        if journal_valid:
            is_keyed = len(latest) == 2 * len(validated)
            step_receipts: list[str] = []
            for idx, inv in enumerate(validated):
                expected_op_digest = digest([inv.invoice_id, "settle_invoice", inv.to_payload()])
                step_pos = 2 * idx + 1 if is_keyed else idx
                step_ev = latest.get(step_pos)
                if (
                    step_ev is None
                    or step_ev.op.name != "settle_invoice"
                    or step_ev.op.digest != expected_op_digest
                ):
                    journal_valid = False
                    break
                if is_keyed:
                    key_ev = latest.get(2 * idx)
                    if (
                        key_ev is None
                        or key_ev.op.name != "request-key"
                        or key_ev.op.digest != expected_op_digest
                        or not isinstance(key_ev.value, str)
                        or not key_ev.value
                    ):
                        journal_valid = False
                        break
                    keyed_request_keys[inv.invoice_id] = key_ev.value
                step_receipts.append(str(step_ev.value))
            if journal_valid and tuple(step_receipts) != outcome.receipts:
                journal_valid = False
    except Exception:
        journal_valid = False

    workflow_done = outcome.status == "DONE"
    exact_entry_count = len(entries) == len(validated)
    zero_duplicates = duplicate_count == 0
    all_items_committed = (
        unrecognized_entries == 0
        and digest_mismatches == 0
        and all(len(entries_by_item.get(inv.invoice_id, [])) == 1 for inv in validated)
    )

    if is_keyed:
        request_key_binding = (
            journal_valid
            and len(keyed_request_keys) == len(validated)
            and all(
                len(entries_by_item.get(inv.invoice_id, [])) == 1
                and isinstance(entries_by_item[inv.invoice_id][0].get("key"), str)
                and entries_by_item[inv.invoice_id][0].get("key") == keyed_request_keys[inv.invoice_id]
                for inv in validated
            )
        )
    elif policy in {"naive", "suppress"}:
        request_key_binding = all(
            all(e.get("key") is None for e in entries_by_item.get(inv.invoice_id, []))
            for inv in validated
        )
    else:
        request_key_binding = True

    receipt_list_exact_match = len(outcome.receipts) == len(validated)
    if receipt_list_exact_match:
        for inv, receipt in zip(validated, outcome.receipts):
            matched = entries_by_item.get(inv.invoice_id, [])
            if len(matched) != 1 or matched[0].get("receipt") != receipt:
                receipt_list_exact_match = False
                break

    amount_reconciled = (
        total_disbursed_cents == total_scheduled_cents
        and overpayment_cents == 0
        and missing_cents == 0
    )

    checks = {
        "workflow_done": workflow_done,
        "exact_entry_count": exact_entry_count,
        "zero_duplicates": zero_duplicates,
        "all_items_committed_with_matching_digest": all_items_committed,
        "request_key_binding": request_key_binding,
        "receipt_list_exact_match": receipt_list_exact_match,
        "amount_reconciled": amount_reconciled,
        "journal_valid": journal_valid,
    }
    failures = [name for name, ok in checks.items() if not ok]

    return {
        "passed": len(failures) == 0,
        "checks": checks,
        "failures": failures,
        "total_scheduled_cents": total_scheduled_cents,
        "total_disbursed_cents": total_disbursed_cents,
        "overpayment_cents": overpayment_cents,
        "missing_cents": missing_cents,
        "duplicate_entries": duplicate_count,
        "unrecognized_entries": unrecognized_entries,
        "digest_mismatches": digest_mismatches,
    }


def _execute_policy(
    policy_dir: Path,
    policy: str,
    invoices: tuple[InvoiceSpec, ...],
    items: list[Item],
    fault_waves: tuple[FaultWave, ...],
    execution: str,
    max_attempts: int,
) -> dict[str, Any]:
    crashes_triggered = 0
    runner_invocations = 0
    final_outcome: Outcome | None = None
    halted_early = False

    for wave in fault_waves:
        runner = Runner(policy_dir, policy, execution=execution, max_attempts=max_attempts)
        runner_invocations += 1
        try:
            outcome = runner.run(
                items,
                failpoint=wave.failpoint,
                crash_item=wave.item_index,
                reject_attempts=wave.reject_attempts,
            )
        except Crash:
            crashes_triggered += 1
            continue
        final_outcome = outcome
        if outcome.status in {"INTERRUPTED", "FAILED", "DONE"}:
            halted_early = outcome.status != "DONE"
            break

    if final_outcome is None:
        runner = Runner(policy_dir, policy, execution=execution, max_attempts=max_attempts)
        runner_invocations += 1
        final_outcome = runner.run(items)
    else:
        runner = Runner(policy_dir, policy, execution=execution, max_attempts=max_attempts)
        if halted_early:
            # Verify restarting a halted workflow does not advance or duplicate.
            runner_invocations += 1
            confirm = runner.run(items)
            final_outcome = confirm

    snapshot = runner.index.snapshot()
    idx_metrics = runner.index.metrics()
    audit = audit_settlement_ledger(
        invoices=invoices,
        execution=execution,
        outcome=final_outcome,
        index_snapshot=snapshot,
        journal_events=runner.journal.events,
        policy=policy,
    )

    committed_ids = {
        e["item"]
        for e in snapshot["entries"]
        if e.get("execution") == execution
    }
    acknowledged_count = len(final_outcome.receipts)
    unacknowledged_committed = max(0, len(committed_ids) - acknowledged_count)

    return {
        "policy": policy,
        "status": final_outcome.status,
        "calls": idx_metrics["calls"],
        "unique_effects": idx_metrics["unique_effects"],
        "duplicates": idx_metrics["duplicates"],
        "unresolved": int(final_outcome.status == "INTERRUPTED"),
        "crashes_triggered": crashes_triggered,
        "runner_invocations": runner_invocations,
        "final_pass_cache_hits": final_outcome.cache_hits,
        "receipt_count": acknowledged_count,
        "receipt_coverage": round(acknowledged_count / len(invoices), 4),
        "unacknowledged_committed_invoices": unacknowledged_committed,
        "receipts": list(final_outcome.receipts),
        "total_scheduled_cents": audit["total_scheduled_cents"],
        "total_disbursed_cents": audit["total_disbursed_cents"],
        "overpayment_cents": audit["overpayment_cents"],
        "missing_cents": audit["missing_cents"],
        "reconciliation_passed": audit["passed"],
        "audit_failures": list(audit["failures"]),
        "journal_event_count": len(runner.journal.events),
    }


def run_invoice_settlement_batch(
    *,
    invoices: Sequence[InvoiceSpec] | None = None,
    invoice_count: int = 6,
    fault_waves: Sequence[FaultWave] | None = None,
    max_attempts: int = 1,
    seed: int = 42,
    execution: str = "settlement-batch-1",
    policies: Sequence[str] = POLICIES,
    work_dir: Path | None = None,
) -> dict[str, Any]:
    """Run multi-wave invoice settlement across the requested recovery policies."""
    _require_int(max_attempts, "max_attempts", minimum=1)
    _require_int(seed, "seed")
    _require_nonempty_str(execution, "execution")

    if not isinstance(policies, Sequence) or isinstance(policies, (str, bytes)) or not policies:
        raise ValueError("policies must be a non-empty sequence of valid policy names")
    seen_policies: set[str] = set()
    validated_policies: list[str] = []
    for p in policies:
        if p not in POLICIES:
            raise ValueError(f"Unsupported policy {p!r}; expected one of {POLICIES}")
        if p in seen_policies:
            raise ValueError(f"Duplicate policy {p!r}")
        seen_policies.add(p)
        validated_policies.append(p)

    if invoices is None:
        batch = validate_invoices(generate_invoice_batch(count=invoice_count, seed=seed))
    else:
        batch = validate_invoices(invoices)

    if fault_waves is None:
        waves = validate_fault_waves(default_fault_waves(len(batch)), len(batch))
    else:
        waves = validate_fault_waves(fault_waves, len(batch))

    items = [inv.to_item() for inv in batch]
    total_scheduled_cents = sum(inv.amount_cents for inv in batch)

    def _run_in(root: Path) -> dict[str, dict[str, Any]]:
        for pol in validated_policies:
            pol_dir = root / pol
            if (pol_dir / "workflow.json").exists() or (pol_dir / "index.json").exists():
                raise ValueError(f"work_dir already contains store state for policy {pol!r}")
        results: dict[str, dict[str, Any]] = {}
        for pol in validated_policies:
            pol_dir = root / pol
            pol_dir.mkdir(parents=True, exist_ok=True)
            results[pol] = _execute_policy(
                policy_dir=pol_dir,
                policy=pol,
                invoices=batch,
                items=items,
                fault_waves=waves,
                execution=execution,
                max_attempts=max_attempts,
            )
        return results

    if work_dir is not None:
        base_path = Path(work_dir)
        policy_results = _run_in(base_path)
    else:
        with TemporaryDirectory() as tmp:
            policy_results = _run_in(Path(tmp))

    keyed_res = policy_results.get("keyed")
    naive_res = policy_results.get("naive")
    suppress_res = policy_results.get("suppress")

    metrics: dict[str, Any] = {
        "invoice_count": len(batch),
        "fault_wave_count": len(waves),
        "total_scheduled_cents": total_scheduled_cents,
        "keyed_reconciliation_passed": bool(keyed_res["reconciliation_passed"]) if keyed_res else None,
        "keyed_duplicates": keyed_res["duplicates"] if keyed_res else None,
        "keyed_overpayment_cents": keyed_res["overpayment_cents"] if keyed_res else None,
        "keyed_missing_cents": keyed_res["missing_cents"] if keyed_res else None,
        "keyed_calls": keyed_res["calls"] if keyed_res else None,
        "keyed_final_pass_cache_hits": keyed_res["final_pass_cache_hits"] if keyed_res else None,
        "naive_duplicates": naive_res["duplicates"] if naive_res else None,
        "naive_overpayment_cents": naive_res["overpayment_cents"] if naive_res else None,
        "suppress_unresolved": suppress_res["unresolved"] if suppress_res else None,
        "suppress_missing_cents": suppress_res["missing_cents"] if suppress_res else None,
    }

    return {
        "slug": SLUG,
        "title": TITLE,
        "summary": SUMMARY,
        "metrics": metrics,
        "result": {
            "execution": execution,
            "max_attempts": max_attempts,
            "invoices": [
                {
                    "invoice_id": inv.invoice_id,
                    "vendor": inv.vendor,
                    "amount_cents": inv.amount_cents,
                    "currency": inv.currency,
                    "cost_center": inv.cost_center,
                }
                for inv in batch
            ],
            "fault_waves": [
                {
                    "item_index": w.item_index,
                    "failpoint": w.failpoint,
                    "reject_attempts": w.reject_attempts,
                }
                for w in waves
            ],
            "policies": policy_results,
        },
    }
