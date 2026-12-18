"""Comprehensive offline unit tests for practical use cases and benchmarks."""

from __future__ import annotations

import copy
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from benchmarks.bench_use_cases import run_benchmarks
from stepguard.index import Index
from stepguard.journal import Event, Operation
from stepguard.runner import Crash, Item, Outcome, Runner
from use_cases.durable_tool_pipeline import (
    SLUG as PIPELINE_SLUG,
    StageSpec,
    audit_pipeline_execution,
    generate_pipeline_stages,
    run_durable_tool_pipeline,
)
from use_cases.invoice_settlement_batch import (
    FaultWave,
    InvoiceSpec,
    SLUG as SETTLEMENT_SLUG,
    audit_settlement_ledger,
    generate_invoice_batch,
    run_invoice_settlement_batch,
)
from use_cases.reconciliation_recovery_gate import (
    EntitlementSpec,
    SLUG as RECON_SLUG,
    generate_entitlement_batch,
    reconcile_interrupted_store,
    run_reconciliation_recovery_gate,
    verify_safety_gates,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def _offline_env(**extra: str) -> dict[str, str]:
    env = dict(os.environ)
    for key in (
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "GEMINI_API_KEY",
        "GOOGLE_API_KEY",
        "AZURE_OPENAI_API_KEY",
    ):
        env.pop(key, None)
    env["PYTHONUTF8"] = "1"
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env.update(extra)
    return env


class InvoiceSettlementBatchTests(unittest.TestCase):
    def test_default_batch_financial_accounting_and_policy_comparison(self):
        out = run_invoice_settlement_batch(seed=42)
        self.assertEqual(out["slug"], SETTLEMENT_SLUG)
        metrics = out["metrics"]
        policies = out["result"]["policies"]
        invoices = out["result"]["invoices"]
        expected_total = sum(inv["amount_cents"] for inv in invoices)

        self.assertEqual(metrics["invoice_count"], 6)
        self.assertEqual(metrics["fault_wave_count"], 4)
        self.assertEqual(metrics["total_scheduled_cents"], expected_total)

        # Keyed settles every invoice penny-accurately with zero duplicates.
        keyed = policies["keyed"]
        self.assertEqual(keyed["status"], "DONE")
        self.assertTrue(keyed["reconciliation_passed"])
        self.assertEqual(keyed["audit_failures"], [])
        self.assertEqual(keyed["duplicates"], 0)
        self.assertEqual(keyed["unique_effects"], 6)
        self.assertEqual(keyed["calls"], 8)
        self.assertEqual(keyed["crashes_triggered"], 4)
        self.assertEqual(keyed["runner_invocations"], 5)
        self.assertEqual(keyed["final_pass_cache_hits"], 12)
        self.assertEqual(keyed["overpayment_cents"], 0)
        self.assertEqual(keyed["missing_cents"], 0)
        self.assertEqual(keyed["total_disbursed_cents"], expected_total)
        self.assertEqual(keyed["receipt_coverage"], 1.0)
        self.assertEqual(
            keyed["receipts"],
            [f"entry-{i:04d}" for i in range(1, 7)],
        )

        # Naive duplicates the two post-effect crash steps (indices 0 and 2).
        naive = policies["naive"]
        self.assertEqual(naive["status"], "DONE")
        self.assertFalse(naive["reconciliation_passed"])
        self.assertEqual(naive["duplicates"], 2)
        self.assertEqual(naive["calls"], 8)
        expected_overpay = invoices[0]["amount_cents"] + invoices[2]["amount_cents"]
        self.assertEqual(naive["overpayment_cents"], expected_overpay)
        self.assertEqual(naive["missing_cents"], 0)
        self.assertIn("zero_duplicates", naive["audit_failures"])
        self.assertIn("amount_reconciled", naive["audit_failures"])
        self.assertIn("receipt_list_exact_match", naive["audit_failures"])

        # Suppress halts after item 0's after-effect crash, stranding items 1..5.
        suppress = policies["suppress"]
        self.assertEqual(suppress["status"], "INTERRUPTED")
        self.assertFalse(suppress["reconciliation_passed"])
        self.assertEqual(suppress["duplicates"], 0)
        self.assertEqual(suppress["unresolved"], 1)
        self.assertEqual(suppress["calls"], 1)
        self.assertEqual(suppress["unique_effects"], 1)
        self.assertEqual(suppress["unacknowledged_committed_invoices"], 1)
        self.assertEqual(suppress["receipt_coverage"], 0.0)
        expected_missing = sum(inv["amount_cents"] for inv in invoices[1:])
        self.assertEqual(suppress["missing_cents"], expected_missing)
        self.assertEqual(suppress["overpayment_cents"], 0)

    def test_audit_catches_offsetting_overpayment_and_missing_invoice(self):
        invoices = [
            InvoiceSpec("INV-A", "Vendor A", 10000),
            InvoiceSpec("INV-B", "Vendor B", 10000),
        ]
        # Invoice A paid twice (+10000), Invoice B omitted (-10000): totals match
        # but per-invoice reconciliation MUST flag both overpayment and missing!
        with tempfile.TemporaryDirectory() as tmp:
            idx = Index(Path(tmp) / "index.json")
            r1 = idx.append("exec-1", "INV-A", invoices[0].to_payload())
            r2 = idx.append("exec-1", "INV-A", invoices[0].to_payload())
            snapshot = idx.snapshot()

        audit = audit_settlement_ledger(
            invoices=invoices,
            execution="exec-1",
            outcome=Outcome((r1, r2), 0, "DONE"),
            index_snapshot=snapshot,
            journal_events=[],
            policy="naive",
        )
        self.assertFalse(audit["passed"])
        self.assertEqual(audit["total_disbursed_cents"], audit["total_scheduled_cents"])
        self.assertEqual(audit["overpayment_cents"], 10000)
        self.assertEqual(audit["missing_cents"], 10000)
        self.assertIn("zero_duplicates", audit["failures"])
        self.assertIn("all_items_committed_with_matching_digest", audit["failures"])
        self.assertIn("amount_reconciled", audit["failures"])
        self.assertIn("journal_valid", audit["failures"])

    def test_audit_catches_tampered_payload_swapped_receipts_and_wrong_execution(self):
        invoices = [
            InvoiceSpec("INV-1", "Vendor One", 5000),
            InvoiceSpec("INV-2", "Vendor Two", 7500),
        ]
        items = [inv.to_item() for inv in invoices]
        with tempfile.TemporaryDirectory() as tmp:
            runner = Runner(Path(tmp), "keyed", execution="exec-clean")
            outcome = runner.run(items)
            snapshot = runner.index.snapshot()
            events = list(runner.journal.events)

        # Clean run passes.
        clean = audit_settlement_ledger(
            invoices, "exec-clean", outcome, snapshot, events, policy="keyed"
        )
        self.assertTrue(clean["passed"])

        # Swapped receipt order in Outcome must fail receipt & journal checks.
        swapped = Outcome((outcome.receipts[1], outcome.receipts[0]), outcome.cache_hits, "DONE")
        bad_receipts = audit_settlement_ledger(
            invoices, "exec-clean", swapped, snapshot, events, policy="keyed"
        )
        self.assertFalse(bad_receipts["passed"])
        self.assertIn("receipt_list_exact_match", bad_receipts["failures"])
        self.assertIn("journal_valid", bad_receipts["failures"])

        # Tampered ledger entry payload must fail digest & amount checks.
        tampered = copy.deepcopy(snapshot)
        tampered["entries"][0]["payload"]["amount_cents"] = 5001
        bad_payload = audit_settlement_ledger(
            invoices, "exec-clean", outcome, tampered, events, policy="keyed"
        )
        self.assertFalse(bad_payload["passed"])
        self.assertIn("all_items_committed_with_matching_digest", bad_payload["failures"])
        self.assertIn("amount_reconciled", bad_payload["failures"])

        # Tampered index receipt alone (journal, payload, key, digest intact) must fail receipt check.
        bad_idx_rec = copy.deepcopy(snapshot)
        bad_idx_rec["entries"][0]["receipt"] = "entry-9999"
        res_idx_rec = audit_settlement_ledger(
            invoices, "exec-clean", outcome, bad_idx_rec, events, policy="keyed"
        )
        self.assertFalse(res_idx_rec["passed"])
        self.assertEqual(res_idx_rec["failures"], ["receipt_list_exact_match"])

        # JSON type-coercion tamper (int 1 -> bool True / float 1.0 with unchanged digest)
        # MUST fail canonical digest verification.
        unit_inv = [InvoiceSpec("INV-UNIT", "Unit Corp", 1)]
        with tempfile.TemporaryDirectory() as tmp2:
            r_unit = Runner(Path(tmp2), "keyed", execution="exec-unit")
            out_unit = r_unit.run([unit_inv[0].to_item()])
            snap_unit = r_unit.index.snapshot()
            ev_unit = list(r_unit.journal.events)
        for coerced_val in (True, 1.0):
            coerced_snap = copy.deepcopy(snap_unit)
            coerced_snap["entries"][0]["payload"]["amount_cents"] = coerced_val
            res_coerced = audit_settlement_ledger(
                unit_inv, "exec-unit", out_unit, coerced_snap, ev_unit, policy="keyed"
            )
            self.assertFalse(res_coerced["passed"])
            self.assertEqual(res_coerced["digest_mismatches"], 1)
            self.assertIn("all_items_committed_with_matching_digest", res_coerced["failures"])

        # Invalid policy name rejected cleanly.
        with self.assertRaises(ValueError):
            audit_settlement_ledger(
                invoices, "exec-clean", outcome, snapshot, events, policy="bogus"
            )

        # Forged non-None key on an unkeyed naive store fails request_key_binding.
        with tempfile.TemporaryDirectory() as tmp3:
            r_naive = Runner(Path(tmp3), "naive", execution="exec-naive")
            out_naive = r_naive.run(items)
            snap_naive = copy.deepcopy(r_naive.index.snapshot())
            snap_naive["entries"][0]["key"] = "unexpected-key"
            res_naive_key = audit_settlement_ledger(
                invoices, "exec-naive", out_naive, snap_naive, r_naive.journal.events, policy="naive"
            )
            self.assertFalse(res_naive_key["passed"])
            self.assertEqual(res_naive_key["failures"], ["request_key_binding"])

        # Wrong execution ID must fail.
        bad_exec = audit_settlement_ledger(
            invoices, "exec-other", outcome, snapshot, events, policy="keyed"
        )
        self.assertFalse(bad_exec["passed"])
        self.assertIn("journal_valid", bad_exec["failures"])

        # Full-length DONE-only event list (exact positions, digests, and receipts,
        # missing START transitions) MUST fail journal_valid via validate_journal.
        done_only = [e for e in events if e.kind == "DONE"]
        self.assertEqual(len(done_only), 2 * len(invoices))
        bad_transitions = audit_settlement_ledger(
            invoices, "exec-clean", outcome, snapshot, done_only, policy="keyed"
        )
        self.assertFalse(bad_transitions["passed"])
        self.assertIn("journal_valid", bad_transitions["failures"])

        # Stripped or forged index request-key on a keyed run MUST fail request_key_binding.
        for bad_key in (None, "forged-wrong-key"):
            key_tampered = copy.deepcopy(snapshot)
            key_tampered["entries"][0]["key"] = bad_key
            res_key = audit_settlement_ledger(
                invoices, "exec-clean", outcome, key_tampered, events, policy="keyed"
            )
            self.assertFalse(res_key["passed"])
            self.assertIn("request_key_binding", res_key["failures"])

        # Malformed snapshot entries (unhashable fields / non-dict) must not crash.
        malformed_snap = {
            "calls": 2,
            "entries": ["not-a-dict", {"execution": ["bad"], "item": {"x": 1}}],
        }
        bad_malformed = audit_settlement_ledger(
            invoices, "exec-clean", outcome, malformed_snap, events, policy="keyed"
        )
        self.assertFalse(bad_malformed["passed"])
        self.assertEqual(bad_malformed["unrecognized_entries"], 2)

        # Single-event corrupt journal transition must also fail.
        corrupt_event = Event(
            op=Operation("exec-clean", 0, "request-key", "0" * 64),
            attempt=1,
            kind="DONE",
            value="bad-key",
        )
        bad_journal = audit_settlement_ledger(
            invoices, "exec-clean", outcome, snapshot, [corrupt_event], policy="keyed"
        )
        self.assertFalse(bad_journal["passed"])
        self.assertIn("journal_valid", bad_journal["failures"])

    def test_edge_cases_single_invoice_no_faults_and_repeated_same_item_crashes(self):
        # Single invoice with zero faults: all three policies pass reconciliation.
        single = [InvoiceSpec("INV-ONLY", "Solo Corp", 4200)]
        clean = run_invoice_settlement_batch(invoices=single, fault_waves=[])
        for pol in ("naive", "keyed", "suppress"):
            self.assertTrue(clean["result"]["policies"][pol]["reconciliation_passed"])
            self.assertEqual(clean["result"]["policies"][pol]["duplicates"], 0)
            self.assertEqual(clean["result"]["policies"][pol]["calls"], 1)

        # Two consecutive crashes on the same invoice (after-effect then after-done).
        double_hit = run_invoice_settlement_batch(
            invoices=single,
            fault_waves=[FaultWave(0, "after-effect"), FaultWave(0, "after-done")],
            policies=("naive", "keyed"),
        )
        self.assertTrue(double_hit["result"]["policies"]["keyed"]["reconciliation_passed"])
        self.assertEqual(double_hit["result"]["policies"]["keyed"]["crashes_triggered"], 2)
        self.assertEqual(double_hit["result"]["policies"]["naive"]["duplicates"], 1)

        # Explicit retry under suppress (max_attempts=2) duplicates on after-effect.
        retry_sup = run_invoice_settlement_batch(
            invoices=single,
            fault_waves=[FaultWave(0, "after-effect")],
            max_attempts=2,
            policies=("suppress",),
        )
        sup_row = retry_sup["result"]["policies"]["suppress"]
        self.assertEqual(sup_row["status"], "DONE")
        self.assertEqual(sup_row["duplicates"], 1)
        self.assertFalse(sup_row["reconciliation_passed"])

    def test_invalid_inputs_and_dirty_work_dir_rejected(self):
        with self.assertRaises(ValueError):
            run_invoice_settlement_batch(invoices=[])
        with self.assertRaises(ValueError):
            run_invoice_settlement_batch(
                invoices=[InvoiceSpec("DUP", "A", 100), InvoiceSpec("DUP", "B", 200)]
            )
        with self.assertRaises(ValueError):
            run_invoice_settlement_batch(invoices=[InvoiceSpec("INV-1", "A", 0)])
        with self.assertRaises(ValueError):
            run_invoice_settlement_batch(invoices=[InvoiceSpec("INV-1", "A", True)])  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            run_invoice_settlement_batch(invoices=[InvoiceSpec("INV-1", "A", 100, currency="usd")])
        with self.assertRaises(ValueError):
            run_invoice_settlement_batch(
                invoice_count=2, fault_waves=[FaultWave(2, "after-effect")]
            )
        with self.assertRaises(ValueError):
            run_invoice_settlement_batch(
                invoice_count=2, fault_waves=[FaultWave(0, "bad-failpoint")]
            )
        with self.assertRaises(ValueError):
            run_invoice_settlement_batch(max_attempts=0)
        with self.assertRaises(ValueError):
            run_invoice_settlement_batch(policies=("keyed", "keyed"))
        with self.assertRaises(ValueError):
            generate_invoice_batch(count=0)

        with tempfile.TemporaryDirectory() as tmp:
            wdir = Path(tmp) / "reuse"
            run_invoice_settlement_batch(invoice_count=2, policies=("keyed",), work_dir=wdir)
            with self.assertRaises(ValueError):
                run_invoice_settlement_batch(invoice_count=2, policies=("keyed",), work_dir=wdir)

        # Pre-check dirty work_dir atomically: if only a later policy subdir is dirty,
        # earlier policy subdirs must NOT be created or populated.
        with tempfile.TemporaryDirectory() as tmp:
            wdir = Path(tmp) / "partial_dirty"
            (wdir / "suppress").mkdir(parents=True, exist_ok=True)
            (wdir / "suppress" / "workflow.json").write_text("{}", encoding="utf-8")
            with self.assertRaises(ValueError):
                run_invoice_settlement_batch(invoice_count=2, work_dir=wdir)
            self.assertFalse((wdir / "naive").exists())
            self.assertFalse((wdir / "keyed").exists())

    def test_determinism_and_mutation_isolation(self):
        first = run_invoice_settlement_batch(seed=77)
        snapshot_copy = copy.deepcopy(first)
        first["metrics"]["keyed_duplicates"] = 999
        first["result"]["policies"]["keyed"]["receipts"].append("tampered")
        second = run_invoice_settlement_batch(seed=77)
        self.assertEqual(snapshot_copy, second)


class ReconciliationRecoveryGateTests(unittest.TestCase):
    def test_default_reconciliation_classification_and_safety_gates(self):
        out = run_reconciliation_recovery_gate(seed=42)
        self.assertEqual(out["slug"], RECON_SLUG)
        metrics = out["metrics"]
        result = out["result"]

        self.assertEqual(metrics["entitlement_count"], 4)
        self.assertEqual(metrics["committed_unacked_detected"], 1)
        self.assertEqual(metrics["not_dispatched_detected"], 1)
        self.assertEqual(metrics["pending_unstarted_protected"], 2)
        self.assertEqual(metrics["integrity_mismatches"], 0)
        self.assertEqual(metrics["unsafe_suppress_retry_duplicates"], 1)
        self.assertEqual(metrics["keyed_recovery_duplicates"], 0)
        self.assertEqual(metrics["drift_attacks_blocked"], 6)
        self.assertEqual(metrics["drift_probes_total"], 6)
        self.assertEqual(metrics["key_conflicts_blocked"], 3)
        self.assertEqual(metrics["key_conflict_probes_total"], 3)
        self.assertEqual(metrics["drift_store_bytes_mutated"], 0)
        self.assertEqual(metrics["key_conflict_entry_mutations"], 0)
        self.assertEqual(metrics["key_conflict_calls_recorded"], 3)
        self.assertEqual(metrics["committed_entry_or_drift_mutations"], 0)
        self.assertTrue(metrics["all_guards_passed"])

        # Inspect exact item-by-item classifications for after-effect vs after-start.
        ae_items = result["after_effect_reconciliation"]["items"]
        self.assertEqual(
            [row["classification"] for row in ae_items],
            ["COMPLETED", "COMMITTED_UNACKED", "PENDING_UNSTARTED", "PENDING_UNSTARTED"],
        )
        self.assertEqual(ae_items[1]["recommended_action"], "adopt_service_receipt")
        self.assertEqual(ae_items[1]["service_receipts"], ["entry-0002"])

        as_items = result["after_start_reconciliation"]["items"]
        self.assertEqual(
            [row["classification"] for row in as_items],
            ["COMPLETED", "NOT_DISPATCHED", "PENDING_UNSTARTED", "PENDING_UNSTARTED"],
        )
        self.assertEqual(as_items[1]["recommended_action"], "schedule_keyed_retry")
        self.assertEqual(as_items[1]["service_entry_count"], 0)

        # Unsafe suppress retry actually completes with 1 duplicate.
        unsafe = result["unsafe_suppress_retry"]
        self.assertEqual(unsafe["status"], "DONE")
        self.assertEqual(unsafe["unique_effects"], 4)
        self.assertEqual(unsafe["duplicates"], 1)
        self.assertEqual(unsafe["calls"], 5)

        # Keyed recovery completes cleanly with 0 duplicates.
        keyed = result["keyed_recovery"]
        self.assertEqual(keyed["status"], "DONE")
        self.assertEqual(keyed["unique_effects"], 4)
        self.assertEqual(keyed["duplicates"], 0)
        self.assertEqual(keyed["receipts"], ["entry-0001", "entry-0002", "entry-0003", "entry-0004"])

    def test_reconciler_detects_unlogged_writes_and_digest_tampering(self):
        specs = generate_entitlement_batch(count=2, seed=7)
        items = [s.to_item() for s in specs]

        # 1. Naive before-start-ack writes to index without recording START in journal.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with self.assertRaises(Crash):
                Runner(root, "naive", execution="ex-unlogged").run(
                    items, failpoint="before-start-ack", crash_item=0
                )
            rec = reconcile_interrupted_store(root, items, "ex-unlogged", policy="naive")
            self.assertEqual(rec["counts"]["INTEGRITY_MISMATCH"], 1)
            self.assertEqual(rec["items"][0]["classification"], "INTEGRITY_MISMATCH")
            self.assertEqual(rec["items"][0]["recommended_action"], "halt_for_manual_audit")

        # 2. Tampered digest on disk must be flagged as INTEGRITY_MISMATCH.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            Runner(root, "suppress", execution="ex-tamper").run(items)
            idx_path = root / "index.json"
            state = json.loads(idx_path.read_text(encoding="utf-8"))
            state["entries"][0]["payload"]["tier"] = 999
            state["entries"].append(
                {
                    "execution": "foreign-exec",
                    "item": "foreign-grant",
                    "payload": {"tier": 1},
                    "key": None,
                    "digest": "0" * 64,
                    "receipt": "entry-9999",
                }
            )
            idx_path.write_text(json.dumps(state), encoding="utf-8")
            rec = reconcile_interrupted_store(root, items, "ex-tamper", policy="suppress")
            self.assertEqual(rec["foreign_entries"], 1)
            self.assertFalse(rec["integrity_ok"])
            self.assertEqual(rec["items"][0]["classification"], "INTEGRITY_MISMATCH")
            self.assertEqual(rec["items"][1]["classification"], "COMPLETED")

    def test_reconciler_enforces_op_identity_truncated_plans_duplicates_and_policy(self):
        specs = generate_entitlement_batch(count=2, seed=42)
        items = [s.to_item() for s in specs]

        # Invalid policy on empty directory must raise ValueError.
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError):
                reconcile_interrupted_store(Path(tmp), items, "ex-1", policy="bogus-policy")

        # 1. Drifted operation name on DONE item -> INTEGRITY_MISMATCH.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            Runner(root, "suppress", execution="ex-1").run(items)
            drifted_op_items = [
                Item(items[0].item_id, dict(items[0].payload), "revoke_entitlement"),
                items[1],
            ]
            rec = reconcile_interrupted_store(root, drifted_op_items, "ex-1", policy="suppress")
            self.assertFalse(rec["integrity_ok"])
            self.assertEqual(rec["items"][0]["classification"], "INTEGRITY_MISMATCH")
            self.assertEqual(rec["items"][0]["recommended_action"], "halt_for_manual_audit")

            # Truncated plan (items[:1] against 2 recorded ops) -> extra_journal_ops & mismatch.
            trunc = reconcile_interrupted_store(root, items[:1], "ex-1", policy="suppress")
            self.assertFalse(trunc["integrity_ok"])
            self.assertEqual(trunc["extra_journal_ops"], 1)
            self.assertGreaterEqual(trunc["counts"]["INTEGRITY_MISMATCH"], 1)

        # 2. Mutated payload & wrong execution on after-start INTERRUPTED item -> INTEGRITY_MISMATCH.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with self.assertRaises(Crash):
                Runner(root, "suppress", execution="exec-REAL", max_attempts=1).run(
                    items, failpoint="after-start", crash_item=1
                )
            Runner(root, "suppress", execution="exec-REAL", max_attempts=1).run(items)

            mutated_payload = dict(items[1].payload, tier=999)
            rec_payload = reconcile_interrupted_store(
                root, [items[0], Item(items[1].item_id, mutated_payload, items[1].name)],
                "exec-REAL", policy="suppress",
            )
            self.assertEqual(rec_payload["items"][1]["classification"], "INTEGRITY_MISMATCH")
            self.assertEqual(rec_payload["items"][1]["recommended_action"], "halt_for_manual_audit")

            rec_exec = reconcile_interrupted_store(root, items, "exec-WRONG", policy="suppress")
            self.assertFalse(rec_exec["integrity_ok"])
            self.assertEqual(rec_exec["items"][0]["classification"], "INTEGRITY_MISMATCH")
            self.assertEqual(rec_exec["items"][1]["classification"], "INTEGRITY_MISMATCH")

        # 3. Duplicate index entries for an INTERRUPTED item -> INTEGRITY_MISMATCH (never adopt).
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with self.assertRaises(Crash):
                Runner(root, "suppress", execution="ex-dup", max_attempts=1).run(
                    items, failpoint="after-effect", crash_item=1
                )
            Runner(root, "suppress", execution="ex-dup", max_attempts=1).run(items)
            # Inject a second duplicate service entry for items[1].
            Index(root / "index.json").append("ex-dup", items[1].item_id, items[1].payload)
            rec_dup = reconcile_interrupted_store(root, items, "ex-dup", policy="suppress")
            self.assertFalse(rec_dup["integrity_ok"])
            self.assertEqual(rec_dup["items"][1]["service_entry_count"], 2)
            self.assertEqual(rec_dup["items"][1]["classification"], "INTEGRITY_MISMATCH")
            self.assertEqual(rec_dup["items"][1]["recommended_action"], "halt_for_manual_audit")

        # 4. Keyed store with tampered index entry key -> INTEGRITY_MISMATCH.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            Runner(root, "keyed", execution="ex-keyed").run(items)
            idx_path = root / "index.json"
            state = json.loads(idx_path.read_text(encoding="utf-8"))
            state["entries"][0]["key"] = "forged-key"
            idx_path.write_text(json.dumps(state), encoding="utf-8")
            rec_keyed = reconcile_interrupted_store(root, items, "ex-keyed", policy="keyed")
            self.assertFalse(rec_keyed["integrity_ok"])
            self.assertEqual(rec_keyed["items"][0]["classification"], "INTEGRITY_MISMATCH")

        # 5. DONE reconciliation invariants: wiped index, duplicate entry, altered receipt,
        # and JSON type-coercion tampering (tier=1 -> True / 1.0 with unchanged digest).
        tier1_items = [
            EntitlementSpec("G1", "svc-1", "audit_reader", "us-east", 1).to_item(),
            EntitlementSpec("G2", "svc-2", "audit_reader", "us-east", 2).to_item(),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            Runner(root, "suppress", execution="ex-done").run(tier1_items)
            idx_path = root / "index.json"
            original_index_text = idx_path.read_text(encoding="utf-8")

            # (a) Wiped index.json on DONE workflow -> INTEGRITY_MISMATCH.
            wiped = json.loads(original_index_text)
            wiped["entries"] = []
            idx_path.write_text(json.dumps(wiped), encoding="utf-8")
            rec_wiped = reconcile_interrupted_store(root, tier1_items, "ex-done", policy="suppress")
            self.assertFalse(rec_wiped["integrity_ok"])
            self.assertEqual(rec_wiped["items"][0]["classification"], "INTEGRITY_MISMATCH")
            self.assertEqual(rec_wiped["items"][0]["recommended_action"], "halt_for_manual_audit")

            # (b) Duplicate index entry on DONE workflow -> INTEGRITY_MISMATCH.
            duped = json.loads(original_index_text)
            duped["entries"].append(dict(duped["entries"][0], receipt="entry-0099"))
            idx_path.write_text(json.dumps(duped), encoding="utf-8")
            rec_done_dup = reconcile_interrupted_store(root, tier1_items, "ex-done", policy="suppress")
            self.assertFalse(rec_done_dup["integrity_ok"])
            self.assertEqual(rec_done_dup["items"][0]["classification"], "INTEGRITY_MISMATCH")

            # (c) Altered index receipt on DONE workflow -> INTEGRITY_MISMATCH.
            bad_rec = json.loads(original_index_text)
            bad_rec["entries"][0]["receipt"] = "entry-9999"
            idx_path.write_text(json.dumps(bad_rec), encoding="utf-8")
            rec_mismatch = reconcile_interrupted_store(root, tier1_items, "ex-done", policy="suppress")
            self.assertFalse(rec_mismatch["integrity_ok"])
            self.assertEqual(rec_mismatch["items"][0]["classification"], "INTEGRITY_MISMATCH")

            # (d) Type-coercion payload tamper (tier=1 -> True or 1.0, digest untouched).
            for coerced in (True, 1.0):
                coerced_state = json.loads(original_index_text)
                coerced_state["entries"][0]["payload"]["tier"] = coerced
                idx_path.write_text(json.dumps(coerced_state), encoding="utf-8")
                rec_coerced = reconcile_interrupted_store(root, tier1_items, "ex-done", policy="suppress")
                self.assertFalse(rec_coerced["integrity_ok"])
                self.assertEqual(rec_coerced["items"][0]["classification"], "INTEGRITY_MISMATCH")

        # 6. Empty receipt or forged key on interrupted unkeyed suppress entry -> INTEGRITY_MISMATCH.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with self.assertRaises(Crash):
                Runner(root, "suppress", execution="ex-unkeyed", max_attempts=1).run(
                    items, failpoint="after-effect", crash_item=0
                )
            Runner(root, "suppress", execution="ex-unkeyed", max_attempts=1).run(items)
            idx_path = root / "index.json"
            base_text = idx_path.read_text(encoding="utf-8")

            empty_rec = json.loads(base_text)
            empty_rec["entries"][0]["receipt"] = ""
            idx_path.write_text(json.dumps(empty_rec), encoding="utf-8")
            rec_empty = reconcile_interrupted_store(root, items, "ex-unkeyed", policy="suppress")
            self.assertFalse(rec_empty["integrity_ok"])
            self.assertEqual(rec_empty["items"][0]["classification"], "INTEGRITY_MISMATCH")

            forged_key = json.loads(base_text)
            forged_key["entries"][0]["key"] = "forged-key-on-suppress"
            idx_path.write_text(json.dumps(forged_key), encoding="utf-8")
            rec_fkey = reconcile_interrupted_store(root, items, "ex-unkeyed", policy="suppress")
            self.assertFalse(rec_fkey["integrity_ok"])
            self.assertEqual(rec_fkey["items"][0]["classification"], "INTEGRITY_MISMATCH")

        # 7. FAILED workflow step with 0 index entries -> NOT_DISPATCHED; with entry -> INTEGRITY_MISMATCH.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            Runner(root, "suppress", execution="ex-fail", max_attempts=1).run(items, reject_attempts=1)
            rec_failed = reconcile_interrupted_store(root, items, "ex-fail", policy="suppress")
            self.assertTrue(rec_failed["integrity_ok"])
            self.assertEqual(rec_failed["items"][0]["classification"], "NOT_DISPATCHED")
            Index(root / "index.json").append("ex-fail", items[0].item_id, items[0].payload)
            rec_failed_bad = reconcile_interrupted_store(root, items, "ex-fail", policy="suppress")
            self.assertFalse(rec_failed_bad["integrity_ok"])
            self.assertEqual(rec_failed_bad["items"][0]["classification"], "INTEGRITY_MISMATCH")

    def test_verify_safety_gates_arbitrary_item_payloads_and_op_names(self):
        custom_items = [
            Item("d1", {"tier": "gold", "notes": "custom"}, "revoke_entitlement"),
            Item("d2", {"tier": "silver", "notes": "custom2"}, "revoke_entitlement"),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            Runner(root, "keyed", execution="ex-custom").run(custom_items)
            gates = verify_safety_gates(root, custom_items, "ex-custom")
            self.assertTrue(gates["all_guards_passed"])
            self.assertEqual(gates["drift_attacks_blocked"], 6)
            self.assertEqual(gates["key_conflicts_blocked"], 3)
            self.assertEqual(gates["drift_store_bytes_mutated"], 0)
            self.assertEqual(gates["key_conflict_entry_mutations"], 0)
            self.assertEqual(gates["key_conflict_calls_recorded"], 3)

            with self.assertRaises(ValueError):
                verify_safety_gates(root, ["not-an-item", "nope"], "ex-custom")  # type: ignore[list-item]
            with self.assertRaises(ValueError):
                verify_safety_gates(root, [custom_items[0], custom_items[0]], "ex-custom")

        # Empty directory must raise ValueError without creating any files.
        with tempfile.TemporaryDirectory() as tmp:
            empty_dir = Path(tmp) / "empty"
            empty_dir.mkdir()
            with self.assertRaises(ValueError):
                verify_safety_gates(empty_dir, custom_items, "ex-empty")
            self.assertEqual(list(empty_dir.iterdir()), [])

        # Partially committed keyed store must raise ValueError with zero disk mutations.
        partial_items = [
            Item("p1", {"tier": 1}, "grant_entitlement"),
            Item("p2", {"tier": 2}, "grant_entitlement"),
            Item("p3", {"tier": 3}, "grant_entitlement"),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            pdir = Path(tmp)
            with self.assertRaises(Crash):
                Runner(pdir, "keyed", execution="ex-partial").run(
                    partial_items, failpoint="after-start", crash_item=1
                )
            wf_before = (pdir / "workflow.json").read_bytes()
            idx_before = (pdir / "index.json").read_bytes()
            with self.assertRaises(ValueError):
                verify_safety_gates(pdir, partial_items, "ex-partial")
            self.assertEqual((pdir / "workflow.json").read_bytes(), wf_before)
            self.assertEqual((pdir / "index.json").read_bytes(), idx_before)

    def test_boundary_target_index_zero_and_invalid_inputs(self):
        # target_index=0 with minimum 2 entitlements must still block all 6+3 guards.
        edge = run_reconciliation_recovery_gate(item_count=2, target_index=0, seed=9)
        self.assertTrue(edge["metrics"]["all_guards_passed"])
        self.assertEqual(edge["metrics"]["committed_unacked_detected"], 1)
        self.assertEqual(edge["metrics"]["not_dispatched_detected"], 1)
        self.assertEqual(edge["metrics"]["pending_unstarted_protected"], 1)

        with self.assertRaises(ValueError):
            run_reconciliation_recovery_gate(item_count=1)
        with self.assertRaises(ValueError):
            run_reconciliation_recovery_gate(item_count=3, target_index=3)
        with self.assertRaises(ValueError):
            run_reconciliation_recovery_gate(item_count=3, target_index=-1)
        with self.assertRaises(ValueError):
            run_reconciliation_recovery_gate(
                entitlements=[
                    EntitlementSpec("G1", "svc", "role", "us-east", 1),
                    EntitlementSpec("G1", "svc", "role", "us-east", 2),
                ]
            )
        with self.assertRaises(ValueError):
            run_reconciliation_recovery_gate(
                entitlements=[
                    EntitlementSpec("G1", "svc", "role", "us-east", 0),
                    EntitlementSpec("G2", "svc", "role", "us-east", 1),
                ]
            )
        with tempfile.TemporaryDirectory() as tmp:
            wdir = Path(tmp) / "dirty"
            run_reconciliation_recovery_gate(item_count=2, target_index=0, work_dir=wdir)
            with self.assertRaises(ValueError):
                run_reconciliation_recovery_gate(item_count=2, target_index=0, work_dir=wdir)


class DurableToolPipelineTests(unittest.TestCase):
    def test_default_pipeline_retries_nonces_cold_replays_and_exhaustion(self):
        out = run_durable_tool_pipeline(seed=42)
        self.assertEqual(out["slug"], PIPELINE_SLUG)
        metrics = out["metrics"]
        result = out["result"]

        self.assertEqual(metrics["stage_count"], 5)
        self.assertEqual(metrics["keyed_unique_effects"], 5)
        self.assertEqual(metrics["keyed_duplicates"], 0)
        self.assertEqual(metrics["naive_duplicates"], 1)
        self.assertEqual(metrics["nonces_allocated"], 5)
        # mid_idx = 2 -> stages 0, 1, 2 each hit 1 transient rejection in wave 1.
        self.assertEqual(metrics["transient_rejections_recovered"], 3)
        self.assertEqual(metrics["cold_replays_executed"], 3)
        self.assertEqual(metrics["cold_replay_added_calls"], 0)
        self.assertEqual(metrics["cold_replay_cache_hits_per_pass"], 10)
        self.assertTrue(metrics["receipt_chains_identical"])
        self.assertTrue(metrics["retry_exhaustion_verified"])
        self.assertTrue(metrics["audit_passed"])

        keyed = result["keyed"]
        self.assertEqual(keyed["receipts"], [f"entry-{i:04d}" for i in range(1, 6)])
        self.assertEqual(keyed["cold_replay_cache_hits"], [10, 10, 10])

        naive = result["naive"]
        self.assertEqual(naive["duplicates"], 1)
        self.assertEqual(naive["unique_effects"], 5)
        self.assertNotEqual(naive["receipts"], keyed["receipts"])

        exhaust = result["retry_exhaustion"]
        self.assertEqual(exhaust["first_status"], "FAILED")
        self.assertEqual(exhaust["reopen_status"], "FAILED")
        self.assertEqual(exhaust["calls_after_first"], 2)
        self.assertEqual(exhaust["calls_after_reopen"], 2)
        self.assertEqual(exhaust["unique_effects"], 0)

    def test_audit_pipeline_catches_extra_nonce_replay_calls_and_exhaustion_leak(self):
        stages = generate_pipeline_stages(stage_count=2, seed=11)
        items = [s.to_item() for s in stages]
        with tempfile.TemporaryDirectory() as tmp:
            runner = Runner(Path(tmp), "keyed", execution="pipe-1")
            outcome = runner.run(items)
            snapshot = runner.index.snapshot()
            events = list(runner.journal.events)

        good_exhaust = {
            "first_status": "FAILED",
            "reopen_status": "FAILED",
            "calls_after_first": 2,
            "calls_after_reopen": 2,
            "unique_effects": 0,
            "duplicates": 0,
        }
        good_replay = [Outcome(outcome.receipts, 4, "DONE")]
        ok = audit_pipeline_execution(
            stages,
            "pipe-1",
            outcome,
            snapshot,
            events,
            nonces_allocated=2,
            cold_replay_outcomes=good_replay,
            cold_replay_added_calls=0,
            exhaustion_result=good_exhaust,
            exhaustion_cap=2,
        )
        self.assertTrue(ok["passed"])

        # Extra nonce allocated fails audit.
        bad_nonce = audit_pipeline_execution(
            stages,
            "pipe-1",
            outcome,
            snapshot,
            events,
            nonces_allocated=3,
            cold_replay_outcomes=good_replay,
            cold_replay_added_calls=0,
            exhaustion_result=good_exhaust,
            exhaustion_cap=2,
        )
        self.assertFalse(bad_nonce["passed"])
        self.assertIn("keyed_nonces_exact", bad_nonce["failures"])

        # Cold replay making an extra service call fails audit.
        bad_replay = audit_pipeline_execution(
            stages,
            "pipe-1",
            outcome,
            snapshot,
            events,
            nonces_allocated=2,
            cold_replay_outcomes=[Outcome(outcome.receipts, 2, "DONE")],
            cold_replay_added_calls=1,
            exhaustion_result=good_exhaust,
            exhaustion_cap=2,
        )
        self.assertFalse(bad_replay["passed"])
        self.assertIn("cold_replays_zero_calls", bad_replay["failures"])
        self.assertIn("cold_replays_identical_and_cached", bad_replay["failures"])

        # Exhaustion allowing extra call on reopen fails audit.
        bad_exhaust = dict(good_exhaust, calls_after_reopen=3)
        bad_ex = audit_pipeline_execution(
            stages,
            "pipe-1",
            outcome,
            snapshot,
            events,
            nonces_allocated=2,
            cold_replay_outcomes=good_replay,
            cold_replay_added_calls=0,
            exhaustion_result=bad_exhaust,
            exhaustion_cap=2,
        )
        self.assertFalse(bad_ex["passed"])
        self.assertIn("exhaustion_enforced_across_restart", bad_ex["failures"])

        # Full-length DONE-only events (omitting START transitions) MUST fail journal_valid.
        done_only = [e for e in events if e.kind == "DONE"]
        self.assertEqual(len(done_only), 2 * len(stages))
        bad_trans = audit_pipeline_execution(
            stages,
            "pipe-1",
            outcome,
            snapshot,
            done_only,
            nonces_allocated=2,
            cold_replay_outcomes=good_replay,
            cold_replay_added_calls=0,
            exhaustion_result=good_exhaust,
            exhaustion_cap=2,
        )
        self.assertFalse(bad_trans["passed"])
        self.assertIn("journal_valid", bad_trans["failures"])

        # Stripped or forged index request-key MUST fail keyed_request_key_binding.
        for bad_key in (None, "forged-wrong-key"):
            key_tampered = copy.deepcopy(snapshot)
            key_tampered["entries"][0]["key"] = bad_key
            bad_k = audit_pipeline_execution(
                stages,
                "pipe-1",
                outcome,
                key_tampered,
                events,
                nonces_allocated=2,
                cold_replay_outcomes=good_replay,
                cold_replay_added_calls=0,
                exhaustion_result=good_exhaust,
                exhaustion_cap=2,
            )
            self.assertFalse(bad_k["passed"])
            self.assertIn("keyed_request_key_binding", bad_k["failures"])

        # Malformed snapshot entries must not raise AttributeError/TypeError.
        malformed = audit_pipeline_execution(
            stages,
            "pipe-1",
            outcome,
            {"entries": ["not-a-dict", {"execution": ["bad"], "item": {"k": 1}}]},
            events,
            nonces_allocated=2,
            cold_replay_outcomes=good_replay,
            cold_replay_added_calls=0,
            exhaustion_result=good_exhaust,
            exhaustion_cap=2,
        )
        self.assertFalse(malformed["passed"])
        self.assertIn("keyed_all_stages_committed_with_matching_digest", malformed["failures"])

        # Tampered index receipt (leaving payload, digest, key, and journal intact)
        # MUST fail keyed_receipts_match_index specifically.
        bad_idx_rec = copy.deepcopy(snapshot)
        bad_idx_rec["entries"][0]["receipt"] = "entry-9999"
        res_rec = audit_pipeline_execution(
            stages,
            "pipe-1",
            outcome,
            bad_idx_rec,
            events,
            nonces_allocated=2,
            cold_replay_outcomes=good_replay,
            cold_replay_added_calls=0,
            exhaustion_result=good_exhaust,
            exhaustion_cap=2,
        )
        self.assertFalse(res_rec["passed"])
        self.assertEqual(res_rec["failures"], ["keyed_receipts_match_index"])

        # Swapped Outcome receipts must fail receipt & journal checks.
        swapped_out = Outcome((outcome.receipts[1], outcome.receipts[0]), outcome.cache_hits, "DONE")
        res_swap = audit_pipeline_execution(
            stages,
            "pipe-1",
            swapped_out,
            snapshot,
            events,
            nonces_allocated=2,
            cold_replay_outcomes=[Outcome(swapped_out.receipts, 4, "DONE")],
            cold_replay_added_calls=0,
            exhaustion_result=good_exhaust,
            exhaustion_cap=2,
        )
        self.assertFalse(res_swap["passed"])
        self.assertIn("keyed_receipts_match_index", res_swap["failures"])
        self.assertIn("journal_valid", res_swap["failures"])

        # JSON type-coercion tamper (revision=1 -> True / 1.0 with unchanged digest) MUST fail.
        for coerced in (True, 1.0):
            coerced_snap = copy.deepcopy(snapshot)
            coerced_snap["entries"][0]["payload"]["revision"] = coerced
            res_c = audit_pipeline_execution(
                stages,
                "pipe-1",
                outcome,
                coerced_snap,
                events,
                nonces_allocated=2,
                cold_replay_outcomes=good_replay,
                cold_replay_added_calls=0,
                exhaustion_result=good_exhaust,
                exhaustion_cap=2,
            )
            self.assertFalse(res_c["passed"])
            self.assertIn("keyed_all_stages_committed_with_matching_digest", res_c["failures"])

        # Exhaustion duplicates != 0 or bool values fail exhaustion check; non-dict/bool kwargs raise ValueError.
        bad_dup_ex = dict(good_exhaust, duplicates=99)
        res_dup_ex = audit_pipeline_execution(
            stages,
            "pipe-1",
            outcome,
            snapshot,
            events,
            nonces_allocated=2,
            cold_replay_outcomes=good_replay,
            cold_replay_added_calls=0,
            exhaustion_result=bad_dup_ex,
            exhaustion_cap=2,
        )
        self.assertFalse(res_dup_ex["passed"])
        self.assertIn("exhaustion_enforced_across_restart", res_dup_ex["failures"])

        with self.assertRaises(ValueError):
            audit_pipeline_execution(
                stages,
                "pipe-1",
                outcome,
                snapshot,
                events,
                nonces_allocated=2,
                cold_replay_outcomes=good_replay,
                cold_replay_added_calls=0,
                exhaustion_result=None,  # type: ignore[arg-type]
                exhaustion_cap=2,
            )
        for bad_kwargs in (
            {"nonces_allocated": True},
            {"cold_replay_added_calls": False},
            {"exhaustion_cap": True},
        ):
            kw = dict(
                nonces_allocated=2,
                cold_replay_outcomes=good_replay,
                cold_replay_added_calls=0,
                exhaustion_result=good_exhaust,
                exhaustion_cap=2,
            )
            kw.update(bad_kwargs)
            with self.assertRaises(ValueError):
                audit_pipeline_execution(stages, "pipe-1", outcome, snapshot, events, **kw)  # type: ignore[arg-type]

    def test_single_stage_boundary_input_aliasing_and_validation(self):
        # Single stage with 0 rejections and 1 cold replay works cleanly.
        single = run_durable_tool_pipeline(
            stage_count=1, max_attempts=1, reject_attempts=0, cold_replays=1, exhaustion_cap=1
        )
        self.assertTrue(single["metrics"]["audit_passed"])
        self.assertEqual(single["metrics"]["nonces_allocated"], 1)
        self.assertEqual(single["metrics"]["cold_replay_cache_hits_per_pass"], 2)

        # Mutating caller payload dict after return does not affect stored result.
        payload = {"nested": [1, 2], "tag": "v1"}
        stages = [StageSpec("s1", "apply_patch", payload)]
        res = run_durable_tool_pipeline(stages=stages, max_attempts=2, reject_attempts=1)
        payload["nested"].append(999)
        self.assertEqual(res["result"]["stages"][0]["payload"]["nested"], [1, 2])

        # Validation errors.
        with self.assertRaises(ValueError):
            run_durable_tool_pipeline(stages=[])
        with self.assertRaises(ValueError):
            run_durable_tool_pipeline(max_attempts=2, reject_attempts=2)
        with self.assertRaises(ValueError):
            run_durable_tool_pipeline(cold_replays=0)
        with self.assertRaises(ValueError):
            run_durable_tool_pipeline(exhaustion_cap=0)
        with self.assertRaises(ValueError):
            run_durable_tool_pipeline(
                stages=[StageSpec("s1", "op", {"bad": float("nan")})]
            )
        with self.assertRaises(ValueError):
            run_durable_tool_pipeline(
                stages=[StageSpec("s1", "op", {}), StageSpec("s1", "op2", {})]
            )
        with self.assertRaises(ValueError):
            run_durable_tool_pipeline(
                stages=[StageSpec("s1", "op", {1: "a", "1": "b"})]  # type: ignore[dict-item]
            )


class CliAndBenchmarkTests(unittest.TestCase):
    def test_use_cases_cli_json_and_hashseed_determinism(self):
        p1 = subprocess.run(
            [sys.executable, "-B", "-m", "use_cases", "--json", "--seed", "42"],
            cwd=str(REPO_ROOT),
            env=_offline_env(PYTHONHASHSEED="1"),
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
            timeout=30,
        )
        p2 = subprocess.run(
            [sys.executable, "-B", "-m", "use_cases", "--json", "--seed", "42"],
            cwd=str(REPO_ROOT),
            env=_offline_env(PYTHONHASHSEED="42"),
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
            timeout=30,
        )
        self.assertEqual(p1.returncode, 0, msg=p1.stderr)
        self.assertEqual(p2.returncode, 0, msg=p2.stderr)
        self.assertEqual(p1.stdout, p2.stdout)

        parsed = json.loads(p1.stdout)
        entries = parsed["use_cases"]
        self.assertEqual(
            [e["slug"] for e in entries],
            [SETTLEMENT_SLUG, RECON_SLUG, PIPELINE_SLUG],
        )
        for entry in entries:
            self.assertTrue(entry["title"])
            self.assertTrue(entry["summary"])
            self.assertIsInstance(entry["metrics"], dict)
            self.assertIsInstance(entry["result"], dict)

        # Human-readable CLI succeeds cleanly too.
        text_run = subprocess.run(
            [sys.executable, "-B", "-m", "use_cases", "--seed", "42"],
            cwd=str(REPO_ROOT),
            env=_offline_env(),
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
            timeout=30,
        )
        self.assertEqual(text_run.returncode, 0, msg=text_run.stderr)
        for slug in (SETTLEMENT_SLUG, RECON_SLUG, PIPELINE_SLUG):
            self.assertIn(slug, text_run.stdout)

    def test_benchmarks_cli_schema_timings_and_hashseed_quality_determinism(self):
        p1 = subprocess.run(
            [sys.executable, "-B", "-m", "benchmarks.bench_use_cases", "--json", "--runs", "2", "--seed", "42"],
            cwd=str(REPO_ROOT),
            env=_offline_env(PYTHONHASHSEED="1"),
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
            timeout=60,
        )
        p2 = subprocess.run(
            [sys.executable, "-B", "-m", "benchmarks.bench_use_cases", "--json", "--runs", "2", "--seed", "42"],
            cwd=str(REPO_ROOT),
            env=_offline_env(PYTHONHASHSEED="42"),
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
            timeout=60,
        )
        self.assertEqual(p1.returncode, 0, msg=p1.stderr)
        self.assertEqual(p2.returncode, 0, msg=p2.stderr)

        d1 = json.loads(p1.stdout)
        d2 = json.loads(p2.stdout)
        self.assertEqual(d1["runs"], 2)
        self.assertEqual(d1["seed"], 42)
        b1 = d1["benchmarks"]
        b2 = d2["benchmarks"]
        self.assertEqual([b["slug"] for b in b1], [SETTLEMENT_SLUG, RECON_SLUG, PIPELINE_SLUG])

        for row1, row2 in zip(b1, b2):
            self.assertEqual(row1["runs"], 2)
            for field in ("mean_ms", "p50_ms", "p95_ms", "ops_per_sec", "peak_memory_kb"):
                val = row1[field]
                self.assertIsInstance(val, (int, float))
                self.assertTrue(math.isfinite(val))
                self.assertGreater(val, 0)
            self.assertGreaterEqual(row1["p95_ms"], row1["p50_ms"])
            self.assertAlmostEqual(
                row1["ops_per_sec"], round(1000.0 / row1["mean_ms"], 2), places=2
            )
            # Quality metrics must be 100% deterministic across PYTHONHASHSEED.
            self.assertEqual(row1["quality_metrics"], row2["quality_metrics"])

        # Verify genuine replay speedup in pipeline benchmark.
        pipe_cmp = b1[2]["comparisons"]
        self.assertGreater(pipe_cmp["cold_replay_speedup_x"], 1.0)
        self.assertGreater(
            pipe_cmp["initial_keyed_crash_recovery_mean_ms"],
            pipe_cmp["cold_start_replay_mean_ms"],
        )

        # Invalid --runs rejected by CLI and Python API.
        bad = subprocess.run(
            [sys.executable, "-B", "-m", "benchmarks.bench_use_cases", "--runs", "0"],
            cwd=str(REPO_ROOT),
            env=_offline_env(),
            capture_output=True,
            text=True,
            encoding="utf-8",
            check=False,
            timeout=15,
        )
        self.assertNotEqual(bad.returncode, 0)
        with self.assertRaises(ValueError):
            run_benchmarks(runs=0)
        with self.assertRaises(ValueError):
            run_benchmarks(runs=True)  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()
