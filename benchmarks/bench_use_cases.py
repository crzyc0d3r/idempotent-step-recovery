"""Honest offline performance and quality benchmarks for stepguard use cases.

Measures wall-clock latency with ``time.perf_counter()`` (with input generation
and temp-directory lifecycle outside the timed loop) and peak heap allocation
with ``tracemalloc`` in a dedicated pass so profiler overhead never distorts
timing percentiles.
"""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
from statistics import fmean
from tempfile import TemporaryDirectory
import time
import tracemalloc
from typing import Any, Callable

from stepguard.runner import Crash, Runner
from use_cases.durable_tool_pipeline import (
    SLUG as PIPELINE_SLUG,
    generate_pipeline_stages,
    run_cold_replay_pass,
    run_durable_tool_pipeline,
)
from use_cases.invoice_settlement_batch import (
    SLUG as SETTLEMENT_SLUG,
    default_fault_waves,
    generate_invoice_batch,
    run_invoice_settlement_batch,
)
from use_cases.reconciliation_recovery_gate import (
    SLUG as RECON_SLUG,
    generate_entitlement_batch,
    reconcile_interrupted_store,
    run_reconciliation_recovery_gate,
    verify_safety_gates,
)


def _percentile(sorted_samples: list[float], q: float) -> float:
    if not sorted_samples:
        raise ValueError("Cannot compute percentile of empty sample list")
    if len(sorted_samples) == 1:
        return sorted_samples[0]
    pos = (len(sorted_samples) - 1) * q
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return sorted_samples[lo]
    frac = pos - lo
    return sorted_samples[lo] + frac * (sorted_samples[hi] - sorted_samples[lo])


def _summarize_timings(samples_ms: list[float]) -> dict[str, float]:
    ordered = sorted(samples_ms)
    mean_raw = fmean(ordered)
    p50_raw = _percentile(ordered, 0.50)
    p95_raw = _percentile(ordered, 0.95)
    mean_ms = max(round(mean_raw, 4), 1e-4)
    p50_ms = max(round(p50_raw, 4), 1e-4)
    p95_ms = max(round(p95_raw, 4), p50_ms)
    ops_per_sec = round(1000.0 / mean_ms, 2)
    return {
        "mean_ms": mean_ms,
        "p50_ms": p50_ms,
        "p95_ms": p95_ms,
        "ops_per_sec": ops_per_sec,
    }


def _time_with_isolated_dirs(
    runs: int,
    fn: Callable[[Path], Any],
    *,
    warmup: bool = True,
) -> tuple[dict[str, float], Any]:
    """Time ``fn(iter_dir)`` over ``runs`` isolated directories outside setup/cleanup."""
    samples_ms: list[float] = []
    last_result: Any = None
    with TemporaryDirectory() as root_str:
        root = Path(root_str)
        if warmup:
            warm_dir = root / "warmup"
            warm_dir.mkdir(parents=True, exist_ok=True)
            fn(warm_dir)
        iter_dirs = []
        for idx in range(runs):
            d = root / f"run_{idx:04d}"
            d.mkdir(parents=True, exist_ok=True)
            iter_dirs.append(d)
        for d in iter_dirs:
            t0 = time.perf_counter()
            last_result = fn(d)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            samples_ms.append(elapsed_ms)
    return _summarize_timings(samples_ms), last_result


def _measure_peak_memory_kb(fn: Callable[[Path], Any]) -> float:
    """Measure peak Python heap allocation in KiB without polluting caller state."""
    was_tracing = tracemalloc.is_tracing()
    with TemporaryDirectory() as root_str:
        run_dir = Path(root_str) / "mem"
        run_dir.mkdir(parents=True, exist_ok=True)
        if was_tracing:
            baseline, _ = tracemalloc.get_traced_memory()
            tracemalloc.reset_peak()
            fn(run_dir)
            _, peak = tracemalloc.get_traced_memory()
            peak_bytes = max(peak - baseline, 0)
        else:
            tracemalloc.start()
            try:
                fn(run_dir)
                _, peak_bytes = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
    return max(round(peak_bytes / 1024.0, 2), 0.01)


def _bench_invoice_settlement(runs: int, seed: int) -> dict[str, Any]:
    invoices = generate_invoice_batch(count=6, seed=seed)
    waves = default_fault_waves(len(invoices))

    stats, sample_output = _time_with_isolated_dirs(
        runs,
        lambda d: run_invoice_settlement_batch(
            invoices=invoices,
            fault_waves=waves,
            seed=seed,
            work_dir=d,
        ),
    )
    peak_kb = _measure_peak_memory_kb(
        lambda d: run_invoice_settlement_batch(
            invoices=invoices,
            fault_waves=waves,
            seed=seed,
            work_dir=d,
        )
    )

    # Fair per-policy timing comparison on identical batch and crash waves.
    naive_stats, _ = _time_with_isolated_dirs(
        runs,
        lambda d: run_invoice_settlement_batch(
            invoices=invoices,
            fault_waves=waves,
            seed=seed,
            policies=("naive",),
            work_dir=d,
        ),
    )
    keyed_stats, _ = _time_with_isolated_dirs(
        runs,
        lambda d: run_invoice_settlement_batch(
            invoices=invoices,
            fault_waves=waves,
            seed=seed,
            policies=("keyed",),
            work_dir=d,
        ),
    )
    suppress_stats, _ = _time_with_isolated_dirs(
        runs,
        lambda d: run_invoice_settlement_batch(
            invoices=invoices,
            fault_waves=waves,
            seed=seed,
            policies=("suppress",),
            work_dir=d,
        ),
    )

    # Scaling comparison across 4, 8, and 12 invoices under keyed policy.
    inv_4 = generate_invoice_batch(count=4, seed=seed)
    waves_4 = default_fault_waves(4)
    inv_8 = generate_invoice_batch(count=8, seed=seed)
    waves_8 = default_fault_waves(8)
    inv_12 = generate_invoice_batch(count=12, seed=seed)
    waves_12 = default_fault_waves(12)
    scale4_stats, _ = _time_with_isolated_dirs(
        runs,
        lambda d: run_invoice_settlement_batch(
            invoices=inv_4,
            fault_waves=waves_4,
            seed=seed,
            policies=("keyed",),
            work_dir=d,
        ),
    )
    scale8_stats, _ = _time_with_isolated_dirs(
        runs,
        lambda d: run_invoice_settlement_batch(
            invoices=inv_8,
            fault_waves=waves_8,
            seed=seed,
            policies=("keyed",),
            work_dir=d,
        ),
    )
    scale12_stats, _ = _time_with_isolated_dirs(
        runs,
        lambda d: run_invoice_settlement_batch(
            invoices=inv_12,
            fault_waves=waves_12,
            seed=seed,
            policies=("keyed",),
            work_dir=d,
        ),
    )

    metrics = sample_output["metrics"]
    pol_res = sample_output["result"]["policies"]
    return {
        "slug": SETTLEMENT_SLUG,
        "runs": runs,
        **stats,
        "peak_memory_kb": peak_kb,
        "quality_metrics": {
            "invoice_count": metrics["invoice_count"],
            "fault_wave_count": metrics["fault_wave_count"],
            "keyed_reconciliation_passed": metrics["keyed_reconciliation_passed"],
            "keyed_duplicates": metrics["keyed_duplicates"],
            "keyed_overpayment_cents": metrics["keyed_overpayment_cents"],
            "keyed_missing_cents": metrics["keyed_missing_cents"],
            "naive_duplicates": metrics["naive_duplicates"],
            "naive_overpayment_cents": metrics["naive_overpayment_cents"],
            "suppress_unresolved": metrics["suppress_unresolved"],
            "suppress_missing_cents": metrics["suppress_missing_cents"],
        },
        "comparisons": {
            "policy_latency_ms": {
                "naive_mean_ms": naive_stats["mean_ms"],
                "naive_acknowledged_invoices": pol_res["naive"]["receipt_count"],
                "keyed_mean_ms": keyed_stats["mean_ms"],
                "keyed_acknowledged_invoices": pol_res["keyed"]["receipt_count"],
                "suppress_mean_ms": suppress_stats["mean_ms"],
                "suppress_acknowledged_invoices": pol_res["suppress"]["receipt_count"],
                "suppress_halted_early": pol_res["suppress"]["status"] != "DONE",
                "keyed_vs_naive_ratio": round(keyed_stats["mean_ms"] / naive_stats["mean_ms"], 3),
            },
            "keyed_batch_scaling": {
                "invoices_4_mean_ms": scale4_stats["mean_ms"],
                "invoices_8_mean_ms": scale8_stats["mean_ms"],
                "invoices_12_mean_ms": scale12_stats["mean_ms"],
                "ms_per_invoice_4": round(scale4_stats["mean_ms"] / 4.0, 3),
                "ms_per_invoice_8": round(scale8_stats["mean_ms"] / 8.0, 3),
                "ms_per_invoice_12": round(scale12_stats["mean_ms"] / 12.0, 3),
            },
        },
    }


def _bench_reconciliation_gate(runs: int, seed: int) -> dict[str, Any]:
    entitlements = generate_entitlement_batch(count=4, seed=seed)
    items = [e.to_item() for e in entitlements]
    execution = "entitlement-sync-1"

    stats, sample_output = _time_with_isolated_dirs(
        runs,
        lambda d: run_reconciliation_recovery_gate(
            entitlements=entitlements,
            target_index=1,
            seed=seed,
            execution=execution,
            work_dir=d,
        ),
    )
    peak_kb = _measure_peak_memory_kb(
        lambda d: run_reconciliation_recovery_gate(
            entitlements=entitlements,
            target_index=1,
            seed=seed,
            execution=execution,
            work_dir=d,
        )
    )

    # Component timing: read-only reconciliation vs live safety-gate probes.
    with TemporaryDirectory() as fixture_str:
        fixture_root = Path(fixture_str)
        recon_dir = fixture_root / "interrupted"
        recon_dir.mkdir(parents=True, exist_ok=True)
        try:
            Runner(recon_dir, "suppress", execution=execution, max_attempts=1).run(
                items, failpoint="after-effect", crash_item=1
            )
        except Crash:
            pass
        Runner(recon_dir, "suppress", execution=execution, max_attempts=1).run(items)

        # Warmup + batched timed read-only reconciliation passes to reduce sub-ms jitter.
        inner_repeats = 15
        reconcile_interrupted_store(recon_dir, items, execution, policy="suppress")
        recon_samples: list[float] = []
        for _ in range(runs):
            t0 = time.perf_counter()
            for _ in range(inner_repeats):
                reconcile_interrupted_store(recon_dir, items, execution, policy="suppress")
            recon_samples.append(((time.perf_counter() - t0) * 1000.0) / inner_repeats)
        recon_only_stats = _summarize_timings(recon_samples)

        # Prepared keyed store per run for live safety-gate probes (KeyConflict commits call count).
        gate_samples: list[float] = []
        gate_dirs = []
        for idx in range(runs + 1):
            gd = fixture_root / f"gate_{idx:04d}"
            gd.mkdir(parents=True, exist_ok=True)
            Runner(gd, "keyed", execution=execution, max_attempts=1).run(items)
            gate_dirs.append(gd)
        verify_safety_gates(gate_dirs[0], items, execution)
        for gd in gate_dirs[1:]:
            t0 = time.perf_counter()
            verify_safety_gates(gd, items, execution)
            gate_samples.append((time.perf_counter() - t0) * 1000.0)
        gates_stats = _summarize_timings(gate_samples)

    metrics = sample_output["metrics"]
    return {
        "slug": RECON_SLUG,
        "runs": runs,
        **stats,
        "peak_memory_kb": peak_kb,
        "quality_metrics": {
            "entitlement_count": metrics["entitlement_count"],
            "committed_unacked_detected": metrics["committed_unacked_detected"],
            "not_dispatched_detected": metrics["not_dispatched_detected"],
            "pending_unstarted_protected": metrics["pending_unstarted_protected"],
            "integrity_mismatches": metrics["integrity_mismatches"],
            "unsafe_suppress_retry_duplicates": metrics["unsafe_suppress_retry_duplicates"],
            "keyed_recovery_duplicates": metrics["keyed_recovery_duplicates"],
            "drift_attacks_blocked": metrics["drift_attacks_blocked"],
            "key_conflicts_blocked": metrics["key_conflicts_blocked"],
            "drift_store_bytes_mutated": metrics["drift_store_bytes_mutated"],
            "key_conflict_entry_mutations": metrics["key_conflict_entry_mutations"],
            "key_conflict_calls_recorded": metrics["key_conflict_calls_recorded"],
            "committed_entry_or_drift_mutations": metrics["committed_entry_or_drift_mutations"],
            "all_guards_passed": metrics["all_guards_passed"],
        },
        "comparisons": {
            "read_only_reconciliation_mean_ms": recon_only_stats["mean_ms"],
            "safety_gates_9_probes_mean_ms": gates_stats["mean_ms"],
            "safety_gate_probe_profile": {
                "zero_write_drift_probes": metrics["drift_probes_total"],
                "call_logging_key_conflict_probes": metrics["key_conflict_probes_total"],
            },
        },
    }


def _bench_durable_tool_pipeline(runs: int, seed: int) -> dict[str, Any]:
    stages = generate_pipeline_stages(stage_count=5, seed=seed)
    items = [s.to_item() for s in stages]
    execution = "tool-pipeline-1"
    mid_idx = len(stages) // 2

    stats, sample_output = _time_with_isolated_dirs(
        runs,
        lambda d: run_durable_tool_pipeline(
            stages=stages,
            max_attempts=3,
            reject_attempts=1,
            cold_replays=3,
            exhaustion_cap=2,
            seed=seed,
            execution=execution,
            work_dir=d,
        ),
    )
    peak_kb = _measure_peak_memory_kb(
        lambda d: run_durable_tool_pipeline(
            stages=stages,
            max_attempts=3,
            reject_attempts=1,
            cold_replays=3,
            exhaustion_cap=2,
            seed=seed,
            execution=execution,
            work_dir=d,
        )
    )

    # Fair head-to-head: initial keyed execution (with retry + crash recovery) vs cold-start replay.
    def _initial_keyed_run(d: Path) -> None:
        try:
            Runner(d, "keyed", execution=execution, max_attempts=3).run(
                items, failpoint="after-effect", crash_item=mid_idx, reject_attempts=1
            )
        except Crash:
            pass
        Runner(d, "keyed", execution=execution, max_attempts=3).run(items)

    initial_stats, _ = _time_with_isolated_dirs(runs, _initial_keyed_run)

    with TemporaryDirectory() as replay_root_str:
        replay_dir = Path(replay_root_str) / "completed"
        replay_dir.mkdir(parents=True, exist_ok=True)
        _initial_keyed_run(replay_dir)
        # Warmup + batched timed cold replays to reduce sub-ms timer jitter.
        inner_repeats = 15
        run_cold_replay_pass(replay_dir, stages, execution)
        replay_samples: list[float] = []
        for _ in range(runs):
            t0 = time.perf_counter()
            for _ in range(inner_repeats):
                run_cold_replay_pass(replay_dir, stages, execution)
            replay_samples.append(((time.perf_counter() - t0) * 1000.0) / inner_repeats)
        replay_stats = _summarize_timings(replay_samples)

    metrics = sample_output["metrics"]
    return {
        "slug": PIPELINE_SLUG,
        "runs": runs,
        **stats,
        "peak_memory_kb": peak_kb,
        "quality_metrics": {
            "stage_count": metrics["stage_count"],
            "keyed_unique_effects": metrics["keyed_unique_effects"],
            "keyed_duplicates": metrics["keyed_duplicates"],
            "naive_duplicates": metrics["naive_duplicates"],
            "nonces_allocated": metrics["nonces_allocated"],
            "transient_rejections_recovered": metrics["transient_rejections_recovered"],
            "cold_replay_added_calls": metrics["cold_replay_added_calls"],
            "cold_replay_cache_hits_per_pass": metrics["cold_replay_cache_hits_per_pass"],
            "receipt_chains_identical": metrics["receipt_chains_identical"],
            "retry_exhaustion_verified": metrics["retry_exhaustion_verified"],
            "audit_passed": metrics["audit_passed"],
        },
        "comparisons": {
            "initial_keyed_crash_recovery_mean_ms": initial_stats["mean_ms"],
            "cold_start_replay_mean_ms": replay_stats["mean_ms"],
            "cold_replay_speedup_x": round(initial_stats["mean_ms"] / replay_stats["mean_ms"], 2),
        },
    }


def run_benchmarks(*, runs: int = 5, seed: int = 42) -> dict[str, Any]:
    """Run all offline use-case benchmarks and return structured metrics."""
    if type(runs) is not int or runs < 1:
        raise ValueError("runs must be a positive integer")
    if type(seed) is not int:
        raise ValueError("seed must be an integer")
    return {
        "runs": runs,
        "seed": seed,
        "benchmarks": [
            _bench_invoice_settlement(runs=runs, seed=seed),
            _bench_reconciliation_gate(runs=runs, seed=seed),
            _bench_durable_tool_pipeline(runs=runs, seed=seed),
        ],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json", action="store_true", help="Emit structured JSON output")
    parser.add_argument("--runs", type=int, default=5, help="Measured iterations per benchmark")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed")
    args = parser.parse_args(argv)
    if args.runs < 1:
        parser.error("--runs must be a positive integer")

    payload = run_benchmarks(runs=args.runs, seed=args.seed)
    if args.json:
        print(json.dumps(payload, indent=2, sort_keys=True))
        return 0

    print(f"Stepguard use-case benchmarks (runs={args.runs}, seed={args.seed})")
    print(
        f"{'Use Case':<30} {'Mean ms':>9} {'P50 ms':>9} {'P95 ms':>9} "
        f"{'Ops/sec':>9} {'Peak KiB':>10}"
    )
    for row in payload["benchmarks"]:
        print(
            f"{row['slug']:<30} {row['mean_ms']:>9.2f} {row['p50_ms']:>9.2f} "
            f"{row['p95_ms']:>9.2f} {row['ops_per_sec']:>9.2f} {row['peak_memory_kb']:>10.2f}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
