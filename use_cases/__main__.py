"""Command-line entrypoint for running all practical stepguard use cases."""

from __future__ import annotations

import argparse
import json
from typing import Any

from .durable_tool_pipeline import run_durable_tool_pipeline
from .invoice_settlement_batch import run_invoice_settlement_batch
from .reconciliation_recovery_gate import run_reconciliation_recovery_gate


def run_all_use_cases(*, seed: int = 42) -> dict[str, Any]:
    """Execute all three practical use cases deterministically offline."""
    if type(seed) is not int:
        raise ValueError("seed must be an integer")
    return {
        "use_cases": [
            run_invoice_settlement_batch(seed=seed),
            run_reconciliation_recovery_gate(seed=seed),
            run_durable_tool_pipeline(seed=seed),
        ]
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json", action="store_true", help="Emit structured JSON output")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed")
    args = parser.parse_args(argv)

    payload = run_all_use_cases(seed=args.seed)
    if args.json:
        print(json.dumps(payload, indent=2, sort_keys=True))
        return 0

    for entry in payload["use_cases"]:
        print(f"=== {entry['title']} ({entry['slug']}) ===")
        print(entry["summary"])
        for key, value in entry["metrics"].items():
            print(f"  {key}: {value}")
        print()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
