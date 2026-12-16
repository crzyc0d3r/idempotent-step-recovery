"""Command line comparison of three recovery policies."""
import argparse
import json

from .runner import FAILPOINTS
from .scenarios import compare


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--failpoint", choices=FAILPOINTS, default="after-effect")
    parser.add_argument("--max-attempts", type=int, default=1,
                        help="Includes the first attempt. A retry can repeat an effect.")
    parser.add_argument("--json", action="store_true", help="Include the event history")
    args = parser.parse_args()
    if args.max_attempts < 1:
        parser.error("--max-attempts must be positive")
    rows = compare(args.failpoint, args.max_attempts)
    if args.json:
        print(json.dumps(rows, indent=2))
        return
    print(f"Interrupted at {args.failpoint} | attempt limit {args.max_attempts}")
    print("Policy     Calls  Unique  Duplicates  Cache hits  Unresolved  Receipt")
    for r in rows:
        print(f"{r['policy']:<10} {r['calls']:>5} {r['unique_effects']:>7} "
              f"{r['duplicates']:>11} {r['cache_hits']:>11} {r['unresolved']:>11}  "
              f"{', '.join(r['receipts']) or '-'}")
    print("Unique and duplicate counts come from the independent index.")


if __name__ == "__main__":
    main()
