# Idempotent step recovery

An agent asks a document index to add an entry. The index accepts it, then the agent stops before saving the receipt. On restart, how can the agent tell whether the write happened?

Stepguard compares three policies against this same failure. It uses independent JSON files for the agent's workflow and the index service. You can interrupt work at four precise boundaries and inspect what each side remembers after recovery.

## Quickstart

Use Python 3.11 or newer. The demo and tests run offline using only the standard library. Each demo creates temporary files and removes them when it finishes.

```sh
python -m stepguard
python -m stepguard --failpoint after-start --json
python -m stepguard --failpoint after-effect --max-attempts 2
python -m unittest discover -s tests -v
```

### What the default demo shows

The process stops after the service commits its first write. Each policy starts over with a fresh runner that reads the files on disk.

| Policy | Calls | Unique effects | Duplicates | Cached results | Unresolved | Final receipt |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `naive` | 2 | 1 | 1 | 0 | 0 | `entry-0002` |
| `keyed` | 2 | 1 | 0 | 1 | 0 | `entry-0001` |
| `suppress` | 1 | 1 | 0 | 0 | 1 | None |

The independent index counts distinct execution and item pairs as unique effects. Each additional entry for the same pair is a duplicate. A cache hit counts a **workflow** result read from a completed step, including a saved key. A repeated request served by the index still counts as a call. Only the simulator can inspect both stores. The recovering agent sees no receipt for the suppressed operation.

## Recovery model

![An interrupted index append is retried with the same key. The index reuses its receipt without duplicating the entry.](docs/step-recovery.svg)

* **Naive append** repeats an unfinished attempt with no key. Each accepted dispatch adds an entry.
* **Keyed append** records the key in a dedicated predecessor step. The key encodes the execution ID, item ID and an injectable identifier. Replays reuse it. The index checks a SHA-256 digest of the execution, item and payload. It returns the original receipt for a matching request and raises `KeyConflict` if the key is reused for different data.
* **Suppression** waits for a durable `START` before dispatch. If that attempt lacks a terminal record at restart, the runner records `INTERRUPTED` and leaves the result unresolved. The operator would need to reconcile it against the receiving service.

The workflow identifies each step by execution, position, operation name and request digest. Canonical JSON uses UTF-8, sorted keys and compact separators, and rejects non-finite numbers. Replay checks the entire recorded prefix before dispatch. Each `DONE` returns its saved result. The runner rebuilds the receipt list from these values on every pass.

`--max-attempts` includes the initial attempt and defaults to 1. Resuming an unfinished at-least-once attempt retains its attempt number. A new attempt after an explicit `FAILED` or `INTERRUPTED` result consumes another slot. Set the limit to 2 with the default failpoint to see how suppression can still produce a duplicate on an explicit retry.

### Choosing the failure boundary

| `--failpoint` | Interruption | What to look for |
| --- | --- | --- |
| `before-start-ack` | The start record has not committed yet. | The two at-least-once modes can dispatch before acknowledgement. Suppression waits. |
| `after-start` | The start record is durable but no request has been sent. | Suppression leaves zero entries and an unresolved result. |
| `after-effect` | The index accepted the request before the agent saved its result. | Compare receipt identities and duplicate counts. |
| `after-done` | The workflow has saved the final receipt. | All modes return cached results without repeating the append. |

Use `--json` for event histories. Each entry shows the operation, attempt number and transition. The demo models a single writer and process interruptions at explicit boundaries. Each file uses a flushed temporary sibling followed by atomic replacement. There is no shared transaction, multiwriter coordination or simulated power loss. Preventing duplicate effects across repeated calls requires a service that retains and enforces the key for the full retry window.

## Practical Use Cases

Three standalone offline workflows under `use_cases/` apply `stepguard`'s `Runner`, `Journal`, `Index`, and `storage` primitives to multi-step operational scenarios:

1. **Multi-Step Invoice Settlement Across Crash Waves** (`use_cases/invoice_settlement_batch.py`): Runs a 6-invoice vendor disbursement batch through four sequential worker crashes (`after-effect`, `before-start-ack`, `after-start`, and `after-done`) across `naive`, `keyed`, and `suppress`. Performs per-invoice ledger-to-workflow auditing (`audit_settlement_ledger`) verifying request-key bindings, journal transitions, and exact receipt correspondence so overpayments and missing disbursements never cancel each other out. Under default seed `42` (`$11,338.75` scheduled), `keyed` settles all 6 invoices with `$0.00` overpayment and `0` duplicates, `naive` incurs 2 duplicate disbursements (`$2,747.25` overpayment), and `suppress` halts with 1 unresolved interruption (`$8,960.50` unpaid).
2. **Ambiguous-Write Reconciliation and Replay Safety Gate** (`use_cases/reconciliation_recovery_gate.py`): Reconciles `workflow.json` and `index.json` side-by-side (`reconcile_interrupted_store`) after `suppress` interruptions—verifying operation identity, payload digests, and absence of unplanned/duplicate entries—to distinguish `COMMITTED_UNACKED` (`after-effect`) from `NOT_DISPATCHED` (`after-start`), `PENDING_UNSTARTED`, and `INTEGRITY_MISMATCH`. Also demonstrates how blindly retrying `suppress` with `max_attempts=2` creates duplicates, and runs 6 live `Divergence` plan-drift probes plus 3 `KeyConflict` key-reuse probes (`verify_safety_gates`) verifying zero file-byte mutations on blocked drift probes and zero committed-entry mutations on blocked conflict probes (while `index.json` records each rejected call attempt).
3. **Multi-Stage Agent Tool Pipeline with Transient Retries and Cold Replay** (`use_cases/durable_tool_pipeline.py`): Executes a 5-stage heterogeneous named tool workflow (`inspect_schema` through `emit_audit_receipt`) using an injectable counting `id_source`, bounded `Rejected` retries (`max_attempts=3`), mid-pipeline `after-effect` and `after-done` crashes, retry-cap exhaustion persistence, and repeated cold-start replays with a strict sentinel `id_source` proving `0` extra downstream calls, exact nonce conservation (`5` allocated), and identical receipt chains.

Run all three use cases offline:

```sh
python -m use_cases
python -m use_cases --json --seed 42
```

## Benchmarks

The offline benchmark harness measures wall-clock latency with `time.perf_counter()` (excluding fixture generation and temporary directory setup/teardown from timed windows, and batching sub-millisecond read-only passes 15x per sample to reduce timer jitter) and peak heap usage with `tracemalloc` in a dedicated pass, exercising real `os.fsync` atomic file commits.

```sh
python -m benchmarks.bench_use_cases
python -m benchmarks.bench_use_cases --json --runs 5 --seed 42
```

Measured locally on Python 3.11+ (`--runs 5 --seed 42`, deterministic quality metrics across `PYTHONHASHSEED`; wall-clock latencies vary by storage hardware because every step commit invokes `os.fsync`):

| Use case | Mean (ms) | P50 (ms) | P95 (ms) | Ops/sec | Peak heap (KiB) | Key comparison |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `invoice_settlement_batch` | 246.62 | 251.26 | 258.83 | 4.05 | 44.64 | `keyed` 127.54 ms vs `naive` 107.27 ms (1.19x durability cost; 0 vs 2 duplicates); `keyed` scaling 24.18 -> 23.76 -> 21.88 ms/invoice (4 -> 8 -> 12 invoices) |
| `reconciliation_recovery_gate` | 188.48 | 175.12 | 231.05 | 5.31 | 59.81 | Read-only reconciliation 0.29 ms; 9 live drift/conflict probes 15.04 ms (0 drift byte mutations, 0 committed-entry mutations; 3 rejected conflict calls logged) |
| `durable_tool_pipeline` | 212.65 | 212.54 | 220.91 | 4.70 | 58.28 | Initial keyed crash-recovery 93.87 ms vs cold-start cached replay 0.32 ms (~292x replay speedup, 0 service calls) |

## Code map

| File | Responsibility |
| --- | --- |
| `stepguard/__init__.py` | Defines the package. |
| `stepguard/__main__.py` | Parses options and renders comparison tables or JSON. |
| `stepguard/scenarios.py` | Builds the document fixture, interrupts a runner, and reopens both stores. |
| `stepguard/runner.py` | Constructs operation identities, restores keys and receipts, and enforces attempt limits. |
| `stepguard/journal.py` | Validates legal event transitions and persists workflow results. |
| `stepguard/index.py` | Commits entries and receipts independently and detects key conflicts. |
| `stepguard/storage.py` | Provides canonical JSON, digests and atomic single-file replacement. |
| `use_cases/__init__.py` | Exports the practical use-case entrypoints and auditing helpers. |
| `use_cases/__main__.py` | CLI runner executing all practical use cases in text or `--json` mode. |
| `use_cases/invoice_settlement_batch.py` | Multi-invoice settlement batch across four crash waves with per-invoice ledger reconciliation. |
| `use_cases/reconciliation_recovery_gate.py` | Side-by-side workflow/index reconciliation after interruptions plus plan-drift and key-conflict gates. |
| `use_cases/durable_tool_pipeline.py` | Multi-stage named tool pipeline with transient rejections, nonce tracking, retry-cap exhaustion, and cold replay. |
| `benchmarks/__init__.py` | Exports the offline benchmark runner. |
| `benchmarks/bench_use_cases.py` | Offline latency, peak memory, policy-overhead, scaling, and cold-replay speedup benchmarks. |
| `tests/test_recovery.py` | Exercises all four failure boundaries, retry limits, invalid histories, and replay in two fresh processes. |
| `tests/test_index.py` | Checks payload identity, duplicate accounting, invalid numbers and failed file replacement. |
| `tests/test_use_cases.py` | Unit, invariant, edge-case, determinism, CLI, and benchmark schema tests for all practical use cases. |

## Sources

The per-attempt policies and stable request key pattern follow [AWS Durable Execution SDK, Idempotency and retries](https://docs.aws.amazon.com/durable-execution/patterns/best-practices/idempotency/). Rebuilding results from saved step values follows [Determinism during replay](https://docs.aws.amazon.com/durable-execution/patterns/best-practices/determinism/). The document index, local file format, comparison metrics and injected failure boundaries are specific to this simulator.
