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

```mermaid
sequenceDiagram
    participant A as Agent
    participant W as Workflow file
    participant I as Local index file
    A->>W: Save request key as completed
    A->>W: Record append START
    A->>I: Append with key
    I->>I: Save entry and receipt together
    I-->>A: Return receipt
    Note over A,W: Interrupt before DONE
    A->>W: Recover saved key and unfinished append
    A->>I: Retry identical append with same key
    I-->>A: Return existing receipt
    A->>W: Record DONE with receipt
```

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
| `tests/test_recovery.py` | Exercises all four failure boundaries, retry limits, invalid histories, and replay in two fresh processes. |
| `tests/test_index.py` | Checks payload identity, duplicate accounting, invalid numbers and failed file replacement. |

## Sources

The per-attempt policies and stable request key pattern follow [AWS Durable Execution SDK, Idempotency and retries](https://docs.aws.amazon.com/durable-execution/patterns/best-practices/idempotency/). Rebuilding results from saved step values follows [Determinism during replay](https://docs.aws.amazon.com/durable-execution/patterns/best-practices/determinism/). The document index, local file format, comparison metrics and injected failure boundaries are specific to this simulator.
