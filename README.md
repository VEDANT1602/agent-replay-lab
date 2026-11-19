# Agent Replay Lab

The receiver has already applied the `summary` task when the worker restarts. The sender still has an unacknowledged event in its outbox and sends it again. On this second delivery the receiver finds the original receipt in SQLite and acknowledges the event without applying the effect twice. The saved run is labeled `after_receiver_before_ack`. [Replay trace](results/fault-replay.json)

There are two transactions to inspect. The worker commits a task result and its outbox event together. The receiver commits its effect and its inbox receipt together. The lease test covers a different failure: an expired worker tries to finish `normalize` after a replacement has already claimed it. Its old token cannot commit the result. [Workflow engine](replaylab/engine.py) · [Engine tests](tests/test_engine.py)

## Where a restart can interrupt delivery

```mermaid
flowchart LR
    A[Ready DAG task] --> B[Atomic budget reservation and lease]
    B --> C[Allowlisted pure adapter]
    C --> D[Atomic result plus outbox commit]
    D --> E[Receiver transaction: receipt plus effect]
    E --> F[Outbox acknowledgement]
    B --> G[Lease expires: charge unknown attempt and retry within limits]
    G --> B
```

## Measured result

The checked-in [raw result and full traces](results/fault-replay.json) come from five fixed scenarios. Each fault occurs once, at the second task. All four durable tasks finish in every scenario, with four unique receiver effects and no duplicate effects.

| Injected boundary | Adapter calls: in-memory / durable | Duplicate effects: in-memory / durable |
|---|---:|---:|
| No fault | 4 / 4 | 0 / 0 |
| After claim, before adapter | 5 / 4 | 1 / 0 |
| After adapter, before commit | 6 / 5 | 1 / 0 |
| After committed result | 6 / 4 | 2 / 0 |
| Receiver accepts, sender misses acknowledgement | 6 / 4 | 2 / 0 |

The in-memory baseline loses its completion map on restart. In the lost-acknowledgement case it repeats two effects. The durable version still calls the adapter four times across the four tasks and the receiver records four distinct effects. The experiment restarts by closing and reopening connections within one Python process. These five deliberate interruptions give no estimate of a production failure rate.

## Run it

Python 3.11 or later; standard library only. Run from this repository's root:

```bash
python -m unittest discover -s tests -v
python -m replaylab experiment
python -m replaylab run --state-dir .runtime/demo
python -m replaylab run --state-dir .runtime/demo
```

The last command resumes the same workflow. Already completed tasks remain completed; the receiver still contains four effects. The experiment uses temporary databases and a deterministic logical clock, then writes the JSON artifact. The interactive run uses the local wall clock and leaves state under the ignored `.runtime/` directory.

## What is enforced

- A dependency cycle, missing dependency, duplicate task name, or non-allowlisted adapter is rejected before creating the workflow.
- SQLite `BEGIN IMMEDIATE` serializes claims and reservation changes. The run's `spent + reserved` cannot exceed its declared budget.
- Every attempt reserves its declared maximum cost before execution. A lost attempt is charged conservatively at lease expiry; its work may or may not have run. Retries consume a new reservation and stop at `max_attempts` or an insufficient remaining budget.
- Completion requires the stored worker and fencing token plus an unexpired lease. An identical completed result can be acknowledged again; a different result cannot replace it.
- A completed result and its outbox event commit together. The receiver's inbox receipt and local effect also commit together. Redelivery after a lost acknowledgement is safe for this receiver.
- Non-transient adapter errors stop retries and block descendants. NaN, infinity, booleans, negative clocks, invalid lease durations, and backward workflow clocks are rejected.

`claim()` returning `None` means no task is currently admissible. It can mean completion, a live lease, failed dependencies, or insufficient remaining budget; callers must inspect the snapshot rather than interpret it as success.

## Read the implementation

| File | Purpose |
|---|---|
| [engine.py](replaylab/engine.py) | State transitions, fencing, accounting, outbox, receiver |
| [experiment.py](replaylab/experiment.py) | Baseline, five injected faults, stale-worker probe, source digests |
| [workflow.json](data/workflow.json) | Four-task original fixture and declared attempt costs |
| [tests](tests/) | Concurrent claims, restart recovery, atomic rollback, retry and budget boundaries |
| [case study](docs/case-study.md) | Design choices, tradeoffs, and what I would change next |
| [provenance](docs/provenance.md) | Reference credits, authorship, and evidence boundaries |

## Limits that affect a real integration

Adapters are trusted, allowlisted, pure functions. The registry prevents arbitrary command selection; it is not a sandbox for hostile Python. There is no heartbeat, authorization layer, network service, multi-host clock synchronization, or distributed database. The SQLite deployment assumes one shared local filesystem and a consistent nondecreasing clock; wall-clock jumps can stop progress. Fencing protects committed workflow state, not an external side effect that an expired worker sends independently.

The receiver demonstrates atomic local effects. It does not provide exactly-once email, payments, or arbitrary HTTP requests. A real destination needs its own idempotency protocol and reconciliation process. Synthetic budget units constrain admitted attempts under the supplied worker protocol. `Claim.execute()` is a callable, not a metered sandbox: a custom worker can invoke it multiple times. These units are not provider billing or token enforcement. A production integration would need validated upper bounds, cancellations, metering, and reconciliation with the actual provider.

## References

ECC's bounded loops, explicit evaluation criteria, and verification practices motivated the questions, rather than this implementation. The exact conceptual sources and MIT attribution are recorded in [provenance](docs/provenance.md). SQLite's transaction and isolation documentation informs the storage design: [transactions](https://www.sqlite.org/lang_transaction.html), [isolation](https://www.sqlite.org/isolation.html).
