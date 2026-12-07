# Agent Replay Lab

Say you send a parcel and the delivery notification never comes back. Before sending another one, you'd want to know whether the first one arrived. That's the problem I wanted to isolate in a four-task workflow. In the [saved replay](results/fault-replay.json), the receiver has already applied `summary` when the sender loses its acknowledgement. On restart the sender finds the event in its outbox and tries again. This time the receiver can look up the receipt it wrote on the first delivery.

I used two SQLite transactions. The sender writes the task result and the outgoing event together. On the other side, the receiver writes its receipt and applies the local effect together. If you're reading the [engine](replaylab/engine.py), follow one event through both commits. The [lease test](tests/test_engine.py) asks what happens if the original worker wakes up after a replacement has claimed its task. The replacement has a new token, so the old worker can't commit.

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

## What happened in the replay

I ran the same four tasks five ways. The first run went straight through. In each of the other four I interrupted the second task once, at a different point, then counted adapter calls and duplicate effects after recovery. Every durable run finished all four tasks and recorded four distinct effects. [Counts and traces](results/fault-replay.json)

| Interruption | Adapter calls, in-memory / durable | Duplicate effects, in-memory / durable |
|---|---:|---:|
| None | 4 / 4 | 0 / 0 |
| After claim, before adapter | 5 / 4 | 1 / 0 |
| After adapter, before commit | 6 / 5 | 1 / 0 |
| After committed result | 6 / 4 | 2 / 0 |
| Receiver accepts, sender misses acknowledgement | 6 / 4 | 2 / 0 |

The extra adapter call in the third row is worth following. The worker finished the calculation and stopped before it saved the answer. Its replacement had to calculate it again. In the last row the answer *was* saved, and the receiver already had a receipt. Resending that event took no extra adapter call. The in-memory baseline lost its completion map in both cases.

## Run it

From the repository root, use Python 3.11 or later. The lab uses the standard library.

```bash
python -m unittest discover -s tests -v
python -m replaylab experiment
python -m replaylab run --state-dir .runtime/demo
python -m replaylab run --state-dir .runtime/demo
```

Run the last two lines against the same directory. On the second run the tasks are already complete and the receiver still has four effects. This demo uses the wall clock and keeps its databases under `.runtime/`. The experiment uses temporary databases and a deterministic logical clock. The five scenarios reopen connections inside one process. A separate [process-exit regression](tests/test_process_exit.py) stops the sender after the receiver commits and before acknowledgement. A fresh connection then retries the pending event and verifies the receiver still has exactly one effect.

## What the worker can commit

- The workflow rejects dependency cycles, missing dependencies, duplicate task names and adapters outside the allowlist before it starts.
- SQLite `BEGIN IMMEDIATE` serializes claims and budget changes. Each attempt reserves its maximum cost up front. The sum of spent and reserved units stays within the run's budget.
- When a lease expires, the run charges the reservation for the missing attempt. A retry needs a new reservation, remaining budget and an attempt left under `max_attempts`.
- A worker needs its stored identity, current fencing token and a live lease to complete a task. A repeated acknowledgement of the same completed result is safe. A different result can't overwrite it.
- A non-transient adapter error stops retries and blocks dependent tasks. The engine rejects NaN, infinity, booleans, negative clocks, invalid lease durations and backward workflow clocks.

If `claim()` returns `None`, inspect the snapshot. A live lease or an exhausted budget can produce that result even when the workflow has unfinished tasks.

## Notes to self

Watch the budget as well as the effects. In the after-claim run the interruption came before the adapter did any work. Recovery still charged 11 units for the workflow against 8 in the uninterrupted run. The replacement worker has no record proving the first attempt was free. That's a trade I'd want to price in actual billing units before connecting a provider. [Recorded scenarios](results/fault-replay.json)

For an external destination, the first question I'd ask is whether it can look up a receipt by event ID. Here the receiver controls both writes. An email service, payment processor or HTTP API needs its own idempotency and reconciliation protocol.

## Implementation and scope

| File | What to look for |
|---|---|
| [Engine](replaylab/engine.py) | State transitions, fencing, budget accounting, outbox and receiver |
| [Experiment](replaylab/experiment.py) | Baseline, interruption points, stale-worker probe and source digests |
| [Workflow fixture](data/workflow.json) | Four tasks and their declared attempt costs |
| [Tests](tests/) | Concurrent claims, atomic rollback, restart recovery and retry limits |
| [Case study](docs/case-study.md) | Design choices and integration tradeoffs |
| [Provenance](docs/provenance.md) | References, attribution and scope of the evidence |

The adapters are trusted, allowlisted pure functions. Arbitrary Python would need a sandbox. This lab assumes one shared local filesystem and a consistent nondecreasing clock. A wall-clock jump can stop progress. Heartbeats, network services, authorization and multi-host clock synchronization are outside this experiment. Fencing protects committed workflow state. An expired worker that sends an independent external effect can still cause a duplicate.

Budget units are synthetic. A custom worker can call `Claim.execute()` more than once, so actual provider billing would need metering, validated upper bounds, cancellation and reconciliation. The five runs measure operation counts at specific interruption points. They can't estimate a production failure rate.

## References

ECC's bounded loops, evaluation criteria and verification practices informed the questions I tested. The [source notes](docs/provenance.md) identify the conceptual references and their MIT attribution. For the SQLite behavior, see [transactions](https://www.sqlite.org/lang_transaction.html) and [isolation](https://www.sqlite.org/isolation.html).
