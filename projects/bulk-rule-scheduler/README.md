# Bulk rule-run scheduler: reference build

A small, runnable version of the scheduler-bound rule-run system: a request
creates a run, the users are split into segments and chunks, competing workers
claim chunks under leases and fences, and a sweeper reconciles and finishes the
run. The design arguments, one for and one against each decision at a different
scale, are in [`docs/design.md`](docs/design.md).

## Run the tests

From this directory (Python 3.10 or newer, no dependencies):

```bash
python -m unittest discover -s tests -v
```

## Layout

```
rule_scheduler/
  errors.py       one exception per failure mode
  store.py        atomic document-store stand-in (claim, lease, fence, results, slots)
  service.py      intake: idempotent submit, status, results
  worker.py       claim -> evaluate -> fenced write loop
  sweeper.py      start waiting runs, reconcile segments, finish runs
  evaluator.py    evaluation port (Strategy) and a sample rule set
  resilience.py   jittered backoff, circuit breaker
tests/
  test_scheduler.py
docs/
  design.md       learning-path mapping, 10 layers with for/against by scale
```

## Using it

```python
from rule_scheduler import (CircuitBreaker, InMemoryStore, RunService, Sweeper,
                            ThresholdEvaluator, Worker)

class Clock:
    def __call__(self):
        import time
        return time.time()

store, clock = InMemoryStore(), Clock()
service = RunService(store, clock, segment_size=500, max_active_runs=2)
sweeper = Sweeper(store, clock, max_active_runs=2)
worker = Worker("node-1", store, ThresholdEvaluator(50), clock,
                CircuitBreaker("node-1"))

reply = service.submit("tenant-7", "scheduler-42", "2026-11-16",
                       [{"id": "u1", "attrs": {"score": 70}}])
while service.status(reply["runId"])["status"] not in (
        "COMPLETED", "COMPLETED_WITH_ERRORS"):
    sweeper.sweep()
    worker.run_once()
print(service.results(reply["runId"]))
```

`InMemoryStore` is the only storage in this build. Replacing it with a real
document store means making each of its methods one conditional update, which
is what the comments in `store.py` describe.

## What this build is and is not

It is a learning reference: correct under the tested failure modes, single
process, in memory. The list of what is not built yet is at the end of
`docs/design.md`.
