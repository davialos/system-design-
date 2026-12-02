# Bulk rule-run scheduler: design layers, arguments for and against

This is a reference build of the scheduler-bound rule run system (see the flow in
the uploaded `scheduler-run-execution-flow` diagrams), reduced to the parts that
carry its design decisions. The code is in `rule_scheduler/`, and the tests in
`tests/` cover each failure mode named below.

## 1. Mapping to the learning path

The structure follows the levels in the repository README.

| Level | Topic | Where it shows up here |
|---|---|---|
| 1 | Classes, error handling, enums | `errors.py` (one type per failure mode), state strings for run and chunk |
| 2 | Dependency inversion, DI, Factory, Strategy, test doubles | `RuleEvaluator` port with `ThresholdEvaluator` and test evaluators; the store, clock and breaker are injected; `new_chunk` factory; `FakeClock` |
| 3 | Concurrency, locks, producer-consumer, idempotency, optimistic locking, resilience | `claim_chunk` under one lock (`test_concurrent_claims...`); chunk queue with competing workers; `submit` idempotency; fence as optimistic version check; `CircuitBreaker`, `backoff_with_jitter`, tenant slots |
| 3 | Data modeling, observability | result key `runId:userId`; `status()` counts; `rejected` samples |

Not yet covered by the reference: caching (level 3, item 31) and transactions
across collections. Both appear in the layers below.

## 2. Scale levels used in the arguments

| Level | Workload | What the system does |
|---|---|---|
| S1 | 1 record | Synchronous answer (the live endpoint in the diagram; not in this build) |
| S2 | 10 to 100 records | Synchronous batch if latency allows |
| S3 | 100 to 10,000 users | One async run, a few segments, a few workers |
| S4 | 10,000 to 1,000,000 users | Many segments and chunks, many nodes, tenant caps, fencing |
| S5 | Millions, or continuous | Result store, claims and reconciliation become the bottleneck |

Each layer below gives one argument **for** it, anchored at one scale level, and
one argument **against** it, anchored at a different level.

---

### Layer 1: explicit state machines (run and chunk states)

Runs move RECEIVING → ACCEPTED → RUNNING → COMPLETED / COMPLETED_WITH_ERRORS, and
chunks move STAGED → PENDING → CLAIMED → DONE, with loops back to PENDING.

- **For (S1–S3):** every transition is a named string checked in one place, so a
  test reads like the spec. For a small run the states are the whole debugging
  story: the state tells you what is waiting and for what.
- **Against (S4–S5):** the code does not enforce transitions. Each update has to
  carry its own condition (`update_run(..., expected_statuses)`). Any writer that
  forgets the condition can move a COMPLETED run back to RUNNING. With many nodes
  and many code paths, that discipline is easy to lose; a central transition table
  in the database (or a single transition function per entity) is what keeps it.

### Layer 2: ports and injected dependencies

The evaluator is a port (`RuleEvaluator`). The store, clock and breaker are passed
into `RunService`, `Worker` and `Sweeper`, not created inside them.

- **For (S3):** the 11 tests run in about 0.05 s with no database, no network and no
  real time. Swapping the rule set means writing one class.
- **Against (S5):** a generic repository layer hides the fact that correctness rests
  on single-document atomic updates. A caller who reads a chunk, changes it in
  memory and writes it back has a race that no interface shows. The reference keeps
  store methods coarse on purpose: one method is one conditional update. A thin
  generic repository would lose that property without anyone noticing.

### Layer 3: the database as the work queue (no broker)

Chunks are documents. Workers claim them with one `findOneAndUpdate`-style call.
There is no Kafka or SQS in the path.

- **For (S3–S4):** chunk creation, run status and claims live in one system. The
  run is never "accepted" while its work item is missing, so there is no dual write
  and no outbox to build. Operations are one database.
- **Against (S5):** claims and idle polling run on the same cluster as the result
  writes. With thousands of idle workers polling every two seconds, the claim load
  competes with result traffic. At that point claims move to a broker, and the
  state change is published through an outbox so the two stay consistent.

### Layer 4: leases plus fencing tokens for ownership (no coordinator)

A claim sets an owner, a lease end and a fence that increases on every claim. Every
write carries the fence and is rejected if the owner or fence no longer matches
(`StaleFence`).

- **For (S4):** a node that dies holds its chunk until the lease lapses; another
  node then takes it with no leader, no membership service and no manual step. A
  node that wakes up late cannot overwrite its successor's work. Tested in
  `test_crashed_worker_chunk_is_taken_over_and_the_stale_writer_is_fenced`.
- **Against (S3):** the lease length is a trade-off with no good value. A short lease
  recovers fast but takes chunks away from workers that are merely slow, which
  duplicates work (counted in `lost_leases`). A long lease delays recovery after a
  real crash. Duplicated work is safe here because writes are idempotent, but it
  costs evaluation capacity every time.

### Layer 5: renewing the lease inline vs on a heartbeat thread

The reference renews the lease after each batch of writes (100 users). The diagram
uses a separate heartbeat thread per node that renews every 20 s.

- **For (S3):** inline renewal needs no extra thread, no shared state between
  threads, and no clock race. For batches of seconds, it is enough.
- **Against (S4):** one step that takes longer than the lease, such as a 60-second
  object fetch, loses the lease in the middle of work. The heartbeat thread exists
  for that case. The reference does not implement it, so a long fetch can trigger a
  takeover.

### Layer 6: the result store doubles as the checkpoint

Each result row has the key `runId:userId`. A chunk that is re-claimed reads the
keys that already have a terminal row and skips them. No cursor table is needed.

- **For (S4):** a crash or an outage costs at most one unflushed batch. In
  `test_outage_releases_the_chunk...`, 500 users were evaluated exactly once across
  an outage at user 250.
- **Against (S5):** resuming reads result keys for every chunk, and the result
  collection grows with users times runs. `count_by_status` in the reference is a
  full scan. At millions of rows that needs per-run counters, updated with the
  writes, or an index on `(runId, status)`.

### Layer 7: retries with jittered backoff and a per-dependency breaker

An outage releases chunks back to PENDING with a delay drawn between 2 s and a cap,
and the breaker stops claims for a dependency that keeps failing. After 60 s, one
probe is allowed through.

- **For (S4):** a SQL Server outage does not turn into a retry storm. Chunks come
  back spread over time, and no evaluation is lost, because an outage writes no
  rows.
- **Against (S2–S3):** the breaker thresholds are guesses. Too sensitive and one blip
  stops a healthy dependency for a minute. Too lax and every worker keeps hitting a
  dead system until its own backoff expires. The breaker here is per process, so
  each node learns the outage separately.

### Layer 8: per-tenant active-run cap instead of one global queue

Each tenant may hold a fixed number of active runs (here 2). A third run waits in
ACCEPTED with its chunks STAGED, and the sweeper starts it when a slot frees.

- **For (S4, several tenants):** one tenant that submits many large runs cannot take
  every worker. Waiting is not rejection: the caller still gets a 202 and a run id.
- **Against (S4, one large tenant):** the cap ignores idle capacity. If the fleet has
  twenty idle workers and the tenant already holds its two slots, a third run waits
  anyway. A fair-share scheduler that lends idle capacity is better for throughput,
  but it is harder to reason about, and the diagram's "fair claiming" scenario is
  where that trade-off is worked out.

### Layer 9: idempotent create plus a 202 response (asynchronous request-reply)

`submit` returns a run id at once. The same key and the same content return the same
run. The same key with different content returns a conflict (`DuplicateKey`, HTTP
409).

- **For (S3–S4):** a client that times out during create can retry safely and gets
  the same run, not a second one. The HTTP call returns in milliseconds, whatever the
  size of the input.
- **Against (S1):** for one record, a 202 and a poll loop is slower and more complex
  than a synchronous answer. The design needs a synchronous path for small requests
  (the live endpoint, up to 200 users). The reference does not include that path.

### Layer 10: the sweeper as a periodic job that any node can run

The sweeper starts waiting runs, reconciles finished segments, adds repair chunks
for rows without a result, and finishes runs. Every step is conditional, so
overlapping passes are safe.

- **For (S4):** if the node that finished the last chunk dies before finishing the
  run, any other node's next pass completes it. No leader is elected.
- **Against (S5):** every pass scans runs and chunks. The first version of
  `_reconcile` rescanned all chunks once per segment and was quadratic. It is now one
  pass, grouped by segment. At millions of chunks, the pass also needs indexes on
  `(runId, status)`, or reconciliation should be triggered by the last chunk to
  finish, not by a timer.

---

## 3. Measured on this build

Single process, in-memory store, one worker, sweeper called on every step (the
harness calls it far more often than production's 30 s):

| Users | Segments | Intake | Full run |
|---|---|---|---|
| 5,000 | 10 | 0.01 s | 0.06 s |
| 50,000 | 100 | 0.19 s | 0.83 s |

These numbers show the shape of the code, not production throughput. A real
database adds a round trip for each write, and the result store then sets the pace.

## 4. Not built yet (and where it would go)

- Heartbeat thread for long steps (layer 5).
- Splitting a chunk that keeps crashing the node, to isolate a poison row
  (the diagram's chunk split and POISON_ROW wait).
- Token bucket per tenant and per reader (layer 7 covers breakers, not rates).
- Shuffle sharding of tenants across worker subsets (for many tenants).
- Outbox for run events, and a saga for actions in other systems.
- Synchronous live endpoint for small requests (layer 9).
- Cancel, PAUSED on error rate, and the real HTTP layer.
- Metrics and tracing hooks (level 3, item 37).
