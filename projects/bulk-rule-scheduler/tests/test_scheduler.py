import random
import threading
import unittest

from rule_scheduler import (CircuitBreaker, DuplicateKey, InMemoryStore, InfraUnavailable,
                            RuleError, RunService, Sweeper, ThresholdEvaluator, Worker,
                            backoff_with_jitter)
from rule_scheduler.store import CLAIMED, DONE, EVALUATED, FAILED, PENDING

TERMINAL = ("COMPLETED", "COMPLETED_WITH_ERRORS", "CANCELLED", "FAILED")


class FakeClock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t

    def advance(self, seconds):
        self.t += seconds


class RecordingEvaluator:
    """Evaluates like ThresholdEvaluator, with hooks for failures and interleaving."""

    def __init__(self, on_user=None, outages_left=0, outage_user=None, rule_error_user=None):
        self.on_user = on_user
        self.outages_left = outages_left
        self.outage_user = outage_user
        self.rule_error_user = rule_error_user
        self.ok = []     # user ids that evaluated successfully, in order
        self.inner = ThresholdEvaluator(threshold=50)

    def evaluate(self, row):
        uid = row["user_id"]
        if self.on_user:
            self.on_user(uid)
        if uid == self.outage_user and self.outages_left > 0:
            self.outages_left -= 1
            raise InfraUnavailable(uid)
        if uid == self.rule_error_user:
            raise RuleError("BROKEN_RULE")
        values = self.inner.evaluate(row)
        self.ok.append(uid)
        return values


def users(n, prefix="u"):
    return [{"id": f"{prefix}{i}", "attrs": {"score": i % 100}} for i in range(n)]


def build(segment_size=500, max_active=2, clock=None):
    clock = clock or FakeClock()
    store = InMemoryStore()
    service = RunService(store, clock, segment_size=segment_size, max_active_runs=max_active)
    sweeper = Sweeper(store, clock, max_active_runs=max_active)
    return clock, store, service, sweeper


def worker(name, store, clock, evaluator, batch_size=100):
    return Worker(name, store, evaluator, clock,
                  CircuitBreaker(name, failure_threshold=3, reset_after=60.0),
                  batch_size=batch_size, rng=random.Random(1))


def drain(clock, sweeper, store, run_id, workers, max_steps=5000):
    for _ in range(max_steps):
        sweeper.sweep()
        if store.get_run(run_id)["status"] in TERMINAL:
            return
        for w in workers:
            w.run_once()
        clock.advance(1.0)
    raise AssertionError(f"run {run_id} did not finish")


class IntakeTests(unittest.TestCase):
    def test_same_key_same_content_returns_the_same_run(self):
        _, _, service, _ = build()
        first = service.submit("t1", "s1", "2026-11-16", users(10))
        again = service.submit("t1", "s1", "2026-11-16", users(10))
        self.assertTrue(first["created"])
        self.assertFalse(again["created"])
        self.assertEqual(first["runId"], again["runId"])

    def test_same_key_different_content_is_a_conflict(self):
        _, _, service, _ = build()
        service.submit("t1", "s1", "2026-11-16", users(10))
        with self.assertRaises(DuplicateKey):
            service.submit("t1", "s1", "2026-11-16", users(11))

    def test_bad_and_duplicate_lines_are_rejected_and_the_run_goes_on(self):
        clock, store, service, sweeper = build()
        payload = users(5) + [{"attrs": {}}, {"id": "u1", "attrs": {}}]
        reply = service.submit("t1", "s1", "k", payload)
        self.assertEqual(reply["accepted"], 5)
        self.assertEqual(reply["rejectedCount"], 2)
        ev = RecordingEvaluator()
        drain(clock, sweeper, store, reply["runId"], [worker("w1", store, clock, ev)])
        self.assertEqual(store.get_run(reply["runId"])["status"], "COMPLETED")

    def test_tenant_cap_holds_the_second_run_in_accepted(self):
        clock, store, service, sweeper = build(max_active=1)
        a = service.submit("t1", "s1", "a", users(20, "a"))
        b = service.submit("t1", "s1", "b", users(20, "b"))
        self.assertEqual(store.get_run(a["runId"])["status"], "RUNNING")
        self.assertEqual(store.get_run(b["runId"])["status"], "ACCEPTED")
        self.assertTrue(all(c["status"] != PENDING for c in store.chunks_of(b["runId"])))

        w = worker("w1", store, clock, RecordingEvaluator())
        drain(clock, sweeper, store, a["runId"], [w])
        drain(clock, sweeper, store, b["runId"], [w])
        self.assertEqual(store.get_run(b["runId"])["status"], "COMPLETED")


class ExecutionTests(unittest.TestCase):
    def test_large_run_completes_with_every_user_evaluated_once(self):
        clock, store, service, sweeper = build()
        reply = service.submit("t1", "s1", "big", users(1200))
        self.assertEqual(service.status(reply["runId"])["segmentsTotal"], 3)
        evs = [RecordingEvaluator(), RecordingEvaluator()]
        drain(clock, sweeper, store, reply["runId"],
              [worker("w1", store, clock, evs[0]), worker("w2", store, clock, evs[1])])
        status = service.status(reply["runId"])
        self.assertEqual(status["status"], "COMPLETED")
        self.assertEqual(status["reconciledSegments"], 3)
        self.assertEqual(status["counts"], {EVALUATED: 1200})
        self.assertEqual(sorted(evs[0].ok + evs[1].ok), sorted(f"u{i}" for i in range(1200)))

    def test_crashed_worker_chunk_is_taken_over_and_the_stale_writer_is_fenced(self):
        clock, store, service, sweeper = build()
        reply = service.submit("t1", "s1", "crash", users(500))
        run_id = reply["runId"]
        chunk_id = store.chunks_of(run_id)[0]["chunk_id"]

        state = {"fired": False}
        b_holder = {}

        def hook(uid):
            # While worker A is at u150 (after one flushed batch), its lease lapses,
            # worker B takes the chunk and finishes it.
            if uid == "u150" and not state["fired"]:
                state["fired"] = True
                clock.advance(61)
                b_holder["b"].run_once()

        a = worker("A", store, clock, RecordingEvaluator(on_user=hook), batch_size=100)
        b = worker("B", store, clock, RecordingEvaluator())
        b_holder["b"] = b
        sweeper.sweep()
        self.assertTrue(a.run_once())

        chunk = store.chunks[chunk_id]
        self.assertEqual(chunk["status"], DONE)
        self.assertEqual(chunk["owner"], None)
        self.assertEqual(chunk["fence"], 2)
        self.assertEqual(chunk["lost_leases"], 1)
        # Rows A flushed before the takeover kept fence 1; rows after it are B's (fence 2).
        self.assertEqual(store.get_results(run_id, ["u0"])["u0"]["fence"], 1)
        self.assertEqual(store.get_results(run_id, ["u120"])["u120"]["fence"], 2)
        self.assertEqual(store.get_results(run_id, ["u499"])["u499"]["fence"], 2)

        drain(clock, sweeper, store, run_id, [b])
        self.assertEqual(service.status(run_id)["status"], "COMPLETED")

    def test_outage_releases_the_chunk_without_failing_rows_and_resumes_from_checkpoint(self):
        clock, store, service, sweeper = build()
        reply = service.submit("t1", "s1", "outage", users(500))
        run_id = reply["runId"]
        ev = RecordingEvaluator(outages_left=1, outage_user="u250")
        w = worker("w1", store, clock, ev)
        drain(clock, sweeper, store, run_id, [w])

        status = service.status(run_id)
        self.assertEqual(status["status"], "COMPLETED")
        self.assertEqual(status["counts"], {EVALUATED: 500})
        # Rows 0-249 were written before the outage; the retry only evaluated 250-499.
        self.assertEqual(sorted(ev.ok), sorted(f"u{i}" for i in range(500)))
        self.assertEqual(len(ev.ok), 500)  # no row was evaluated twice

    def test_rule_error_is_retried_once_then_failed_and_run_completes_with_errors(self):
        clock, store, service, sweeper = build()
        reply = service.submit("t1", "s1", "rules", users(20))
        run_id = reply["runId"]
        drain(clock, sweeper, store, run_id,
              [worker("w1", store, clock, RecordingEvaluator(rule_error_user="u7"))])
        rows = {r["user_id"]: r for r in service.results(run_id)}
        self.assertEqual(rows["u7"]["status"], FAILED)
        self.assertEqual(rows["u7"]["attempts"], 2)
        self.assertEqual(rows["u0"]["status"], EVALUATED)
        self.assertEqual(service.status(run_id)["status"], "COMPLETED_WITH_ERRORS")

    def test_concurrent_claims_never_hand_out_the_same_chunk_twice(self):
        clock, store, service, _ = build(segment_size=10)
        run_id = service.submit("t1", "s1", "race", users(500))["runId"]
        claimed, lock = [], threading.Lock()

        def claim_all(name):
            while True:
                chunk = store.claim_chunk(name, clock(), 60.0)
                if chunk is None:
                    return
                with lock:
                    claimed.append(chunk["chunk_id"])

        threads = [threading.Thread(target=claim_all, args=(f"t{i}",)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len(claimed), 50)
        self.assertEqual(len(set(claimed)), 50)


class ResilienceTests(unittest.TestCase):
    def test_breaker_opens_after_threshold_and_allows_one_probe_after_reset(self):
        breaker = CircuitBreaker("sqlserver", failure_threshold=2, reset_after=60.0)
        breaker.record_failure(100.0)
        self.assertTrue(breaker.allow(100.0))
        breaker.record_failure(100.0)
        self.assertFalse(breaker.allow(120.0))
        self.assertTrue(breaker.allow(161.0))      # probe window
        breaker.record_failure(161.0)              # probe failed: reopen
        self.assertFalse(breaker.allow(162.0))
        breaker.record_success()
        self.assertTrue(breaker.allow(162.0))

    def test_backoff_stays_between_base_and_cap(self):
        rng = random.Random(7)
        for attempt in range(1, 30):
            delay = backoff_with_jitter(attempt, base=2.0, cap=300.0, rng=rng)
            self.assertGreaterEqual(delay, 2.0)
            self.assertLessEqual(delay, 300.0)


if __name__ == "__main__":
    unittest.main()
