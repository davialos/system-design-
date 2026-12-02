"""A worker thread's loop: claim a chunk, evaluate its rows, write results under a fence."""

import random

from .errors import InfraUnavailable, RuleError, StaleFence
from .resilience import backoff_with_jitter
from .store import EVALUATED, FAILED, RETRY, TERMINAL_ROW

ROW_RETRY_BUDGET = 2   # rule errors per row before it is FAILED


class Worker:
    def __init__(self, name, store, evaluator, clock, breaker, batch_size=100,
                 lease=60.0, retry_delay=60.0, rng=None):
        self.name = name
        self.store = store
        self.evaluator = evaluator
        self.clock = clock
        self.breaker = breaker
        self.batch_size = batch_size
        self.lease = lease
        self.retry_delay = retry_delay
        self.rng = rng or random.Random()

    def run_once(self):
        """Process at most one chunk. Returns False when there was nothing to do."""
        now = self.clock()
        if not self.breaker.allow(now):
            return False
        chunk = self.store.claim_chunk(self.name, now, self.lease)
        if chunk is None:
            return False
        self._process(chunk)
        return True

    def _process(self, chunk):
        segment = self.store.get_segment(chunk["segment_id"])
        rows = segment["rows"][chunk["row_from"]:chunk["row_to"]]
        user_ids = [r["user_id"] for r in rows]
        prior = self.store.get_results(chunk["run_id"], user_ids)  # checkpoint: skip finished rows

        buffer = []
        for row in rows:
            uid = row["user_id"]
            if prior.get(uid, {}).get("status") in TERMINAL_ROW:
                continue
            now = self.clock()
            if not self.breaker.allow(now):
                self._stop(chunk, buffer, now + backoff_with_jitter(chunk["attempt"], rng=self.rng), True)
                return

            attempts = prior.get(uid, {}).get("attempts", 0)
            try:
                values = self.evaluator.evaluate(row)
            except InfraUnavailable:
                # Nothing is written for this row. The breaker counts the outage.
                self.breaker.record_failure(now)
                self._stop(chunk, buffer, now + backoff_with_jitter(chunk["attempt"], rng=self.rng), True)
                return
            except RuleError as err:
                attempts += 1
                status = FAILED if attempts >= ROW_RETRY_BUDGET else RETRY
                buffer.append(self._row(chunk, uid, status, attempts, error=str(err)))
            else:
                self.breaker.record_success()
                buffer.append(self._row(chunk, uid, EVALUATED, attempts + 1, values=values))

            if len(buffer) >= self.batch_size:
                if not self._write(chunk, buffer):
                    return  # taken over: discard everything not yet written
                buffer = []
                # Renew after each batch. A slow step between batches would otherwise
                # let the lease lapse (the reference design uses a heartbeat thread).
                if not self.store.renew_lease(chunk["chunk_id"], self.name, chunk["fence"],
                                              self.clock(), self.lease):
                    return

        if not self._write(chunk, buffer):
            return
        done = self.store.get_results(chunk["run_id"], user_ids)
        if all(done.get(uid, {}).get("status") in TERMINAL_ROW for uid in user_ids):
            self.store.finish_chunk(chunk["chunk_id"], self.name, chunk["fence"])
        else:
            # Rule-error rows are waiting for their second attempt.
            self.store.release_chunk(chunk["chunk_id"], self.name, chunk["fence"],
                                     self.clock() + self.retry_delay, give_back_attempt=False)

    def _stop(self, chunk, buffer, next_attempt_at, give_back):
        if self._write(chunk, buffer):
            self.store.release_chunk(chunk["chunk_id"], self.name, chunk["fence"],
                                     next_attempt_at, give_back)

    def _write(self, chunk, buffer):
        try:
            self.store.write_results(chunk["chunk_id"], self.name, chunk["fence"], buffer)
        except StaleFence:
            return False
        return True

    def _row(self, chunk, uid, status, attempts, values=None, error=None):
        return {"run_id": chunk["run_id"], "user_id": uid, "status": status,
                "attempts": attempts, "values": values, "error": error, "source": "BATCH"}
