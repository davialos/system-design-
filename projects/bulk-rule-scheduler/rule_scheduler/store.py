"""In-memory stand-in for the document store (MongoDB in the reference design).

Every public method is atomic under one lock, the way a single-document update
with a filter is atomic in MongoDB. The logic here ports to a real store by
turning each method into one conditional update. Reads return copies, so a
caller cannot mutate stored state by accident.
"""

import copy
import threading

from .errors import DuplicateKey, StaleFence

# Chunk states
STAGED, PENDING, CLAIMED, DONE = "STAGED", "PENDING", "CLAIMED", "DONE"
# Result row states
EVALUATED, RETRY, FAILED = "EVALUATED", "RETRY", "FAILED"
TERMINAL_ROW = (EVALUATED, FAILED)


class InMemoryStore:
    def __init__(self):
        self._lock = threading.RLock()
        self.runs = {}          # run_id -> run document
        self._run_index = {}    # (tenant, scheduler, run_key) -> run_id
        self.segments = {}      # segment_id -> {rows: [...]}
        self.chunks = {}        # chunk_id -> chunk document
        self.results = {}       # "run_id:user_id" -> result row
        self.slots = {}         # tenant -> set of run_ids holding an active slot

    # ---- runs -----------------------------------------------------------
    def find_run_by_key(self, tenant, scheduler, run_key):
        with self._lock:
            run_id = self._run_index.get((tenant, scheduler, run_key))
            return copy.deepcopy(self.runs[run_id]) if run_id else None

    def insert_run(self, run):
        with self._lock:
            key = (run["tenant"], run["scheduler"], run["run_key"])
            if key in self._run_index:
                raise DuplicateKey(key)
            self._run_index[key] = run["run_id"]
            self.runs[run["run_id"]] = copy.deepcopy(run)

    def get_run(self, run_id):
        with self._lock:
            return copy.deepcopy(self.runs.get(run_id))

    def runs_in(self, statuses):
        with self._lock:
            return [copy.deepcopy(r) for r in self.runs.values() if r["status"] in statuses]

    def update_run(self, run_id, expected_statuses, **changes):
        """Conditional update: applies only while the run is in one of `expected_statuses`."""
        with self._lock:
            run = self.runs.get(run_id)
            if run is None or run["status"] not in expected_statuses:
                return False
            run.update(changes)
            return True

    def mark_reconciled(self, run_id, segment_id):
        with self._lock:
            self.runs[run_id]["reconciled"].append(segment_id)

    # ---- segments and chunks -------------------------------------------
    def insert_segment(self, segment):
        with self._lock:
            self.segments[segment["segment_id"]] = copy.deepcopy(segment)

    def get_segment(self, segment_id):
        with self._lock:
            return copy.deepcopy(self.segments.get(segment_id))

    def delete_segment(self, segment_id):
        with self._lock:
            self.segments.pop(segment_id, None)

    def insert_chunk(self, chunk):
        with self._lock:
            self.chunks[chunk["chunk_id"]] = copy.deepcopy(chunk)

    def chunks_of(self, run_id):
        with self._lock:
            return [copy.deepcopy(c) for c in self.chunks.values() if c["run_id"] == run_id]

    def promote_chunks(self, run_id):
        """STAGED -> PENDING for every chunk of a run that got a tenant slot."""
        with self._lock:
            for c in self.chunks.values():
                if c["run_id"] == run_id and c["status"] == STAGED:
                    c["status"] = PENDING
                    c["next_attempt_at"] = 0.0

    def claim_chunk(self, owner, now, lease):
        """Expired leases first, then due PENDING chunks. Only chunks of RUNNING runs.

        Ownership, lease and fence change in one step, so two workers can never
        both hold the same chunk.
        """
        with self._lock:
            running = {rid for rid, r in self.runs.items() if r["status"] == "RUNNING"}
            candidates = [c for c in self.chunks.values() if c["run_id"] in running]
            expired = [c for c in candidates
                       if c["status"] == CLAIMED and c["lease_until"] <= now]
            due = [c for c in candidates
                   if c["status"] == PENDING and c["next_attempt_at"] <= now]
            for pool in (expired, due):
                if not pool:
                    continue
                c = min(pool, key=lambda x: x["order"])
                if c["status"] == CLAIMED:
                    c["lost_leases"] += 1
                c.update(status=CLAIMED, owner=owner, lease_until=now + lease)
                c["fence"] += 1
                c["attempt"] += 1
                return copy.deepcopy(c)
            return None

    @staticmethod
    def _owns(chunk, owner, fence):
        return (chunk is not None and chunk["status"] == CLAIMED
                and chunk["owner"] == owner and chunk["fence"] == fence)

    def renew_lease(self, chunk_id, owner, fence, now, lease):
        with self._lock:
            chunk = self.chunks.get(chunk_id)
            if not self._owns(chunk, owner, fence):
                return False
            chunk["lease_until"] = now + lease
            return True

    def release_chunk(self, chunk_id, owner, fence, next_attempt_at, give_back_attempt):
        with self._lock:
            chunk = self.chunks.get(chunk_id)
            if not self._owns(chunk, owner, fence):
                return False
            chunk.update(status=PENDING, owner=None, lease_until=None,
                         next_attempt_at=next_attempt_at)
            if give_back_attempt:
                chunk["attempt"] -= 1
            return True

    def finish_chunk(self, chunk_id, owner, fence):
        with self._lock:
            chunk = self.chunks.get(chunk_id)
            if not self._owns(chunk, owner, fence):
                return False
            chunk.update(status=DONE, owner=None, lease_until=None)
            return True

    # ---- results --------------------------------------------------------
    def write_results(self, chunk_id, owner, fence, rows):
        """Fenced upsert. Raises StaleFence if the writer no longer owns the chunk.

        A LIVE row is never overwritten, and a row written under a newer fence
        is never replaced by an older writer.
        """
        with self._lock:
            if not self._owns(self.chunks.get(chunk_id), owner, fence):
                raise StaleFence(chunk_id)
            for row in rows:
                key = f"{row['run_id']}:{row['user_id']}"
                old = self.results.get(key)
                if old and (old["source"] == "LIVE" or old["fence"] > fence):
                    continue
                self.results[key] = dict(row, fence=fence)

    def get_results(self, run_id, user_ids):
        with self._lock:
            out = {}
            for uid in user_ids:
                row = self.results.get(f"{run_id}:{uid}")
                if row is not None:
                    out[uid] = copy.deepcopy(row)
            return out

    def count_terminal(self, run_id, user_ids):
        with self._lock:
            return sum(1 for uid in user_ids
                       if self.results.get(f"{run_id}:{uid}", {}).get("status") in TERMINAL_ROW)

    def results_of(self, run_id):
        with self._lock:
            return [copy.deepcopy(r) for r in self.results.values() if r["run_id"] == run_id]

    def count_by_status(self, run_id):
        counts = {}
        for row in self.results_of(run_id):
            counts[row["status"]] = counts.get(row["status"], 0) + 1
        return counts

    # ---- tenant slots ---------------------------------------------------
    def try_acquire_slot(self, tenant, run_id, max_active):
        with self._lock:
            holders = self.slots.setdefault(tenant, set())
            if run_id in holders:
                return True
            if len(holders) < max_active:
                holders.add(run_id)
                return True
            return False

    def release_slot(self, tenant, run_id):
        with self._lock:
            self.slots.get(tenant, set()).discard(run_id)
