"""Intake: idempotent run creation, status and results (the API layer of the design)."""

import hashlib
import json
import uuid

from .errors import DuplicateKey
from .store import STAGED, PENDING, DONE

SEGMENT_SIZE = 500          # rows per segment and per chunk
MAX_ACTIVE_RUNS = 2         # per tenant
TERMINAL_RUN = ("COMPLETED", "COMPLETED_WITH_ERRORS", "CANCELLED", "FAILED")


def content_hash(users):
    canonical = json.dumps(users, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def new_chunk(run_id, segment_id, chunk_id, order, row_from, row_to, status=STAGED):
    return {
        "chunk_id": chunk_id, "run_id": run_id, "segment_id": segment_id,
        "order": order, "row_from": row_from, "row_to": row_to,
        "status": status, "owner": None, "lease_until": None,
        "fence": 0, "attempt": 0, "lost_leases": 0, "next_attempt_at": 0.0,
    }


def activate(store, run, max_active_runs):
    """Give the run a tenant slot if one is free. Its chunks then become claimable."""
    if store.try_acquire_slot(run["tenant"], run["run_id"], max_active_runs):
        store.promote_chunks(run["run_id"])
        return store.update_run(run["run_id"], {"ACCEPTED"}, status="RUNNING")
    return False


class RunService:
    def __init__(self, store, clock, segment_size=SEGMENT_SIZE, max_active_runs=MAX_ACTIVE_RUNS):
        self.store = store
        self.clock = clock
        self.segment_size = segment_size
        self.max_active_runs = max_active_runs

    def submit(self, tenant, scheduler, run_key, users):
        """Idempotent create. Same key and same content returns the same run.
        Same key with different content raises DuplicateKey (HTTP 409)."""
        digest = content_hash(users)
        existing = self.store.find_run_by_key(tenant, scheduler, run_key)
        if existing is not None:
            if existing["content_hash"] != digest:
                raise DuplicateKey((tenant, scheduler, run_key))
            return self._reply(existing, created=False)

        run = {
            "run_id": uuid.uuid4().hex, "tenant": tenant, "scheduler": scheduler,
            "run_key": run_key, "content_hash": digest, "status": "RECEIVING",
            "segment_ids": [], "reconciled": [], "received": len(users),
            "accepted": 0, "rejected_count": 0, "rejected": [],
            "created_at": self.clock(),
        }
        try:
            self.store.insert_run(run)
        except DuplicateKey:  # lost a race with an identical request: read the winner
            return self.submit(tenant, scheduler, run_key, users)

        self._stage(run, users)
        activate(self.store, self.store.get_run(run["run_id"]), self.max_active_runs)
        return self._reply(self.store.get_run(run["run_id"]), created=True)

    def _stage(self, run, users):
        seen, accepted, rejects = set(), [], []
        for index, user in enumerate(users):
            uid = user.get("id") if isinstance(user, dict) else None
            if not isinstance(uid, str) or not uid:
                rejects.append({"index": index, "code": "MISSING_ID"})
            elif uid in seen:
                rejects.append({"index": index, "code": "DUPLICATE_KEY", "user_id": uid})
            else:
                seen.add(uid)
                accepted.append({"user_id": uid, "attrs": user.get("attrs", {})})

        segment_ids = []
        for n, start in enumerate(range(0, len(accepted), self.segment_size)):
            rows = accepted[start:start + self.segment_size]
            segment_id = f"{run['run_id']}:s{n}"
            self.store.insert_segment({"segment_id": segment_id, "run_id": run["run_id"], "rows": rows})
            self.store.insert_chunk(new_chunk(run["run_id"], segment_id, f"{segment_id}:c0",
                                              order=n, row_from=0, row_to=len(rows)))
            segment_ids.append(segment_id)

        self.store.update_run(
            run["run_id"], {"RECEIVING"}, status="ACCEPTED", segment_ids=segment_ids,
            accepted=len(accepted), rejected_count=len(rejects), rejected=rejects[:100],
        )

    def status(self, run_id):
        run = self.store.get_run(run_id)
        if run is None:
            raise KeyError(run_id)
        return {
            "runId": run_id, "status": run["status"],
            "segmentsTotal": len(run["segment_ids"]),
            "reconciledSegments": len(run["reconciled"]),
            "counts": self.store.count_by_status(run_id),
        }

    def results(self, run_id):
        return self.store.results_of(run_id)

    def _reply(self, run, created):
        return {
            "runId": run["run_id"], "status": run["status"], "created": created,
            "received": run["received"], "accepted": run["accepted"],
            "rejectedCount": run["rejected_count"],
        }
