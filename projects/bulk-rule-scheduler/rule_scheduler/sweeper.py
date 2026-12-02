"""The sweeper (reconciler): starts waiting runs, reconciles segments, finishes runs.

It is safe to run on every node at once: each step is a conditional update, so
a repeated or overlapping pass changes nothing twice.
"""

from .service import activate, new_chunk
from .store import DONE, PENDING, FAILED


class Sweeper:
    def __init__(self, store, clock, max_active_runs):
        self.store = store
        self.clock = clock
        self.max_active_runs = max_active_runs

    def sweep(self):
        for run in self.store.runs_in({"ACCEPTED", "RUNNING"}):
            if run["status"] == "ACCEPTED":
                activate(self.store, run, self.max_active_runs)
            else:
                self._reconcile(run)

    def _reconcile(self, run):
        run_id = run["run_id"]
        by_segment = {}
        for c in self.store.chunks_of(run_id):      # one pass, grouped by segment
            by_segment.setdefault(c["segment_id"], []).append(c)
        done = set(self.store.get_run(run_id)["reconciled"])
        for segment_id in run["segment_ids"]:
            if segment_id in done:
                continue
            chunks = by_segment.get(segment_id, [])
            if any(c["status"] != DONE for c in chunks):
                continue  # still open: its owner or a retry will finish it
            segment = self.store.get_segment(segment_id)
            user_ids = [r["user_id"] for r in segment["rows"]]
            if self.store.count_terminal(run_id, user_ids) == len(user_ids):
                self.store.mark_reconciled(run_id, segment_id)
                self.store.delete_segment(segment_id)
            else:
                # Chunks ended but some rows have no result: repair chunk over the segment.
                repair = new_chunk(run_id, segment_id, f"{segment_id}:r{len(chunks)}",
                                   order=chunks[0]["order"], row_from=0,
                                   row_to=len(segment["rows"]), status=PENDING)
                self.store.insert_chunk(repair)

        current = self.store.get_run(run_id)
        if current["status"] == "RUNNING" and set(current["segment_ids"]) <= set(current["reconciled"]):
            self._finish(current)

    def _finish(self, run):
        counts = self.store.count_by_status(run["run_id"])
        status = "COMPLETED_WITH_ERRORS" if counts.get(FAILED, 0) else "COMPLETED"
        if self.store.update_run(run["run_id"], {"RUNNING"}, status=status,
                                 counts=counts, finished_at=self.clock()):
            self.store.release_slot(run["tenant"], run["run_id"])
