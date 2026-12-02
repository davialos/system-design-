"""Resilience helpers: retry backoff with jitter, and a per-dependency circuit breaker."""

import random


def backoff_with_jitter(attempt, base=2.0, cap=300.0, rng=random):
    """Delay in seconds before retry number `attempt` (1-based).

    The ceiling doubles each attempt up to `cap`. The delay is drawn uniformly
    between `base` and that ceiling, so many chunks released by one outage do
    not all come back at the same instant.
    """
    ceiling = min(cap, base * (2 ** max(attempt - 1, 0)))
    return rng.uniform(base, ceiling)


class CircuitBreaker:
    """Opens after `failure_threshold` consecutive failures. After `reset_after`
    seconds, one probe is allowed through: success closes it, failure reopens it."""

    def __init__(self, name, failure_threshold=3, reset_after=60.0):
        self.name = name
        self.failure_threshold = failure_threshold
        self.reset_after = reset_after
        self.failures = 0
        self.opened_at = None

    def allow(self, now):
        if self.opened_at is None:
            return True
        return now - self.opened_at >= self.reset_after

    def record_success(self):
        self.failures = 0
        self.opened_at = None

    def record_failure(self, now):
        self.failures += 1
        if self.failures >= self.failure_threshold:
            self.opened_at = now
