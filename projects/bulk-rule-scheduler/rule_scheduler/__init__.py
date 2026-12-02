"""Reference build of a bulk rule-run scheduler: run, segment, chunk, fence, sweep.

Modules:
  store       atomic document-store stand-in (claim, lease, fence, results, slots)
  service     intake: idempotent submit, status, results (API layer)
  worker      claim-evaluate-write loop (competing consumer)
  sweeper     reconciliation and run completion (runs on every node, safely)
  evaluator   evaluation port (Strategy) and a sample rule set
  resilience  backoff with jitter, circuit breaker
"""

from .errors import DuplicateKey, InfraUnavailable, RuleError, StaleFence
from .evaluator import RuleEvaluator, ThresholdEvaluator
from .resilience import CircuitBreaker, backoff_with_jitter
from .service import RunService
from .store import InMemoryStore
from .sweeper import Sweeper
from .worker import Worker

__all__ = [
    "CircuitBreaker", "DuplicateKey", "InMemoryStore", "InfraUnavailable",
    "RuleError", "RuleEvaluator", "RunService", "StaleFence", "Sweeper",
    "ThresholdEvaluator", "Worker", "backoff_with_jitter",
]
