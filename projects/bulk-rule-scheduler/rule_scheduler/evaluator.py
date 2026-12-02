"""The evaluation port (Strategy pattern) and a sample rule set."""

from typing import Protocol

from .errors import RuleError


class RuleEvaluator(Protocol):
    """Port: turns one user row into values.

    It raises RuleError when this user's rule fails, and InfraUnavailable when a
    dependency is down. Any other exception is a bug and is not caught.
    """

    def evaluate(self, row: dict) -> dict: ...


class ThresholdEvaluator:
    """Sample rule set: eligible when attrs['score'] >= threshold."""

    def __init__(self, threshold=50):
        self.threshold = threshold

    def evaluate(self, row):
        attrs = row.get("attrs", {})
        if "score" not in attrs:
            raise RuleError("ATTRIBUTE_MISSING")
        try:
            return {"eligible": attrs["score"] >= self.threshold}
        except TypeError as exc:
            raise RuleError("BAD_VALUE") from exc
