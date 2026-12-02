"""Error types. Each one maps to a distinct failure mode in the design."""


class DuplicateKey(Exception):
    """A run with the same (tenant, scheduler, runKey) exists with different content (HTTP 409)."""


class StaleFence(Exception):
    """The writer no longer owns the chunk: another worker took it over. Its write is discarded."""


class InfraUnavailable(Exception):
    """A dependency is down for this user or chunk. Nothing is written for the row; the chunk is retried later."""


class RuleError(Exception):
    """The rule failed for this one user. Counts against the row's retry budget."""
