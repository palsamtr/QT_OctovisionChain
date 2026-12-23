"""Live-polling governor: keeps the NSE feed steady instead of piling up.

Problems it prevents (all seen as "connection lost" in the app):
  * the poll timer firing again while the previous fetch is still running, so
    slow NSE replies stack up and hammer NSE with parallel requests;
  * continuing to poll at full speed while NSE is rate-limiting or down,
    which keeps it blocked.

Pure logic (no Qt, no clock of its own) so it is unit-testable.
"""
from __future__ import annotations


class FetchGovernor:
    def __init__(self, base_interval_s=1.0, max_interval_s=15.0,
                 free_failures=2, stuck_after_s=45.0):
        self.base = float(base_interval_s)
        self.max_interval = float(max_interval_s)
        self.free_failures = int(free_failures)     # failures tolerated at full speed
        self.stuck_after = float(stuck_after_s)     # an in-flight fetch older than this is abandoned
        self.failures = 0
        self.skipped = 0
        self._started_at = None

    def reset(self):
        self.failures = 0
        self._started_at = None

    def set_base(self, seconds):
        self.base = max(0.2, float(seconds))
        self.max_interval = max(self.max_interval, self.base)

    @property
    def in_flight(self):
        return self._started_at is not None

    def try_begin(self, now):
        """True if a new fetch may start; False if one is still running."""
        if self._started_at is not None:
            if now - self._started_at < self.stuck_after:
                self.skipped += 1
                return False
            self.skipped += 1          # a stuck fetch is abandoned, not waited on forever
        self._started_at = now
        return True

    def end_success(self):
        self._started_at = None
        self.failures = 0

    def end_failure(self):
        self._started_at = None
        self.failures += 1

    def next_interval(self):
        """Seconds between polls: base while healthy; doubles after each
        failure beyond ``free_failures`` up to ``max_interval``."""
        extra = self.failures - self.free_failures
        if extra <= 0:
            return self.base
        return min(self.max_interval, self.base * (2 ** extra))
