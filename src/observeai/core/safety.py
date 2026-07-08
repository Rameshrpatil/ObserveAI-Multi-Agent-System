"""
Safety mechanisms for ObserveAI auto-remediation pipeline.

Provides three complementary guards:

* **CircuitBreaker** – caps the number of auto-fix actions in a sliding
  time window.  When the limit is reached the circuit "opens" and all
  further actions are rejected until enough time has passed.

* **RateLimiter** – token-bucket rate limiter for outbound LLM API calls.
  Prevents burst traffic from exceeding provider quotas.

* **BlastRadiusChecker** – evaluates whether a proposed fix affects too
  many downstream / upstream services and blocks overly-risky actions.
"""

import asyncio
import logging
from collections import deque
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)


# ──────────────────────────────────────────────────────────────────────
# Circuit Breaker
# ──────────────────────────────────────────────────────────────────────

class CircuitBreaker:
    """Sliding-window circuit breaker for auto-fix actions.

    Tracks timestamps of recent actions and refuses new ones when the
    count within the window exceeds *max_actions*.
    """

    def __init__(self, max_actions: int = 10, window_minutes: int = 5) -> None:
        self.max_actions = max_actions
        self.window_minutes = window_minutes
        self._actions: list[datetime] = []
        logger.info(
            "CircuitBreaker initialised: max_actions=%d, window_minutes=%d",
            max_actions,
            window_minutes,
        )

    # -- internal helpers ------------------------------------------------

    def _prune_expired(self) -> None:
        """Remove timestamps older than the sliding window."""
        cutoff = datetime.now(timezone.utc) - timedelta(minutes=self.window_minutes)
        self._actions = [ts for ts in self._actions if ts > cutoff]

    # -- public API ------------------------------------------------------

    def can_execute(self) -> bool:
        """Return *True* if the circuit is closed (under limit)."""
        self._prune_expired()
        allowed = len(self._actions) < self.max_actions
        if not allowed:
            logger.warning(
                "CircuitBreaker OPEN – %d actions in last %d min (limit %d)",
                len(self._actions),
                self.window_minutes,
                self.max_actions,
            )
        return allowed

    def record_action(self) -> None:
        """Record the current timestamp as a new action."""
        now = datetime.now(timezone.utc)
        self._actions.append(now)
        logger.debug(
            "CircuitBreaker recorded action at %s (%d in window)",
            now.isoformat(),
            len(self._actions),
        )

    def reset(self) -> None:
        """Clear all recorded actions and close the circuit."""
        self._actions.clear()
        logger.info("CircuitBreaker reset – all recorded actions cleared")

    def get_status(self) -> dict:
        """Return a snapshot of the breaker state."""
        self._prune_expired()
        state = "closed" if len(self._actions) < self.max_actions else "open"
        return {
            "state": state,
            "actions_in_window": len(self._actions),
            "max_actions": self.max_actions,
            "window_minutes": self.window_minutes,
        }


# ──────────────────────────────────────────────────────────────────────
# Rate Limiter
# ──────────────────────────────────────────────────────────────────────

class RateLimiter:
    """Token-bucket rate limiter for LLM API calls.

    Maintains a sliding window of call timestamps (one-minute window).
    """

    def __init__(self, max_calls_per_minute: int = 60) -> None:
        self.max_calls_per_minute = max_calls_per_minute
        self._calls: deque[datetime] = deque()
        logger.info(
            "RateLimiter initialised: max_calls_per_minute=%d",
            max_calls_per_minute,
        )

    # -- internal helpers ------------------------------------------------

    def _prune_expired(self) -> None:
        """Drop call timestamps older than 60 seconds."""
        cutoff = datetime.now(timezone.utc) - timedelta(seconds=60)
        while self._calls and self._calls[0] <= cutoff:
            self._calls.popleft()

    # -- public API ------------------------------------------------------

    async def acquire(self) -> bool:
        """Try to acquire a token.  Returns *True* on success."""
        self._prune_expired()
        if len(self._calls) < self.max_calls_per_minute:
            self._calls.append(datetime.now(timezone.utc))
            return True
        logger.warning(
            "RateLimiter: limit reached (%d calls in last 60s)",
            len(self._calls),
        )
        return False

    async def wait_for_token(self) -> None:
        """Block (with exponential back-off) until a token is available."""
        backoff = 0.1  # seconds
        max_backoff = 5.0
        while not await self.acquire():
            logger.debug("RateLimiter: waiting %.2fs for token", backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, max_backoff)


# ──────────────────────────────────────────────────────────────────────
# Blast Radius Checker
# ──────────────────────────────────────────────────────────────────────

class BlastRadiusChecker:
    """Gate that blocks auto-fixes whose blast radius is too large."""

    def __init__(self, max_blast_radius: int = 20) -> None:
        self.max_blast_radius = max_blast_radius
        logger.info(
            "BlastRadiusChecker initialised: max_blast_radius=%d",
            max_blast_radius,
        )

    def is_safe_to_fix(self, blast_radius: int) -> bool:
        """Return *True* if *blast_radius* is within the allowed limit."""
        safe = blast_radius <= self.max_blast_radius
        if not safe:
            logger.warning(
                "BlastRadiusChecker: blast_radius %d exceeds limit %d",
                blast_radius,
                self.max_blast_radius,
            )
        return safe

    def evaluate(self, service: str, dep_graph) -> tuple[bool, int]:
        """Query *dep_graph* for the blast radius of *service*.

        Parameters
        ----------
        service:
            Name of the service under evaluation.
        dep_graph:
            An object exposing ``get_blast_radius(service) -> int``
            (typically a :class:`ServiceDependencyGraph`).

        Returns
        -------
        tuple[bool, int]
            ``(is_safe, blast_radius_count)``
        """
        blast_radius = dep_graph.get_blast_radius(service)
        safe = self.is_safe_to_fix(blast_radius)
        logger.info(
            "BlastRadiusChecker: service=%s, blast_radius=%d, safe=%s",
            service,
            blast_radius,
            safe,
        )
        return safe, blast_radius
