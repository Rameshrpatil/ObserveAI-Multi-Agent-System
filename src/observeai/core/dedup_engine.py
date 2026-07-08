"""Incident Deduplication Engine.

Hashes error signatures and maintains a sliding time window to detect
duplicate incidents, suppressing redundant LLM calls and alert noise.
"""

import hashlib
import logging
import re
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

logger = logging.getLogger(__name__)


class DedupEngine:
    """Deduplicates error incidents using signature hashing and a sliding time window.

    Each error is hashed from ``service_name + error_type + normalized_message_pattern``.
    If the same hash appears within the configured window the incident is counted
    as a duplicate and the caller can skip expensive downstream processing.
    """

    def __init__(self, window_minutes: int = 5, max_sample_logs: int = 5) -> None:
        self._window = timedelta(minutes=window_minutes)
        self._max_sample_logs = max_sample_logs
        # {hash -> {"count", "first_seen", "last_seen", "incident_id", "sample_logs"}}
        self._active: dict[str, dict] = {}
        logger.info(
            "DedupEngine initialised – window=%d min, max_samples=%d",
            window_minutes,
            self._max_sample_logs,
        )

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def check_and_dedup(
        self, service: str, error_signature: str, log_line: str
    ) -> tuple[bool, str]:
        """Check whether an error is new or a duplicate within the window.

        Returns:
            ``(True, incident_id)``  – first occurrence (new incident).
            ``(False, incident_id)`` – duplicate (already tracked).
        """
        self.cleanup_expired()

        sig_hash = self._compute_hash(service, error_signature)
        now = datetime.now(timezone.utc)

        if sig_hash in self._active:
            entry = self._active[sig_hash]
            entry["count"] += 1
            entry["last_seen"] = now
            if len(entry["sample_logs"]) < self._max_sample_logs:
                entry["sample_logs"].append(log_line)
            logger.debug(
                "Duplicate #%d for incident %s (hash=%s)",
                entry["count"],
                entry["incident_id"],
                sig_hash[:12],
            )
            return False, entry["incident_id"]

        incident_id = str(uuid.uuid4())
        self._active[sig_hash] = {
            "count": 1,
            "first_seen": now,
            "last_seen": now,
            "incident_id": incident_id,
            "sample_logs": [log_line],
        }
        logger.info(
            "New incident %s registered (service=%s, hash=%s)",
            incident_id,
            service,
            sig_hash[:12],
        )
        return True, incident_id

    def get_incident_count(self, incident_id: str) -> int:
        """Return the current duplicate count for *incident_id*, or 0."""
        for entry in self._active.values():
            if entry["incident_id"] == incident_id:
                return entry["count"]
        return 0

    def get_incident_details(self, incident_id: str) -> Optional[dict]:
        """Return the full tracking dict for *incident_id*, or ``None``."""
        for entry in self._active.values():
            if entry["incident_id"] == incident_id:
                return dict(entry)  # shallow copy
        return None

    def cleanup_expired(self) -> int:
        """Remove entries whose *last_seen* is older than the sliding window.

        Returns the number of expired entries removed.
        """
        now = datetime.now(timezone.utc)
        expired = [
            h
            for h, entry in self._active.items()
            if (now - entry["last_seen"]) > self._window
        ]
        for h in expired:
            entry = self._active.pop(h)
            logger.info(
                "Expired incident %s after %d occurrences",
                entry["incident_id"],
                entry["count"],
            )
        if expired:
            logger.debug("Cleaned up %d expired incident(s)", len(expired))
        return len(expired)

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    @staticmethod
    def _normalize_message(message: str) -> str:
        """Collapse variable parts of an error message to a stable pattern.

        * Hex/UUID-like tokens  → ``<ID>``
        * Pure numeric tokens   → ``<NUM>``
        * Whitespace normalised
        """
        pattern = re.sub(
            r"[0-9a-fA-F]{8,}(?:-[0-9a-fA-F]{4,}){0,4}", "<ID>", message
        )
        pattern = re.sub(r"\b\d+\b", "<NUM>", pattern)
        pattern = re.sub(r"\s+", " ", pattern).strip()
        return pattern

    @staticmethod
    def _compute_hash(service: str, error_signature: str) -> str:
        """Produce a deterministic SHA-256 hex digest for the signature."""
        normalised = DedupEngine._normalize_message(error_signature)
        raw = f"{service}::{normalised}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()
