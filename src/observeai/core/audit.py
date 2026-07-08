import json
import os
import logging
from datetime import datetime, timezone

logger = logging.getLogger(__name__)


class AuditTrail:
    """Append-only, immutable audit logger.

    Writes one JSON object per line to a daily-rotating JSONL file inside
    ``log_dir``.  Every write is flushed immediately so that audit records
    survive unexpected process termination.
    """

    def __init__(self, log_dir: str = "./audit_logs") -> None:
        self._log_dir = log_dir
        os.makedirs(self._log_dir, exist_ok=True)

        self._current_date: str = ""
        self._file = None
        self._ensure_file()
        logger.info("AuditTrail initialised – writing to %s", self._log_dir)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _today_str(self) -> str:
        return datetime.now(timezone.utc).strftime("%Y-%m-%d")

    def _log_path(self, date_str: str) -> str:
        return os.path.join(self._log_dir, f"audit_{date_str}.jsonl")

    def _ensure_file(self) -> None:
        """Open (or rotate to) the JSONL file for the current UTC day."""
        today = self._today_str()
        if today != self._current_date:
            if self._file is not None:
                try:
                    self._file.close()
                except OSError:
                    pass
            path = self._log_path(today)
            self._file = open(path, "a", encoding="utf-8")  # noqa: SIM115
            self._current_date = today
            logger.debug("Audit log file rotated to %s", path)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def log_action(
        self,
        agent_name: str,
        action: str,
        incident_id: str,
        input_data: dict = None,
        output_data: dict = None,
        decision_rationale: str = "",
    ) -> None:
        """Append a single audit record to the current day's JSONL file."""
        self._ensure_file()

        record = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "agent": agent_name,
            "action": action,
            "incident_id": incident_id,
            "input": input_data or {},
            "output": output_data or {},
            "rationale": decision_rationale,
        }

        line = json.dumps(record, default=str)
        self._file.write(line + "\n")
        self._file.flush()

        logger.debug(
            "Audit | %s | %s | incident=%s",
            agent_name,
            action,
            incident_id,
        )

    def get_audit_log(self, incident_id: str) -> list[dict]:
        """Return all entries for *incident_id* from today's log file."""
        results: list[dict] = []
        path = self._log_path(self._today_str())
        if not os.path.exists(path):
            return results
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    entry = json.loads(line)
                except json.JSONDecodeError:
                    logger.warning("Skipping malformed audit line: %s", line[:80])
                    continue
                if entry.get("incident_id") == incident_id:
                    results.append(entry)
        return results

    def get_all_logs_today(self) -> list[dict]:
        """Return every audit entry recorded today."""
        results: list[dict] = []
        path = self._log_path(self._today_str())
        if not os.path.exists(path):
            return results
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    entry = json.loads(line)
                except json.JSONDecodeError:
                    logger.warning("Skipping malformed audit line: %s", line[:80])
                    continue
                results.append(entry)
        return results
