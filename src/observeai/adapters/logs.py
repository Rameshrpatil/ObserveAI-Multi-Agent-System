"""
Log Adapters for ObserveAI.

Provides a common abstract base and concrete implementations for ingesting
log data into the system via the :class:`EventBus`.

Classes
-------
BaseLogAdapter
    Abstract base defining the adapter lifecycle and query interface.
MockLogAdapter
    Generates synthetic / mock log traffic (useful for demos & tests).
FileLogAdapter
    Tails one or more log files on disk, publishing new lines as they appear.
"""

import abc
import asyncio
import logging
import os
from typing import Dict, List, Optional

from observeai.core.event_bus import EventBus

logger = logging.getLogger(__name__)


# ======================================================================
# Abstract base
# ======================================================================

class BaseLogAdapter(abc.ABC):
    """Abstract base class for all log adapters.

    Every adapter must support ``start`` / ``stop`` lifecycle methods and an
    optional ``fetch_historical_logs`` query.
    """

    @abc.abstractmethod
    async def start(self) -> None:
        """Begin producing / ingesting logs."""

    @abc.abstractmethod
    async def stop(self) -> None:
        """Gracefully cease log production."""

    @abc.abstractmethod
    async def fetch_historical_logs(
        self,
        service_name: str,
        hours_back: int,
    ) -> List[str]:
        """Return historical log lines for *service_name* within the last
        *hours_back* hours.  Implementations that do not support history may
        return an empty list.
        """


# ======================================================================
# Mock adapter (preserves the original LogSourceAdapter behaviour)
# ======================================================================

class MockLogAdapter(BaseLogAdapter):
    """Mock log adapter that emits synthetic log data.

    This is a drop-in replacement for the original ``LogSourceAdapter`` and
    retains the same ``historical_db`` fixture used for demo RCA queries.

    Parameters
    ----------
    event_bus:
        The shared EventBus used for publishing ``raw_logs`` messages.
    poll_interval:
        Seconds between each mock poll cycle.  Defaults to ``10``.
    """

    def __init__(self, event_bus: EventBus, poll_interval: float = 10) -> None:
        self.event_bus = event_bus
        self.running = False
        self.poll_interval = poll_interval
        self._poll_task: Optional[asyncio.Task] = None

        # Static historical fixture — mirrors the original LogSourceAdapter
        self.historical_db: List[str] = [
            "INFO [payment-service] Initializing connection pool",
            "WARN [payment-service] DB connection slow (500ms)",
            "ERROR [payment-service] Connection refused on port 5432",
        ]

    async def start(self) -> None:
        self.running = True
        self._poll_task = asyncio.create_task(self._poll_logs())
        logger.info("MockLogAdapter started (poll every %ss)", self.poll_interval)

    async def stop(self) -> None:
        self.running = False
        if self._poll_task is not None:
            self._poll_task.cancel()
            try:
                await self._poll_task
            except asyncio.CancelledError:
                pass
        logger.info("MockLogAdapter stopped")

    async def fetch_historical_logs(
        self,
        service_name: str,
        hours_back: int,
    ) -> List[str]:
        """Fetch historical context for a service."""
        logger.info("Fetching last %dh of logs for %s", hours_back, service_name)
        return [log for log in self.historical_db if service_name in log]

    async def _poll_logs(self) -> None:
        """Periodically publish a small batch of mock log lines."""
        while self.running:
            await asyncio.sleep(self.poll_interval)
            mock_batch = [
                "INFO [auth-service] User user@example.com logged in",
                "INFO [payment-service] Processed batch",
            ]
            await self.event_bus.publish("raw_logs", {"logs": mock_batch})
            logger.debug("MockLogAdapter published %d mock log lines", len(mock_batch))


# ======================================================================
# File-tailing adapter
# ======================================================================

class FileLogAdapter(BaseLogAdapter):
    """Tails multiple log files and publishes new lines to the EventBus.

    The service name for each file is derived from the filename by stripping
    the extension (e.g. ``payment-service.log`` → ``payment-service``).

    Parameters
    ----------
    file_paths:
        Absolute paths to the log files to tail.
    event_bus:
        The shared EventBus for publishing ``raw_logs`` messages.
    poll_interval:
        Seconds between file-read cycles.  Defaults to ``2``.
    """

    def __init__(
        self,
        file_paths: List[str],
        event_bus: EventBus,
        poll_interval: float = 2,
    ) -> None:
        self.file_paths = file_paths
        self.event_bus = event_bus
        self.poll_interval = poll_interval
        self.running = False

        # Track how far we have read into each file (byte offset).
        self._offsets: Dict[str, int] = {}
        self._tail_tasks: List[asyncio.Task] = []

    async def start(self) -> None:
        self.running = True
        # Initialise offsets to the current end-of-file so we only pick up
        # *new* lines written after the adapter starts.
        for path in self.file_paths:
            try:
                self._offsets[path] = os.path.getsize(path)
            except OSError:
                self._offsets[path] = 0
                logger.warning("Log file not found (will retry): %s", path)

        for path in self.file_paths:
            task = asyncio.create_task(self._tail_file(path))
            self._tail_tasks.append(task)

        logger.info(
            "FileLogAdapter started — tailing %d file(s)", len(self.file_paths)
        )

    async def stop(self) -> None:
        self.running = False
        for task in self._tail_tasks:
            task.cancel()
        if self._tail_tasks:
            await asyncio.gather(*self._tail_tasks, return_exceptions=True)
        self._tail_tasks.clear()
        logger.info("FileLogAdapter stopped")

    async def fetch_historical_logs(
        self,
        service_name: str,
        hours_back: int,
    ) -> List[str]:
        """File-based adapters do not index history — return an empty list."""
        logger.info(
            "fetch_historical_logs called for %s (last %dh) — not supported by FileLogAdapter",
            service_name,
            hours_back,
        )
        return []

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    async def _tail_file(self, path: str) -> None:
        """Continuously read new lines appended to *path*."""
        service_name = self._service_name_from_path(path)
        logger.info("Tailing %s (service=%s)", path, service_name)

        while self.running:
            try:
                await asyncio.sleep(self.poll_interval)
                new_lines = await self._read_new_lines(path)
                if not new_lines:
                    continue

                tagged = [
                    f"[{service_name}] {line}" for line in new_lines
                ]
                await self.event_bus.publish("raw_logs", {"logs": tagged})
                logger.debug(
                    "FileLogAdapter published %d line(s) from %s",
                    len(tagged),
                    path,
                )
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error tailing file %s", path)

    async def _read_new_lines(self, path: str) -> List[str]:
        """Read bytes added since the last recorded offset for *path*."""
        offset = self._offsets.get(path, 0)
        try:
            size = os.path.getsize(path)
        except OSError:
            return []

        if size <= offset:
            # File has not grown (or was truncated — reset).
            if size < offset:
                logger.info("File %s was truncated — resetting offset", path)
                self._offsets[path] = 0
            return []

        loop = asyncio.get_running_loop()
        lines = await loop.run_in_executor(None, self._read_chunk, path, offset)
        self._offsets[path] = size
        return lines

    @staticmethod
    def _read_chunk(path: str, offset: int) -> List[str]:
        """Synchronous helper executed in the thread-pool."""
        try:
            with open(path, "r", encoding="utf-8", errors="replace") as fh:
                fh.seek(offset)
                raw = fh.read()
        except OSError:
            return []
        return [line for line in raw.splitlines() if line.strip()]

    @staticmethod
    def _service_name_from_path(path: str) -> str:
        """Derive a service name from the file's basename (minus extension)."""
        basename = os.path.basename(path)
        name, _ = os.path.splitext(basename)
        return name


# ======================================================================
# Backward-compatible alias
# ======================================================================

# The RCA agent imports ``LogSourceAdapter`` — keep it available.
LogSourceAdapter = MockLogAdapter
