"""
Persistent incident state store with pluggable backends.

Provides an abstract interface, an in-memory implementation for local
testing, and a PostgreSQL implementation backed by asyncpg for production.
"""

import abc
import json
import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Abstract base
# ---------------------------------------------------------------------------

class BaseIncidentStore(abc.ABC):
    """Abstract interface every incident store backend must implement."""

    @abc.abstractmethod
    async def save_incident(self, incident_id: str, data: Dict[str, Any]) -> None:
        """Save or update an incident record."""

    @abc.abstractmethod
    async def get_incident(self, incident_id: str) -> Optional[Dict[str, Any]]:
        """Retrieve a single incident by id, or ``None`` if not found."""

    @abc.abstractmethod
    async def list_incidents(
        self,
        status: Optional[str] = None,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        """Return incidents, optionally filtered by *status*."""

    @abc.abstractmethod
    async def update_status(self, incident_id: str, status: str) -> None:
        """Update only the status field of an existing incident."""


# ---------------------------------------------------------------------------
# In-memory backend (local / testing)
# ---------------------------------------------------------------------------

class InMemoryIncidentStore(BaseIncidentStore):
    """Dict-backed store – no external dependencies required."""

    def __init__(self) -> None:
        self.incidents: Dict[str, Dict[str, Any]] = {}
        logger.info("InMemoryIncidentStore initialised")

    async def save_incident(self, incident_id: str, data: Dict[str, Any]) -> None:
        data.setdefault("updated_at", datetime.now(timezone.utc).isoformat())
        self.incidents[incident_id] = data
        logger.debug("Saved incident %s (in-memory)", incident_id)

    async def get_incident(self, incident_id: str) -> Optional[Dict[str, Any]]:
        return self.incidents.get(incident_id)

    async def list_incidents(
        self,
        status: Optional[str] = None,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        results = list(self.incidents.values())
        if status is not None:
            results = [i for i in results if i.get("status") == status]
        return results[:limit]

    async def update_status(self, incident_id: str, status: str) -> None:
        incident = self.incidents.get(incident_id)
        if incident is None:
            logger.warning(
                "Cannot update status – incident %s not found (in-memory)",
                incident_id,
            )
            return
        incident["status"] = status
        incident["updated_at"] = datetime.now(timezone.utc).isoformat()
        logger.debug("Updated incident %s status to %s (in-memory)", incident_id, status)


# ---------------------------------------------------------------------------
# PostgreSQL backend (production)
# ---------------------------------------------------------------------------

class PostgresIncidentStore(BaseIncidentStore):
    """Async PostgreSQL store using *asyncpg*.

    The ``incidents`` table is auto-created on the first call to
    :meth:`_ensure_table`.
    """

    _TABLE_DDL = """
    CREATE TABLE IF NOT EXISTS incidents (
        incident_id  TEXT PRIMARY KEY,
        status       TEXT NOT NULL DEFAULT 'NEW',
        data         JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
        updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
    );
    CREATE INDEX IF NOT EXISTS idx_incidents_status ON incidents (status);
    """

    def __init__(self, database_url: str = "postgresql://localhost/observeai") -> None:
        try:
            import asyncpg  # noqa: F401 – availability check
        except ImportError as exc:
            raise ImportError(
                "asyncpg is required for PostgresIncidentStore. "
                "Install it with: pip install asyncpg"
            ) from exc

        self._database_url = database_url
        self._pool = None
        self._table_ready = False
        logger.info("PostgresIncidentStore created (url=%s)", database_url)

    # -- connection helpers --------------------------------------------------

    async def _get_pool(self):
        """Lazily create and return the connection pool."""
        if self._pool is None:
            import asyncpg

            self._pool = await asyncpg.create_pool(
                self._database_url,
                min_size=2,
                max_size=10,
            )
            logger.info("asyncpg connection pool established")
        return self._pool

    async def _ensure_table(self) -> None:
        """Create the incidents table if it does not exist yet."""
        if self._table_ready:
            return
        pool = await self._get_pool()
        async with pool.acquire() as conn:
            await conn.execute(self._TABLE_DDL)
        self._table_ready = True
        logger.info("Incidents table verified / created")

    # -- public API ----------------------------------------------------------

    async def save_incident(self, incident_id: str, data: Dict[str, Any]) -> None:
        await self._ensure_table()
        pool = await self._get_pool()

        status = data.get("status", "NEW")
        data_json = json.dumps(data)

        upsert_sql = """
        INSERT INTO incidents (incident_id, status, data, created_at, updated_at)
        VALUES ($1, $2, $3::jsonb, now(), now())
        ON CONFLICT (incident_id) DO UPDATE
            SET status     = EXCLUDED.status,
                data       = EXCLUDED.data,
                updated_at = now();
        """
        async with pool.acquire() as conn:
            await conn.execute(upsert_sql, incident_id, status, data_json)
        logger.debug("Saved incident %s (postgres)", incident_id)

    async def get_incident(self, incident_id: str) -> Optional[Dict[str, Any]]:
        await self._ensure_table()
        pool = await self._get_pool()

        query = "SELECT data FROM incidents WHERE incident_id = $1;"
        async with pool.acquire() as conn:
            row = await conn.fetchrow(query, incident_id)

        if row is None:
            return None

        result = json.loads(row["data"])
        return result

    async def list_incidents(
        self,
        status: Optional[str] = None,
        limit: int = 50,
    ) -> List[Dict[str, Any]]:
        await self._ensure_table()
        pool = await self._get_pool()

        if status is not None:
            query = (
                "SELECT data FROM incidents "
                "WHERE status = $1 ORDER BY updated_at DESC LIMIT $2;"
            )
            params = (status, limit)
        else:
            query = (
                "SELECT data FROM incidents "
                "ORDER BY updated_at DESC LIMIT $1;"
            )
            params = (limit,)

        async with pool.acquire() as conn:
            rows = await conn.fetch(query, *params)

        return [json.loads(r["data"]) for r in rows]

    async def update_status(self, incident_id: str, status: str) -> None:
        await self._ensure_table()
        pool = await self._get_pool()

        update_sql = """
        UPDATE incidents
           SET status     = $2,
               data       = jsonb_set(data, '{status}', to_jsonb($2::text)),
               updated_at = now()
         WHERE incident_id = $1;
        """
        async with pool.acquire() as conn:
            result = await conn.execute(update_sql, incident_id, status)

        # result is a command tag like 'UPDATE 1'
        if result and result.endswith("0"):
            logger.warning(
                "update_status affected 0 rows – incident %s may not exist",
                incident_id,
            )
        else:
            logger.debug("Updated incident %s status to %s (postgres)", incident_id, status)

    async def close(self) -> None:
        """Gracefully close the connection pool."""
        if self._pool is not None:
            await self._pool.close()
            self._pool = None
            logger.info("PostgresIncidentStore connection pool closed")


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------

def create_incident_store(
    backend: str = "memory",
    database_url: Optional[str] = None,
) -> BaseIncidentStore:
    """Instantiate the requested incident store backend.

    Args:
        backend: ``'memory'`` or ``'postgres'``.
        database_url: PostgreSQL DSN – required when *backend* is ``'postgres'``.

    Returns:
        An instance of :class:`BaseIncidentStore`.
    """
    if backend == "postgres":
        if database_url is None:
            raise ValueError("database_url is required for the postgres backend")
        return PostgresIncidentStore(database_url)
    if backend != "memory":
        logger.warning("Unknown backend %r – falling back to in-memory store", backend)
    return InMemoryIncidentStore()
