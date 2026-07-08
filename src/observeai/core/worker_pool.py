import asyncio
import logging
from typing import Callable, Awaitable, Any

logger = logging.getLogger(__name__)


class WorkerPool:
    """A configurable pool of concurrent workers that process events from a single topic.

    Each worker is an asyncio task that pulls messages from the event bus queue
    and invokes the handler callback. This enables horizontal scaling by running
    multiple workers per agent type.
    """

    def __init__(
        self,
        name: str,
        worker_count: int,
        handler: Callable[[dict], Awaitable[Any]],
        event_bus,
        topic: str,
    ):
        self._name = name
        self._worker_count = worker_count
        self._handler = handler
        self._event_bus = event_bus
        self._topic = topic
        self._workers: list[asyncio.Task] = []
        self._internal_queue: asyncio.Queue = asyncio.Queue()

    async def _enqueue(self, message: dict) -> None:
        """EventBus subscription callback – routes messages to the internal queue."""
        await self._internal_queue.put(message)

    async def start(self) -> None:
        """Subscribe a routing callback and spawn worker tasks."""
        # Subscribe a lightweight callback that feeds the internal queue.
        # Workers pull exclusively from that queue, avoiding double-dispatch.
        self._event_bus.subscribe(self._topic, self._enqueue)
        logger.info(
            "Starting pool '%s' with %d workers on topic '%s'",
            self._name,
            self._worker_count,
            self._topic,
        )

        for i in range(1, self._worker_count + 1):
            worker_name = f"{self._name}-Worker-{i}"
            task = asyncio.create_task(
                self._worker_loop(worker_name),
                name=worker_name,
            )
            self._workers.append(task)
            logger.info("Worker started: %s", worker_name)

    async def _worker_loop(self, worker_name: str) -> None:
        """Main loop for an individual worker – pulls messages from the internal queue."""
        logger.debug("%s entering processing loop", worker_name)

        while True:
            try:
                message = await self._internal_queue.get()
                try:
                    logger.debug(
                        "%s processing message: %s",
                        worker_name,
                        message.get("incident_id", "N/A"),
                    )
                    await self._handler(message)
                except Exception as e:
                    logger.error(
                        "%s handler error: %s",
                        worker_name,
                        e,
                        exc_info=True,
                    )
                finally:
                    self._internal_queue.task_done()
            except asyncio.CancelledError:
                logger.info("%s shutting down", worker_name)
                break
            except Exception as e:
                logger.error(
                    "%s unexpected error: %s",
                    worker_name,
                    e,
                    exc_info=True,
                )

    async def stop(self) -> None:
        """Cancel all worker tasks and wait for graceful shutdown."""
        logger.info("Stopping pool '%s' (%d workers)", self._name, len(self._workers))
        for task in self._workers:
            task.cancel()
        if self._workers:
            await asyncio.gather(*self._workers, return_exceptions=True)
        self._workers.clear()
        logger.info("Pool '%s' stopped", self._name)

    def get_status(self) -> dict:
        """Return current pool status."""
        active = sum(1 for t in self._workers if not t.done())
        return {
            "name": self._name,
            "worker_count": self._worker_count,
            "active_workers": active,
            "topic": self._topic,
        }


_DEFAULT_CONFIG: dict[str, int] = {
    "triage_workers": 1,
    "rca_workers": 1,
    "autofix_workers": 1,
}


class AgentPoolManager:
    """Higher-level manager that creates and orchestrates multiple WorkerPools.

    Usage::

        manager = AgentPoolManager(event_bus, {"triage_workers": 10, "rca_workers": 5})
        manager.register_agent("triage", triage_handler, "incidents.triage", worker_count=10)
        await manager.start_all()
    """

    def __init__(self, event_bus, config: dict | None = None):
        self._event_bus = event_bus
        self._config: dict[str, int] = {**_DEFAULT_CONFIG, **(config or {})}
        self._pools: dict[str, WorkerPool] = {}
        logger.info("AgentPoolManager initialised with config: %s", self._config)

    def register_agent(
        self,
        name: str,
        handler: Callable[[dict], Awaitable[Any]],
        topic: str,
        worker_count: int | None = None,
    ) -> WorkerPool:
        """Register an agent handler and create a WorkerPool for it.

        Args:
            name: Logical agent name (e.g. ``"triage"``).
            handler: Async callback that processes each event.
            topic: Event bus topic to subscribe to.
            worker_count: Override for number of workers. Falls back to
                the value in ``config`` keyed by ``f"{name}_workers"``,
                then to ``1``.

        Returns:
            The newly created :class:`WorkerPool`.
        """
        if worker_count is None:
            config_key = f"{name}_workers"
            worker_count = self._config.get(config_key, 1)

        pool_name = f"{name.capitalize()} Workers"
        pool = WorkerPool(
            name=pool_name,
            worker_count=worker_count,
            handler=handler,
            event_bus=self._event_bus,
            topic=topic,
        )
        self._pools[name] = pool
        logger.info(
            "Registered agent '%s' -> pool '%s' (%d workers, topic='%s')",
            name,
            pool_name,
            worker_count,
            topic,
        )
        return pool

    async def start_all(self) -> None:
        """Start every registered worker pool."""
        logger.info("Starting all agent pools (%d registered)", len(self._pools))
        for pool in self._pools.values():
            await pool.start()
        logger.info("All agent pools started")

    async def stop_all(self) -> None:
        """Stop every registered worker pool gracefully."""
        logger.info("Stopping all agent pools")
        for pool in self._pools.values():
            await pool.stop()
        logger.info("All agent pools stopped")

    def get_all_status(self) -> list[dict]:
        """Return the status of every registered pool."""
        return [pool.get_status() for pool in self._pools.values()]
