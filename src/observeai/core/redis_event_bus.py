"""Redis Streams implementation of the ObserveAI EventBus interface.

Provides distributed, multi-consumer event processing via Redis Streams
with consumer groups. Best for medium-scale deployments requiring speed
and lightweight message brokering across multiple processes.

Requires: pip install redis
"""
import asyncio
import json
import logging
from collections import defaultdict
from typing import Callable, Awaitable, Any

logger = logging.getLogger(__name__)

try:
    import redis.asyncio as aioredis
except ImportError:
    raise ImportError("Redis event bus requires the 'redis' package. Install with: pip install redis")


class RedisEventBus:
    """Drop-in replacement for EventBus using Redis Streams."""

    def __init__(self, redis_url: str = "redis://localhost:6379", group_id: str = "observeai"):
        self._redis_url = redis_url
        self._group_id = group_id
        self._consumer_name = f"worker-{id(self)}"
        self._subscribers: dict[str, list[Callable]] = defaultdict(list)
        self._queues: dict[str, asyncio.Queue] = defaultdict(asyncio.Queue)
        self._running = False
        self._tasks: list[asyncio.Task] = []
        self._active_topics: set[str] = set()
        self._redis: aioredis.Redis | None = None

    def subscribe(self, topic: str, callback: Callable[[dict], Awaitable[Any]]):
        """Register a callback for a specific topic."""
        self._subscribers[topic].append(callback)
        logger.info(f"[Redis] Subscribed to topic: {topic}")

    def get_queue(self, topic: str) -> asyncio.Queue:
        """Return the internal queue for a topic."""
        return self._queues[topic]

    def get_subscriber_count(self, topic: str) -> int:
        """Return the number of callbacks registered for a topic."""
        return len(self._subscribers.get(topic, []))

    async def _ensure_connection(self):
        """Ensure Redis connection is established."""
        if self._redis is None:
            self._redis = aioredis.from_url(self._redis_url, decode_responses=True)
            logger.info(f"[Redis] Connected to {self._redis_url}")

    async def _ensure_consumer_group(self, topic: str):
        """Ensure the consumer group exists for a topic."""
        try:
            await self._redis.xgroup_create(topic, self._group_id, id="0", mkstream=True)
            logger.info(f"[Redis] Created consumer group '{self._group_id}' for stream '{topic}'")
        except aioredis.ResponseError as e:
            if "BUSYGROUP" in str(e):
                pass  # Group already exists
            else:
                raise

    async def publish(self, topic: str, message: dict):
        """Publish a message to a Redis stream."""
        await self._ensure_connection()
        serialized = json.dumps(message)
        await self._redis.xadd(topic, {"data": serialized})
        logger.debug(f"[Redis] Published to {topic}")

    async def _process_topic(self, topic: str):
        """Background task to consume messages from a Redis stream."""
        await self._ensure_connection()
        await self._ensure_consumer_group(topic)

        while self._running:
            try:
                # Read new messages from the consumer group
                messages = await self._redis.xreadgroup(
                    groupname=self._group_id,
                    consumername=self._consumer_name,
                    streams={topic: ">"},
                    count=10,
                    block=1000,  # Block for 1 second
                )

                if not messages:
                    continue

                for stream_name, entries in messages:
                    for msg_id, fields in entries:
                        try:
                            data = json.loads(fields.get("data", "{}"))
                            callbacks = self._subscribers.get(topic, [])
                            for callback in callbacks:
                                try:
                                    await callback(data)
                                except Exception as e:
                                    logger.error(f"[Redis] Error in callback for {topic}: {e}")
                            # Acknowledge the message
                            await self._redis.xack(topic, self._group_id, msg_id)
                        except json.JSONDecodeError as e:
                            logger.error(f"[Redis] Failed to parse message {msg_id}: {e}")
                            await self._redis.xack(topic, self._group_id, msg_id)

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"[Redis] Error processing stream {topic}: {e}")
                await asyncio.sleep(1)  # Back off on error

    async def start(self):
        """Start consuming from all subscribed streams."""
        self._running = True
        await self._ensure_connection()
        for topic in self._subscribers.keys():
            if topic not in self._active_topics:
                task = asyncio.create_task(self._process_topic(topic))
                self._tasks.append(task)
                self._active_topics.add(topic)
                logger.info(f"[Redis] Started consumer for stream: {topic}")

    async def stop(self):
        """Stop all consumers and close Redis connection."""
        self._running = False
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        self._active_topics.clear()
        if self._redis:
            await self._redis.close()
            self._redis = None
        logger.info("[Redis] Event bus stopped")
