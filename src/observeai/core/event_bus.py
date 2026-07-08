import asyncio
import logging
from collections import defaultdict
from typing import Callable, Awaitable, Any

logger = logging.getLogger(__name__)

class EventBus:
    def __init__(self):
        self._subscribers = defaultdict(list)
        self._queues = defaultdict(asyncio.Queue)
        self._running = False
        self._tasks = []
        self._active_topics: set[str] = set()

    def subscribe(self, topic: str, callback: Callable[[dict], Awaitable[Any]]):
        """Register a callback for a specific topic."""
        self._subscribers[topic].append(callback)
        logger.info(f"Subscribed to topic: {topic}")

    def get_queue(self, topic: str) -> asyncio.Queue:
        """Return the queue for a topic, creating it if it does not exist."""
        return self._queues[topic]

    def get_subscriber_count(self, topic: str) -> int:
        """Return the number of callbacks registered for a topic."""
        return len(self._subscribers.get(topic, []))

    async def publish(self, topic: str, message: dict):
        """Publish a message to a topic."""
        logger.debug(f"Publishing to {topic}: {message.get('incident_id', 'N/A')}")
        await self._queues[topic].put(message)

    async def _process_topic(self, topic: str):
        """Background task to process messages for a topic."""
        queue = self._queues[topic]
        while self._running:
            try:
                message = await queue.get()
                callbacks = self._subscribers.get(topic, [])
                for callback in callbacks:
                    try:
                        await callback(message)
                    except Exception as e:
                        logger.error(f"Error in callback for {topic}: {e}")
                queue.task_done()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error processing topic {topic}: {e}")

    async def start(self):
        """Start processing events.

        Safe to call after worker pools have registered additional
        subscriptions — only spawns processing tasks for topics that
        do not already have one.
        """
        self._running = True
        for topic in self._subscribers.keys():
            if topic not in self._active_topics:
                task = asyncio.create_task(self._process_topic(topic))
                self._tasks.append(task)
                self._active_topics.add(topic)
                logger.debug("Started processing task for topic: %s", topic)
            
    async def stop(self):
        """Stop processing events."""
        self._running = False
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        self._active_topics.clear()
