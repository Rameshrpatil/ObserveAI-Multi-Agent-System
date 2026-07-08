"""Factory to create the correct EventBus backend based on configuration."""
import logging

logger = logging.getLogger(__name__)


def create_event_bus(backend: str = None):
    """Create an event bus instance based on the chosen backend.

    Supported backends:
        - 'asyncio' (default): Lightweight, in-process asyncio.Queue. Best for
          local development and single-process deployments.
        - 'redis': Redis Streams. Best for speed and lightweight multi-consumer
          message brokering across processes.
        - 'kafka': Apache Kafka. Best for immense-scale infrastructure with
          multi-consumer event processing and durability guarantees.
    """
    from observeai.core.config import settings
    backend = backend or settings.event_bus_backend

    if backend == "redis":
        try:
            from observeai.core.redis_event_bus import RedisEventBus
            logger.info("Creating Redis Streams event bus (url=%s)", settings.redis_url)
            return RedisEventBus(redis_url=settings.redis_url)
        except ImportError:
            logger.warning("redis package not installed. Falling back to asyncio event bus. "
                           "Install with: pip install redis")
            from observeai.core.event_bus import EventBus
            return EventBus()

    elif backend == "kafka":
        try:
            from observeai.core.kafka_event_bus import KafkaEventBus
            logger.info("Creating Apache Kafka event bus (servers=%s)", settings.kafka_bootstrap_servers)
            return KafkaEventBus(bootstrap_servers=settings.kafka_bootstrap_servers)
        except ImportError:
            logger.warning("aiokafka package not installed. Falling back to asyncio event bus. "
                           "Install with: pip install aiokafka")
            from observeai.core.event_bus import EventBus
            return EventBus()

    else:
        from observeai.core.event_bus import EventBus
        logger.info("Creating AsyncIO (local) event bus")
        return EventBus()
