import asyncio
import logging
from observeai.core.event_bus import EventBus

logger = logging.getLogger(__name__)

class LogSourceAdapter:
    """Mock Kafka/Log stream adapter"""
    def __init__(self, event_bus: EventBus):
        self.event_bus = event_bus
        self.running = False
        self.historical_db = [
            "INFO [payment-service] Initializing connection pool",
            "WARN [payment-service] DB connection slow (500ms)",
            "ERROR [payment-service] Connection refused on port 5432"
        ]
        
    async def start(self):
        self.running = True
        asyncio.create_task(self._poll_logs())
        
    async def stop(self):
        self.running = False
        
    async def fetch_historical_logs(self, service_name: str, hours_back: int) -> list:
        """Fetch historical context for a service."""
        logger.info(f"Fetching last {hours_back}h of logs for {service_name}")
        return [log for log in self.historical_db if service_name in log]
        
    async def _poll_logs(self):
        while self.running:
            await asyncio.sleep(10)
            mock_batch = [
                "INFO [auth-service] User user@example.com logged in",
                "INFO [payment-service] Processed batch"
            ]
            await self.event_bus.publish("raw_logs", {"logs": mock_batch})
