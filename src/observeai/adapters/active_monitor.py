import asyncio
import logging
import aiohttp
from typing import List, Dict, Any
from observeai.core.event_bus import EventBus

logger = logging.getLogger(__name__)

class ActiveMonitorAdapter:
    def __init__(self, event_bus: EventBus, config: Dict[str, Any]):
        """
        Initializes the Active Monitor Adapter.
        
        Args:
            event_bus: The central event bus.
            config: A dictionary containing 'interval_seconds' and 'services' (name, url).
        """
        self.event_bus = event_bus
        self.config = config
        self.interval = self.config.get("interval_seconds", 10)
        self.services = self.config.get("services", [])
        self._running = False
        self._task = None

    async def start(self):
        """Starts the active monitoring loop."""
        if self._running:
            return
        
        if not self.services:
            logger.warning("ActiveMonitorAdapter started, but no services are configured.")
            return

        self._running = True
        logger.info(f"ActiveMonitorAdapter started. Monitoring {len(self.services)} services every {self.interval}s.")
        self._task = asyncio.create_task(self._monitoring_loop())

    async def stop(self):
        """Stops the active monitoring loop."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info("ActiveMonitorAdapter stopped.")

    async def _monitoring_loop(self):
        """Periodically pings all configured services."""
        async with aiohttp.ClientSession() as session:
            while self._running:
                tasks = [self._ping_service(session, svc) for svc in self.services]
                await asyncio.gather(*tasks, return_exceptions=True)
                await asyncio.sleep(self.interval)

    async def _ping_service(self, session: aiohttp.ClientSession, service: Dict[str, str]):
        """Pings a single service and publishes an error log if it fails."""
        name = service.get("name", "unknown-service")
        url = service.get("url", "")
        
        if not url:
            return

        try:
            async with session.get(url, timeout=5) as response:
                if response.status >= 500:
                    await self._report_failure(name, f"HTTP {response.status} from {url}")
        except asyncio.TimeoutError:
            await self._report_failure(name, f"Timeout after 5s connecting to {url}")
        except aiohttp.ClientError as e:
            await self._report_failure(name, f"Connection error to {url}: {str(e)}")
        except Exception as e:
            await self._report_failure(name, f"Unexpected error pinging {url}: {str(e)}")

    async def _report_failure(self, service_name: str, reason: str):
        """Publishes a formatted failure log to the event bus."""
        # Create a log entry that the Triage Agent can parse easily.
        # The pipeline expects raw logs on 'raw_logs' topic, which Triage consumes.
        # Payload must match the TriageAgent's expected format: {"logs": [...]}.
        
        event = {
            "logs": [
                {
                    "service": service_name,
                    "severity": "ERROR",
                    "message": reason,
                }
            ]
        }
        
        logger.debug(f"ActiveMonitor detected failure for {service_name}: {reason}")
        await self.event_bus.publish("raw_logs", event)
