import asyncio
import logging
import sys
import os

# Setup basic logging to see output
logging.basicConfig(level=logging.DEBUG, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("test_pipeline")

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../src')))

from observeai.core.event_bus import EventBus
from observeai.agents.orchestrator import OrchestratorAgent
from observeai.agents.triage import TriageAgent
from observeai.agents.rca import RCAAgent
from observeai.agents.auto_fix import AutoFixAgent
from observeai.agents.notification import NotificationAgent
from observeai.adapters.logs import LogSourceAdapter
from observeai.adapters.rag import ChromaKnowledgeBase

async def run_test():
    logger.info("Initializing Event Bus and Agents...")
    event_bus = EventBus()
    log_adapter = LogSourceAdapter(event_bus)
    
    # Seed RAG Database with a past solution
    logger.info("Seeding Chroma RAG Database...")
    rag = ChromaKnowledgeBase()
    rag.add_incident("past-uuid-111", "payment-service OOMed due to traffic", "RESTART_POD resolved the issue immediately.")
    
    orchestrator = OrchestratorAgent(event_bus)
    triage = TriageAgent(event_bus)
    rca = RCAAgent(event_bus, log_adapter)
    auto_fix = AutoFixAgent(event_bus)
    notification = NotificationAgent(event_bus)
    
    # Setup subscriptions
    await orchestrator.setup_subscriptions()
    await triage.setup_subscriptions()
    await rca.setup_subscriptions()
    await auto_fix.setup_subscriptions()
    await notification.setup_subscriptions()
    
    # Start the event loop for the bus
    await event_bus.start()
    
    logger.info("Injecting mock error logs with PII (should trigger RCA route and scrub PII)...")
    await event_bus.publish("raw_logs", {
        "logs": [
            "ERROR [payment-service] Connection refused on port 5432 for user alice@secret.com with card 4111-2222-3333-4444",
            "ERROR [payment-service] Retrying DB connection... failed"
        ]
    })
    
    # Wait for the full chain to execute
    await asyncio.sleep(2.0)
    
    logger.info("Shutting down Event Bus...")
    await event_bus.stop()
    
    logger.info("Test complete. Check logs above for routing, scrubbing, and RAG usage behavior.")

if __name__ == "__main__":
    asyncio.run(run_test())
