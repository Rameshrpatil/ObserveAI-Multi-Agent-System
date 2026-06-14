import logging
import uuid
import json
from datetime import datetime, timezone
from .base import BaseAgent
from observeai.core.event_bus import EventBus
from observeai.core.llm_adapter import LLMAdapter
from observeai.core.schemas import TriageReport
from observeai.core.scrubber import PIIScrubber

logger = logging.getLogger(__name__)

class TriageAgent(BaseAgent):
    def __init__(self, event_bus: EventBus, llm_adapter: LLMAdapter = None):
        super().__init__("Triage")
        self.event_bus = event_bus
        self.llm_adapter = llm_adapter or LLMAdapter(provider="claude", model="claude-sonnet", mock=True)
        self.scrubber = PIIScrubber()
        
    async def setup_subscriptions(self):
        self.event_bus.subscribe("raw_logs", self.process_logs)
        
    async def process_logs(self, event: dict):
        raw_logs = event.get("logs", [])
        logger.info(f"Triage analyzing batch of {len(raw_logs)} logs")
        
        # Scrub PII
        logs = [self.scrubber.scrub(log) for log in raw_logs]
        
        prompt = f"""
System: You are a log triage specialist for a distributed microservices system.
Your task is to analyze the following log batch and identify anomalies.
Be conservative — only flag genuine anomalies, not expected INFO/DEBUG noise.
Output ONLY valid JSON matching the Triage Report schema. No prose.

User: {json.dumps(logs, indent=2)}
"""

        mock_resp = {
            "incident_id": str(uuid.uuid4()),
            "detected_at": datetime.now(timezone.utc).isoformat(),
            "severity": "P2",
            "type": "error_surge",
            "affected_services": ["payment-service"],
            "error_signature": "Connection refused on port 5432",
            "sample_logs": [log for log in logs if "ERROR" in str(log)][:3],
            "frequency": {"count": 15, "window_minutes": 1},
            "first_seen": datetime.now(timezone.utc).isoformat(),
            "suppressed": False,
            "confidence": 0.95
        } if any("ERROR" in str(l) for l in logs) else None
        
        if mock_resp or not self.llm_adapter.mock:
            try:
                # If mock_resp is None and we are mocking, it means no anomaly.
                # If we are not mocking, we just let the LLM decide. We should handle empty cases.
                if self.llm_adapter.mock and not mock_resp:
                    logger.debug("No anomalies found in batch.")
                    return
                    
                report = self.llm_adapter.generate(prompt, TriageReport, mock_resp)
                logger.info(f"Anomaly detected! Emitting Triage Report {report.incident_id}")
                await self.event_bus.publish("triage_reports", report.model_dump())
            except Exception as e:
                logger.error(f"Failed to generate Triage Report: {e}")
        else:
            logger.debug("No anomalies found in batch.")

    async def process(self, event: dict):
        pass # Using explicit topic handlers instead
