import logging
import json
from datetime import datetime, timezone
from .base import BaseAgent
from observeai.core.event_bus import EventBus
from observeai.core.llm_adapter import LLMAdapter
from observeai.core.schemas import RCAReport
from observeai.core.scrubber import PIIScrubber
from observeai.adapters.logs import LogSourceAdapter
from observeai.adapters.rag import ChromaKnowledgeBase

logger = logging.getLogger(__name__)

class RCAAgent(BaseAgent):
    def __init__(self, event_bus: EventBus, log_adapter: LogSourceAdapter, llm_adapter: LLMAdapter = None):
        super().__init__("RCA")
        self.event_bus = event_bus
        self.log_adapter = log_adapter
        self.llm_adapter = llm_adapter or LLMAdapter(provider="claude", model="claude-sonnet", mock=True)
        self.scrubber = PIIScrubber()
        self.rag = ChromaKnowledgeBase()
        
    async def setup_subscriptions(self):
        self.event_bus.subscribe("rca_tasks", self.analyze_root_cause)
        
    async def analyze_root_cause(self, triage_report: dict):
        incident_id = triage_report.get("incident_id")
        affected_services = triage_report.get("affected_services", [])
        error_sig = triage_report.get("error_signature", "")
        
        logger.info(f"RCA Agent investigating incident {incident_id}")
        
        # 1. Fetch historical context for the affected services (last 24h)
        historical_logs = []
        for service in affected_services:
            logs = await self.log_adapter.fetch_historical_logs(service, hours_back=24)
            historical_logs.extend([self.scrubber.scrub(log) for log in logs])
            
        # 2. Query RAG for similar past failures
        similar_past_failures = self.rag.query_similar_incidents(error_sig)
        rag_context = "\n".join(similar_past_failures) if similar_past_failures else "None found."
        
        # 3. Scrub triage report
        scrubbed_triage = self.scrubber.scrub(json.dumps(triage_report))
        
        prompt = f"""
System: You are a distributed systems failure analyst. Identify the root cause.
Output ONLY valid JSON matching the RCA Report schema.

User:
TRIAGE REPORT: {scrubbed_triage}
HISTORICAL CONTEXT: {historical_logs}
PAST RESOLUTIONS (RAG): {rag_context}
"""
        
        mock_rca = {
            "incident_id": incident_id,
            "root_cause_service": "payment-service",
            "root_cause_type": "infrastructure_failure",
            "root_cause_summary": "The payment-service pod ran out of memory.",
            "failure_chain": [{"service": "payment-service", "symptom": "OOM", "role": "origin"}],
            "contributing_factors": ["High traffic"],
            "evidence_log_ids": [],
            "confidence": 0.92,
            "auto_fixable": True,
            "suggested_fix_type": "RESTART_POD",
            "escalate": False,
            "generated_at": datetime.now(timezone.utc).isoformat()
        }
        
        try:
            report = self.llm_adapter.generate(prompt, RCAReport, mock_rca)
            logger.info(f"RCA Complete for {incident_id}. Emitting RCAReport.")
            await self.event_bus.publish("rca_reports", report.model_dump())
        except Exception as e:
            logger.error(f"Failed to generate RCA Report: {e}")

    async def process(self, event: dict):
        pass
