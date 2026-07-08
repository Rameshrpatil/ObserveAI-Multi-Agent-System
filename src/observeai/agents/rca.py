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
from observeai.core.dependency_graph import ServiceDependencyGraph
from observeai.core.config import settings

logger = logging.getLogger(__name__)

class RCAAgent(BaseAgent):
    def __init__(self, event_bus: EventBus, log_adapter: LogSourceAdapter, llm_adapter: LLMAdapter = None, dep_graph: 'ServiceDependencyGraph' = None):
        super().__init__("RCA")
        self.event_bus = event_bus
        self.log_adapter = log_adapter
        self.llm_adapter = llm_adapter or LLMAdapter(provider=settings.llm_provider, mock=settings.mock_llm)
        self.scrubber = PIIScrubber()
        self.rag = ChromaKnowledgeBase()
        # Use the shared dep_graph from the daemon, or fall back to reading from persistence
        self.dep_graph = dep_graph or ServiceDependencyGraph(persistence_path="audit_logs/topology.json")
        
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
            
        # 2. Query dependency graph for each affected service
        dependency_context_parts: list[str] = []
        for service in affected_services:
            upstream = self.dep_graph.get_upstream_services(service)
            downstream = self.dep_graph.get_downstream_services(service)
            blast_radius = self.dep_graph.get_blast_radius(service)
            failure_chain = self.dep_graph.get_failure_chain(service)
            logger.info(
                "Dependency context for %s — upstream=%s, downstream=%s, blast_radius=%d",
                service, upstream, downstream, blast_radius,
            )
            dependency_context_parts.append(
                f"Service: {service}\n"
                f"  Upstream (callers):  {upstream}\n"
                f"  Downstream (callees): {downstream}\n"
                f"  Blast radius: {blast_radius} services\n"
                f"  Failure chain: {json.dumps(failure_chain)}"
            )
        dependency_context = "\n".join(dependency_context_parts) if dependency_context_parts else "No dependency data."

        # 3. Query RAG for similar past failures
        similar_past_failures = self.rag.query_similar_incidents(error_sig)
        rag_context = "\n".join(similar_past_failures) if similar_past_failures else "None found."
        
        # 4. Scrub triage report
        scrubbed_triage = self.scrubber.scrub(json.dumps(triage_report))
        
        prompt = f"""
System: You are a distributed systems failure analyst. Identify the root cause.
Output ONLY valid JSON matching the RCA Report schema.

User:
TRIAGE REPORT: {scrubbed_triage}
HISTORICAL CONTEXT: {historical_logs}
SERVICE DEPENDENCY GRAPH:
{dependency_context}
PAST RESOLUTIONS (RAG): {rag_context}
"""
        
        # Use the actual service from the triage report, not a hardcoded name
        root_service = affected_services[0] if affected_services else "unknown-service"
        
        mock_rca = {
            "incident_id": incident_id,
            "root_cause_service": root_service,
            "root_cause_type": "infrastructure_failure",
            "root_cause_summary": f"The {root_service} is experiencing failures — connection errors or high error rate detected.",
            "failure_chain": [{"service": root_service, "symptom": "Error surge", "role": "origin"}],
            "contributing_factors": ["High traffic", "Service degradation"],
            "evidence_log_ids": [],
            "confidence": 0.92,
            "auto_fixable": True,
            "suggested_fix_type": "restart",
            "escalate": False,
            "generated_at": datetime.now(timezone.utc).isoformat()
        }
        
        try:
            report = await self.llm_adapter.generate(prompt, RCAReport, mock_rca)
            logger.info(f"RCA Complete for {incident_id}. Emitting RCAReport.")
            await self.event_bus.publish("rca_reports", report.model_dump())
        except Exception as e:
            logger.error(f"Failed to generate RCA Report: {e}")

    async def process(self, event: dict):
        pass
