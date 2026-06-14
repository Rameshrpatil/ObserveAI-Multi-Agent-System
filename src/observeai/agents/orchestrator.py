import logging
import uuid
from .base import BaseAgent
from observeai.core.event_bus import EventBus

logger = logging.getLogger(__name__)

class OrchestratorAgent(BaseAgent):
    def __init__(self, event_bus: EventBus):
        super().__init__("Orchestrator")
        self.event_bus = event_bus
        self.incidents = {}  # In-memory incident store
        
    async def setup_subscriptions(self):
        self.event_bus.subscribe("triage_reports", self.handle_triage_report)
        self.event_bus.subscribe("rca_reports", self.handle_rca_report)
        
    async def handle_triage_report(self, report: dict):
        incident_id = report.get("incident_id")
        logger.info(f"Orchestrator received Triage Report for {incident_id}")
        
        self.incidents[incident_id] = {
            "status": "ANALYZING",
            "triage_report": report
        }
        
        # Route to RCA
        logger.info(f"Routing {incident_id} to RCA Agent")
        await self.event_bus.publish("rca_tasks", report)

    async def handle_rca_report(self, report: dict):
        incident_id = report.get("incident_id")
        logger.info(f"Orchestrator received RCA Report for {incident_id}")
        
        if incident_id in self.incidents:
            self.incidents[incident_id]["rca_report"] = report
            
        if report.get("auto_fixable") and not report.get("escalate"):
            logger.info(f"Routing {incident_id} to Auto-Fix Agent")
            self.incidents[incident_id]["status"] = "REMEDIATING"
            await self.event_bus.publish("auto_fix_tasks", report)
        else:
            logger.info(f"Routing {incident_id} to Notification Agent")
            self.incidents[incident_id]["status"] = "ESCALATED"
            await self.event_bus.publish("notification_tasks", report)

    async def process(self, event: dict):
        pass # Using explicit topic handlers instead
