import logging
import uuid
from .base import BaseAgent
from observeai.core.event_bus import EventBus
from observeai.core.audit import AuditTrail
from observeai.core.incident_store import InMemoryIncidentStore

logger = logging.getLogger(__name__)

class OrchestratorAgent(BaseAgent):
    def __init__(self, event_bus: EventBus):
        super().__init__("Orchestrator")
        self.event_bus = event_bus
        self.incident_store = InMemoryIncidentStore()
        self.audit = AuditTrail()
        
    async def setup_subscriptions(self):
        self.event_bus.subscribe("triage_reports", self.handle_triage_report)
        self.event_bus.subscribe("rca_reports", self.handle_rca_report)
        
    async def handle_triage_report(self, report: dict):
        incident_id = report.get("incident_id")
        logger.info(f"Orchestrator received Triage Report for {incident_id}")

        await self.incident_store.save_incident(incident_id, {
            "status": "ANALYZING",
            "triage_report": report,
        })

        # Route to RCA
        logger.info(f"Routing {incident_id} to RCA Agent")
        await self.event_bus.publish("rca_tasks", report)
        self.audit.log_action("Orchestrator", "ROUTED_TO_RCA", incident_id)

    async def handle_rca_report(self, report: dict):
        incident_id = report.get("incident_id")
        logger.info(f"Orchestrator received RCA Report for {incident_id}")

        incident = await self.incident_store.get_incident(incident_id)
        if incident is not None:
            incident["rca_report"] = report
            await self.incident_store.save_incident(incident_id, incident)

        if report.get("auto_fixable") and not report.get("escalate"):
            logger.info(f"Routing {incident_id} to Auto-Fix Agent")
            await self.incident_store.update_status(incident_id, "REMEDIATING")
            await self.event_bus.publish("auto_fix_tasks", report)
            self.audit.log_action("Orchestrator", "ROUTED_TO_AUTOFIX", incident_id)
        else:
            logger.info(f"Routing {incident_id} to Notification Agent")
            await self.incident_store.update_status(incident_id, "ESCALATED")
            await self.event_bus.publish("notification_tasks", report)
            self.audit.log_action("Orchestrator", "ESCALATED", incident_id)

    async def process(self, event: dict):
        pass # Using explicit topic handlers instead
