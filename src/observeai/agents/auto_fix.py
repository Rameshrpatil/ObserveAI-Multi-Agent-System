import logging
import asyncio
from .base import BaseAgent
from observeai.core.event_bus import EventBus
from observeai.adapters.infrastructure import KubernetesAdapter

logger = logging.getLogger(__name__)

class AutoFixAgent(BaseAgent):
    def __init__(self, event_bus: EventBus):
        super().__init__("AutoFix")
        self.event_bus = event_bus
        self.k8s_adapter = KubernetesAdapter(dry_run=True)
        
    async def setup_subscriptions(self):
        self.event_bus.subscribe("auto_fix_tasks", self.apply_remediation)
        
    async def apply_remediation(self, rca_report: dict):
        incident_id = rca_report.get("incident_id")
        action = rca_report.get("suggested_fix_type")
        service = rca_report.get("root_cause_service")
        
        logger.info(f"Auto-Fix Agent evaluating {action} for {service} (Incident {incident_id})")
        
        if action == "RESTART_POD":
            logger.info(f"Executing {action} on {service} via K8s Adapter...")
            success = await self.k8s_adapter.execute_action(action, service)
            if success:
                logger.info(f"✅ Auto-remediation successful. {service} restarted.")
            else:
                logger.error(f"❌ K8s action failed.")
                rca_report["escalate"] = True
                await self.event_bus.publish("notification_tasks", rca_report)
        else:
            logger.error(f"❌ Unknown or forbidden action: {action}. Escalating.")
            rca_report["escalate"] = True
            await self.event_bus.publish("notification_tasks", rca_report)

    async def process(self, event: dict):
        pass
