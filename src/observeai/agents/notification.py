import logging
from .base import BaseAgent
from observeai.core.event_bus import EventBus
from observeai.adapters.notifications import SlackNotificationAdapter
from observeai.core.audit import AuditTrail
from observeai.core.config import settings

logger = logging.getLogger(__name__)

class NotificationAgent(BaseAgent):
    def __init__(self, event_bus: EventBus):
        super().__init__("Notification")
        self.event_bus = event_bus
        self.slack = SlackNotificationAdapter(webhook_url=settings.slack_webhook_url)
        self.audit = AuditTrail()
        
    async def setup_subscriptions(self):
        self.event_bus.subscribe("notification_tasks", self.send_notification)
        
    async def send_notification(self, report: dict):
        incident_id = report.get("incident_id")
        service = report.get("root_cause_service", "Unknown")
        summary = report.get("root_cause_summary", "Unknown issue")
        
        logger.info(f"Notification Agent preparing alert for Incident {incident_id}")
        
        markdown_alert = f"""
🚨 **INCIDENT ALERT** (ID: {incident_id}) 🚨
**Service**: {service}
**Summary**: {summary}

**Action Required**:
The automated fix was unable to resolve this issue. Please check the logs and apply a manual fix.
"""
        await self.slack.send_alert(markdown_alert)
        self.audit.log_action(
            "Notification", "ALERT_DISPATCHED", incident_id,
            output_data={"service": service},
        )

    async def process(self, event: dict):
        pass
