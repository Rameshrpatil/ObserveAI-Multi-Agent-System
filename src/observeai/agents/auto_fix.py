import logging
import asyncio
from .base import BaseAgent
from observeai.core.event_bus import EventBus
from observeai.core.safety import CircuitBreaker, BlastRadiusChecker
from observeai.core.dependency_graph import ServiceDependencyGraph
from observeai.adapters.infrastructure import KubernetesAdapter
from observeai.adapters.docker_infrastructure import DockerInfrastructureAdapter
from observeai.core.audit import AuditTrail
from observeai.core.config import load_config

logger = logging.getLogger(__name__)

class AutoFixAgent(BaseAgent):
    def __init__(self, event_bus: EventBus, dep_graph: 'ServiceDependencyGraph' = None):
        super().__init__("AutoFix")
        self.event_bus = event_bus
        
        config = load_config()
        infra_config = config.get("infrastructure", {})
        self.infra_type = infra_config.get("type", "none")
        if self.infra_type == "docker":
            self.infra_adapter = DockerInfrastructureAdapter()
        else:
            k8s_dry_run = infra_config.get("dry_run", True)
            self.infra_adapter = KubernetesAdapter(dry_run=k8s_dry_run)
            
        self.audit = AuditTrail()
        self.circuit_breaker = CircuitBreaker()
        self.blast_checker = BlastRadiusChecker()
        # Use the shared dep_graph from the daemon, or fall back to reading from persistence
        self.dep_graph = dep_graph or ServiceDependencyGraph(persistence_path="audit_logs/topology.json")
        
    async def setup_subscriptions(self):
        self.event_bus.subscribe("auto_fix_tasks", self.apply_remediation)
        
    async def apply_remediation(self, rca_report: dict):
        incident_id = rca_report.get("incident_id")
        action = rca_report.get("suggested_fix_type")
        service = rca_report.get("root_cause_service")
        
        logger.info(f"Auto-Fix Agent evaluating {action} for {service} (Incident {incident_id})")

        # ── Safety gate 1: Circuit Breaker ──────────────────────────
        if not self.circuit_breaker.can_execute():
            logger.warning(
                "⚡ Circuit breaker OPEN – too many actions in window. "
                "Escalating incident %s.", incident_id,
            )
            rca_report["escalate"] = True
            rca_report["escalation_reason"] = "circuit_breaker_open"
            await self.event_bus.publish("notification_tasks", rca_report)
            return

        # ── Safety gate 2: Blast Radius ─────────────────────────────
        if service:
            is_safe, blast_radius = self.blast_checker.evaluate(service, self.dep_graph)
            if not is_safe:
                logger.warning(
                    "💥 Blast radius too high (%d) for %s. "
                    "Escalating incident %s.", blast_radius, service, incident_id,
                )
                rca_report["escalate"] = True
                rca_report["escalation_reason"] = "blast_radius_exceeded"
                rca_report["blast_radius"] = blast_radius
                await self.event_bus.publish("notification_tasks", rca_report)
                return

        # ── Execute action ──────────────────────────────────────────
        restart_actions = {"restart"}
        if action in restart_actions:
            logger.info(f"Executing {action} on {service} via {self.infra_type} Adapter...")
            if self.infra_type == "docker":
                success = await self.infra_adapter.restart_service(service)
            else:
                success = await self.infra_adapter.execute_action(action, service)
            if success:
                self.circuit_breaker.record_action()
                logger.info(f"✅ Auto-remediation successful. {service} restarted via {self.infra_type}.")
                self.audit.log_action(
                    "AutoFix", "REMEDIATION_EXECUTED", incident_id,
                    input_data={"service": service, "action": action, "infra_type": self.infra_type},
                    output_data={"action": action, "service": service, "result": "success"},
                    decision_rationale=f"Auto-fix via {self.infra_type}: {action} on {service}",
                )
            else:
                logger.error(f"❌ {self.infra_type} action {action} failed for {service}.")
                rca_report["escalate"] = True
                await self.event_bus.publish("notification_tasks", rca_report)
                self.audit.log_action(
                    "AutoFix", "REMEDIATION_FAILED", incident_id,
                    input_data={"service": service, "action": action, "infra_type": self.infra_type},
                    decision_rationale=f"{self.infra_type} action {action} failed for {service}",
                )
        else:
            logger.error(f"❌ Unknown or forbidden action: {action}. Escalating.")
            rca_report["escalate"] = True
            await self.event_bus.publish("notification_tasks", rca_report)
            self.audit.log_action(
                "AutoFix", "REMEDIATION_FAILED", incident_id,
                input_data={"service": service, "action": action},
                decision_rationale=f"Unknown or forbidden action: {action}",
            )

    async def process(self, event: dict):
        pass
