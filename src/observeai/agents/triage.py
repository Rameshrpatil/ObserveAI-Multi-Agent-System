import logging
import uuid
import json
from datetime import datetime, timezone
from .base import BaseAgent
from observeai.core.event_bus import EventBus
from observeai.core.llm_adapter import LLMAdapter
from observeai.core.schemas import TriageReport
from observeai.core.scrubber import PIIScrubber
from observeai.core.dedup_engine import DedupEngine
from observeai.core.audit import AuditTrail
from observeai.core.config import settings

logger = logging.getLogger(__name__)

class TriageAgent(BaseAgent):
    def __init__(self, event_bus: EventBus, llm_adapter: LLMAdapter = None):
        super().__init__("Triage")
        self.event_bus = event_bus
        self.llm_adapter = llm_adapter or LLMAdapter(provider=settings.llm_provider, mock=settings.mock_llm)
        self.scrubber = PIIScrubber()
        self.dedup = DedupEngine()
        self.audit = AuditTrail()
        
    async def setup_subscriptions(self):
        self.event_bus.subscribe("raw_logs", self.process_logs)
        self.event_bus.subscribe("traces", self.process_traces)
        
    async def process_logs(self, event: dict):
        raw_logs = event.get("logs", [])
        logger.info(f"Triage analyzing batch of {len(raw_logs)} logs")
        
        # Normalize logs to strings for scrubbing and analysis
        # OTel sends dicts like {"service": "x", "severity": "ERROR", "message": "..."}
        # Mock/File adapters send plain strings like "ERROR [service] message"
        logs = []
        service_names = set()
        for log in raw_logs:
            if isinstance(log, dict):
                svc = log.get("service", "unknown-service")
                service_names.add(svc)
                severity = log.get("severity", "INFO")
                message = log.get("message", "")
                log_str = f"{severity} [{svc}] {message}"
            else:
                log_str = str(log)
            logs.append(self.scrubber.scrub(log_str))

        # --- Deduplication pass ------------------------------------------------
        # Check each ERROR log through the dedup engine *before* invoking the LLM.
        error_logs = [log for log in logs if "ERROR" in log]
        if not error_logs:
            logger.debug("No ERROR logs in batch – nothing to triage.")
            return

        # Extract default service name from the logs
        default_service = next(iter(service_names), event.get("service", "unknown-service"))

        # Group error logs by service for independent dedup per service+signature
        import re as _re
        service_error_groups: dict = {}  # {service_name: {signature: [log_lines]}}
        for error_log in error_logs:
            # Try to extract service name from log format: "ERROR [service-name] message"
            svc_match = _re.search(r'\[([^\]]+)\]', error_log)
            svc = svc_match.group(1) if svc_match else default_service
            if svc not in service_error_groups:
                service_error_groups[svc] = {}
            # Use the full error log line as the signature
            sig = error_log
            if sig not in service_error_groups[svc]:
                service_error_groups[svc][sig] = []
            service_error_groups[svc][sig].append(error_log)

        # Dedup each unique (service, signature) pair independently
        new_incidents: list = []  # [(service, signature, incident_id, matching_logs)]
        for svc, signatures in service_error_groups.items():
            for sig, matching_logs in signatures.items():
                is_new, dedup_incident_id = self.dedup.check_and_dedup(
                    service=svc,
                    error_signature=sig,
                    log_line=str(matching_logs[0]),
                )
                if not is_new:
                    dedup_count = self.dedup.get_incident_count(dedup_incident_id)
                    logger.info(
                        "Duplicate incident %s suppressed (count=%d) – skipping LLM call",
                        dedup_incident_id,
                        dedup_count,
                    )
                    self.audit.log_action(
                        "Triage", "DUPLICATE_SUPPRESSED", dedup_incident_id,
                        decision_rationale="Duplicate error signature within dedup window",
                    )
                else:
                    new_incidents.append((svc, sig, dedup_incident_id, matching_logs))

        if not new_incidents:
            logger.debug("All error logs in batch are duplicates – nothing new to triage.")
            return
        # --- End deduplication pass --------------------------------------------

        # Process each new unique incident
        for service_name, error_signature, dedup_incident_id, incident_logs in new_incidents:
            prompt = f"""
System: You are a log triage specialist for a distributed microservices system.
Your task is to analyze the following log batch and identify anomalies.
Be conservative — only flag genuine anomalies, not expected INFO/DEBUG noise.
Output ONLY valid JSON matching the Triage Report schema. No prose.

User: {json.dumps(logs, indent=2)}
"""

            dedup_count = self.dedup.get_incident_count(dedup_incident_id)

            mock_resp = {
                "incident_id": dedup_incident_id,
                "detected_at": datetime.now(timezone.utc).isoformat(),
                "severity": "P2",
                "type": "error_surge",
                "affected_services": [service_name],
                "error_signature": error_signature,
                "sample_logs": [str(log) for log in incident_logs][:3],
                "frequency": {"count": dedup_count, "window_minutes": 1},
                "first_seen": datetime.now(timezone.utc).isoformat(),
                "suppressed": False,
                "confidence": 0.95
            }

            try:
                if self.llm_adapter.mock and not mock_resp:
                    logger.debug("No anomalies found in batch.")
                    continue

                report = await self.llm_adapter.generate(prompt, TriageReport, mock_resp)
                logger.info(f"Anomaly detected! Emitting Triage Report {report.incident_id}")
                await self.event_bus.publish("triage_reports", report.model_dump())
                self.audit.log_action(
                    "Triage", "ANOMALY_DETECTED", report.incident_id,
                    input_data={"service": service_name, "severity": mock_resp["severity"], "log_count": len(raw_logs)},
                    output_data={"severity": mock_resp["severity"]},
                    decision_rationale=f"Error pattern detected in {service_name} log batch",
                )
            except Exception as e:
                logger.error(f"Failed to generate Triage Report: {e}")

    async def process_traces(self, event: dict):
        spans = event.get("spans", [])
        error_spans = []
        for span in spans:
            is_error = False
            
            # 1. Check status object
            status = span.get("status", {})
            if status.get("code") == 2 or status.get("code") == "STATUS_CODE_ERROR":
                is_error = True
                
            # 2. Check name
            if "500" in span.get("name", ""):
                is_error = True
                
            # 3. Check attributes for HTTP 500+
            for attr in span.get("attributes", []):
                key = attr.get("key", "")
                if "status_code" in key or "http.response.status_code" in key:
                    val = attr.get("value", {})
                    code = val.get("intValue", val.get("stringValue", 200))
                    try:
                        if int(code) >= 500:
                            is_error = True
                    except ValueError:
                        pass
                        
            # 4. Check for exception events
            for ev in span.get("events", []):
                if ev.get("name") == "exception" or "error" in ev.get("name", "").lower():
                    is_error = True
                    
            if is_error:
                error_spans.append(span)

        if not error_spans:
            return
            
        logger.info(f"Triage analyzing {len(error_spans)} error spans from traces")
        
        # Collect ALL unique service names from error spans
        affected_service_names = list(dict.fromkeys(
            span.get("service", "unknown-service") for span in error_spans
        ))
        service_name = affected_service_names[0] if affected_service_names else "unknown-service"
        
        # Convert spans to log-like structure for the LLM
        logs = []
        for span in error_spans:
            msg = f"ERROR [{span.get('service')}] Span {span.get('name')} failed. Attributes: {span.get('attributes')}"
            logs.append(self.scrubber.scrub(msg))

        error_signature = str(logs[0])
        is_new, dedup_incident_id = self.dedup.check_and_dedup(
            service=service_name,
            error_signature=error_signature,
            log_line=error_signature,
        )

        if not is_new:
            logger.info("Duplicate trace incident %s suppressed", dedup_incident_id)
            return

        prompt = f"""
System: You are a distributed microservices triage specialist.
Your task is to analyze the following failing trace spans and identify the anomaly.
Output ONLY valid JSON matching the Triage Report schema. No prose.

User: {json.dumps(logs, indent=2)}
"""
        dedup_count = self.dedup.get_incident_count(dedup_incident_id)
        mock_resp = {
            "incident_id": dedup_incident_id,
            "detected_at": datetime.now(timezone.utc).isoformat(),
            "severity": "P1",
            "type": "trace_error_surge",
            "affected_services": affected_service_names,
            "error_signature": error_signature,
            "sample_logs": logs[:3],
            "frequency": {"count": dedup_count, "window_minutes": 1},
            "first_seen": datetime.now(timezone.utc).isoformat(),
            "suppressed": False,
            "confidence": 0.98
        }
        
        if mock_resp or not self.llm_adapter.mock:
            try:
                report = await self.llm_adapter.generate(prompt, TriageReport, mock_resp)
                logger.info(f"Anomaly detected in traces! Emitting Triage Report {report.incident_id}")
                await self.event_bus.publish("triage_reports", report.model_dump())
                self.audit.log_action(
                    "Triage", "TRACE_ANOMALY_DETECTED", report.incident_id,
                    input_data={"service": service_name, "severity": "P1", "span_count": len(error_spans)},
                    decision_rationale=f"Error status detected in {service_name} traces",
                )
            except Exception as e:
                logger.error(f"Failed to generate Triage Report from traces: {e}")

    async def process(self, event: dict):
        pass # Using explicit topic handlers instead
