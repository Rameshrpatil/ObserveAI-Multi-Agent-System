from pydantic import BaseModel, Field
from typing import List, Optional

class TriageReport(BaseModel):
    incident_id: str
    detected_at: str
    severity: str
    type: str
    affected_services: List[str]
    error_signature: str
    sample_logs: List[str]
    frequency: dict
    first_seen: str
    suppressed: bool
    confidence: float

class RCAReport(BaseModel):
    incident_id: str
    root_cause_service: str
    root_cause_type: str
    root_cause_summary: str
    failure_chain: List[dict]
    contributing_factors: List[str]
    evidence_log_ids: List[str]
    confidence: float
    auto_fixable: bool
    suggested_fix_type: Optional[str] = None
    escalate: bool
    generated_at: str
