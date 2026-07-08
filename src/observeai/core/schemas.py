from pydantic import BaseModel, Field
from typing import List, Literal, Optional

class TriageReport(BaseModel):
    incident_id: str
    detected_at: str
    severity: Literal["P1", "P2", "P3", "P4"]
    type: str
    affected_services: List[str]
    error_signature: str
    sample_logs: List[str]
    frequency: dict
    first_seen: str
    suppressed: bool
    confidence: float = Field(ge=0.0, le=1.0)

class RCAReport(BaseModel):
    incident_id: str
    root_cause_service: str
    root_cause_type: str
    root_cause_summary: str
    failure_chain: List[dict]
    contributing_factors: List[str]
    evidence_log_ids: List[str]
    confidence: float = Field(ge=0.0, le=1.0)
    auto_fixable: bool
    suggested_fix_type: Optional[Literal["restart", "rollback", "scale_up", "config_change", "hotfix", "manual"]] = None
    escalate: bool
    generated_at: str
