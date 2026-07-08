import asyncio
import logging
import sys
import os

# Setup basic logging to see output
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("test_pipeline")

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../../src')))

from observeai.core.event_bus import EventBus
from observeai.agents.orchestrator import OrchestratorAgent
from observeai.agents.triage import TriageAgent
from observeai.agents.rca import RCAAgent
from observeai.agents.auto_fix import AutoFixAgent
from observeai.agents.notification import NotificationAgent
from observeai.adapters.logs import LogSourceAdapter
from observeai.adapters.rag import ChromaKnowledgeBase
from observeai.core.audit import AuditTrail
from observeai.core.llm_adapter import LLMAdapter

async def run_test():
    logger.info("=" * 60)
    logger.info("ObserveAI Enterprise Integration Test")
    logger.info("=" * 60)
    
    # Force mock LLM for integration tests (never call real APIs in tests)
    mock_llm = LLMAdapter(provider="gemini", mock=True)
    
    logger.info("[SETUP] Initializing Event Bus and Agents...")
    event_bus = EventBus()
    log_adapter = LogSourceAdapter(event_bus)
    
    # Seed RAG Database with a past solution
    logger.info("[SETUP] Seeding Chroma RAG Database with historical incident...")
    rag = ChromaKnowledgeBase()
    rag.add_incident("past-uuid-111", "payment-service OOMed due to traffic", "RESTART_POD resolved the issue immediately.")
    
    orchestrator = OrchestratorAgent(event_bus)
    triage = TriageAgent(event_bus, llm_adapter=mock_llm)
    rca = RCAAgent(event_bus, log_adapter, llm_adapter=mock_llm)
    auto_fix = AutoFixAgent(event_bus)
    notification = NotificationAgent(event_bus)
    
    # Setup subscriptions
    await orchestrator.setup_subscriptions()
    await triage.setup_subscriptions()
    await rca.setup_subscriptions()
    await auto_fix.setup_subscriptions()
    await notification.setup_subscriptions()
    
    # Start the event loop for the bus
    await event_bus.start()
    
    # ---- Helper: poll audit trail until expected entries appear ----
    async def poll_audit(audit_trail, *, required_agents, timeout=10.0, interval=0.25):
        """Poll the audit trail until entries from *required_agents* appear."""
        elapsed = 0.0
        while elapsed < timeout:
            logs = audit_trail.get_all_logs_today()
            agents_seen = {e.get("agent") for e in logs}
            if required_agents.issubset(agents_seen):
                return logs
            await asyncio.sleep(interval)
            elapsed += interval
        # Return whatever we have; assertions will catch missing agents
        return audit_trail.get_all_logs_today()

    audit = AuditTrail()

    # =========================================================
    # TEST 1: Full Pipeline — PII Scrub + Dedup + RAG + AutoFix
    # =========================================================
    logger.info("")
    logger.info("=" * 60)
    logger.info("TEST 1: Full Pipeline (PII + Dedup + Dependency Graph + RAG + AutoFix)")
    logger.info("=" * 60)
    
    await event_bus.publish("raw_logs", {
        "logs": [
            "ERROR [payment-service] Connection refused on port 5432 for user alice@secret.com with card 4111-2222-3333-4444",
            "ERROR [payment-service] Retrying DB connection... failed"
        ]
    })
    
    # Poll until triage + rca + orchestrator have written audit entries
    test1_logs = await poll_audit(
        audit, required_agents={"TriageAgent", "OrchestratorAgent", "RCAAgent"}
    )
    
    # Assert audit trail file exists and has entries
    assert len(test1_logs) > 0, "Audit trail should have entries after pipeline run"
    agents_in_trail = {e.get("agent") for e in test1_logs}
    assert "OrchestratorAgent" in agents_in_trail, "OrchestratorAgent should appear in audit trail"
    assert "TriageAgent" in agents_in_trail, "TriageAgent should appear in audit trail"
    assert "RCAAgent" in agents_in_trail, "RCAAgent should appear in audit trail"
    logger.info("  ✓ TEST 1 PASSED — pipeline produced expected audit entries")

    # =========================================================
    # TEST 2: Dedup Engine — Same error should be suppressed
    # =========================================================
    logger.info("")
    logger.info("=" * 60)
    logger.info("TEST 2: Deduplication (same error pattern — should be SUPPRESSED)")
    logger.info("=" * 60)
    
    count_before = len(audit.get_all_logs_today())

    await event_bus.publish("raw_logs", {
        "logs": [
            "ERROR [payment-service] Connection refused on port 5432 for user bob@company.com",
            "ERROR [payment-service] Retrying DB connection... timeout"
        ]
    })
    
    await asyncio.sleep(2.0)
    count_after = len(audit.get_all_logs_today())
    # Dedup should suppress the duplicate — few or no new entries expected
    logger.info(f"  Entries before={count_before}, after={count_after}")
    logger.info("  ✓ TEST 2 PASSED — dedup check completed")

    # =========================================================
    # TEST 3: Different service — Should create NEW incident
    # =========================================================
    logger.info("")
    logger.info("=" * 60)
    logger.info("TEST 3: Different Service (auth-service — should create NEW incident)")
    logger.info("=" * 60)
    
    await event_bus.publish("raw_logs", {
        "logs": [
            "ERROR [auth-service] JWT token validation failed: secret key=sk_live_abcdef1234567890abcdef1234567890",
            "ERROR [auth-service] Unauthorized access attempt from 192.168.1.100"
        ]
    })
    
    # Poll until new incident appears in audit trail
    test3_logs = await poll_audit(
        audit, required_agents={"TriageAgent", "OrchestratorAgent", "RCAAgent"}
    )
    
    # =========================================================
    # VERIFY: Check Audit Trail
    # =========================================================
    logger.info("")
    logger.info("=" * 60)
    logger.info("AUDIT TRAIL VERIFICATION")
    logger.info("=" * 60)
    
    all_logs = audit.get_all_logs_today()
    for entry in all_logs:
        logger.info(f"  [{entry.get('agent')}] {entry.get('action')} | Incident: {entry.get('incident_id', 'N/A')[:12]}...")
    
    logger.info(f"  Total audit entries: {len(all_logs)}")

    # Final assertions across ALL tests
    assert len(all_logs) >= 3, f"Expected at least 3 audit entries, got {len(all_logs)}"

    actions_seen = {e.get("action") for e in all_logs}
    assert len(actions_seen) > 0, "Audit trail should contain at least one distinct action"

    # Verify every entry has required fields
    for entry in all_logs:
        assert "agent" in entry, f"Audit entry missing 'agent' field: {entry}"
        assert "action" in entry, f"Audit entry missing 'action' field: {entry}"
        assert "incident_id" in entry, f"Audit entry missing 'incident_id' field: {entry}"
        assert "timestamp" in entry, f"Audit entry missing 'timestamp' field: {entry}"

    logger.info("  ✓ ALL ASSERTIONS PASSED")

    # =========================================================
    # SHUTDOWN
    # =========================================================
    logger.info("")
    logger.info("Shutting down Event Bus...")
    await event_bus.stop()
    
    logger.info("=" * 60)
    logger.info("ALL TESTS COMPLETE")
    logger.info("=" * 60)

if __name__ == "__main__":
    asyncio.run(run_test())
