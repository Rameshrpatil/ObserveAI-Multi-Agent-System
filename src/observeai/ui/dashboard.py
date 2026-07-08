"""
ObserveAI Gradio Dashboard.

Real-time monitoring interface with live incidents, agent activity,
service dependency mapping, system status, and manual incident injection.
"""

import logging
from datetime import datetime, timezone

import gradio as gr

from observeai.core.audit import AuditTrail
from observeai.core.config import settings
from observeai.core.dependency_graph import ServiceDependencyGraph
from observeai.core.safety import CircuitBreaker, RateLimiter

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Shared singletons – created once when the module is imported
# ---------------------------------------------------------------------------
_audit = AuditTrail()
_dep_graph = ServiceDependencyGraph(auto_seed=False, persistence_path="audit_logs/topology.json")
_circuit_breaker = CircuitBreaker()
_rate_limiter = RateLimiter()

# ---------------------------------------------------------------------------
# Severity → colour helpers
# ---------------------------------------------------------------------------
_SEVERITY_COLOURS: dict[str, str] = {
    "P1": "🔴",
    "P2": "🟠",
    "P3": "🟡",
    "P4": "🟢",
}


def _severity_badge(severity: str) -> str:
    """Return the severity string decorated with a colour emoji."""
    icon = _SEVERITY_COLOURS.get(severity.upper(), "⚪")
    return f"{icon} {severity.upper()}"


# ===================================================================
# Tab 1 – Live Incidents
# ===================================================================

def _refresh_incidents() -> list[list[str]]:
    """Read today's audit logs and extract unique incidents."""
    logs = _audit.get_all_logs_today()

    # Collect the latest entry per incident_id
    incidents: dict[str, dict] = {}
    for entry in logs:
        iid = entry.get("incident_id", "")
        if not iid:
            continue
        incidents[iid] = entry  # last-write-wins → latest info

    rows: list[list[str]] = []
    for iid, entry in incidents.items():
        # Derive severity from input data when available
        inp = entry.get("input", {})
        severity_raw = (
            inp.get("severity")
            or inp.get("priority")
            or "P4"
        )
        severity = _severity_badge(severity_raw)

        service = inp.get("service", inp.get("source", "unknown"))
        status = entry.get("action", "detected")
        detected_at = entry.get("timestamp", "")

        rows.append([
            iid[:12] + "…" if len(iid) > 12 else iid,
            service,
            severity,
            status,
            detected_at,
        ])

    if not rows:
        rows.append(["—", "—", "—", "No incidents today", "—"])

    logger.info("Refreshed incidents table – %d unique incidents", len(rows))
    return rows


# ===================================================================
# Tab 2 – Agent Activity
# ===================================================================

def _refresh_agent_activity() -> list[list[str]]:
    """Return audit log entries in reverse-chronological order."""
    logs = _audit.get_all_logs_today()
    logs.reverse()

    rows: list[list[str]] = []
    for entry in logs:
        rows.append([
            entry.get("timestamp", ""),
            entry.get("agent", ""),
            entry.get("action", ""),
            entry.get("incident_id", "")[:12],
            entry.get("rationale", ""),
        ])

    if not rows:
        rows.append(["—", "—", "—", "—", "No activity recorded today"])

    logger.info("Refreshed agent activity – %d entries", len(rows))
    return rows


# ===================================================================
# Tab 3 – Service Dependency Map
# ===================================================================

def _build_dependency_table() -> list[list[str]]:
    """Build a table describing every known service's relationships."""
    # Reload graph from the shared persistence file updated by the daemon
    _dep_graph.load_from_persistence("audit_logs/topology.json")

    # Collect all unique service names from both directions
    all_services: set[str] = set()
    all_services.update(_dep_graph._downstream.keys())
    all_services.update(_dep_graph._upstream.keys())

    rows: list[list[str]] = []
    for svc in sorted(all_services):
        upstream = ", ".join(_dep_graph.get_upstream_services(svc)) or "—"
        downstream = ", ".join(_dep_graph.get_downstream_services(svc)) or "—"
        blast = str(_dep_graph.get_blast_radius(svc))
        rows.append([svc, upstream, downstream, blast])

    if not rows:
        rows.append(["—", "—", "—", "0"])

    logger.info("Built dependency table – %d services", len(rows))
    return rows


def _build_mermaid_diagram() -> str:
    """Build a Mermaid flowchart of the service topology."""
    # Reload from persistence so we see live edges from the daemon
    _dep_graph.load_from_persistence("audit_logs/topology.json")

    mermaid_code = _dep_graph.to_mermaid()
    service_count = len(_dep_graph.get_all_services())
    edge_count = sum(len(v) for v in _dep_graph._downstream.values())

    md = f"""
### 🔗 Service Dependency Flowchart

> **{service_count} services** connected by **{edge_count} edges** 
> 🟣 Gateway / Entry Point &nbsp;&nbsp; 🟢 Leaf / Terminal Service &nbsp;&nbsp; ⬜ Internal Service

```mermaid
{mermaid_code}```

---

*Last refreshed: {datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")}*
"""
    return md.strip()


def _refresh_topology():
    """Refresh both the Mermaid diagram and the dependency table."""
    return _build_mermaid_diagram(), _build_dependency_table()


# ===================================================================
# Tab 4 – System Status
# ===================================================================

def _get_system_status() -> str:
    """Return a Markdown string summarising system configuration & health."""
    cb_status = _circuit_breaker.get_status()
    cb_state_icon = "✅" if cb_status["state"] == "closed" else "🚨"

    md = f"""
## ⚙️ Configuration

| Setting | Value |
|---|---|
| **LLM Provider** | `{settings.llm_provider}` |
| **Mock Mode** | `{settings.mock_llm}` |
| **Event Bus Backend** | `{settings.event_bus_backend}` |
| **Metrics Port** | `{settings.metrics_port}` |

---

## 🛡️ Safety Systems

### Circuit Breaker {cb_state_icon}

| Metric | Value |
|---|---|
| **State** | `{cb_status['state']}` |
| **Actions in window** | `{cb_status['actions_in_window']} / {cb_status['max_actions']}` |
| **Window** | `{cb_status['window_minutes']} min` |

### Rate Limiter

| Metric | Value |
|---|---|
| **Max calls / min** | `{_rate_limiter.max_calls_per_minute}` |
| **Calls in window** | `{len(_rate_limiter._calls)}` |

---

*Last refreshed: {datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")}*
"""
    logger.info("System status panel refreshed")
    return md.strip()


# ===================================================================
# Tab 5 – Manual Incident Injection
# ===================================================================

def _inject_incident(
    service_name: str,
    error_message: str,
    severity: str,
) -> str:
    """Log a manually injected incident and return a confirmation message."""
    if not service_name.strip():
        return "⚠️ Service name is required."
    if not error_message.strip():
        return "⚠️ Error message is required."

    timestamp = datetime.now(timezone.utc).isoformat()
    log_line = (
        f"[{timestamp}] severity={severity} service={service_name} "
        f"message={error_message}"
    )

    # Record in the audit trail so it shows up in other tabs
    _audit.log_action(
        agent_name="manual-injection",
        action="incident_injected",
        incident_id=f"manual-{int(datetime.now(timezone.utc).timestamp())}",
        input_data={
            "service": service_name,
            "severity": severity,
            "error": error_message,
        },
        decision_rationale="Manually injected via dashboard",
    )

    logger.info("Manual incident injected: %s", log_line)

    return (
        f"✅ **Incident submitted successfully**\n\n"
        f"```\n{log_line}\n```\n\n"
        f"The event has been recorded in the audit trail.  "
        f"In a production deployment this would also be published to the "
        f"event bus for automatic triage."
    )


# ===================================================================
# Gradio UI assembly
# ===================================================================

_INCIDENT_HEADERS = ["Incident ID", "Service", "Severity", "Status", "Detected At"]
_ACTIVITY_HEADERS = ["Timestamp", "Agent", "Action", "Incident ID", "Rationale"]
_DEPENDENCY_HEADERS = ["Service", "Upstream", "Downstream", "Blast Radius"]

with gr.Blocks(
    title="ObserveAI Dashboard",
) as demo:

    gr.Markdown("# 🔍 ObserveAI — Enterprise Observability Dashboard")

    with gr.Tabs():
        # ── Tab 1: Live Incidents ──────────────────────────────────
        with gr.TabItem("Live Incidents"):
            gr.Markdown("### 🚨 Recent Incidents")
            incidents_table = gr.Dataframe(
                headers=_INCIDENT_HEADERS,
                value=_refresh_incidents,
                interactive=False,
                wrap=True,
            )
            incidents_refresh_btn = gr.Button("🔄 Refresh", variant="primary")
            incidents_refresh_btn.click(
                fn=_refresh_incidents,
                outputs=incidents_table,
            )

        # ── Tab 2: Agent Activity ──────────────────────────────────
        with gr.TabItem("Agent Activity"):
            gr.Markdown("### 🤖 Audit Trail — Agent Actions")
            activity_table = gr.Dataframe(
                headers=_ACTIVITY_HEADERS,
                value=_refresh_agent_activity,
                interactive=False,
                wrap=True,
            )
            activity_refresh_btn = gr.Button("🔄 Refresh", variant="primary")
            activity_refresh_btn.click(
                fn=_refresh_agent_activity,
                outputs=activity_table,
            )

        # ── Tab 3: Service Dependency Map ──────────────────────────
        with gr.TabItem("Service Dependency Map"):
            gr.Markdown("### 🗺️ Service Topology & Blast Radius")
            dep_mermaid = gr.Markdown(
                value=_build_mermaid_diagram,
            )
            gr.Markdown("### 📊 Service Details")
            dep_table = gr.Dataframe(
                headers=_DEPENDENCY_HEADERS,
                value=_build_dependency_table,
                interactive=False,
                wrap=True,
            )
            dep_refresh_btn = gr.Button("🔄 Refresh Topology", variant="primary")
            dep_refresh_btn.click(
                fn=_refresh_topology,
                outputs=[dep_mermaid, dep_table],
            )

        # ── Tab 4: System Status ──────────────────────────────────
        with gr.TabItem("System Status"):
            status_md = gr.Markdown(value=_get_system_status)
            status_refresh_btn = gr.Button("🔄 Refresh", variant="secondary")
            status_refresh_btn.click(
                fn=_get_system_status,
                outputs=status_md,
            )

        # ── Tab 5: Manual Incident Injection ───────────────────────
        with gr.TabItem("Manual Incident Injection"):
            gr.Markdown("### 💉 Inject a Synthetic Incident")
            with gr.Row():
                svc_input = gr.Textbox(
                    label="Service Name",
                    placeholder="e.g. payment-service",
                )
                err_input = gr.Textbox(
                    label="Error Message",
                    placeholder="e.g. Connection refused on port 5432",
                )
                sev_input = gr.Dropdown(
                    label="Severity",
                    choices=["P1", "P2", "P3", "P4"],
                    value="P3",
                )
            submit_btn = gr.Button("🚀 Submit Incident", variant="primary")
            inject_output = gr.Markdown()
            submit_btn.click(
                fn=_inject_incident,
                inputs=[svc_input, err_input, sev_input],
                outputs=inject_output,
            )


# ---------------------------------------------------------------------------
# Launch helper
# ---------------------------------------------------------------------------

def launch_dashboard(share: bool = False) -> None:
    """Start the Gradio server."""
    logger.info("Launching ObserveAI dashboard on 0.0.0.0:7860 (share=%s)", share)
    demo.launch(
        server_name="0.0.0.0",
        server_port=7860,
        share=share,
        theme=gr.themes.Soft(),
    )


if __name__ == "__main__":
    launch_dashboard()
