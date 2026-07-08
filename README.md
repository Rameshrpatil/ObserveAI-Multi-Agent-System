# ObserveAI - Multi-Agent System

An autonomous, multi-agent observability intelligence system designed to monitor, analyze, diagnose, and remediate failures across large-scale distributed microservices architectures.

ObserveAI acts as a robotic Site Reliability Engineer (SRE). It ingests system logs and traces in real-time via OpenTelemetry, isolates anomalies, performs AI-driven root cause analysis, and securely executes automated fixes directly against your infrastructure (Docker/Kubernetes).

---

## 🛑 The Problem

In modern microservice architectures, an error in one service can cascade across dozens of interconnected dependencies, triggering avalanches of alerts.

When a critical failure occurs:
1. **Alert Fatigue**: Engineers must sift through thousands of noisy logs to find the true origin of the crash.
2. **High MTTR (Mean Time To Resolution)**: Context-switching between dashboards, logs, and runbooks takes precious minutes, directly impacting revenue and customer trust.
3. **Lost Knowledge**: Once a fix is applied, the exact methodology is rarely documented properly, leading to repeated manual work when the same outage happens months later.

**ObserveAI solves this by completely automating the incident response lifecycle.**
It drastically reduces MTTD (Mean Time To Detection) and MTTR by automatically triaging noise, cross-referencing historical logs, querying a vector database of past solutions, and directly restarting or scaling failing infrastructure within seconds.

---

## 🌟 Key Features

- **OpenTelemetry Native**: Listens for standard OTLP JSON/Protobuf traces and logs out-of-the-box (Port 4319).
- **Dynamic Topology Mapping**: Automatically discovers your architecture and service dependencies by analyzing span parent/child relationships. No manual graph configuration required.
- **AI-Powered Triaging & RCA**: Utilizes LLMs (Claude, Gemini, OpenAI) to evaluate stack traces, determine blast radius, and formulate root causes.
- **Autonomous Remediation**: Safely executes infrastructure fixes (e.g., container restarts, scale-ups) based on AI confidence, shielded by strict safety gates (Circuit Breakers & Blast Radius Limits).
- **RAG Knowledge Base**: Uses ChromaDB to search past incident resolutions, getting smarter over time.
- **Gradio Command Center**: A real-time dashboard to visualize dynamic topology, live incidents, agent actions, and system health.

---

## 📁 Project Structure

```text
observeai/
├── config/
│   ├── observeai.config.yaml            # Main application configuration
│   └── service_ownership.yaml           # Service → team → Slack channel mapping
│
├── deploy/
│   ├── docker/
│   │   ├── Dockerfile                   # Production container image
│   │   └── docker-compose.yml           # Full-stack orchestration
│   └── k8s/
│       └── observeai.yaml               # K8s Deployment + Service + RBAC
│
├── src/observeai/
│   ├── core/                            # ⚙️ Engine Layer
│   │   ├── config.py                    # Pydantic settings loader
│   │   ├── schemas.py                   # TriageReport & RCAReport data models
│   │   ├── event_bus.py                 # Async pub/sub message bus
│   │   ├── llm_adapter.py               # Rate-limited, provider-agnostic LLM
│   │   ├── scrubber.py                  # PII/secret redaction middleware
│   │   ├── dedup_engine.py              # Sliding-window incident deduplication
│   │   ├── dependency_graph.py          # Dynamic service topology graph
│   │   ├── safety.py                    # Circuit breaker + rate limiter + blast radius
│   │   ├── audit.py                     # Immutable append-only audit trail
│   │   ├── worker_pool.py               # Horizontal scaling worker pools
│   │   └── incident_store.py            # Persistent incident state (memory/postgres)
│   │
│   ├── agents/                          # 🧠 Intelligence Layer
│   │   ├── base.py                      # Abstract agent interface
│   │   ├── orchestrator.py              # Central routing & state
│   │   ├── triage.py                    # Dedup + scrub + LLM anomaly detection
│   │   ├── rca.py                       # History + RAG + dep graph + LLM analysis
│   │   ├── auto_fix.py                  # Circuit breaker + blast radius + K8s fix
│   │   └── notification.py              # Slack alerting & escalation
│   │
│   ├── adapters/                        # 🤝 Integration Layer
│   │   ├── otel_collector.py            # OTLP receiver (logs + traces)
│   │   ├── webhook_server.py            # Datadog/PagerDuty/Grafana webhook API
│   │   ├── docker_infrastructure.py     # Docker interactions
│   │   ├── active_monitor.py            # Polling health checker
│   │   ├── notifications.py             # Slack webhook adapter
│   │   └── rag.py                       # ChromaDB vector knowledge base
│   │
│   ├── ui/                              # 🖥️ Dashboard Layer
│   │   └── dashboard.py                 # Gradio real-time monitoring dashboard
│   │
│   └── cli/
│       └── main.py                      # CLI entry point + Prometheus server
│
├── tests/
│   ├── unit/                            # Unit tests
│   └── integration/                     # End-to-end pipeline test
│       └── test_pipeline.py
│
├── .env.example                         # Environment variable template
├── requirements.txt                     # Python dependencies
└── README.md                            # Project documentation
```

---

## 🛡️ Architecture & Core Components

ObserveAI runs on a highly decoupled event-driven architecture using an asynchronous `EventBus`.

1. **Ingress Layer**: 
   - OpenTelemetry Collector parses standard traces.
   - Webhook server accepts external alerts.
   - Active Monitor pings configured endpoints.
2. **Triage Agent**: Consumes raw logs, deduplicates spammy errors, and consults the LLM to determine severity (P1-P4).
3. **Orchestrator Agent**: Routes incidents based on severity and rules.
4. **RCA (Root Cause Analysis) Agent**: Analyzes stack traces, queries the RAG Knowledge Base, maps the "blast radius" via the `ServiceDependencyGraph`, and suggests a fix type.
5. **Auto-Fix Agent**: Validates safety gates. If safe, automatically executes the remediation via the Infrastructure Adapter.
6. **Notification Agent**: Escalates severe or un-fixable issues to humans via Slack webhooks.

### Advanced Security Guardrails (PII Scrubber)
All logs pass through `src/observeai/core/scrubber.py` before hitting external LLM APIs. The scrubber utilizes Regex to forcefully mask:
- Emails (`[REDACTED_EMAIL]`)
- IPv4 Addresses (`[REDACTED_IPV4]`)
- API Keys / Secrets (`[REDACTED_SECRET]`)

---

## 🚀 Getting Started

### 1. Prerequisites
- Python 3.10+
- OpenTelemetry instrumentation in your target services
- API keys for your preferred LLM (Gemini, OpenAI, or Anthropic)

### 2. Installation
Clone the repository and install the dependencies:
```bash
git clone https://github.com/your-org/observeai.git
cd observeai
pip install -r requirements.txt
```

### 3. Configuration
Copy the environment template and configure your API keys:
```bash
cp .env.example .env
# Edit .env with your LLM API keys
```
Customize behavior in `config/observeai.config.yaml` (e.g., enable Active Monitoring, specify Kubernetes contexts, or configure RAG).

### 4. Running the System
The platform requires two separate processes: the core backend daemon and the frontend web UI.

**Start the Core Daemon (Backend):**
```bash
# Starts the EventBus, Agent Worker Pools, OTel Collector, and Webhook Server
python src/observeai/cli/main.py --start
```

**Start the Dashboard (Frontend):**
```bash
# Launches the Gradio web interface on port 7860
python -m observeai.ui.dashboard
```

### 5. Send Telemetry
Configure your microservices to point their OTLP exporters to `http://localhost:4319/v1/traces` and `http://localhost:4319/v1/logs`. 

Navigate to `http://localhost:7860` to view the live dashboard and topology map as traffic flows in!

---

## 🤝 Contributing
Contributions are welcome! Please ensure all pull requests pass the test suite and conform to the project structure.

## 📄 License
This project is licensed under the MIT License - see the LICENSE file for details.
