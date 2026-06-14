# ObserveAI

An autonomous, multi-agent observability intelligence system designed to monitor, analyze, diagnose, and remediate failures across large-scale distributed microservices architectures. 

ObserveAI acts as a robotic Site Reliability Engineer (SRE). It ingests system logs in real-time, isolates anomalies, performs AI-driven root cause analysis, and securely executes automated fixes directly against your infrastructure.

---

## 🛑 Problem Statement Solved

In modern microservice architectures, an error in one service can cascade across dozens of interconnected dependencies, triggering avalanches of alerts. 

When a critical failure occurs at 3 AM:
1. **Alert Fatigue**: Human engineers must sift through thousands of noisy logs to find the true origin of the crash.
2. **High MTTR (Mean Time To Resolution)**: Context-switching between dashboards, logs, and runbooks takes precious minutes, directly impacting revenue and customer trust.
3. **Lost Knowledge**: Once a fix is applied, the exact methodology is rarely documented properly, leading to repeated manual work when the same outage happens months later.

**ObserveAI solves this by completely automating the incident response lifecycle.**
It drastically reduces MTTD (Mean Time To Detection) and MTTR by automatically triaging noise, cross-referencing historical logs, querying a Vector database of past solutions, and directly restarting or scaling failing infrastructure within seconds.

---

## 🚀 How to Setup (Using `uv`)

This project uses `uv`—an extremely fast Python package and project manager written in Rust.

### Prerequisites
- Python 3.10+
- [uv installed](https://docs.astral.sh/uv/getting-started/installation/) (`curl -LsSf https://astral.sh/uv/install.sh | sh`)
- Docker (optional, but recommended for full stack)

### Local Setup
1. **Clone the repository and enter the directory**:
   ```bash
   git clone <repo-url>
   cd AI_System_service_observablity
   ```

2. **Create a virtual environment and install dependencies**:
   ```bash
   # uv will automatically create a .venv and sync the requirements
   uv venv
   uv pip install -r requirements.txt
   ```

3. **Activate the environment**:
   - **Linux/macOS**: `source .venv/bin/activate`
   - **Windows**: `.venv\Scripts\activate`

4. **Run the integration test**:
   ```bash
   python tests/test_pipeline.py
   ```
   *You should see the agents successfully route a mocked critical failure, scrub PII, query the RAG database, and propose a fix.*

---

## 🔌 How to Use & Integrate into Any Project

ObserveAI is **architecture-agnostic**. It operates out-of-band as a centralized daemon, meaning it doesn't matter if your application is a legacy monolith, event-driven, or running on a service mesh. 

To integrate ObserveAI into your real-world environment, you only need to update the **Adapters**.

### 1. The Log Input (`src/observeai/adapters/logs.py`)
Currently, this adapter simulates a log stream. To use it in your company, update the `_poll_logs` and `fetch_historical_logs` methods to connect to your centralized logging platform:
- Pull from **Kafka** by importing `confluent-kafka` and subscribing to your log topic.
- Pull from **Elasticsearch / Datadog / Splunk** using their respective REST APIs.

### 2. The Infrastructure Output (`src/observeai/adapters/infrastructure.py`)
This gives ObserveAI the "hands" to fix issues.
- It uses the standard Python `kubernetes` client. 
- Ensure your pod is running with a Kubernetes `ServiceAccount` that has the correct RBAC permissions (e.g., `pods/delete`, `deployments/scale`).
- **Safety First**: It defaults to `dry_run=True`. Disable this flag only when you trust the AI's RCAReports in your staging environment.

### 3. The Notification Output (`src/observeai/adapters/notifications.py`)
- Paste your company's Slack/PagerDuty webhook URL here.

### Deployment
Once your adapters are wired up, ObserveAI runs as a headless background daemon:
```bash
# Using Docker Compose
docker-compose up --build -d
```

---

## 🛡️ Important Details & Documentation

### Multi-Agent Architecture
ObserveAI uses an asynchronous Event Bus (`asyncio.Queue`) rather than heavy state-graph frameworks (like LangChain or LangGraph). This ensures it remains lightweight, blazingly fast, and heavily decoupled.
1. **Triage Agent**: Ingests logs, drops noise, and structures anomalies.
2. **Orchestrator**: The central router. Controls the flow of incident state.
3. **RCA Agent**: Analyzes 24-hour historical logs and past incidents to find the root cause.
4. **Auto-Fix Agent**: Executes permitted commands via the Infrastructure adapter.
5. **Notification Agent**: Alerts human engineers if the AI is unauthorized or unable to fix the issue.

### Advanced Security Guardrails (PII Scrubber)
All logs pass through `src/observeai/core/scrubber.py` before hitting external LLM APIs. The scrubber utilizes Regex to forcefully mask:
- Emails (`[REDACTED_EMAIL]`)
- IPv4 Addresses (`[REDACTED_IPV4]`)
- Credit Cards (`[REDACTED_CREDIT_CARD]`)
- API Keys / Secrets (`[REDACTED_SECRET]`)

### RAG Knowledge Base (ChromaDB)
`src/observeai/adapters/rag.py` utilizes a local `ChromaDB` vector database. 
Every time an incident is successfully resolved, its signature and fix are embedded into the database. When a new incident occurs, the RCA Agent performs a similarity search to inject proven, historical runbooks into its context window, allowing ObserveAI to continuously "learn" from past outages.

### Telemetry & Monitoring
The main daemon automatically exposes a **Prometheus HTTP Server** on port `8000`. You can point your Grafana instances to `http://localhost:8000/metrics` to monitor the speed, success rates, and token consumption of the AI agents themselves.
