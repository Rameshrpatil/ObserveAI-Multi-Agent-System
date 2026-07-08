import argparse
import asyncio
import logging
from prometheus_client import start_http_server
from observeai.core.config import load_config
from observeai.core.event_bus_factory import create_event_bus
from observeai.adapters.active_monitor import ActiveMonitorAdapter
from observeai.agents.orchestrator import OrchestratorAgent
from observeai.agents.triage import TriageAgent
from observeai.agents.rca import RCAAgent
from observeai.agents.auto_fix import AutoFixAgent
from observeai.agents.notification import NotificationAgent
from observeai.adapters.logs import LogSourceAdapter
from observeai.adapters.webhook_server import WebhookServer
from observeai.core.dependency_graph import ServiceDependencyGraph

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

async def run_daemon():
    config = load_config()
    bus_backend = config.get("event_bus", {}).get("backend", "asyncio")
    event_bus = create_event_bus(bus_backend)
    
    # Shared dependency graph tracking topology discovered from live traces
    # Saved to file so the dashboard can read it
    dep_graph = ServiceDependencyGraph(persistence_path="audit_logs/topology.json")
    
    # Initialize Core Agents — pass shared dep_graph to agents that need it
    orchestrator = OrchestratorAgent(event_bus)
    triage = TriageAgent(event_bus)
    log_source = LogSourceAdapter(event_bus)
    rca = RCAAgent(event_bus, log_source, dep_graph=dep_graph)
    auto_fix = AutoFixAgent(event_bus, dep_graph=dep_graph)
    notification = NotificationAgent(event_bus)
    
    # Register all subscriptions BEFORE starting the bus
    await orchestrator.setup_subscriptions()
    await triage.setup_subscriptions()
    await rca.setup_subscriptions()
    await auto_fix.setup_subscriptions()
    await notification.setup_subscriptions()
    
    # Initialize Active Monitor if enabled
    active_monitor = None
    monitor_config = config.get("active_monitoring", {})
    if monitor_config.get("enabled", False):
        active_monitor = ActiveMonitorAdapter(event_bus, monitor_config)
        await active_monitor.start()

    # Start the OTLP ingress server
    # Use port from config (default 4319) to avoid conflict with Docker's
    # port-mapping of the OTel Collector container on host port 4318
    from observeai.adapters.otel_collector import OTelCollectorAdapter
    otlp_port = config.get("ingestion", {}).get("otlp_http_port", 4319)
    otel_collector = OTelCollectorAdapter(event_bus, dep_graph=dep_graph, port=otlp_port)
    await otel_collector.start()

    # Start the Webhook ingress server for external alert sources
    webhook = WebhookServer(event_bus)
    await webhook.start()

    # ── CRITICAL: Start the EventBus processing loop ──────────────
    # Without this, messages are queued but callbacks are never invoked!
    await event_bus.start()
    logger.info("EventBus processing loop started for all topics")

    try:
        # Keep daemon alive
        while True:
            await asyncio.sleep(3600)
    except asyncio.CancelledError:
        if active_monitor:
            await active_monitor.stop()
        await otel_collector.stop()
        await event_bus.stop()

def main():
    parser = argparse.ArgumentParser(description="ObserveAI - Multi-Agent AI Observability System")
    parser.add_argument("--start", action="store_true", help="Start the Orchestrator daemon")
    parser.add_argument("--metrics-port", type=int, default=8000, help="Port for Prometheus metrics")
    
    args = parser.parse_args()
    
    if args.start:
        print(f"Starting Prometheus metrics server on port {args.metrics_port}...")
        start_http_server(args.metrics_port)
        print("Starting ObserveAI daemon with Active Monitoring...")
        asyncio.run(run_daemon())
    else:
        parser.print_help()

if __name__ == "__main__":
    main()

