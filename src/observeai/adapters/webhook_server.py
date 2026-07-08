"""
Webhook Ingestion API.

Runs an aiohttp HTTP server that accepts incoming alerts from external
monitoring tools (Datadog, PagerDuty, Grafana Alertmanager, or any generic
source), normalizes them into ObserveAI's internal format, and publishes
the results to the EventBus under the ``raw_logs`` topic.
"""

import logging
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from aiohttp import web

from observeai.core.event_bus import EventBus

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Severity mapping helpers
# ---------------------------------------------------------------------------

_DATADOG_SEVERITY_MAP: Dict[str, str] = {
    "critical": "P1",
    "error": "P1",
    "warning": "P2",
    "warn": "P2",
    "info": "P3",
    "ok": "P4",
    "success": "P4",
}

_PAGERDUTY_SEVERITY_MAP: Dict[str, str] = {
    "critical": "P1",
    "error": "P1",
    "warning": "P2",
    "info": "P3",
    "acknowledged": "P3",
    "resolved": "P4",
}

_GRAFANA_SEVERITY_MAP: Dict[str, str] = {
    "critical": "P1",
    "error": "P1",
    "high": "P1",
    "warning": "P2",
    "info": "P3",
    "none": "P4",
    "ok": "P4",
    "resolved": "P4",
    "normal": "P4",
}

_GENERIC_SEVERITY_MAP: Dict[str, str] = {
    "critical": "P1",
    "error": "P1",
    "high": "P1",
    "warning": "P2",
    "warn": "P2",
    "medium": "P2",
    "info": "P3",
    "low": "P3",
    "ok": "P4",
    "none": "P4",
}


def _map_severity(raw: str, mapping: Dict[str, str]) -> str:
    """Normalize a free-form severity string to P1–P4."""
    return mapping.get(raw.lower().strip(), "P3")


class WebhookServer:
    """HTTP server for ingesting alerts from external monitoring tools.

    Exposes provider-specific and generic ingestion endpoints, normalizes
    each payload, and publishes the result to the :class:`EventBus`.

    Parameters
    ----------
    event_bus:
        The shared EventBus instance used for publishing normalised alerts.
    host:
        Network interface to bind to.  Defaults to ``"0.0.0.0"``.
    port:
        TCP port the HTTP server listens on.  Defaults to ``9090``.
    auth_token:
        Optional Bearer token.  When set, every request must include
        ``Authorization: Bearer <token>`` or receive a ``401`` response.
    """

    def __init__(
        self,
        event_bus: EventBus,
        host: str = "0.0.0.0",
        port: int = 9090,
        auth_token: Optional[str] = None,
    ) -> None:
        self.event_bus = event_bus
        self.host = host
        self.port = port
        self.auth_token = auth_token

        self._app: Optional[web.Application] = None
        self._runner: Optional[web.AppRunner] = None
        self._site: Optional[web.TCPSite] = None
        self._start_time: Optional[datetime] = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Create the aiohttp application, register routes, and start serving."""
        self._app = web.Application(middlewares=[self._auth_middleware])
        self._register_routes()

        self._runner = web.AppRunner(self._app)
        await self._runner.setup()

        self._site = web.TCPSite(self._runner, self.host, self.port)
        await self._site.start()

        self._start_time = datetime.now(timezone.utc)
        logger.info(
            "WebhookServer listening on http://%s:%s",
            self.host,
            self.port,
        )

    async def stop(self) -> None:
        """Gracefully shut down the HTTP server."""
        if self._runner is not None:
            await self._runner.cleanup()
            logger.info("WebhookServer stopped")

    # ------------------------------------------------------------------
    # Route registration
    # ------------------------------------------------------------------

    def _register_routes(self) -> None:
        """Wire all endpoint handlers to the application router."""
        router = self._app.router
        router.add_get("/api/v1/health", self._handle_health)
        router.add_post("/api/v1/ingest", self._handle_generic_ingest)
        router.add_post("/api/v1/ingest/datadog", self._handle_datadog_ingest)
        router.add_post("/api/v1/ingest/pagerduty", self._handle_pagerduty_ingest)
        router.add_post("/api/v1/ingest/grafana", self._handle_grafana_ingest)

    # ------------------------------------------------------------------
    # Middleware — bearer-token auth
    # ------------------------------------------------------------------

    @web.middleware
    async def _auth_middleware(
        self,
        request: web.Request,
        handler,
    ) -> web.StreamResponse:
        """Reject requests that lack a valid Bearer token (when configured)."""
        if self.auth_token is not None:
            auth_header = request.headers.get("Authorization", "")
            if auth_header != f"Bearer {self.auth_token}":
                logger.warning(
                    "Unauthorized request to %s from %s",
                    request.path,
                    request.remote,
                )
                return web.json_response(
                    {"error": "Unauthorized"},
                    status=401,
                )
        return await handler(request)

    # ------------------------------------------------------------------
    # Health endpoint
    # ------------------------------------------------------------------

    async def _handle_health(self, request: web.Request) -> web.Response:
        """``GET /api/v1/health`` — simple liveness probe."""
        uptime = 0.0
        if self._start_time is not None:
            delta = datetime.now(timezone.utc) - self._start_time
            uptime = delta.total_seconds()

        return web.json_response({"status": "ok", "uptime_seconds": round(uptime, 2)})

    # ------------------------------------------------------------------
    # Generic ingestion
    # ------------------------------------------------------------------

    async def _handle_generic_ingest(self, request: web.Request) -> web.Response:
        """``POST /api/v1/ingest`` — accept a free-form alert payload."""
        payload = await self._read_json(request)
        if payload is None:
            return self._bad_request("Invalid or missing JSON payload")

        source = payload.get("source", "unknown")
        service = payload.get("service", "unknown")
        raw_severity = payload.get("severity", "info")
        message = payload.get("message", "")
        timestamp = payload.get("timestamp", datetime.now(timezone.utc).isoformat())

        severity = _map_severity(raw_severity, _GENERIC_SEVERITY_MAP)

        normalized = self._build_normalized(source, service, severity, message, timestamp)
        await self._publish(normalized)

        logger.info("Ingested generic alert from source=%s service=%s", source, service)
        return web.json_response({"status": "accepted", "source": source})

    # ------------------------------------------------------------------
    # Datadog ingestion
    # ------------------------------------------------------------------

    async def _handle_datadog_ingest(self, request: web.Request) -> web.Response:
        """``POST /api/v1/ingest/datadog`` — Datadog webhook normalization.

        Expected Datadog webhook body (subset)::

            {
                "alert_type": "error",
                "hostname": "payment-service-abc123",
                "title": "CPU usage too high",
                "text": "Pod payment-service is using 98% CPU",
                "date": 1718000000,
                "tags": "service:payment-service,env:prod",
                ...
            }
        """
        payload = await self._read_json(request)
        if payload is None:
            return self._bad_request("Invalid or missing JSON payload")

        try:
            service = self._extract_datadog_service(payload)
            raw_severity = payload.get("alert_type", payload.get("priority", "info"))
            message = payload.get("title", payload.get("text", ""))
            timestamp = self._extract_datadog_timestamp(payload)
            severity = _map_severity(str(raw_severity), _DATADOG_SEVERITY_MAP)
        except Exception:
            logger.exception("Failed to parse Datadog payload")
            return self._bad_request("Malformed Datadog payload")

        normalized = self._build_normalized("datadog", service, severity, message, timestamp)
        await self._publish(normalized)

        logger.info("Ingested Datadog alert: service=%s severity=%s", service, severity)
        return web.json_response({"status": "accepted", "source": "datadog"})

    # ------------------------------------------------------------------
    # PagerDuty ingestion
    # ------------------------------------------------------------------

    async def _handle_pagerduty_ingest(self, request: web.Request) -> web.Response:
        """``POST /api/v1/ingest/pagerduty`` — PagerDuty webhook normalization.

        Expected PagerDuty V2 webhook body (subset)::

            {
                "event": {
                    "event_type": "incident.triggered",
                    "data": {
                        "title": "Disk full on db-primary",
                        "service": {"name": "database-service"},
                        "urgency": "high",
                        "created_at": "2026-06-18T10:00:00Z"
                    }
                }
            }
        """
        payload = await self._read_json(request)
        if payload is None:
            return self._bad_request("Invalid or missing JSON payload")

        try:
            event = payload.get("event", payload)
            data = event.get("data", event)

            service_obj = data.get("service", {})
            if isinstance(service_obj, dict):
                service = service_obj.get("name", "unknown")
            else:
                service = str(service_obj)

            raw_severity = data.get("urgency", data.get("severity", "info"))
            message = data.get("title", data.get("description", ""))
            timestamp = data.get("created_at", datetime.now(timezone.utc).isoformat())
            severity = _map_severity(str(raw_severity), _PAGERDUTY_SEVERITY_MAP)
        except Exception:
            logger.exception("Failed to parse PagerDuty payload")
            return self._bad_request("Malformed PagerDuty payload")

        normalized = self._build_normalized("pagerduty", service, severity, message, timestamp)
        await self._publish(normalized)

        logger.info("Ingested PagerDuty alert: service=%s severity=%s", service, severity)
        return web.json_response({"status": "accepted", "source": "pagerduty"})

    # ------------------------------------------------------------------
    # Grafana Alertmanager ingestion
    # ------------------------------------------------------------------

    async def _handle_grafana_ingest(self, request: web.Request) -> web.Response:
        """``POST /api/v1/ingest/grafana`` — Grafana Alertmanager normalization.

        Expected Grafana Alertmanager webhook body (subset)::

            {
                "status": "firing",
                "alerts": [
                    {
                        "status": "firing",
                        "labels": {
                            "alertname": "HighMemoryUsage",
                            "service": "auth-service",
                            "severity": "critical"
                        },
                        "annotations": {
                            "summary": "Memory usage above 90%"
                        },
                        "startsAt": "2026-06-18T10:00:00Z"
                    }
                ]
            }
        """
        payload = await self._read_json(request)
        if payload is None:
            return self._bad_request("Invalid or missing JSON payload")

        alerts = payload.get("alerts", [])
        if not isinstance(alerts, list):
            return self._bad_request("Expected 'alerts' to be a list")

        accepted = 0
        for alert in alerts:
            try:
                labels = alert.get("labels", {})
                annotations = alert.get("annotations", {})

                service = labels.get("service", labels.get("job", "unknown"))
                raw_severity = labels.get("severity", alert.get("status", "info"))
                message = annotations.get(
                    "summary",
                    annotations.get("description", labels.get("alertname", "")),
                )
                timestamp = alert.get("startsAt", datetime.now(timezone.utc).isoformat())
                severity = _map_severity(str(raw_severity), _GRAFANA_SEVERITY_MAP)

                normalized = self._build_normalized("grafana", service, severity, message, timestamp)
                await self._publish(normalized)
                accepted += 1
            except Exception:
                logger.exception("Failed to parse a Grafana alert entry — skipping")

        logger.info("Ingested %d Grafana alert(s)", accepted)
        return web.json_response({"status": "accepted", "source": "grafana", "accepted": accepted})

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _build_normalized(
        source: str,
        service: str,
        severity: str,
        message: str,
        timestamp: str,
    ) -> Dict[str, Any]:
        """Construct the common normalized alert dict."""
        return {
            "source": source,
            "service": service,
            "severity": severity,
            "message": message,
            "timestamp": timestamp,
        }

    async def _publish(self, normalized: Dict[str, Any]) -> None:
        """Format the normalized alert as a log string and publish to the bus."""
        log_line = (
            f"{normalized['severity']} [{normalized['service']}] "
            f"[webhook:{normalized['source']}] {normalized['message']}"
        )
        await self.event_bus.publish("raw_logs", {"logs": [log_line]})
        logger.debug("Published webhook alert to raw_logs: %s", log_line)

    async def _read_json(self, request: web.Request) -> Optional[Dict[str, Any]]:
        """Safely attempt to parse the request body as JSON."""
        try:
            return await request.json()
        except Exception:
            logger.warning(
                "Malformed JSON in %s request to %s",
                request.method,
                request.path,
            )
            return None

    @staticmethod
    def _bad_request(detail: str) -> web.Response:
        """Return a 400 JSON error response."""
        return web.json_response({"error": detail}, status=400)

    @staticmethod
    def _extract_datadog_service(payload: Dict[str, Any]) -> str:
        """Extract the service name from a Datadog webhook payload.

        Tries, in order:
        1. A ``service:`` tag in the comma-separated ``tags`` string.
        2. The ``hostname`` field (often ``<service>-<pod_id>``).
        3. Falls back to ``"unknown"``.
        """
        tags_raw = payload.get("tags", "")
        if isinstance(tags_raw, str):
            for tag in tags_raw.split(","):
                tag = tag.strip()
                if tag.startswith("service:"):
                    return tag.split(":", 1)[1]
        elif isinstance(tags_raw, list):
            for tag in tags_raw:
                if isinstance(tag, str) and tag.startswith("service:"):
                    return tag.split(":", 1)[1]

        hostname = payload.get("hostname", "")
        if hostname:
            return str(hostname)

        return "unknown"

    @staticmethod
    def _extract_datadog_timestamp(payload: Dict[str, Any]) -> str:
        """Convert Datadog's epoch ``date`` field to an ISO-8601 string."""
        epoch = payload.get("date")
        if epoch is not None:
            try:
                return datetime.fromtimestamp(int(epoch), tz=timezone.utc).isoformat()
            except (ValueError, TypeError, OSError):
                pass

        last_updated = payload.get("last_updated")
        if last_updated is not None:
            try:
                return datetime.fromtimestamp(int(last_updated), tz=timezone.utc).isoformat()
            except (ValueError, TypeError, OSError):
                pass

        return datetime.now(timezone.utc).isoformat()
