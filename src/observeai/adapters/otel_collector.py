"""
OpenTelemetry Collector Adapter.

Runs an aiohttp HTTP server that accepts OTLP JSON payloads for both logs
(POST /v1/logs) and traces (POST /v1/traces), normalizes them, and publishes
batches to the EventBus.  Trace data is also used to dynamically build the
service dependency graph.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Dict, List, Optional, TYPE_CHECKING

from aiohttp import web

from observeai.core.event_bus import EventBus

if TYPE_CHECKING:
    from observeai.core.dependency_graph import ServiceDependencyGraph

logger = logging.getLogger(__name__)


class OTelCollectorAdapter:
    """HTTP receiver compatible with the OpenTelemetry OTLP/JSON export format.

    Endpoints
    ---------
    ``POST /v1/logs``   – accepts ``resourceLogs`` payloads and publishes to
    the ``raw_logs`` EventBus topic.

    ``POST /v1/traces`` – accepts ``resourceSpans`` payloads, updates the
    :class:`ServiceDependencyGraph`, and publishes to the ``traces`` topic.

    Parameters
    ----------
    event_bus:
        The shared EventBus instance used for publishing normalised data.
    dep_graph:
        Optional :class:`ServiceDependencyGraph` instance.  When provided,
        trace data is used to dynamically update service-to-service edges.
    host:
        Network interface to bind to.  Defaults to ``"0.0.0.0"``.
    port:
        TCP port the HTTP server listens on.  Defaults to ``4318``
        (the standard OTLP HTTP port).
    """

    def __init__(
        self,
        event_bus: EventBus,
        dep_graph: Optional["ServiceDependencyGraph"] = None,
        host: str = "0.0.0.0",
        port: int = 4318,
    ) -> None:
        self.event_bus = event_bus
        self.dep_graph = dep_graph
        self.host = host
        self.port = port

        self._app: Optional[web.Application] = None
        self._runner: Optional[web.AppRunner] = None
        self._site: Optional[web.TCPSite] = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Create the aiohttp application, register routes, and start serving."""
        self._app = web.Application()
        self._app.router.add_post("/v1/logs", self._handle_logs)
        self._app.router.add_post("/v1/traces", self._handle_traces)

        self._runner = web.AppRunner(self._app)
        await self._runner.setup()

        self._site = web.TCPSite(self._runner, self.host, self.port)
        await self._site.start()
        logger.info(
            "OTel Collector Adapter listening on http://%s:%s [/v1/logs, /v1/traces]",
            self.host,
            self.port,
        )

    async def stop(self) -> None:
        """Gracefully shut down the HTTP server."""
        if self._runner is not None:
            await self._runner.cleanup()
            logger.info("OTel Collector Adapter stopped")

    # ------------------------------------------------------------------
    # Request handler
    # ------------------------------------------------------------------

    async def _handle_logs(self, request: web.Request) -> web.Response:
        """Handle ``POST /v1/logs`` with OTLP JSON or Protobuf body."""
        try:
            payload = await self._parse_request_body(request)
        except Exception:
            logger.warning("Received malformed payload on /v1/logs — returning 400")
            return web.json_response({"error": "Invalid payload"}, status=400)

        try:
            normalised = self._parse_otlp_logs(payload)
        except Exception:
            logger.exception("Failed to parse OTLP log payload")
            return web.json_response(
                {"error": "Failed to parse OTLP log payload"},
                status=400,
            )

        if normalised:
            await self.event_bus.publish("raw_logs", {"logs": normalised})
            logger.info(
                "Published %d normalised log record(s) to raw_logs",
                len(normalised),
            )

        return web.json_response({"partialSuccess": {}})

    async def _handle_traces(self, request: web.Request) -> web.Response:
        """Handle ``POST /v1/traces`` with OTLP JSON or Protobuf body."""
        try:
            payload = await self._parse_request_body(request)
        except Exception:
            logger.warning("Received malformed payload on /v1/traces — returning 400")
            return web.json_response({"error": "Invalid payload"}, status=400)

        try:
            normalised = self._parse_otlp_traces(payload)
        except Exception:
            logger.exception("Failed to parse OTLP trace payload")
            return web.json_response(
                {"error": "Failed to parse OTLP trace payload"},
                status=400,
            )

        # Update the service dependency graph if available
        if normalised and self.dep_graph is not None:
            try:
                self.dep_graph.update_from_otel_traces(normalised)
            except Exception:
                logger.exception("Failed to update dependency graph from traces")

        # Publish trace data to the event bus for downstream consumers
        if normalised:
            await self.event_bus.publish("traces", {"spans": normalised})
            logger.info(
                "Published %d normalised span(s) to traces topic",
                len(normalised),
            )

        return web.json_response({"partialSuccess": {}})

    async def _parse_request_body(self, request: web.Request) -> Dict[str, Any]:
        """Parse the request body, handling both JSON and Protobuf content types.
        
        The official OpenTelemetry Collector sends Protobuf by default.
        We detect the content-type header and decode accordingly.
        """
        content_type = request.content_type or ""
        
        if "json" in content_type:
            return await request.json()
        
        if "protobuf" in content_type or "proto" in content_type:
            return await self._decode_protobuf(request)
        
        # Try JSON first (most common for direct SDK sends), fall back to protobuf
        raw_bytes = await request.read()
        try:
            import json
            return json.loads(raw_bytes)
        except (json.JSONDecodeError, UnicodeDecodeError):
            return self._decode_protobuf_bytes(raw_bytes, request.path)
    
    async def _decode_protobuf(self, request: web.Request) -> Dict[str, Any]:
        """Decode a protobuf request body using the opentelemetry-proto package."""
        raw_bytes = await request.read()
        return self._decode_protobuf_bytes(raw_bytes, request.path)
    
    def _decode_protobuf_bytes(self, raw_bytes: bytes, path: str) -> Dict[str, Any]:
        """Decode protobuf bytes to a dict using OTel proto definitions."""
        try:
            from google.protobuf.json_format import MessageToDict
            
            if "/v1/traces" in path:
                from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
                    ExportTraceServiceRequest,
                )
                pb_msg = ExportTraceServiceRequest()
                pb_msg.ParseFromString(raw_bytes)
                return MessageToDict(pb_msg, preserving_proto_field_name=True)
            else:
                from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import (
                    ExportLogsServiceRequest,
                )
                pb_msg = ExportLogsServiceRequest()
                pb_msg.ParseFromString(raw_bytes)
                return MessageToDict(pb_msg, preserving_proto_field_name=True)
        except ImportError:
            logger.error(
                "Received Protobuf payload but opentelemetry-proto is not installed. "
                "Install with: pip install opentelemetry-proto"
            )
            return {}
        except Exception as e:
            logger.error("Failed to decode protobuf payload: %s", e)
            return {}

    # ------------------------------------------------------------------
    # OTLP JSON parsing helpers
    # ------------------------------------------------------------------

    def _parse_otlp_logs(self, payload: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Walk the OTLP ``resourceLogs`` structure and return flat dicts.

        Expected structure::

            {
              "resourceLogs": [
                {
                  "resource": {
                    "attributes": [
                      {"key": "service.name", "value": {"stringValue": "..."}}
                    ]
                  },
                  "scopeLogs": [
                    {
                      "logRecords": [
                        {
                          "timeUnixNano": "...",
                          "severityText": "ERROR",
                          "body": {"stringValue": "Connection refused"},
                          "traceId": "...",
                          "spanId": "..."
                        }
                      ]
                    }
                  ]
                }
              ]
            }
        """
        records: List[Dict[str, Any]] = []

        # Handle both camelCase (JSON SDK) and snake_case (protobuf MessageToDict)
        for resource_log in payload.get("resourceLogs", payload.get("resource_logs", [])):
            service_name = self._extract_service_name(resource_log)

            for scope_log in resource_log.get("scopeLogs", resource_log.get("scope_logs", [])):
                for log_record in scope_log.get("logRecords", scope_log.get("log_records", [])):
                    normalised = self._normalise_record(log_record, service_name)
                    records.append(normalised)

        return records

    def _parse_otlp_traces(
        self,
        payload: Dict[str, Any],
    ) -> List[Dict[str, Any]]:
        """Walk the OTLP ``resourceSpans`` structure and return flat dicts.

        Expected structure::

            {
              "resourceSpans": [
                {
                  "resource": {
                    "attributes": [
                      {"key": "service.name", "value": {"stringValue": "..."}}
                    ]
                  },
                  "scopeSpans": [
                    {
                      "spans": [
                        {
                          "traceId": "...",
                          "spanId": "...",
                          "parentSpanId": "...",
                          "name": "..."
                        }
                      ]
                    }
                  ]
                }
              ]
            }
        """
        records: List[Dict[str, Any]] = []

        # Handle both camelCase (JSON SDK) and snake_case (protobuf MessageToDict)
        for resource_span in payload.get("resourceSpans", payload.get("resource_spans", [])):
            service_name = self._extract_service_name(resource_span)

            for scope_span in resource_span.get("scopeSpans", resource_span.get("scope_spans", [])):
                for span in scope_span.get("spans", []):
                    records.append(
                        {
                            "service": service_name,
                            "trace_id": span.get("traceId", span.get("trace_id", "")),
                            "span_id": span.get("spanId", span.get("span_id", "")),
                            "parent_span_id": span.get("parentSpanId", span.get("parent_span_id", "")),
                            "kind": span.get("kind", 0),  # 1=INTERNAL, 2=SERVER, 3=CLIENT, 4=PRODUCER, 5=CONSUMER
                            "name": span.get("name", ""),
                            "status": span.get("status", {}),
                            "attributes": span.get("attributes", []),
                            "events": span.get("events", [])
                        }
                    )
        
        for r in records:
            logger.debug(
                "PARSED SPAN: service=%s trace_id=%s span_id=%s parent_span_id=%s kind=%s",
                r['service'], r['trace_id'], r['span_id'], r['parent_span_id'], r['kind'],
            )

        return records

    @staticmethod
    def _extract_service_name(resource_entry: Dict[str, Any]) -> str:
        """Pull ``service.name`` from the resource attributes list.

        Works for both ``resourceLogs`` and ``resourceSpans`` entries since
        they share the same ``resource.attributes`` structure.
        """
        resource = resource_entry.get("resource", {})
        for attr in resource.get("attributes", []):
            if attr.get("key") == "service.name":
                value = attr.get("value", {})
                # Handle both camelCase and snake_case from protobuf
                return value.get("stringValue", value.get("string_value", "unknown"))
        return "unknown"

    @staticmethod
    def _normalise_record(
        record: Dict[str, Any],
        service_name: str,
    ) -> Dict[str, Any]:
        """Convert a single OTLP ``logRecord`` into a flat normalised dict."""
        body = record.get("body", {})
        if isinstance(body, dict):
            message = body.get("stringValue", body.get("string_value", ""))
        else:
            message = str(body)

        return {
            "service": service_name,
            "severity": record.get("severityText", record.get("severity_text", "UNKNOWN")),
            "message": message,
            "timestamp": record.get("timeUnixNano", record.get("time_unix_nano", "")),
            "trace_id": record.get("traceId", record.get("trace_id", "")),
            "span_id": record.get("spanId", record.get("span_id", "")),
        }
