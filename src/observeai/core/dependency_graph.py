"""
Service Dependency Graph for ObserveAI.

Maintains a directed graph of service-to-service call relationships and
provides traversal utilities used by the RCA Agent to understand blast
radius and failure propagation chains.
"""

import logging
import json
import os
import time
from collections import defaultdict, deque
from typing import Any

logger = logging.getLogger(__name__)

# Removed hardcoded default topology to support clean dynamic discovery.
_DEFAULT_TOPOLOGY: list[dict[str, str]] = []


class ServiceDependencyGraph:
    """Directed graph of service-to-service dependencies.

    Edges are stored in *both* directions so we can efficiently answer
    "who calls me?" (upstream) and "who do I call?" (downstream) queries.
    """

    def __init__(
        self,
        seed_topology: list[dict[str, str]] | None = None,
        auto_seed: bool = False,
        persistence_path: str | None = None,
        span_cache_ttl_seconds: int = 300,
    ) -> None:
        self.persistence_path = persistence_path
        # caller -> [callees]  (downstream edges)
        self._downstream: dict[str, list[str]] = defaultdict(list)
        # callee -> [callers]  (upstream / reverse edges)
        self._upstream: dict[str, list[str]] = defaultdict(list)

        # ── Persistent span cache for cross-request edge discovery ────
        # In OTLP, each service sends spans in separate HTTP requests.
        # A child span from service B has parent_span_id pointing to a
        # span from service A that arrived in a DIFFERENT request.
        # This cache accumulates span_id -> {service, trace_id, timestamp}
        # across multiple update_from_otel_traces() calls so cross-service
        # parent-child relationships can be resolved.
        self._span_cache: dict[str, dict] = {}  # span_id -> {service, trace_id, cached_at}
        self._span_cache_ttl = span_cache_ttl_seconds  # evict entries older than this

        if persistence_path and os.path.exists(persistence_path):
            self.load_from_persistence(persistence_path)
        elif seed_topology is not None:
            self.load_from_traces(seed_topology)
            if self.persistence_path:
                self.save_to_persistence()
        elif auto_seed:
            self._seed_default_topology()
            if self.persistence_path:
                self.save_to_persistence()

        logger.info(
            "ServiceDependencyGraph initialised with %d edges (auto_seed=%s)",
            sum(len(v) for v in self._downstream.values()),
            auto_seed,
        )

    # ------------------------------------------------------------------
    # Default topology
    # ------------------------------------------------------------------

    def _seed_default_topology(self) -> None:
        """Load the built-in default microservice topology."""
        self.load_from_traces(_DEFAULT_TOPOLOGY)
        logger.debug("Seeded default topology with %d edges", len(_DEFAULT_TOPOLOGY))

    # ------------------------------------------------------------------
    # Mutation
    # ------------------------------------------------------------------

    def add_edge(self, caller: str, callee: str) -> None:
        """Record that *caller* makes calls to *callee*."""
        if callee not in self._downstream[caller]:
            self._downstream[caller].append(callee)
        if caller not in self._upstream[callee]:
            self._upstream[callee].append(caller)
        logger.debug("Edge added: %s -> %s", caller, callee)

    def load_from_traces(self, traces: list[dict[str, str]]) -> None:
        """Build graph edges from a list of ``{"caller": …, "callee": …}`` records."""
        for trace in traces:
            caller = trace.get("caller", "")
            callee = trace.get("callee", "")
            if caller and callee:
                self.add_edge(caller, callee)
        logger.info("Loaded %d trace records into dependency graph", len(traces))

    def update_from_otel_traces(self, normalised_spans: list[dict]) -> None:
        """Build graph edges from normalised OpenTelemetry span records.

        Each record must contain::

            {"service": str, "trace_id": str, "span_id": str, "parent_span_id": str}

        Uses a persistent ``_span_cache`` to resolve cross-service
        parent-child relationships that arrive in separate HTTP requests.
        In OTLP, each service exports its spans independently, so a child
        span from service B references a ``parent_span_id`` belonging to a
        span from service A that arrived in a *different* HTTP POST.
        """
        if not normalised_spans:
            return

        now = time.time()

        # ── Step 1: Evict stale entries from the span cache ──────────
        stale_cutoff = now - self._span_cache_ttl
        stale_keys = [
            sid for sid, info in self._span_cache.items()
            if info.get("cached_at", 0) < stale_cutoff
        ]
        for key in stale_keys:
            del self._span_cache[key]
        if stale_keys:
            logger.debug("Evicted %d stale spans from cache", len(stale_keys))

        # ── Step 2: Add ALL incoming spans to the persistent cache ───
        for record in normalised_spans:
            sid = record.get("span_id", "")
            tid = record.get("trace_id", "")
            pid = record.get("parent_span_id", "")
            kind = record.get("kind", 0)  # 3 = CLIENT (cross-service call)
            logger.debug(
                "Caching span: trace_id=%s, span_id=%s, parent_span_id=%s, kind=%s, service=%s",
                tid, sid, pid, kind, record.get('service'),
            )
            
            if sid:
                self._span_cache[sid] = {
                    "service": record.get("service", ""),
                    "trace_id": tid,
                    "parent_span_id": pid,
                    "kind": kind,
                    "cached_at": now,
                }

        # ── Step 3: Discover edges using the FULL cache ──────────────
        new_edges: list[tuple[str, str]] = []

        # Snapshot the cache to avoid RuntimeError if another coroutine
        # modifies it concurrently (BUG #15 fix).
        # Because child spans often finish and flush BEFORE their parent span
        # finishes, we must check the entire cache to see if any cached child
        # now has its parent in the cache, or vice versa.
        for child_sid, child_info in list(self._span_cache.items()):
            parent_sid = child_info.get("parent_span_id")
            if not parent_sid:
                continue
            
            parent_info = self._span_cache.get(parent_sid)
            if not parent_info:
                continue

            parent_service = parent_info.get("service", "")
            child_service = child_info.get("service", "")

            if not parent_service or not child_service:
                continue
            if parent_service == child_service:
                continue

            # Only log truly new edges
            is_new = (
                child_service not in self._downstream.get(parent_service, [])
            )
            if is_new and (parent_service, child_service) not in new_edges:
                self.add_edge(parent_service, child_service)
                new_edges.append((parent_service, child_service))

        if new_edges:
            logger.info(
                "Discovered %d new edge(s) from OTel traces: %s",
                len(new_edges),
                ", ".join(f"{p}->{c}" for p, c in new_edges),
            )
            if self.persistence_path:
                self.save_to_persistence()
        else:
            logger.debug(
                "Processed %d span(s), cache size=%d, no new edges",
                len(normalised_spans),
                len(self._span_cache),
            )

    # ------------------------------------------------------------------
    # Query helpers
    # ------------------------------------------------------------------

    def get_upstream_services(self, service: str) -> list[str]:
        """Return the list of services that *call* the given service."""
        return list(self._upstream.get(service, []))

    def get_downstream_services(self, service: str) -> list[str]:
        """Return the list of services that the given service *calls*."""
        return list(self._downstream.get(service, []))

    def get_blast_radius(self, service: str) -> int:
        """Count of services transitively affected if *service* goes down.

        We perform a BFS over *upstream* edges because if a downstream
        dependency dies, the pain propagates to every service that
        (transitively) depends on it.
        """
        visited: set[str] = set()
        queue: deque[str] = deque()

        # Seed with direct upstream callers
        for upstream in self._upstream.get(service, []):
            if upstream not in visited:
                visited.add(upstream)
                queue.append(upstream)

        while queue:
            current = queue.popleft()
            for upstream in self._upstream.get(current, []):
                if upstream not in visited:
                    visited.add(upstream)
                    queue.append(upstream)

        logger.debug(
            "Blast radius for %s: %d services (%s)",
            service,
            len(visited),
            ", ".join(sorted(visited)) or "none",
        )
        return len(visited)

    def get_failure_chain(self, root_service: str) -> list[dict[str, str]]:
        """Return the ordered impact chain originating from *root_service*.

        The chain contains:
        * Every service *upstream* (callers that would be affected).
        * Every service *downstream* (callees that are dependencies).

        Each entry is ``{"service": name, "relationship": "upstream"|"downstream"}``.
        BFS is used in both directions to capture the full picture.
        """
        chain: list[dict[str, str]] = []
        visited: set[str] = {root_service}

        # --- upstream (who would break if root_service dies) ---
        queue: deque[str] = deque()
        for svc in self._upstream.get(root_service, []):
            if svc not in visited:
                visited.add(svc)
                queue.append(svc)
                chain.append({"service": svc, "relationship": "upstream"})

        while queue:
            current = queue.popleft()
            for svc in self._upstream.get(current, []):
                if svc not in visited:
                    visited.add(svc)
                    queue.append(svc)
                    chain.append({"service": svc, "relationship": "upstream"})

        # --- downstream (what root_service depends on) ---
        queue = deque()
        for svc in self._downstream.get(root_service, []):
            if svc not in visited:
                visited.add(svc)
                queue.append(svc)
                chain.append({"service": svc, "relationship": "downstream"})

        while queue:
            current = queue.popleft()
            for svc in self._downstream.get(current, []):
                if svc not in visited:
                    visited.add(svc)
                    queue.append(svc)
                    chain.append({"service": svc, "relationship": "downstream"})

        logger.debug(
            "Failure chain for %s: %d services",
            root_service,
            len(chain),
        )
        return chain

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    def load_from_persistence(self, path: str | None = None) -> None:
        """Load topology from a JSON file."""
        load_path = path or self.persistence_path
        if not load_path or not os.path.exists(load_path):
            return
            
        try:
            with open(load_path, "r", encoding="utf-8") as f:
                data = json.load(f)

            # Guard against empty or corrupt files (BUG #14 fix).
            # Only clear the current graph if the loaded data has actual edges.
            downstream = data.get("downstream", {})
            upstream = data.get("upstream", {})
            if not downstream and not upstream:
                logger.warning(
                    "Persistence file %s is empty — keeping current graph intact",
                    load_path,
                )
                return

            # Clear existing edges and repopulate
            self._downstream.clear()
            self._upstream.clear()
            
            for caller, callees in downstream.items():
                self._downstream[caller] = list(callees)
            for callee, callers in upstream.items():
                self._upstream[callee] = list(callers)
                
            logger.info("Loaded dependency graph from %s", load_path)
        except Exception as e:
            logger.error("Failed to load dependency graph from %s: %s", load_path, e)

    def save_to_persistence(self) -> None:
        """Save topology to a JSON file."""
        if not self.persistence_path:
            return
            
        try:
            dir_name = os.path.dirname(self.persistence_path)
            if dir_name:
                os.makedirs(dir_name, exist_ok=True)
            data = {
                "downstream": dict(self._downstream),
                "upstream": dict(self._upstream)
            }
            with open(self.persistence_path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
            logger.debug("Saved dependency graph to %s", self.persistence_path)
        except Exception as e:
            logger.error("Failed to save dependency graph to %s: %s", self.persistence_path, e)

    # ------------------------------------------------------------------
    # Topology introspection
    # ------------------------------------------------------------------

    def get_all_services(self) -> list[str]:
        """Return a sorted list of every service known to the graph."""
        services: set[str] = set()
        services.update(self._downstream.keys())
        services.update(self._upstream.keys())
        return sorted(services)

    def get_full_topology(self) -> list[dict]:
        """Return per-service topology info.

        Each entry::

            {
                "service": str,
                "upstream": list[str],
                "downstream": list[str],
                "blast_radius": int,
            }
        """
        result: list[dict] = []
        for service in self.get_all_services():
            result.append(
                {
                    "service": service,
                    "upstream": self.get_upstream_services(service),
                    "downstream": self.get_downstream_services(service),
                    "blast_radius": self.get_blast_radius(service),
                }
            )
        return result

    def to_mermaid(self) -> str:
        """Generate a Mermaid ``graph LR`` diagram of the full topology.
        
        Produces sanitized node IDs and styled labels suitable for
        rendering in Gradio's Markdown component or any Mermaid renderer.
        """
        if not self._downstream:
            return "graph LR\n  empty[\"No services discovered yet\"]\n"

        lines: list[str] = ["graph LR"]
        
        # Sanitize service names into valid Mermaid node IDs
        def node_id(name: str) -> str:
            return name.replace("-", "_").replace(".", "_")
        
        # Collect all services for node definitions with styled labels
        all_services = self.get_all_services()
        for svc in all_services:
            nid = node_id(svc)
            blast = self.get_blast_radius(svc)
            upstream_count = len(self.get_upstream_services(svc))
            downstream_count = len(self.get_downstream_services(svc))
            
            # Root nodes (no upstream) get a stadium shape, leaf nodes get a rounded box
            if upstream_count == 0:
                lines.append(f'  {nid}(["{svc}"])')
            elif downstream_count == 0:
                lines.append(f'  {nid}[/"{svc}"\\]')
            else:
                lines.append(f'  {nid}["{svc}"]')
        
        # Add edges
        for caller in sorted(self._downstream):
            for callee in sorted(self._downstream[caller]):
                lines.append(f"  {node_id(caller)} --> {node_id(callee)}")
        
        # Add style classes for visual distinction
        roots = [node_id(s) for s in all_services if not self.get_upstream_services(s)]
        leaves = [node_id(s) for s in all_services if not self.get_downstream_services(s)]
        
        if roots:
            lines.append(f"  classDef gateway fill:#4F46E5,stroke:#3730A3,color:#fff,stroke-width:2px")
            for r in roots:
                lines.append(f"  class {r} gateway")
        if leaves:
            lines.append(f"  classDef leaf fill:#059669,stroke:#047857,color:#fff,stroke-width:2px")
            for l in leaves:
                lines.append(f"  class {l} leaf")
        
        return "\n".join(lines) + "\n"
