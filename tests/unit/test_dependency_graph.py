"""Unit tests for the Service Dependency Graph."""
import sys, os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../../src')))

from observeai.core.dependency_graph import ServiceDependencyGraph


class TestServiceDependencyGraph:
    def setup_method(self):
        self.graph = ServiceDependencyGraph()
        # Dynamically seed the graph via trace ingestion to test graph generation
        mock_traces = [
            {"caller": "ingress-proxy", "callee": "web-ui"},
            {"caller": "web-ui", "callee": "auth-service"},
            {"caller": "web-ui", "callee": "checkout-service"},
            {"caller": "checkout-service", "callee": "inventory-db"},
            {"caller": "admin-portal", "callee": "auth-service"}
        ]
        self.graph.load_from_traces(mock_traces)

    def test_dynamic_topology_generation(self):
        downstream = self.graph.get_downstream_services("web-ui")
        assert "auth-service" in downstream
        assert "checkout-service" in downstream

    def test_upstream_services(self):
        upstream = self.graph.get_upstream_services("auth-service")
        assert "web-ui" in upstream
        assert "admin-portal" in upstream

    def test_blast_radius(self):
        radius = self.graph.get_blast_radius("inventory-db")
        # checkout-service, web-ui, and ingress-proxy depend on it (transitively)
        assert radius >= 1 

    def test_failure_chain(self):
        chain = self.graph.get_failure_chain("checkout-service")
        assert isinstance(chain, list)
        services_in_chain = [entry["service"] for entry in chain]
        assert "inventory-db" in services_in_chain or "ingress-proxy" in services_in_chain

    def test_add_edge(self):
        self.graph.add_edge("new-service", "checkout-service")
        downstream = self.graph.get_downstream_services("new-service")
        assert "checkout-service" in downstream

    def test_load_from_traces(self):
        # Test additional dynamic loads
        self.graph.load_from_traces([
            {"caller": "mobile-app", "callee": "api-gateway"},
        ])
        assert "api-gateway" in self.graph.get_downstream_services("mobile-app")

    def test_unknown_service(self):
        upstream = self.graph.get_upstream_services("nonexistent-service")
        assert upstream == []
        assert self.graph.get_blast_radius("nonexistent-service") == 0
