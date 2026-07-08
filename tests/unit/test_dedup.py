"""Unit tests for the Dedup Engine."""
import sys, os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../../src')))

from observeai.core.dedup_engine import DedupEngine


class TestDedupEngine:
    def setup_method(self):
        self.dedup = DedupEngine(window_minutes=5)

    def test_first_occurrence_is_new(self):
        is_new, incident_id = self.dedup.check_and_dedup(
            "payment-service", "Connection refused on port 5432", "ERROR log line"
        )
        assert is_new is True
        assert incident_id is not None

    def test_duplicate_is_suppressed(self):
        is_new1, id1 = self.dedup.check_and_dedup(
            "payment-service", "Connection refused on port 5432", "ERROR log line 1"
        )
        is_new2, id2 = self.dedup.check_and_dedup(
            "payment-service", "Connection refused on port 5432", "ERROR log line 2"
        )
        assert is_new1 is True
        assert is_new2 is False
        assert id1 == id2

    def test_different_service_is_new(self):
        is_new1, id1 = self.dedup.check_and_dedup(
            "payment-service", "Connection refused", "ERROR"
        )
        is_new2, id2 = self.dedup.check_and_dedup(
            "auth-service", "Connection refused", "ERROR"
        )
        assert is_new1 is True
        assert is_new2 is True
        assert id1 != id2

    def test_incident_count(self):
        _, id1 = self.dedup.check_and_dedup("svc", "error", "log1")
        self.dedup.check_and_dedup("svc", "error", "log2")
        self.dedup.check_and_dedup("svc", "error", "log3")
        assert self.dedup.get_incident_count(id1) == 3
