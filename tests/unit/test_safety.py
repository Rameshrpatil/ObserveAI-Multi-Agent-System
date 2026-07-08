"""Unit tests for the Safety Systems."""
import sys, os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../../src')))

from observeai.core.safety import CircuitBreaker, BlastRadiusChecker


class TestCircuitBreaker:
    def test_initially_closed(self):
        cb = CircuitBreaker(max_actions=3, window_minutes=5)
        assert cb.can_execute() is True
        assert cb.get_status()["state"] == "closed"

    def test_opens_after_max_actions(self):
        cb = CircuitBreaker(max_actions=3, window_minutes=5)
        cb.record_action()
        cb.record_action()
        cb.record_action()
        assert cb.can_execute() is False
        assert cb.get_status()["state"] == "open"

    def test_reset_closes_circuit(self):
        cb = CircuitBreaker(max_actions=1, window_minutes=5)
        cb.record_action()
        assert cb.can_execute() is False
        cb.reset()
        assert cb.can_execute() is True


class TestBlastRadiusChecker:
    def test_safe_under_limit(self):
        checker = BlastRadiusChecker(max_blast_radius=20)
        assert checker.is_safe_to_fix(5) is True

    def test_unsafe_over_limit(self):
        checker = BlastRadiusChecker(max_blast_radius=20)
        assert checker.is_safe_to_fix(25) is False

    def test_edge_case_at_limit(self):
        checker = BlastRadiusChecker(max_blast_radius=20)
        assert checker.is_safe_to_fix(20) is True
