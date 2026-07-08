"""Unit tests for the PII Scrubber."""
import sys, os
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../../src')))

from observeai.core.scrubber import PIIScrubber


class TestPIIScrubber:
    def setup_method(self):
        self.scrubber = PIIScrubber()

    def test_scrub_email(self):
        text = "User alice@secret.com logged in"
        result = self.scrubber.scrub(text)
        assert "[REDACTED_EMAIL]" in result
        assert "alice@secret.com" not in result

    def test_scrub_ipv4(self):
        text = "Request from 192.168.1.100 denied"
        result = self.scrubber.scrub(text)
        assert "[REDACTED_IPV4]" in result
        assert "192.168.1.100" not in result

    def test_scrub_credit_card(self):
        text = "Card 4111-2222-3333-4444 charged"
        result = self.scrubber.scrub(text)
        assert "[REDACTED_CREDIT_CARD]" in result
        assert "4111-2222-3333-4444" not in result

    def test_scrub_api_key(self):
        text = 'token = sk_live_abcdef1234567890abcdef1234567890'
        result = self.scrubber.scrub(text)
        assert "[REDACTED_SECRET]" in result
        assert "sk_live_abcdef1234567890abcdef1234567890" not in result

    def test_scrub_no_pii(self):
        text = "INFO [payment-service] Processing batch 42"
        result = self.scrubber.scrub(text)
        assert result == text

    def test_scrub_multiple_pii(self):
        text = "User bob@corp.com from 10.0.0.5 used card 4111222233334444"
        result = self.scrubber.scrub(text)
        assert "bob@corp.com" not in result
        assert "10.0.0.5" not in result

    def test_scrub_empty(self):
        assert self.scrubber.scrub("") == ""
        assert self.scrubber.scrub(None) is None
