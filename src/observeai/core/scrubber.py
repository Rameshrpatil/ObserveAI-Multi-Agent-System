import re
import logging

logger = logging.getLogger(__name__)

class PIIScrubber:
    def __init__(self):
        self.patterns = {
            "EMAIL": r'[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}',
            "IPV4": r'\b(?:[0-9]{1,3}\.){3}[0-9]{1,3}\b',
            "IPV6": r'\b(?:[0-9a-fA-F]{1,4}:){7}[0-9a-fA-F]{1,4}\b|\b(?:[0-9a-fA-F]{1,4}:){1,7}:(?:[0-9a-fA-F]{1,4}:){0,5}[0-9a-fA-F]{0,4}\b|\b::(?:[0-9a-fA-F]{1,4}:){0,5}[0-9a-fA-F]{1,4}\b|\b[0-9a-fA-F]{1,4}::(?:[0-9a-fA-F]{1,4}:){0,4}[0-9a-fA-F]{1,4}\b',
            "BEARER_TOKEN": r'(?i)\bBearer\s+[A-Za-z0-9\-_\.]+',
            "PHONE": r'\b(?:\+?1[-.\s]?)?(?:\(?\d{3}\)?[-.\s]?)\d{3}[-.\s]?\d{4}\b',
            "ARN": r'\barn:aws:[a-zA-Z0-9\-]+:[a-z0-9\-]*:\d{12}:[a-zA-Z0-9\-_\/\.:]+\b',
            "CREDIT_CARD": r'\b(?:\d[ -]*?){13,16}\b',
            "API_KEY": r'(?i)(?:key|token|secret)["\'\s]*[:=]["\'\s]*([a-zA-Z0-9_\-]{16,})'
        }

    def scrub(self, text: str) -> str:
        if not text:
            return text
            
        scrubbed = text
        for label, pattern in self.patterns.items():
            # For API_KEY, we only want to replace the capturing group, but for simplicity
            # we will use a generic substitution for standard patterns
            if label == "API_KEY":
                # A bit more complex to replace just the group, we'll do a simpler sweep
                scrubbed = re.sub(r'(?i)(key|token|secret)(["\'\s]*[:=]["\'\s]*)([a-zA-Z0-9_\-]{16,})', r'\1\2[REDACTED_SECRET]', scrubbed)
            else:
                scrubbed = re.sub(pattern, f'[REDACTED_{label}]', scrubbed)
                
        return scrubbed
