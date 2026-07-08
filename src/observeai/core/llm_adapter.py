import litellm
import json
import logging
import os
import asyncio
from typing import Type, TypeVar
from pydantic import BaseModel

from observeai.core.safety import RateLimiter

logger = logging.getLogger(__name__)

T = TypeVar('T', bound=BaseModel)


class LLMAdapter:
    """Provider-agnostic LLM adapter supporting Gemini, Claude, OpenAI via litellm."""

    # Map friendly provider names to litellm model prefixes
    PROVIDER_MAP = {
        "gemini": "gemini/gemini-2.0-flash",
        "claude": "claude-sonnet-4-5",
        "openai": "gpt-4o-mini",
    }

    def __init__(self, provider: str = "gemini", model: str = None, mock: bool = False):
        self.provider = provider
        self.model = model or self.PROVIDER_MAP.get(provider, f"{provider}/default")
        self.mock = mock
        self.rate_limiter = RateLimiter()

        logger.info(f"LLMAdapter initialised: provider={provider}, model={self.model}, mock={mock}")

    async def generate(self, prompt: str, schema_class: Type[T], mock_response: dict = None) -> T:
        """Generate structured output from an LLM. Falls back to mock if mock=True."""
        if self.mock:
            logger.info("MOCK_LLM=True. Returning mock response.")
            return schema_class(**(mock_response or {}))

        max_attempts = 3
        backoff_seconds = [1, 2, 4]
        last_exception = None

        for attempt in range(max_attempts):
            try:
                # Wait for a rate-limiter token before calling the provider
                await self.rate_limiter.wait_for_token()

                logger.info(f"Calling LLM: {self.model} (attempt {attempt + 1}/{max_attempts})")
                response = await litellm.acompletion(
                    model=self.model,
                    messages=[
                        {
                            "role": "system",
                            "content": "You are an expert SRE AI assistant. Always respond with valid JSON only. No prose, no markdown, no explanation — just the JSON object."
                        },
                        {"role": "user", "content": prompt}
                    ],
                    temperature=0.1,
                    max_tokens=4096,
                )
                content = response.choices[0].message.content

                # Extract JSON from possible markdown wrapping
                if "```json" in content:
                    content = content.split("```json")[1].split("```")[0]
                elif "```" in content:
                    content = content.split("```")[1].split("```")[0]

                parsed = json.loads(content.strip())
                return schema_class(**parsed)
            except json.JSONDecodeError as e:
                logger.error(f"LLM returned invalid JSON: {e}. Raw content: {content[:500]}")
                # Fallback to mock response if available
                if mock_response:
                    logger.warning("Falling back to mock response due to JSON parse failure.")
                    return schema_class(**mock_response)
                raise
            except Exception as e:
                last_exception = e
                status_code = getattr(e, "status_code", None)
                is_transient = False

                # Retry on rate-limit (429) or server errors (5xx)
                if status_code == 429:
                    is_transient = True
                elif isinstance(status_code, int) and 500 <= status_code < 600:
                    is_transient = True
                # Also treat generic connection/timeout errors as transient
                elif "timeout" in str(e).lower() or "connection" in str(e).lower():
                    is_transient = True

                if is_transient and attempt < max_attempts - 1:
                    delay = backoff_seconds[attempt]
                    logger.warning(
                        f"Transient LLM error (attempt {attempt + 1}/{max_attempts}, "
                        f"status={status_code}): {e}. Retrying in {delay}s..."
                    )
                    await asyncio.sleep(delay)
                    continue

                # Non-transient error or final attempt — fall back or raise
                logger.error(f"LLM Generation failed: {e}")
                if mock_response:
                    logger.warning(f"Falling back to mock response due to error: {e}")
                    return schema_class(**mock_response)
                raise

        # Should not reach here, but just in case
        if last_exception:
            raise last_exception
