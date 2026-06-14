import litellm
import json
import logging
from typing import Type, TypeVar
from pydantic import BaseModel

logger = logging.getLogger(__name__)

T = TypeVar('T', bound=BaseModel)

class LLMAdapter:
    def __init__(self, provider: str, model: str, mock: bool = False):
        self.provider = provider
        self.model = model
        self.mock = mock
        
    def generate(self, prompt: str, schema_class: Type[T], mock_response: dict = None) -> T:
        if self.mock:
            logger.info("MOCK_LLM=True. Returning mock response.")
            return schema_class(**(mock_response or {}))
            
        try:
            logger.debug(f"Calling LLM: {self.provider}/{self.model}")
            response = litellm.completion(
                model=f"{self.provider}/{self.model}",
                messages=[{"role": "user", "content": prompt}],
                # We append instructions to return JSON to help models
                response_format={"type": "json_object"} if "gpt-" in self.model else None
            )
            content = response.choices[0].message.content
            
            # Simple extraction in case model wraps in markdown
            if "```json" in content:
                content = content.split("```json")[1].split("```")[0]
            elif "```" in content:
                content = content.split("```")[1].split("```")[0]
                
            parsed = json.loads(content.strip())
            return schema_class(**parsed)
        except Exception as e:
            logger.error(f"LLM Generation failed: {e}")
            raise
