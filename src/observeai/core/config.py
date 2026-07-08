import yaml
import os
from typing import Optional
from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    llm_provider: str = "gemini"
    mock_llm: bool = False
    anthropic_api_key: Optional[str] = None
    openai_api_key: Optional[str] = None
    gemini_api_key: Optional[str] = None
    slack_webhook_url: Optional[str] = None
    metrics_port: int = 8000
    webhook_auth_token: Optional[str] = None
    event_bus_backend: str = "asyncio"
    redis_url: str = "redis://localhost:6379"
    kafka_bootstrap_servers: str = "localhost:9092"
    database_url: str = "postgresql://observeai:observeai@localhost:5432/observeai"

    class Config:
        env_file = ".env"
        extra = "ignore"

def load_config(path: str = "config/observeai.config.yaml") -> dict:
    if not os.path.exists(path):
        return {}
    with open(path, "r") as f:
        return yaml.safe_load(f)

settings = Settings()
