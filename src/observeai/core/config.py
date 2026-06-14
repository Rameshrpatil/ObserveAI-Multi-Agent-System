import yaml
from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    llm_provider: str = "claude"
    mock_llm: bool = True
    
    class Config:
        env_file = ".env"

def load_config(path: str = "config/observeai.config.yaml") -> dict:
    with open(path, "r") as f:
        return yaml.safe_load(f)

settings = Settings()
