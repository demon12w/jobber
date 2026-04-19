from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    database_url: str = "postgresql+asyncpg://narrate:narrate@localhost:5432/narrate_queue"
    default_lease_seconds: int = 60
    poll_interval_seconds: float = 1.0
    reaper_interval_seconds: int = 15
    reaper_grace_seconds: int = 5
    max_attempts_default: int = 5
    backoff_base_seconds: float = 2.0
    backoff_cap_seconds: float = 3600.0
    heartbeat_interval_seconds: int = 15
    worker_id_prefix: str = "worker"


settings = Settings()
