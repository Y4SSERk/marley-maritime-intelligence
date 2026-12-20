from __future__ import annotations

from functools import lru_cache

from psycopg.conninfo import make_conninfo
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # env_ignore_empty: docker-compose passes "" for a variable left blank in .env; keep the default then.
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", env_ignore_empty=True)

    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "marley"
    postgres_user: str = "marley"
    postgres_password: str = ""

    api_cors_origins: str = "http://localhost:5173"
    # Built web app served at / (copied there by services/Dockerfile).
    web_dir: str = "/app/web"
    # A vessel is "live" if its last position is newer than this.
    live_max_age_min: int = 30
    # How often the shared live feed polls PostgreSQL and pushes changes to every /ws/live client.
    live_poll_interval_s: float = 2.0
    # Upper bound on live vessels kept and sent (the whole Norwegian coast is a few thousand).
    live_max_vessels: int = 20_000

    # How often old positions and predictions are deleted from serving (app/housekeeping.py); 0 turns it off.
    prune_interval_s: float = 3600.0

    # Assistant: a small Ollama model parses the questions the rules cannot (services/agent).
    ollama_url: str = "http://ollama:11434"
    agent_model: str = "qwen3.5:0.8b"
    agent_timeout_s: float = 60.0  # at most one short LLM call per question
    # Abuse limits on the assistant (app/security.py): questions per minute per client address (0 turns it
    # off), questions allowed in a burst, and questions answered at the same time.
    agent_rate_per_min: float = 20.0
    agent_burst: int = 5
    agent_max_concurrent: int = 2

    @property
    def conninfo(self) -> str:
        return make_conninfo(
            host=self.postgres_host,
            port=self.postgres_port,
            dbname=self.postgres_db,
            user=self.postgres_user,
            password=self.postgres_password,
            application_name="marley-api",
        )

    @property
    def cors_origins(self) -> list[str]:
        return [o.strip() for o in self.api_cors_origins.split(",") if o.strip()]


@lru_cache
def get_settings() -> Settings:
    return Settings()
