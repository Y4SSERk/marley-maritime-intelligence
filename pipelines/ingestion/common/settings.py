"""Settings shared by the batch jobs, read from environment variables (see .env.example)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

PIPELINES_DIR = Path(__file__).resolve().parents[2]


def _env(name: str, default: str | None = None) -> str:
    # Empty counts as unset: docker-compose passes "" for a variable left blank in .env.
    value = os.getenv(name) or default
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


@dataclass(frozen=True)
class Settings:
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    bucket: str
    kafka_bootstrap: str
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str
    landing_dir: Path
    frost_client_id: str
    hais_format: str
    hais_delimiter: str
    hais_header: bool
    hais_encoding: str
    lakehouse_uri: str
    gold_exclude_leisure: bool

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            s3_endpoint=_env("S3_ENDPOINT", "http://localhost:9000"),
            s3_access_key=_env("S3_ACCESS_KEY", os.getenv("MINIO_ROOT_USER")),
            s3_secret_key=_env("S3_SECRET_KEY", os.getenv("MINIO_ROOT_PASSWORD")),
            bucket=_env("LAKEHOUSE_BUCKET", "lakehouse"),
            kafka_bootstrap=_env("KAFKA_BOOTSTRAP", "localhost:9092"),
            postgres_host=_env("POSTGRES_HOST", "localhost"),
            postgres_port=int(_env("POSTGRES_PORT", "5432")),
            postgres_db=_env("POSTGRES_DB", "marley"),
            postgres_user=_env("POSTGRES_USER"),
            postgres_password=_env("POSTGRES_PASSWORD"),
            landing_dir=Path(_env("LANDING_DIR", "data/landing")),
            frost_client_id=os.getenv("FROST_CLIENT_ID", ""),
            hais_format=_env("HAIS_FORMAT", "csv").lower(),
            hais_delimiter=_env("HAIS_CSV_DELIMITER", ";"),
            hais_header=_env("HAIS_CSV_HEADER", "true").lower() == "true",
            hais_encoding=_env("HAIS_ENCODING", "UTF-8"),
            # Override (e.g. file:///tmp/lake) to run the jobs without MinIO, as the Spark tests do.
            lakehouse_uri=(os.getenv("LAKEHOUSE_URI") or f"s3a://{_env('LAKEHOUSE_BUCKET', 'lakehouse')}").rstrip("/"),
            # GDPR: leisure craft (AIS ship types 36, 37) are mostly private persons; keep them out of Gold.
            gold_exclude_leisure=_env("GOLD_EXCLUDE_LEISURE", "true").lower() == "true",
        )

    def bronze(self, table: str) -> str:
        return f"{self.lakehouse_uri}/bronze/{table}"

    def silver(self, table: str) -> str:
        return f"{self.lakehouse_uri}/silver/{table}"

    def gold(self, table: str) -> str:
        return f"{self.lakehouse_uri}/gold/{table}"

    def quarantine(self, table: str) -> str:
        """Batches that failed a quality gate, kept for inspection (see pipelines/quality)."""
        return f"{self.lakehouse_uri}/quarantine/{table}"

    def state(self, name: str) -> str:
        return f"{self.lakehouse_uri}/_state/{name}"

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"

    @property
    def jdbc_properties(self) -> dict[str, str]:
        return {"user": self.postgres_user, "password": self.postgres_password, "driver": "org.postgresql.Driver"}
