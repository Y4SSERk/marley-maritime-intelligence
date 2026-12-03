"""Settings shared by the batch jobs, read from environment variables (see .env.example)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

PIPELINES_DIR = Path(__file__).resolve().parents[2]


def _env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None or value == "":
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
        )

    def bronze(self, table: str) -> str:
        return f"s3a://{self.bucket}/bronze/{table}"

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"

    @property
    def jdbc_properties(self) -> dict[str, str]:
        return {"user": self.postgres_user, "password": self.postgres_password, "driver": "org.postgresql.Driver"}
