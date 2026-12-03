"""Superset settings: metadata in the shared PostgreSQL instance (database "superset")."""

import os
from urllib.parse import quote_plus

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

SQLALCHEMY_DATABASE_URI = "postgresql+psycopg2://{user}:{password}@postgres:5432/superset".format(
    user=quote_plus(os.environ["POSTGRES_USER"]),
    password=quote_plus(os.environ["POSTGRES_PASSWORD"]),
)
