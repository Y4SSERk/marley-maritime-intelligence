"""Print a PostgreSQL URL built from POSTGRES_* variables, with user and password URL-encoded.

Usage: python pg_url.py <scheme> <database>
  e.g. python pg_url.py postgresql+psycopg2 airflow

Building the URL here, instead of interpolating ${POSTGRES_PASSWORD} in docker-compose.yml,
lets the password contain @ / : and keeps it out of container commands.
"""

from __future__ import annotations

import os
import sys
from urllib.parse import quote


def main() -> None:
    if len(sys.argv) != 3:
        sys.exit("usage: pg_url.py <scheme> <database>")
    scheme, database = sys.argv[1], sys.argv[2]
    user = quote(os.environ["POSTGRES_USER"], safe="")
    password = quote(os.environ["POSTGRES_PASSWORD"], safe="")
    host = os.environ.get("POSTGRES_HOST") or "postgres"
    port = os.environ.get("POSTGRES_PORT") or "5432"
    # No trailing newline: Airflow's *_CMD options use the command output as is.
    sys.stdout.write(f"{scheme}://{user}:{password}@{host}:{port}/{quote(database, safe='')}")


if __name__ == "__main__":
    main()
