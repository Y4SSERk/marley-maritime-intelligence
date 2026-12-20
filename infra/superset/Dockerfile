# Since 4.1 the official Superset image is "lean": it ships no database drivers,
# so it cannot reach its own metadata database in PostgreSQL without psycopg2.
# Superset lives in the system Python of the image (no virtualenv), hence uv pip --system.
FROM apache/superset:4.1.1

USER root
RUN --mount=from=ghcr.io/astral-sh/uv:0.14.0,source=/uv,target=/bin/uv \
    uv pip install --system --no-cache psycopg2-binary==2.9.10
USER superset
