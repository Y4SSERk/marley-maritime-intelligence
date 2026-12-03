# Since 4.1 the official Superset image is "lean": it ships no database drivers,
# so it cannot reach its own metadata database in PostgreSQL without psycopg2.
FROM apache/superset:4.1.1

USER root
RUN --mount=type=cache,target=/root/.cache/pip pip install psycopg2-binary==2.9.10
USER superset
