-- Metadata databases for the tools that share the single PostgreSQL instance.
-- The serving database itself (POSTGRES_DB) is created by the postgres image.
CREATE DATABASE airflow;
CREATE DATABASE mlflow;
CREATE DATABASE superset;
