-- Database roles (spec section 11). Idempotent: the db-roles job runs it each time the bi profile starts.
--   admin     POSTGRES_USER: owns every table, used by the pipelines, Kafka Connect and the API
--   engineer  read-only on every serving and reference table (monitoring, debugging)
--   analyst   read-only on Gold aggregates and reference data (dashboards); engineer includes analyst
--   marley_bi login used by Superset and Grafana: engineer rights, read-only sessions
-- Run by hand: psql -v bi_password=... -f infra/postgres/roles.sql

SELECT 'CREATE ROLE analyst NOLOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'analyst') \gexec
SELECT 'CREATE ROLE engineer NOLOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'engineer') \gexec
SELECT 'CREATE ROLE marley_bi LOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'marley_bi') \gexec

ALTER ROLE marley_bi WITH LOGIN PASSWORD :'bi_password' CONNECTION LIMIT 10;
ALTER ROLE marley_bi SET default_transaction_read_only = on;
ALTER ROLE marley_bi SET statement_timeout = '60s';
GRANT analyst TO engineer;
GRANT engineer TO marley_bi;

GRANT USAGE ON SCHEMA serving, ref TO analyst;
GRANT SELECT ON ALL TABLES IN SCHEMA ref TO analyst;
GRANT SELECT ON serving.port_arrivals, serving.port_arrivals_daily, serving.arrival_cube, serving.weather_latest
    TO analyst;

GRANT SELECT ON ALL TABLES IN SCHEMA serving, ref TO engineer;
-- Tables the admin creates later (new Gold or ML tables) are readable by engineers too.
ALTER DEFAULT PRIVILEGES IN SCHEMA serving, ref GRANT SELECT ON TABLES TO engineer;

-- Nobody but the admin creates objects in the serving database.
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
