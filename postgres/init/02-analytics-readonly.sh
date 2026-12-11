#!/bin/bash
set -euo pipefail

psql \
    --username "$POSTGRES_USER" \
    --dbname "$POSTGRES_DB" \
    --set=ON_ERROR_STOP=1 \
    --set=database_owner="$POSTGRES_USER" \
    --set=database_name="$POSTGRES_DB" \
    --set=readonly_user="$ANALYTICS_READONLY_USER" \
    --set=readonly_password="$ANALYTICS_READONLY_PASSWORD" <<'SQL'
SELECT format(
    'ALTER ROLE %I LOGIN PASSWORD %L',
    :'readonly_user',
    :'readonly_password'
)
WHERE EXISTS (
    SELECT 1 FROM pg_roles WHERE rolname = :'readonly_user'
)
\gexec

SELECT format(
    'CREATE ROLE %I LOGIN PASSWORD %L',
    :'readonly_user',
    :'readonly_password'
)
WHERE NOT EXISTS (
    SELECT 1 FROM pg_roles WHERE rolname = :'readonly_user'
)
\gexec

CREATE SCHEMA IF NOT EXISTS analytics AUTHORIZATION :"database_owner";
GRANT CONNECT ON DATABASE :"database_name" TO :"readonly_user";
GRANT USAGE ON SCHEMA analytics TO :"readonly_user";
GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO :"readonly_user";
ALTER DEFAULT PRIVILEGES FOR ROLE :"database_owner" IN SCHEMA analytics
    GRANT SELECT ON TABLES TO :"readonly_user";
SQL
