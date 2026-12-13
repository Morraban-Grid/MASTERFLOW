#!/bin/sh
# Enables login for the application roles and sets their passwords from environment variables.
# Runs once at database initialization, after 10-init.sql has created the roles (MET-05).
# Passwords are passed to psql as variables and never appear in any SQL file or in the image.
set -eu

: "${ETL_WRITER_PASSWORD:?ETL_WRITER_PASSWORD must be set}"
: "${ANALYST_RO_PASSWORD:?ANALYST_RO_PASSWORD must be set}"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname masterflow_db \
     -v etl_pw="$ETL_WRITER_PASSWORD" -v analyst_pw="$ANALYST_RO_PASSWORD" <<'SQL'
ALTER ROLE etl_writer LOGIN PASSWORD :'etl_pw';
ALTER ROLE analyst_ro LOGIN PASSWORD :'analyst_pw';
GRANT CONNECT ON DATABASE masterflow_db TO etl_writer, analyst_ro;
SQL
