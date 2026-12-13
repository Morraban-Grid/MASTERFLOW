-- Least-privilege grants (idempotent). Requires roles.sql, metadata.sql and gold.sql.
-- Tables are owned by the bootstrap superuser, so neither role can drop or alter them (MET-AC3).

-- etl_writer: what the pipelines need (read/write data, use sequences) and nothing more
GRANT USAGE ON SCHEMA public, metadata, gold TO etl_writer;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA public, metadata, gold TO etl_writer;
GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA public, metadata, gold TO etl_writer;

-- analyst_ro: read-only on Gold and metadata (GLD-05, MET-04)
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM analyst_ro;
GRANT USAGE ON SCHEMA gold, metadata TO analyst_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA gold, metadata TO analyst_ro;

-- Tables created later by the owner get the same grants
ALTER DEFAULT PRIVILEGES IN SCHEMA public, metadata, gold
    GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO etl_writer;
ALTER DEFAULT PRIVILEGES IN SCHEMA public, metadata, gold
    GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO etl_writer;
ALTER DEFAULT PRIVILEGES IN SCHEMA gold, metadata GRANT SELECT ON TABLES TO analyst_ro;
