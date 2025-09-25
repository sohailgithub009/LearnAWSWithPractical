-- Optional helper DDL if you want to pre-create the target table exactly the way you like.
-- Run this in your Aurora PostgreSQL 'appdb' database before the job (psql or a GUI):
--   psql "host=<AuroraEndpoint> port=<AuroraPort> user=postgres dbname=appdb sslmode=require"
--
-- Adjust column names/types to match your CSV/JSON.
CREATE TABLE IF NOT EXISTS landing_data (
    col1 text,
    col2 text,
    col3 text,
    source_uri text,
    ingestion_ts_utc timestamp with time zone,
    batch_id bigint
);