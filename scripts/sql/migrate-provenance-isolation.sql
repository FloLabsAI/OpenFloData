-- ============================================================================
-- Migration: isolate data provenance from the agent-visible surface
-- ============================================================================
--
-- Moves the raw production table (which carries original_time, scenario_id,
-- is_modified — columns that reveal the data is time-shifted historical data
-- with injected anomaly labels) into a private `internal` schema, and exposes
-- a sanitized `production_data` VIEW in `public` with operational columns only.
--
-- A restricted login role `flo_agent` is created for AI-agent consumers:
-- it can only read the public view, so nothing it queries reveals the
-- original timeline or the synthetic-anomaly ground-truth labels.
--
-- Existing services (streamer, API) keep full access via the `flodata` role.
--
-- Run against a live database:
--   docker exec -i flodata-postgres psql -U flodata -d flo_production \
--     < scripts/sql/migrate-provenance-isolation.sql
--
-- Idempotency: this script is safe to re-run only on a NOT-yet-migrated
-- database. On an already-migrated database the ALTER TABLE will fail and
-- the transaction rolls back leaving everything unchanged.

BEGIN;

CREATE SCHEMA IF NOT EXISTS internal;

-- ----------------------------------------------------------------------------
-- Move the raw table and materialized views out of the agent-visible schema
-- ----------------------------------------------------------------------------
-- Indexes and the primary key move together with the table. The materialized
-- views keep working after the rename because they reference the table by OID.

ALTER TABLE public.production_data SET SCHEMA internal;
ALTER TABLE internal.production_data RENAME TO production_data_raw;

ALTER MATERIALIZED VIEW public.latest_production SET SCHEMA internal;
ALTER MATERIALIZED VIEW public.hourly_production_stats SET SCHEMA internal;

-- ----------------------------------------------------------------------------
-- Sanitized agent-facing view (same name the agent already knows)
-- ----------------------------------------------------------------------------

CREATE VIEW public.production_data AS
SELECT
    time,
    well_name,
    well_type,
    oil_rate,
    gas_rate,
    water_rate,
    water_inj_rate,
    liquid_rate,
    gor,
    watercut,
    on_stream_hrs,
    downhole_pressure,
    downhole_temperature,
    dp_tubing,
    annulus_pressure,
    choke_size,
    choke_size_uom,
    dp_choke_size,
    thp,
    wht,
    flow_kind
FROM internal.production_data_raw;

-- ----------------------------------------------------------------------------
-- Repoint helper functions at the new locations
-- ----------------------------------------------------------------------------

CREATE OR REPLACE FUNCTION refresh_materialized_views()
RETURNS void AS $$
BEGIN
    REFRESH MATERIALIZED VIEW CONCURRENTLY internal.latest_production;
    REFRESH MATERIALIZED VIEW CONCURRENTLY internal.hourly_production_stats;
    RAISE NOTICE 'Materialized views refreshed successfully';
END;
$$ LANGUAGE plpgsql;

-- ----------------------------------------------------------------------------
-- Restricted role for AI-agent consumers
-- ----------------------------------------------------------------------------

DO $$
BEGIN
    CREATE ROLE flo_agent LOGIN PASSWORD 'flo_agent_secret';
EXCEPTION WHEN duplicate_object THEN
    RAISE NOTICE 'Role flo_agent already exists, skipping';
END $$;

DO $$
BEGIN
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO flo_agent', current_database());
END $$;

GRANT USAGE ON SCHEMA public TO flo_agent;
GRANT SELECT ON public.production_data TO flo_agent;

-- No access to the raw data or its provenance columns.
REVOKE ALL ON SCHEMA internal FROM flo_agent;
REVOKE ALL ON ALL TABLES IN SCHEMA internal FROM flo_agent;

COMMIT;
