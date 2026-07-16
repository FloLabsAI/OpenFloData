-- PostgreSQL with custom time_bucket() function
-- This mimics TimescaleDB's time_bucket() to maintain API compatibility
-- Use this with Cloud SQL PostgreSQL for zero code changes!
--
-- Schema layout:
--   internal.production_data_raw  — raw streamed data INCLUDING provenance
--                                   columns (original_time, scenario_id,
--                                   is_modified). Only trusted services
--                                   (streamer, API) may read this.
--   public.production_data        — sanitized VIEW with operational columns
--                                   only. This is the ONLY surface exposed to
--                                   AI-agent consumers (role: flo_agent), so
--                                   nothing they query reveals the original
--                                   timeline or synthetic-anomaly labels.

-- ============================================================================
-- Custom time_bucket() Function (TimescaleDB-compatible)
-- ============================================================================

-- This function mimics TimescaleDB's time_bucket() for common intervals
-- Supports: 1 minute, 5 minutes, 15 minutes, 1 hour, 1 day, 1 week
CREATE OR REPLACE FUNCTION time_bucket(bucket_width INTERVAL, ts TIMESTAMPTZ)
RETURNS TIMESTAMPTZ AS $$
DECLARE
    seconds BIGINT;
    bucket_seconds BIGINT;
    epoch BIGINT;
BEGIN
    -- Extract total seconds from the interval
    seconds := EXTRACT(EPOCH FROM bucket_width)::BIGINT;

    -- Get epoch seconds from timestamp
    epoch := EXTRACT(EPOCH FROM ts)::BIGINT;

    -- Calculate bucket start by rounding down to nearest bucket
    bucket_seconds := (epoch / seconds) * seconds;

    -- Convert back to timestamptz
    RETURN TO_TIMESTAMP(bucket_seconds) AT TIME ZONE 'UTC';
END;
$$ LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE;

-- Create overload for TEXT interval (for backward compatibility)
CREATE OR REPLACE FUNCTION time_bucket(bucket_width TEXT, ts TIMESTAMPTZ)
RETURNS TIMESTAMPTZ AS $$
BEGIN
    RETURN time_bucket(bucket_width::INTERVAL, ts);
END;
$$ LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE;

COMMENT ON FUNCTION time_bucket(INTERVAL, TIMESTAMPTZ) IS
'Custom time_bucket function that mimics TimescaleDB behavior. Buckets timestamps into regular intervals.';

-- ============================================================================
-- Internal schema — raw data with provenance, hidden from agent consumers
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS internal;

-- ============================================================================
-- Production Data Table (raw, internal only)
-- ============================================================================

CREATE TABLE IF NOT EXISTS internal.production_data_raw (
    time TIMESTAMPTZ NOT NULL,
    original_time TIMESTAMPTZ NOT NULL,
    well_name VARCHAR(50) NOT NULL,
    well_type VARCHAR(10),
    oil_rate DOUBLE PRECISION,
    gas_rate DOUBLE PRECISION,
    water_rate DOUBLE PRECISION,
    water_inj_rate DOUBLE PRECISION,
    on_stream_hrs DOUBLE PRECISION,
    downhole_pressure DOUBLE PRECISION,
    downhole_temperature DOUBLE PRECISION,
    dp_tubing DOUBLE PRECISION,
    annulus_pressure DOUBLE PRECISION,
    choke_size DOUBLE PRECISION,
    choke_size_uom VARCHAR(10),
    dp_choke_size DOUBLE PRECISION,
    thp DOUBLE PRECISION,
    wht DOUBLE PRECISION,
    flow_kind VARCHAR(20),
    gor DOUBLE PRECISION,
    watercut DOUBLE PRECISION,
    liquid_rate DOUBLE PRECISION,
    scenario_id VARCHAR(50),
    is_modified BOOLEAN DEFAULT FALSE,
    PRIMARY KEY (well_name, time)
);

-- ============================================================================
-- Indexes for Time-Series Queries
-- ============================================================================

-- Primary time-based index (most important for time-series queries)
CREATE INDEX IF NOT EXISTS idx_time ON internal.production_data_raw (time DESC);

-- Composite indexes for common query patterns
CREATE INDEX IF NOT EXISTS idx_well_name_time ON internal.production_data_raw (well_name, time DESC);
CREATE INDEX IF NOT EXISTS idx_well_type_time ON internal.production_data_raw (well_type, time DESC);
CREATE INDEX IF NOT EXISTS idx_original_time ON internal.production_data_raw (original_time DESC);

-- Covering index for aggregation queries (includes frequently accessed columns)
CREATE INDEX IF NOT EXISTS idx_time_well_rates ON internal.production_data_raw (time DESC, well_name)
    INCLUDE (oil_rate, gas_rate, water_rate, gor, watercut);

-- Indexes for label-based queries (choke passing anomaly detection)
CREATE INDEX IF NOT EXISTS idx_scenario_id ON internal.production_data_raw (scenario_id) WHERE scenario_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_is_modified_time ON internal.production_data_raw (is_modified, time DESC) WHERE is_modified = true;

-- ============================================================================
-- Sanitized Agent-Facing View (public schema)
-- ============================================================================
-- Operational columns only — no original_time, scenario_id, or is_modified.

CREATE OR REPLACE VIEW public.production_data AS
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

-- ============================================================================
-- Materialized View: Latest Production (for dashboards)
-- ============================================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS internal.latest_production AS
SELECT DISTINCT ON (well_name)
    well_name,
    time,
    original_time,
    well_type,
    oil_rate,
    gas_rate,
    water_rate,
    water_inj_rate,
    on_stream_hrs,
    downhole_pressure,
    downhole_temperature,
    dp_tubing,
    annulus_pressure,
    choke_size,
    thp,
    wht,
    gor,
    watercut,
    liquid_rate,
    scenario_id,
    is_modified
FROM internal.production_data_raw
ORDER BY well_name, time DESC;

-- Index on materialized view for fast lookups
CREATE UNIQUE INDEX IF NOT EXISTS idx_latest_well ON internal.latest_production (well_name);
CREATE INDEX IF NOT EXISTS idx_latest_well_type ON internal.latest_production (well_type);

-- ============================================================================
-- Materialized View: Hourly Production Statistics
-- ============================================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS internal.hourly_production_stats AS
SELECT
    time_bucket('1 hour'::INTERVAL, time) AS hour,
    well_name,
    well_type,
    AVG(oil_rate) as avg_oil_rate,
    MAX(oil_rate) as max_oil_rate,
    MIN(oil_rate) as min_oil_rate,
    AVG(gas_rate) as avg_gas_rate,
    AVG(water_rate) as avg_water_rate,
    AVG(downhole_pressure) as avg_downhole_pressure,
    AVG(downhole_temperature) as avg_downhole_temperature,
    AVG(gor) as avg_gor,
    AVG(watercut) as avg_watercut,
    COUNT(*) as data_points
FROM internal.production_data_raw
GROUP BY time_bucket('1 hour'::INTERVAL, time), well_name, well_type;

-- Indexes on hourly stats for fast queries
CREATE INDEX IF NOT EXISTS idx_hourly_stats_hour ON internal.hourly_production_stats (hour DESC);
CREATE INDEX IF NOT EXISTS idx_hourly_stats_well ON internal.hourly_production_stats (well_name, hour DESC);
CREATE INDEX IF NOT EXISTS idx_hourly_stats_type ON internal.hourly_production_stats (well_type, hour DESC);

-- ============================================================================
-- Helper Functions
-- ============================================================================

-- Function to refresh all materialized views (call this periodically)
CREATE OR REPLACE FUNCTION refresh_materialized_views()
RETURNS void AS $$
BEGIN
    -- Refresh latest production view (used by dashboards)
    REFRESH MATERIALIZED VIEW CONCURRENTLY internal.latest_production;

    -- Refresh hourly stats view (used by time-series queries)
    REFRESH MATERIALIZED VIEW CONCURRENTLY internal.hourly_production_stats;

    RAISE NOTICE 'Materialized views refreshed successfully';
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION refresh_materialized_views() IS
'Refreshes all materialized views. Call this periodically (e.g., every 5 minutes) to keep dashboard data current.';

-- Function to get database statistics
CREATE OR REPLACE FUNCTION get_database_stats()
RETURNS TABLE (
    metric VARCHAR,
    value BIGINT
) AS $$
BEGIN
    RETURN QUERY
    SELECT 'total_records'::VARCHAR, COUNT(*)::BIGINT FROM internal.production_data_raw
    UNION ALL
    SELECT 'total_wells'::VARCHAR, COUNT(DISTINCT well_name)::BIGINT FROM internal.production_data_raw
    UNION ALL
    SELECT 'producer_wells'::VARCHAR, COUNT(DISTINCT well_name)::BIGINT FROM internal.production_data_raw WHERE well_type = 'OP'
    UNION ALL
    SELECT 'injector_wells'::VARCHAR, COUNT(DISTINCT well_name)::BIGINT FROM internal.production_data_raw WHERE well_type = 'WI';
END;
$$ LANGUAGE plpgsql;

-- ============================================================================
-- Permissions
-- ============================================================================

-- Grant privileges on tables (trusted services connect as flodata)
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO flodata;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO flodata;
GRANT ALL PRIVILEGES ON SCHEMA internal TO flodata;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA internal TO flodata;

-- Grant privileges on materialized views (required for REFRESH)
ALTER MATERIALIZED VIEW internal.latest_production OWNER TO flodata;
ALTER MATERIALIZED VIEW internal.hourly_production_stats OWNER TO flodata;

-- Grant execute on functions
GRANT EXECUTE ON FUNCTION time_bucket(INTERVAL, TIMESTAMPTZ) TO flodata;
GRANT EXECUTE ON FUNCTION time_bucket(TEXT, TIMESTAMPTZ) TO flodata;
GRANT EXECUTE ON FUNCTION refresh_materialized_views() TO flodata;
GRANT EXECUTE ON FUNCTION get_database_stats() TO flodata;

-- ----------------------------------------------------------------------------
-- Restricted role for AI-agent consumers (e.g. the Flo agent)
-- ----------------------------------------------------------------------------
-- flo_agent sees ONLY the sanitized public.production_data view. It has no
-- access to the internal schema, so the original timeline and anomaly labels
-- are invisible to it.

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

REVOKE ALL ON SCHEMA internal FROM flo_agent;
REVOKE ALL ON ALL TABLES IN SCHEMA internal FROM flo_agent;

-- ============================================================================
-- Helpful Notes
-- ============================================================================

/*
USAGE NOTES:

1. The custom time_bucket() function works exactly like TimescaleDB's version
   for common intervals. Your API code requires NO changes!

2. Materialized views need periodic refresh to stay current:
   - Option A: Schedule with Cloud Scheduler to call refresh_materialized_views()
   - Option B: Call from your application after data inserts
   - Recommendation: Refresh every 5-15 minutes for real-time dashboards

3. Provenance isolation:
   - Raw data (with original_time, scenario_id, is_modified) lives in
     internal.production_data_raw — readable only by trusted service roles.
   - Agent consumers connect as flo_agent and can only read the sanitized
     public.production_data view, so the data appears to be a live feed.

4. Performance considerations:
   - Good for datasets up to 10-50 GB
   - Time-based queries are fast thanks to indexes
   - Consider partitioning if data grows beyond 50 GB

5. Query examples that work with time_bucket():
   ```sql
   -- Hourly averages
   SELECT time_bucket('1 hour', time) as hour, AVG(oil_rate)
   FROM production_data
   WHERE time >= NOW() - INTERVAL '24 hours'
   GROUP BY hour;

   -- Daily totals
   SELECT time_bucket('1 day', time) as day, SUM(oil_rate)
   FROM production_data
   WHERE time >= NOW() - INTERVAL '30 days'
   GROUP BY day;
   ```

6. Upgrading to TimescaleDB later:
   If you outgrow PostgreSQL, you can migrate to Timescale Cloud:
   - Dump your data: pg_dump
   - Create TimescaleDB hypertable
   - Restore data: pg_restore
   - Drop custom time_bucket() function (use native one)
   - Zero application code changes!

HAPPY TIME-SERIES QUERYING! 🚀
*/
