-- Runs once, on first init of an empty Postgres data dir (mounted at
-- /docker-entrypoint-initdb.d). To re-run after changing it: `docker compose down -v` then `up`.
--
-- One row per USGS event, keyed on the event id. Connect UPSERTs the event fields as quakes are
-- ingested (status stays 'pending'); the reasoning worker later fills the model columns and flips
-- the status. UPSERT-on-id means USGS revisions overwrite the event fields and a cold-start/worker
-- failure self-heals on a later poll.

CREATE TABLE IF NOT EXISTS briefs (
    -- Event fields, from the Connect reshape (the source of truth for the quake).
    id             TEXT PRIMARY KEY,
    mag            DOUBLE PRECISION,
    place          TEXT,
    event_time     TIMESTAMPTZ,        -- USGS 'time'    (named event_* to avoid the reserved word / audit clash)
    event_updated  TIMESTAMPTZ,        -- USGS 'updated'
    lon            DOUBLE PRECISION,
    lat            DOUBLE PRECISION,
    depth          DOUBLE PRECISION,
    detail         TEXT,               -- per-event detail URL the worker will fetch
    title          TEXT,
    review_status  TEXT,               -- USGS review state (automatic|reviewed); distinct from workflow status below

    -- Tier-2 enrichment from the detail URL (Connect fetches + merges; null where absent).
    mag_type            TEXT,          -- magnitude type (ml, md, mww, ...)
    depth_error_km      DOUBLE PRECISION,
    horizontal_error_km DOUBLE PRECISION,
    num_stations        INTEGER,
    focal_mechanism     JSONB,         -- {strike, dip, rake} when a focal-mechanism/moment-tensor exists (~M4+)

    -- Model-filled fields (the reasoning worker populates these later; NULL until then).
    brief          TEXT,
    is_sequence    BOOLEAN,
    confidence     REAL,
    label          TEXT,

    -- Workflow + audit.
    status         TEXT NOT NULL DEFAULT 'pending',  -- pending|briefed|needs_review|unclassified|skipped
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Serve reads newest-first and filters by status.
CREATE INDEX IF NOT EXISTS briefs_event_time_idx ON briefs (event_time DESC);
CREATE INDEX IF NOT EXISTS briefs_status_idx     ON briefs (status);
