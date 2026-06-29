-- Raw job postings table (sink for Kafka consumer, Phase 1)
CREATE TABLE IF NOT EXISTS raw_job_postings (
    id              BIGSERIAL PRIMARY KEY,
    fingerprint     TEXT NOT NULL UNIQUE,      -- dedup hash
    source          TEXT NOT NULL,             -- greenhouse | lever | github_jobs
    company         TEXT NOT NULL,
    title           TEXT NOT NULL,
    location        TEXT,
    remote          BOOLEAN,
    url             TEXT NOT NULL,
    description     TEXT,
    salary_raw      TEXT,                      -- unparsed, for later extraction
    posted_at       TIMESTAMPTZ,
    scraped_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    raw_payload     JSONB                      -- full source record
);

CREATE INDEX IF NOT EXISTS idx_raw_jobs_company   ON raw_job_postings(company);
CREATE INDEX IF NOT EXISTS idx_raw_jobs_source    ON raw_job_postings(source);
CREATE INDEX IF NOT EXISTS idx_raw_jobs_scraped   ON raw_job_postings(scraped_at DESC);
CREATE INDEX IF NOT EXISTS idx_raw_jobs_fp        ON raw_job_postings(fingerprint);

-- CDC change log (Phase 3 prep — create now, populate later)
CREATE TABLE IF NOT EXISTS job_change_log (
    id              BIGSERIAL PRIMARY KEY,
    fingerprint     TEXT NOT NULL,
    field_changed   TEXT NOT NULL,
    old_value       TEXT,
    new_value       TEXT,
    detected_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Scrape run log (for observability + Prefect)
CREATE TABLE IF NOT EXISTS scrape_runs (
    id              BIGSERIAL PRIMARY KEY,
    source          TEXT NOT NULL,
    started_at      TIMESTAMPTZ NOT NULL,
    finished_at     TIMESTAMPTZ,
    jobs_found      INT DEFAULT 0,
    jobs_new        INT DEFAULT 0,
    error           TEXT,
    status          TEXT NOT NULL DEFAULT 'running'  -- running | success | error
);

-- Phase 3: Company hiring signals (written by Flink / streaming job)
CREATE TABLE IF NOT EXISTS company_hiring_signals (
    company              TEXT PRIMARY KEY,
    window_days          INT,
    postings_in_window   INT,
    changes_in_window    INT,
    avg_salary_k         DOUBLE PRECISION,
    salary_changes       INT,
    hiring_velocity      DOUBLE PRECISION,
    computed_at          TIMESTAMPTZ
);

-- Phase 4: Users table for JWT auth
CREATE TABLE IF NOT EXISTS users (
    id              BIGSERIAL PRIMARY KEY,
    email           TEXT NOT NULL UNIQUE,
    hashed_password TEXT NOT NULL,
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Phase 4: pgvector embeddings
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS job_embeddings (
    fingerprint  TEXT PRIMARY KEY REFERENCES raw_job_postings(fingerprint) ON DELETE CASCADE,
    embedding    vector(384),
    embedded_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_job_embeddings_hnsw
    ON job_embeddings USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);
