-- =====================================================================
-- Schema for data/output.db (SQLite 3)
-- Source: https://tenderbot.kz  (public list of tender lots, Kazakhstan)
-- Applied by: python -m src.create_db   (also run by the Airflow DAG)
-- Safe to run many times (IF NOT EXISTS).
-- =====================================================================

PRAGMA foreign_keys = ON;

-- One row per tender lot. Daily runs UPSERT by lot_id, so a lot that is seen
-- again gets its fields refreshed instead of being inserted twice.
CREATE TABLE IF NOT EXISTS tenders (
    lot_id          INTEGER PRIMARY KEY,               -- numeric id from the lot URL (/tender/<slug>-<id>)
    url             TEXT    NOT NULL UNIQUE,           -- link to the lot page
    title           TEXT    NOT NULL,                  -- what is being purchased (normalised)
    section         TEXT,                              -- listing page the lot was found on, e.g. 'lots'
    lot_number      TEXT,                              -- official lot number; NULL when shown only to subscribers
    customer        TEXT,                              -- buyer organisation; NULL when shown only to subscribers
    region          TEXT    NOT NULL DEFAULT 'Не указано',  -- canonical region / city of republican significance
    platform        TEXT,                              -- source procurement platform, if shown
    status          TEXT    NOT NULL DEFAULT 'Не указано',  -- standardised status, e.g. 'Прием заявок'
    price_kzt       REAL    CHECK (price_kzt IS NULL OR price_kzt > 0),   -- total lot amount, tenge
    quantity        REAL    CHECK (quantity IS NULL OR quantity > 0),
    unit            TEXT,                              -- unit of measure, e.g. 'шт.', 'Одна услуга'
    unit_price_kzt  REAL,                              -- price_kzt / quantity
    start_date      TEXT,                              -- ISO 8601 date 'YYYY-MM-DD' (application start)
    end_date        TEXT,                              -- ISO 8601 date 'YYYY-MM-DD' (application deadline)
    duration_days   INTEGER,                           -- end_date - start_date
    days_left       INTEGER,                           -- days until deadline at scrape time
    is_active       INTEGER NOT NULL DEFAULT 0 CHECK (is_active IN (0, 1)),  -- deadline not passed at scrape time
    has_price       INTEGER NOT NULL DEFAULT 0 CHECK (has_price IN (0, 1)),
    price_bucket    TEXT,                              -- 'до 100 тыс.', '100 тыс. – 1 млн', '1 – 10 млн', 'более 10 млн'
    scraped_at      TEXT    NOT NULL,                  -- UTC timestamp of the scrape
    first_loaded_at TEXT    NOT NULL,                  -- first pipeline run that saw this lot
    last_loaded_at  TEXT    NOT NULL                   -- latest pipeline run that saw this lot
);

CREATE INDEX IF NOT EXISTS idx_tenders_end_date ON tenders (end_date);
CREATE INDEX IF NOT EXISTS idx_tenders_region   ON tenders (region);
CREATE INDEX IF NOT EXISTS idx_tenders_status   ON tenders (status);

-- One row per pipeline run: an audit trail that proves each run executed end to end.
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    airflow_run_id  TEXT,                              -- Airflow run_id, or 'manual' when run from the CLI
    raw_file        TEXT,
    clean_file      TEXT,
    raw_rows        INTEGER,
    clean_rows      INTEGER,
    inserted_rows   INTEGER,
    updated_rows    INTEGER,
    total_rows      INTEGER,                           -- rows in tenders after this run
    loaded_at       TEXT    NOT NULL
);
