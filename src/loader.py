"""Step 3 - load the cleaned CSV into SQLite (data/output.db).

* init_db()  applies sql/create_tables.sql (idempotent).
* load()     UPSERTs every row by lot_id inside one transaction: new lots are inserted,
             lots seen before are updated, and first_loaded_at is preserved.
             One row is written to pipeline_runs as an audit trail.
* verify()   checks the table after loading and logs a summary that proves the run worked.

Run standalone:  python -m src.loader data/processed/lots_clean_<timestamp>.csv
"""
from __future__ import annotations

import argparse
import logging
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import pandas as pd

from src import config
from src.cleaner import OUTPUT_COLUMNS

log = logging.getLogger(__name__)

_UPDATABLE = [c for c in OUTPUT_COLUMNS if c != "lot_id"]
UPSERT_SQL = f"""
INSERT INTO tenders ({", ".join(OUTPUT_COLUMNS)}, first_loaded_at, last_loaded_at)
VALUES ({", ".join("?" for _ in OUTPUT_COLUMNS)}, ?, ?)
ON CONFLICT(lot_id) DO UPDATE SET
    {", ".join(f"{c} = excluded.{c}" for c in _UPDATABLE)},
    last_loaded_at = excluded.last_loaded_at
"""


@contextmanager
def connect(db_path: Path | None = None) -> Iterator[sqlite3.Connection]:
    """Open the database; commit on success, roll back on error, always close."""
    db_path = Path(db_path or config.DB_PATH)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA foreign_keys = ON")
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db(db_path: Path | None = None, schema_path: Path | None = None) -> str:
    schema_path = Path(schema_path or config.SCHEMA_PATH)
    with connect(db_path) as conn:
        conn.executescript(schema_path.read_text(encoding="utf-8"))
        tables = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
    log.info("Schema applied from %s; tables: %s", schema_path, tables)
    return str(db_path or config.DB_PATH)


def _to_python(value: Any) -> Any:
    """pandas NaN / NA / numpy scalars -> plain Python values SQLite understands."""
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return None
    return value.item() if hasattr(value, "item") else value


def load(clean_path: str | Path, db_path: Path | None = None, run_id: str = "manual",
         raw_path: str | None = None, raw_rows: int | None = None) -> dict[str, Any]:
    """Upsert the cleaned CSV into the tenders table. Returns load statistics."""
    clean_path = Path(clean_path)
    log.info("=== LOAD START: %s -> %s ===", clean_path, db_path or config.DB_PATH)
    init_db(db_path)

    df = pd.read_csv(clean_path, dtype={"lot_number": "string", "unit": "string"})
    missing = [c for c in OUTPUT_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Clean file is missing columns: {missing}")
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows = [
        tuple(_to_python(v) for v in rec) + (now, now)  # + first_loaded_at, last_loaded_at
        for rec in df[OUTPUT_COLUMNS].itertuples(index=False, name=None)
    ]

    with connect(db_path) as conn:  # one transaction: all rows or none
        before = conn.execute("SELECT COUNT(*) FROM tenders").fetchone()[0]
        existing = {r[0] for r in conn.execute("SELECT lot_id FROM tenders")}
        conn.executemany(UPSERT_SQL, rows)
        after = conn.execute("SELECT COUNT(*) FROM tenders").fetchone()[0]
        inserted = after - before
        updated = sum(1 for r in rows if r[0] in existing)
        conn.execute(
            "INSERT INTO pipeline_runs (airflow_run_id, raw_file, clean_file, raw_rows, clean_rows, "
            "inserted_rows, updated_rows, total_rows, loaded_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (run_id, raw_path, str(clean_path), raw_rows, len(rows), inserted, updated, after, now),
        )

    stats = {"clean_rows": len(rows), "inserted": inserted, "updated": updated, "total_in_table": after}
    log.info("=== LOAD DONE: %d rows processed, %d inserted, %d updated, %d total rows in tenders ===",
             len(rows), inserted, updated, after)
    return stats


def verify(db_path: Path | None = None, min_rows: int | None = None) -> dict[str, Any]:
    """Sanity-check the database and log a summary. Raises if the table is too small."""
    min_rows = config.MIN_CLEAN_RECORDS if min_rows is None else min_rows
    with connect(db_path) as conn:
        total = conn.execute("SELECT COUNT(*) FROM tenders").fetchone()[0]
        nulls = conn.execute(
            "SELECT SUM(title IS NULL OR title = ''), SUM(url IS NULL) FROM tenders"
        ).fetchone()
        with_price, avg_price = conn.execute(
            "SELECT COUNT(price_kzt), ROUND(AVG(price_kzt), 2) FROM tenders"
        ).fetchone()
        by_region = conn.execute(
            "SELECT region, COUNT(*) FROM tenders GROUP BY region ORDER BY 2 DESC LIMIT 5"
        ).fetchall()
        by_status = conn.execute(
            "SELECT status, COUNT(*) FROM tenders GROUP BY status ORDER BY 2 DESC"
        ).fetchall()
        sample = conn.execute(
            "SELECT lot_id, title, price_kzt, end_date, region FROM tenders ORDER BY last_loaded_at DESC LIMIT 5"
        ).fetchall()
        last_run = conn.execute(
            "SELECT run_id, airflow_run_id, clean_rows, inserted_rows, updated_rows, total_rows, loaded_at "
            "FROM pipeline_runs ORDER BY run_id DESC LIMIT 1"
        ).fetchone()

    log.info("=== VERIFY: %d rows in tenders ===", total)
    log.info("Rows with price: %d, average price: %s KZT", with_price, avg_price)
    log.info("Top regions: %s", by_region)
    log.info("Statuses: %s", by_status)
    for row in sample:
        log.info("Sample row: %s", row)
    log.info("Last pipeline_runs entry: %s", last_run)

    if nulls[0] or nulls[1]:
        raise ValueError(f"Data quality check failed: {nulls[0]} rows without title, {nulls[1]} without url")
    if total < min_rows:
        raise ValueError(f"Only {total} rows in tenders, expected at least {min_rows}")
    log.info("=== VERIFY PASSED: pipeline finished successfully ===")
    return {"total_rows": total, "rows_with_price": with_price, "last_run": list(last_run or [])}


def main() -> None:
    parser = argparse.ArgumentParser(description="Load a cleaned CSV into SQLite")
    parser.add_argument("clean_path", help="path to data/processed/lots_clean_<timestamp>.csv")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    print(load(args.clean_path))
    print(verify())


if __name__ == "__main__":
    main()
