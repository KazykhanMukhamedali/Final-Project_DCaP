"""
### tenderbot.kz pipeline: website → SQLite

Runs **once a day at 06:00 (Asia/Almaty)**:

`init_db` → `scrape` → `clean` → `load` → `verify`

| task | what it does |
|------|--------------|
| init_db | applies `sql/create_tables.sql` (idempotent) |
| scrape  | Playwright opens https://tenderbot.kz/lots, waits for the JavaScript-rendered lot cards, paginates, writes `data/raw/*.json` |
| clean   | normalises text, handles missing values, converts types, removes duplicates, writes `data/processed/*.csv` |
| load    | UPSERTs the CSV into `data/output.db` (table `tenders`) and records the run in `pipeline_runs` |
| verify  | checks row counts / data quality and logs a summary |

File paths are passed between tasks through XCom. Every task retries automatically.
Works with Airflow 2.4+ and Airflow 3.x.
"""
from __future__ import annotations

import logging
import os
import sys
from datetime import timedelta
from pathlib import Path

import pendulum

try:  # Airflow 3.x
    from airflow.sdk import DAG
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2.x
    from airflow import DAG
    from airflow.operators.python import PythonOperator

# Make "src" importable no matter where Airflow runs the task from.
PROJECT_DIR = Path(os.getenv("TENDERBOT_PROJECT_DIR", Path(__file__).resolve().parent))
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))

log = logging.getLogger("tenderbot_pipeline")


# Heavy imports (pandas, playwright) happen inside the tasks, not at DAG parse time.
def task_init_db() -> str:
    from src.loader import init_db

    db_path = init_db()
    log.info("Database ready at %s", db_path)
    return db_path


def task_scrape() -> str:
    from src.scraper import scrape

    raw_path = scrape()
    log.info("Raw file for the next task: %s", raw_path)
    return str(raw_path)


def task_clean(ti) -> dict:
    from src.cleaner import clean

    raw_path = ti.xcom_pull(task_ids="scrape")
    if not raw_path:
        raise ValueError("No raw file path received from the scrape task")
    clean_path, stats = clean(raw_path)
    log.info("Cleaning statistics: %s", stats)
    return {"raw_path": raw_path, "clean_path": str(clean_path), "stats": stats}


def task_load(ti, run_id) -> dict:
    from src.loader import load

    result = ti.xcom_pull(task_ids="clean")
    stats = load(
        result["clean_path"],
        run_id=run_id,
        raw_path=result["raw_path"],
        raw_rows=result["stats"]["raw_rows"],
    )
    log.info("Load statistics: %s", stats)
    return stats


def task_verify() -> dict:
    from src.loader import verify

    return verify()


def on_task_failure(context) -> None:
    ti = context.get("task_instance")
    log.error(
        "Task %s failed on try %s (run %s): %s",
        getattr(ti, "task_id", "?"), getattr(ti, "try_number", "?"),
        context.get("run_id"), context.get("exception"),
    )


default_args = {
    "owner": "final-project-team",
    "retries": 2,                              # each task is retried twice
    "retry_delay": timedelta(minutes=3),
    "retry_exponential_backoff": True,         # 3 min, then ~6 min
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": on_task_failure,
}

with DAG(
    dag_id="tenderbot_pipeline",
    description="Scrape tenderbot.kz (JS-rendered) -> clean -> load into SQLite",
    schedule="0 6 * * *",                      # once every 24 hours, 06:00
    start_date=pendulum.datetime(2026, 11, 1, tz="Asia/Almaty"),
    catchup=False,                             # do not back-fill past days
    max_active_runs=1,                         # never two runs at the same time
    dagrun_timeout=timedelta(hours=2),
    default_args=default_args,
    tags=["final-project", "scraping", "playwright", "sqlite"],
    doc_md=__doc__,
) as dag:
    init_db = PythonOperator(task_id="init_db", python_callable=task_init_db)
    scrape = PythonOperator(
        task_id="scrape",
        python_callable=task_scrape,
        retries=3,                             # network work: one extra retry
        execution_timeout=timedelta(minutes=60),
    )
    clean = PythonOperator(task_id="clean", python_callable=task_clean)
    load = PythonOperator(task_id="load", python_callable=task_load)
    verify = PythonOperator(task_id="verify", python_callable=task_verify)

    init_db >> scrape >> clean >> load >> verify
