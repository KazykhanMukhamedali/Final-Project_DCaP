"""Central configuration for the tenderbot.kz pipeline.

Every value can be overridden with an environment variable, so the same code
works from the command line, from tests and from Airflow.
"""
from __future__ import annotations

import os
from pathlib import Path

# ---------------------------------------------------------------- paths
PROJECT_DIR = Path(os.getenv("TENDERBOT_PROJECT_DIR", Path(__file__).resolve().parents[1]))
DATA_DIR = PROJECT_DIR / "data"
RAW_DIR = DATA_DIR / "raw"              # scraper output (JSON, one file per run)
PROCESSED_DIR = DATA_DIR / "processed"  # cleaner output (CSV, one file per run)
DEBUG_DIR = DATA_DIR / "debug"          # screenshot + HTML of the first page, for troubleshooting
DB_PATH = Path(os.getenv("TENDERBOT_DB_PATH", DATA_DIR / "output.db"))
SCHEMA_PATH = PROJECT_DIR / "sql" / "create_tables.sql"

# ---------------------------------------------------------------- website
BASE_URL = os.getenv("TENDERBOT_BASE_URL", "https://tenderbot.kz")

# Listing pages to scrape, in order. "/lots" is the main catalogue ("Актуальные тендеры").
# The others are category pages with the same dynamic list; they are only visited
# if the target number of records has not been reached yet.
LIST_PATHS = [
    p.strip()
    for p in os.getenv(
        "TENDERBOT_LIST_PATHS",
        "/lots,/goszakup,/tendery-samruk-kazyna,/kommercheskie-tendery,/zakupki-nedropolzovatelej",
    ).split(",")
    if p.strip()
]

# A link counts as a lot card link if its URL path matches one of these patterns.
# Lot pages look like https://tenderbot.kz/tender/kalkulyator-25370090
LOT_LINK_PATTERNS = [
    r"^/tender/[^/?#]+-\d+/?$",
    r"^/(?:lot|lots|tender)/\d+/?$",
]

# ---------------------------------------------------------------- scraping limits
TARGET_RAW_RECORDS = int(os.getenv("TENDERBOT_TARGET_RECORDS", "400"))  # stop once we have this many
MAX_PAGES_PER_SECTION = int(os.getenv("TENDERBOT_MAX_PAGES", "25"))
MIN_CLEAN_RECORDS = int(os.getenv("TENDERBOT_MIN_RECORDS", "200"))      # assignment minimum

HEADLESS = os.getenv("TENDERBOT_HEADLESS", "1") == "1"
PAGE_TIMEOUT_MS = int(os.getenv("TENDERBOT_PAGE_TIMEOUT_MS", "45000"))
PAGE_RETRIES = int(os.getenv("TENDERBOT_PAGE_RETRIES", "3"))
# polite delay between page loads (seconds)
DELAY_MIN = float(os.getenv("TENDERBOT_DELAY_MIN", "2.0"))
DELAY_MAX = float(os.getenv("TENDERBOT_DELAY_MAX", "4.0"))
RESPECT_ROBOTS_TXT = os.getenv("TENDERBOT_RESPECT_ROBOTS", "1") == "1"

USER_AGENT = os.getenv(
    "TENDERBOT_USER_AGENT",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36",
)


def ensure_dirs() -> None:
    for d in (RAW_DIR, PROCESSED_DIR, DEBUG_DIR, DB_PATH.parent):
        d.mkdir(parents=True, exist_ok=True)
