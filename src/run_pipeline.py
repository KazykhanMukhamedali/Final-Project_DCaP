"""Run scrape -> clean -> load -> verify once, without Airflow (useful for testing).

Run:  python -m src.run_pipeline
"""
import logging

from src.cleaner import clean
from src.loader import load, verify
from src.scraper import scrape

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    raw_path = scrape()
    clean_path, stats = clean(raw_path)
    load(clean_path, raw_path=str(raw_path), raw_rows=stats["raw_rows"])
    verify()
