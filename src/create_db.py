"""Create the SQLite database and tables from sql/create_tables.sql.

Run:  python -m src.create_db
"""
import logging
import sqlite3

from src import config
from src.loader import init_db

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    db = init_db()
    with sqlite3.connect(db) as conn:
        for (sql,) in conn.execute("SELECT sql FROM sqlite_master WHERE type='table' AND sql IS NOT NULL"):
            print(sql, end=";\n\n")
    print(f"Database ready: {config.DB_PATH}")
