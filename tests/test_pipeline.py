"""Tests. Run with:  pytest -v

The unit tests need only pandas. The end-to-end tests start a local mock of a
JavaScript-rendered tender site (tests/mock_site.py) and need Playwright's Chromium;
they are skipped automatically if it is not installed.
"""
from __future__ import annotations

import json
import math
import sqlite3

import pandas as pd
import pytest

from src import config
from src.cleaner import (clean, clean_dataframe, fix_repeated_title, infer_region, normalize_status,
                         parse_amount, split_quantity, to_missing)
from src.scraper import parse_card_text


# ------------------------------------------------------------------ unit tests
def test_fix_repeated_title():
    assert fix_repeated_title("Услуги связи Услуги связи") == "Услуги связи"
    assert fix_repeated_title("Работы по мебели Работы по мебели по ТЗ") == "Работы по мебели по ТЗ"
    assert fix_repeated_title("Бумага А4") == "Бумага А4"


@pytest.mark.parametrize("raw, expected", [
    ("1 288 793,10 ₸", 1288793.10), ("126 000.00", 126000.0), ("6\u00a0300", 6300.0),
    ("1,234.5", 1234.5), ("-5 ₸", -5.0), ("Не указана", None), (None, None),
])
def test_parse_amount(raw, expected):
    value = parse_amount(raw)
    assert (math.isnan(value) if expected is None else value == pytest.approx(expected))


def test_split_quantity():
    assert split_quantity("20 шт.") == (20.0, "шт.")
    q, unit = split_quantity("Доступно только по подписке")
    assert math.isnan(q) and unit is None


def test_missing_markers():
    assert to_missing("Доступно только по подписке") is None
    assert to_missing("  —  ") is None
    assert to_missing("ТОО Ромашка") == "ТОО Ромашка"


def test_infer_region():
    assert infer_region(None, "г.Шымкент, Абайский район, ул. 1") == "г. Шымкент"
    assert infer_region("Не задан", None, "Кассовая техника (г. Алматы)") == "г. Алматы"
    assert infer_region("634620100, Восточно-Казахстанская область, Зайсанский район") == "Восточно-Казахстанская область"
    assert infer_region("Туркестанская область") == "Туркестанская область"   # not "Астана"
    assert infer_region("Канцтовары") is None


def test_normalize_status():
    assert normalize_status("Опубликовано прием заявок") == "Прием заявок"
    assert normalize_status(None) == "Не указано"


def test_parse_card_text():
    text = ("Ведро\n№ лота:\nДоступно только по подписке\nКол-во: 6\nЗаказчик: Доступно только по подписке\n"
            "Начало: 12.10.2026\nОкончание: 14.10.2026\n26 785,71 ₸ (Одна услуга)\nСтатус: Прием заявок\n"
            "Осталось 3 дня")
    out = parse_card_text(text)
    assert out["quantity_raw"] == "6"
    assert out["start_date_raw"] == "12.10.2026" and out["end_date_raw"] == "14.10.2026"
    assert out["price_raw"].replace("\u00a0", " ") == "26 785,71"
    assert out["unit_raw"] == "Одна услуга"
    assert out["lot_number_raw"] == "Доступно только по подписке"
    assert out["days_left_raw"] == "Осталось 3 дня"


def test_clean_dataframe_dedup_and_types():
    base = {"url": "https://tenderbot.kz/tender/vedro-1", "lot_id": "1", "title_raw": "  ведро  ",
            "price_raw": "1 000 ₸", "quantity_raw": "2 шт.", "start_date_raw": "01.11.2026",
            "end_date_raw": "05.11.2026", "status_raw": "Прием заявок", "card_text": "Ведро г. Алматы",
            "scraped_at": "2026-11-02T06:00:00+00:00", "section": "/lots"}
    rows = [base, dict(base, section="/goszakup", scraped_at="2026-11-02T06:05:00+00:00"),  # duplicate lot
            dict(base, lot_id="2", url="https://tenderbot.kz/tender/x-2", title_raw=None),  # no title
            dict(base, lot_id="3", url="https://tenderbot.kz/tender/y-3", price_raw="-5 ₸",
                 end_date_raw="01.10.2026")]                                                # invalid values
    df, stats = clean_dataframe(pd.DataFrame(rows))
    assert stats["duplicates_removed"] == 1
    assert stats["dropped_missing_key_fields"] == 1
    assert len(df) == 2
    lot1 = df[df["lot_id"] == 1].iloc[0]
    assert lot1["title"] == "Ведро" and lot1["price_kzt"] == 1000.0 and lot1["unit_price_kzt"] == 500.0
    assert lot1["section"] == "goszakup"            # the most recent sighting is kept
    assert lot1["region"] == "г. Алматы" and lot1["duration_days"] == 4
    lot3 = df[df["lot_id"] == 3].iloc[0]
    assert pd.isna(lot3["price_kzt"]) and pd.isna(lot3["end_date"])


# ------------------------------------------------------------------ end-to-end on the mock site
def _chromium_available() -> bool:
    try:
        from playwright.sync_api import sync_playwright
        with sync_playwright() as pw:
            pw.chromium.launch().close()
        return True
    except Exception:
        return False


needs_browser = pytest.mark.skipif(not _chromium_available(), reason="Playwright Chromium not installed")


@pytest.fixture()
def mock_env(tmp_path, monkeypatch):
    from tests.mock_site import start_mock_server

    server, base_url = start_mock_server()
    for name, value in {
        "BASE_URL": base_url, "RAW_DIR": tmp_path / "raw", "PROCESSED_DIR": tmp_path / "processed",
        "DEBUG_DIR": tmp_path / "debug", "DB_PATH": tmp_path / "output.db",
        "DELAY_MIN": 0.0, "DELAY_MAX": 0.1, "RESPECT_ROBOTS_TXT": False, "PAGE_TIMEOUT_MS": 8000,
        "PAGE_RETRIES": 1,
    }.items():
        monkeypatch.setattr(config, name, value)
    yield tmp_path
    server.shutdown()


@needs_browser
def test_end_to_end_pagination(mock_env, monkeypatch):
    from src.loader import load, verify
    from src.scraper import scrape

    monkeypatch.setattr(config, "LIST_PATHS", ["/lots", "/goszakup"])
    raw_path = scrape(target=330, max_pages=20)
    payload = json.loads(raw_path.read_text(encoding="utf-8"))
    unique = {r["url"] for r in payload["records"]}
    assert len(unique) >= 330                     # needed the second section to reach the target
    assert len(payload["records"]) > len(unique)  # repeated cards kept in raw data

    clean_path, stats = clean(raw_path)
    assert stats["duplicates_removed"] > 0 and stats["clean_rows"] >= 200
    result = load(clean_path, run_id="pytest", raw_path=str(raw_path), raw_rows=stats["raw_rows"])
    assert result["inserted"] == stats["clean_rows"]
    assert verify()["total_rows"] == stats["clean_rows"]

    # second load of the same data updates instead of duplicating
    again = load(clean_path, run_id="pytest-2")
    assert again["inserted"] == 0 and again["updated"] == stats["clean_rows"]
    with sqlite3.connect(config.DB_PATH) as conn:
        assert conn.execute("SELECT COUNT(*) FROM pipeline_runs").fetchone()[0] == 2


@needs_browser
def test_click_to_load_more(mock_env, monkeypatch):
    from src.scraper import scrape

    monkeypatch.setattr(config, "LIST_PATHS", ["/clicklots"])
    raw_path = scrape(target=150, max_pages=10)
    unique = {r["url"] for r in json.loads(raw_path.read_text(encoding="utf-8"))["records"]}
    assert len(unique) >= 150                     # only possible by clicking "Показать ещё"
