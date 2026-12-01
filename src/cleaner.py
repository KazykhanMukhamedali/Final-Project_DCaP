"""Step 2 - clean and preprocess the raw scrape.

Input : data/raw/lots_raw_<timestamp>.json      (written by scraper.py)
Output: data/processed/lots_clean_<timestamp>.csv

Cleaning steps (each one is logged with row counts):
 1. Text normalisation  - Unicode NFKC, non-breaking/zero-width spaces removed, whitespace
                           collapsed, titles that repeat themselves ("X X ...") fixed,
                           first letter capitalised.
 2. Missing values       - placeholders such as "Доступно только по подписке" (paywalled),
                           "Не указано", "—" become NULL. Rows without lot_id / title / url
                           are dropped (they cannot be identified). Numeric fields are NOT
                           imputed (inventing a price would be fabricating data); region and
                           status get the explicit category "Не указано".
 3. Type conversion      - price "1 288 793,10 ₸" -> 1288793.1 (float), quantity "20 шт." ->
                           20.0 + unit "шт.", "14.10.2026" -> date, "Осталось 3 дня" -> 3 (int).
 4. Standardisation      - region inferred and mapped to one canonical name per region
                           ("г.Шымкент", "Шымкент" -> "г. Шымкент"); status mapped to a fixed set.
 5. Validation           - negative/zero prices and quantities, implausible dates and
                           end-before-start date pairs are set to NULL.
 6. De-duplication       - the same lot appears on several listing pages/sections; only the most
                           recent sighting per lot_id is kept. Exact duplicate rows are dropped too.
 7. Derived columns      - duration_days, days_left (computed when not shown), unit_price_kzt,
                           price_bucket, has_price, is_active.

Run standalone:  python -m src.cleaner data/raw/lots_raw_<timestamp>.json
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import re
import unicodedata
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

from src import config

log = logging.getLogger(__name__)

PAYWALL_MARKERS = ("доступно только по подписке", "по подписке", "необходимо войти",
                   "зарегистрируйтесь", "войдите")
EMPTY_MARKERS = {"", "-", "—", "–", "не указано", "не указан", "не указана", "не задано", "не задан",
                 "не задана", "нет", "нет данных", "n/a", "na", "null", "none", "nan"}
NOT_SPECIFIED = "Не указано"

# (regex on lower-cased text, canonical name). The earliest match in the text wins.
REGION_PATTERNS: list[tuple[str, str]] = [
    (r"\bастан|нур-султан", "г. Астана"),
    (r"\bалматы|алма-ат", "г. Алматы"),
    (r"шымкент", "г. Шымкент"),
    (r"абайск\w*\s+обл|област\w*\s+абай", "Абайская область"),
    (r"акмолинск|кокшетау", "Акмолинская область"),
    (r"актюбинск|актобе", "Актюбинская область"),
    (r"алматинск", "Алматинская область"),
    (r"атырау", "Атырауская область"),
    (r"восточно-казахстанск|\bвко\b|усть-каменогорск|өскемен", "Восточно-Казахстанская область"),
    (r"жамбылск|тараз", "Жамбылская область"),
    (r"жетысу|жетісу|талдыкорган", "Жетысуская область"),
    (r"западно-казахстанск|\bзко\b|уральск", "Западно-Казахстанская область"),
    (r"караганд", "Карагандинская область"),
    (r"костанай", "Костанайская область"),
    (r"кызылорд", "Кызылординская область"),
    (r"мангистау|мангыстау|актау", "Мангистауская область"),
    (r"павлодар", "Павлодарская область"),
    (r"северо-казахстанск|\bско\b|петропавловск", "Северо-Казахстанская область"),
    (r"туркестан", "Туркестанская область"),
    (r"улытау|ұлытау|жезказган", "Улытауская область"),
]

STATUS_RULES: list[tuple[str, str]] = [
    (r"при[её]м|подач", "Прием заявок"),
    (r"обсужд", "Обсуждение"),
    (r"не\s*состоял", "Закупка не состоялась"),
    (r"итог", "Итоги"),
    (r"отмен", "Отменен"),
    (r"приостанов", "Приостановлен"),
    (r"заверш", "Завершен"),
    (r"опубликов", "Опубликован"),
]

OUTPUT_COLUMNS = [
    "lot_id", "url", "title", "section", "lot_number", "customer", "region", "platform", "status",
    "price_kzt", "quantity", "unit", "unit_price_kzt", "start_date", "end_date", "duration_days",
    "days_left", "is_active", "has_price", "price_bucket", "scraped_at",
]


# ------------------------------------------------------------------ small helpers
def _is_missing(value: Any) -> bool:
    return value is None or (isinstance(value, float) and math.isnan(value)) or value is pd.NA


def normalize_text(value: Any) -> str | None:
    """Unicode-normalise, drop invisible characters and collapse whitespace."""
    if _is_missing(value):
        return None
    text = unicodedata.normalize("NFKC", str(value))
    text = re.sub(r"[\u200b-\u200d\u2060\ufeff]", "", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text or None


def to_missing(value: Any) -> str | None:
    """Turn placeholder / paywall texts into None."""
    text = normalize_text(value)
    if text is None:
        return None
    low = text.lower().strip(" .:")
    if low in EMPTY_MARKERS or any(marker in low for marker in PAYWALL_MARKERS):
        return None
    return text


def is_paywalled(value: Any) -> bool:
    text = normalize_text(value)
    return bool(text) and any(marker in text.lower() for marker in PAYWALL_MARKERS)


def fix_repeated_title(title: str | None) -> str | None:
    """'Услуги связи Услуги связи' -> 'Услуги связи';
    'Работы по мебели Работы по мебели по ТЗ заказчика' -> 'Работы по мебели по ТЗ заказчика'."""
    if not title:
        return title
    words = title.split()
    lowered = [w.lower() for w in words]
    for k in range(2, len(words) // 2 + 1):
        if lowered[k:2 * k] == lowered[:k]:
            return " ".join(words[k:])
    return title


def clean_title(value: Any) -> str | None:
    text = to_missing(value)
    if text is None:
        return None
    text = fix_repeated_title(text).strip(" .,;:-–—")
    return text[:1].upper() + text[1:] if text else None


def parse_amount(value: Any) -> float:
    """'1 288 793,10 ₸' -> 1288793.1 ; '6 300.00' -> 6300.0 ; junk -> NaN."""
    text = to_missing(value)
    if text is None:
        return math.nan
    negative = bool(re.match(r"^\s*[-−–]\s*\d", text))  # keep the sign so validation can reject it
    text = re.sub(r"[^\d,.]", "", text.replace("\u00a0", "").replace("\u202f", "").replace(" ", ""))
    if "," in text and "." in text:      # "1,234.56" -> thousands separator is ","
        text = text.replace(",", "")
    else:                                 # "1234,56" -> decimal comma
        text = text.replace(",", ".")
    if text.count(".") > 1:               # "1.234.567" -> thousands separator is "."
        text = text.replace(".", "")
    try:
        return -float(text) if negative else float(text)
    except ValueError:
        return math.nan


def split_quantity(value: Any) -> tuple[float, str | None]:
    """'20 шт.' -> (20.0, 'шт.') ; '1' -> (1.0, None)."""
    text = to_missing(value)
    if text is None:
        return math.nan, None
    m = re.match(r"^\s*(\d[\d\s]*(?:[.,]\d+)?)\s*(.*)$", text)
    if not m:
        return math.nan, None
    unit = m.group(2).strip(" ()") or None
    return parse_amount(m.group(1)), unit


def parse_days_left(value: Any) -> float:
    text = to_missing(value)
    if text is None:
        return math.nan
    m = re.search(r"(\d+)", text)
    return float(m.group(1)) if m else math.nan


def infer_region(*texts: Any) -> str | None:
    """Return the canonical region whose name appears first, checking texts in priority order."""
    for raw in texts:
        text = normalize_text(raw)
        if not text:
            continue
        low = text.lower()
        best: tuple[int, str] | None = None
        for pattern, canonical in REGION_PATTERNS:
            m = re.search(pattern, low)
            if m and (best is None or m.start() < best[0]):
                best = (m.start(), canonical)
        if best:
            return best[1]
    return None


def normalize_status(value: Any) -> str:
    text = to_missing(value)
    if text is None:
        return NOT_SPECIFIED
    low = text.lower()
    for pattern, canonical in STATUS_RULES:
        if re.search(pattern, low):
            return canonical
    return text[:1].upper() + text[1:]


def _parse_dates(series: pd.Series) -> pd.Series:
    first10 = series.map(lambda v: None if to_missing(v) is None else str(v).strip()[:10])
    parsed = pd.to_datetime(first10, format="%d.%m.%Y", errors="coerce")
    too_old = parsed < pd.Timestamp("2015-01-01")
    too_new = parsed > pd.Timestamp(datetime.now() + timedelta(days=3 * 365))
    return parsed.mask(too_old | too_new)


# ------------------------------------------------------------------ main cleaning routine
def clean_dataframe(raw: pd.DataFrame, today: date | None = None) -> tuple[pd.DataFrame, dict[str, int]]:
    stats: dict[str, int] = {"raw_rows": len(raw)}
    log.info("[clean] raw rows: %d", len(raw))
    df = raw.copy()
    for col in ("lot_id", "url", "title_raw", "lot_number_raw", "quantity_raw", "customer_raw",
                "status_raw", "platform_raw", "region_raw", "delivery_place_raw", "start_date_raw",
                "end_date_raw", "price_raw", "unit_raw", "days_left_raw", "section", "card_text",
                "scraped_at"):
        if col not in df.columns:
            df[col] = None

    # 1. text normalisation --------------------------------------------------------
    df["title"] = df["title_raw"].map(clean_title)
    df["url"] = df["url"].map(normalize_text)
    df["section"] = df["section"].map(lambda s: (normalize_text(s) or "").strip("/") or None)
    repeated = int((df["title_raw"].map(normalize_text) != df["title"]).sum())
    log.info("[clean] step 1 text normalisation: %d titles changed (whitespace / repeats / case)", repeated)

    # 2. missing values ------------------------------------------------------------
    stats["paywalled_lot_number"] = int(df["lot_number_raw"].map(is_paywalled).sum())
    stats["paywalled_customer"] = int(df["customer_raw"].map(is_paywalled).sum())
    df["lot_number"] = df["lot_number_raw"].map(to_missing)
    df["customer"] = df["customer_raw"].map(to_missing)
    df["platform"] = df["platform_raw"].map(to_missing)
    df["lot_id"] = pd.to_numeric(df["lot_id"], errors="coerce").astype("Int64")

    before = len(df)
    df = df.dropna(subset=["lot_id", "title", "url"])
    stats["dropped_missing_key_fields"] = before - len(df)
    log.info("[clean] step 2 missing values: %d paywalled lot numbers and %d paywalled customers -> NULL; "
             "%d rows dropped for missing lot_id/title/url",
             stats["paywalled_lot_number"], stats["paywalled_customer"], stats["dropped_missing_key_fields"])

    # 3. type conversion -----------------------------------------------------------
    df["price_kzt"] = df["price_raw"].map(parse_amount)
    qty = df["quantity_raw"].map(split_quantity)
    df["quantity"] = qty.map(lambda t: t[0])
    df["unit"] = df["unit_raw"].map(to_missing).fillna(qty.map(lambda t: t[1]))
    df["start_date"] = _parse_dates(df["start_date_raw"])
    df["end_date"] = _parse_dates(df["end_date_raw"])
    df["days_left"] = df["days_left_raw"].map(parse_days_left)
    df["scraped_at"] = pd.to_datetime(df["scraped_at"], errors="coerce", utc=True)
    log.info("[clean] step 3 type conversion: price parsed for %d rows, quantity for %d, start date %d, end date %d",
             df["price_kzt"].notna().sum(), df["quantity"].notna().sum(),
             df["start_date"].notna().sum(), df["end_date"].notna().sum())

    # 4. standardisation -------------------------------------------------------------
    df["region"] = [
        infer_region(r, d, t, c)
        for r, d, t, c in zip(df["region_raw"], df["delivery_place_raw"], df["title"], df["card_text"])
    ]
    df["status"] = df["status_raw"].map(normalize_status)
    log.info("[clean] step 4 standardisation: region found for %d rows, %d distinct statuses",
             df["region"].notna().sum(), df["status"].nunique())

    # 5. validation ------------------------------------------------------------------
    bad_price = df["price_kzt"] <= 0
    bad_qty = df["quantity"] <= 0
    bad_dates = df["end_date"].notna() & df["start_date"].notna() & (df["end_date"] < df["start_date"])
    df.loc[bad_price, "price_kzt"] = math.nan
    df.loc[bad_qty, "quantity"] = math.nan
    df.loc[bad_dates, "end_date"] = pd.NaT
    stats["invalid_values_nulled"] = int(bad_price.sum() + bad_qty.sum() + bad_dates.sum())
    log.info("[clean] step 5 validation: %d non-positive prices, %d non-positive quantities, "
             "%d end-before-start dates set to NULL", bad_price.sum(), bad_qty.sum(), bad_dates.sum())

    # 6. de-duplication --------------------------------------------------------------
    before = len(df)
    df = df.sort_values("scraped_at").drop_duplicates(subset=["lot_id"], keep="last")
    stats["duplicates_removed"] = before - len(df)
    log.info("[clean] step 6 de-duplication: %d duplicate rows removed (same lot_id seen on several pages)",
             stats["duplicates_removed"])

    # 7. derived columns ---------------------------------------------------------------
    today = today or date.today()
    scrape_day = df["scraped_at"].dt.tz_convert(None).dt.normalize().fillna(pd.Timestamp(today))
    computed_left = (df["end_date"] - scrape_day).dt.days
    df["days_left"] = df["days_left"].fillna(computed_left.where(computed_left >= 0))
    df["duration_days"] = (df["end_date"] - df["start_date"]).dt.days
    df["unit_price_kzt"] = (df["price_kzt"] / df["quantity"]).round(2)
    df["has_price"] = df["price_kzt"].notna().astype(int)
    df["is_active"] = (df["end_date"].notna() & (df["end_date"] >= scrape_day)).astype(int)
    df["price_bucket"] = pd.cut(
        df["price_kzt"],
        bins=[0, 100_000, 1_000_000, 10_000_000, math.inf],
        labels=["до 100 тыс.", "100 тыс. – 1 млн", "1 – 10 млн", "более 10 млн"],
    ).astype(object)
    df["region"] = df["region"].fillna(NOT_SPECIFIED)

    # final shape --------------------------------------------------------------------------
    df["start_date"] = df["start_date"].dt.strftime("%Y-%m-%d")
    df["end_date"] = df["end_date"].dt.strftime("%Y-%m-%d")
    df["scraped_at"] = df["scraped_at"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    for col in ("days_left", "duration_days"):
        df[col] = df[col].astype("Int64")
    df = df[OUTPUT_COLUMNS].sort_values(["end_date", "lot_id"], na_position="last").reset_index(drop=True)
    stats["clean_rows"] = len(df)
    log.info("[clean] clean rows: %d (from %d raw)", len(df), stats["raw_rows"])
    return df, stats


def clean(raw_path: str | Path, output_path: Path | None = None,
          min_records: int | None = None) -> tuple[Path, dict[str, int]]:
    """Read a raw JSON file, clean it, write CSV. Returns (csv_path, stats)."""
    config.ensure_dirs()
    raw_path = Path(raw_path)
    min_records = config.MIN_CLEAN_RECORDS if min_records is None else min_records
    log.info("=== CLEAN START: %s ===", raw_path)

    payload = json.loads(raw_path.read_text(encoding="utf-8"))
    records = payload["records"] if isinstance(payload, dict) else payload
    df, stats = clean_dataframe(pd.DataFrame(records))

    if len(df) < min_records:
        raise ValueError(
            f"Only {len(df)} clean records (minimum is {min_records}). Increase "
            "TENDERBOT_TARGET_RECORDS / TENDERBOT_MAX_PAGES or add listing sections in src/config.py."
        )

    output_path = output_path or config.PROCESSED_DIR / raw_path.name.replace("lots_raw_", "lots_clean_").replace(".json", ".csv")
    df.to_csv(output_path, index=False, encoding="utf-8")
    log.info("Missing values left per column:\n%s", df.isna().sum().to_string())
    log.info("=== CLEAN DONE: %d clean records saved to %s ===", len(df), output_path)
    return output_path, stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Clean a raw tenderbot.kz scrape")
    parser.add_argument("raw_path", help="path to data/raw/lots_raw_<timestamp>.json")
    parser.add_argument("--min-records", type=int, default=None)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    path, stats = clean(args.raw_path, min_records=args.min_records)
    print(path, stats)


if __name__ == "__main__":
    main()
