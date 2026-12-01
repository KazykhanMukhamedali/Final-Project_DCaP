# tenderbot.kz → SQLite: a mini data pipeline

Scrapes the public list of tender lots from **https://tenderbot.kz** with **Playwright**,
cleans it with **pandas**, stores it in **SQLite**, and runs the whole thing once a day
with **Apache Airflow**.

```
 tenderbot.kz/lots ──► scrape ──► data/raw/*.json ──► clean ──► data/processed/*.csv ──► load ──► data/output.db ──► verify
 (JavaScript list)   (Playwright)                    (pandas)                           (SQLite)    table "tenders"
```

---

## 1. Website

**tenderbot.kz** is a Kazakhstan tender aggregator. It collects procurement lots from the
state portal goszakup.gov.kz, the Samruk-Kazyna portal zakup.sk.kz, the subsoil users' portal
tizilim.gov.kz and more than a hundred commercial trading platforms, and shows them in one
searchable list.

**What we collect** (from the public catalogue `/lots`, without logging in), one record per lot:

| field | example |
|---|---|
| title | "Бумага для офисного оборудования формат А4" |
| lot id and URL | `25370090`, `https://tenderbot.kz/tender/kalkulyator-25370090` |
| quantity and unit | `20`, `шт.` |
| price (when shown) | `126 000.00 ₸` |
| application start / end date | `12.10.2026` / `14.10.2026` |
| status, days left | "Прием заявок", "Осталось 2 дня" |
| region (inferred from the card text) | "г. Алматы" |

Some fields (official lot number, customer name) are shown only to paying subscribers; for guests
the card says "Доступно только по подписке". We do **not** log in, so these are stored as `NULL`.

### Why this site needs a browser (JavaScript rendering)

tenderbot.kz is a Nuxt (Vue.js) application. The HTML the server sends contains the filter panel
and a **"Ищем…"** ("searching…") placeholder, but **no lot cards**. The cards are requested from
the site's API and inserted into the page by JavaScript after it loads. A plain HTTP request
therefore gets no data. You can check this yourself:

* Chrome → F12 → `Ctrl+Shift+P` → type **Disable JavaScript** → reload `https://tenderbot.kz/lots`:
  the list of tenders disappears.
* `curl -s https://tenderbot.kz/lots | grep -c '/tender/'`: counts lot links in the raw HTML
  (it was 0 when this project was written; a server-rendered list would give a number > 0).

The scraper handles this by waiting for the cards to appear, waiting until their number stops
changing, scrolling to trigger lazy loading, paginating, and retrying slow pages (details in
`src/scraper.py`).

### Responsible scraping

* reads `robots.txt` and skips anything it disallows;
* waits 2–4 seconds between page loads and visits only ~10–20 pages per run;
* runs at most once per day;
* collects only data that is shown publicly to every visitor.

---

## 2. Project structure

```
tenderbot_pipeline/
├── README.md
├── requirements.txt
├── airflow_dag.py          # Airflow DAG: init_db → scrape → clean → load → verify
├── .airflowignore          # Airflow parses only airflow_dag.py in this folder
├── sql/
│   └── create_tables.sql   # table creation script (schema of the SQLite database)
├── src/
│   ├── config.py           # URLs, paths, limits (all overridable with env variables)
│   ├── scraper.py          # step 1: Playwright scraper
│   ├── cleaner.py          # step 2: cleaning & preprocessing
│   ├── loader.py           # step 3: load into SQLite + verify
│   ├── create_db.py        # creates the database from sql/create_tables.sql
│   └── run_pipeline.py     # runs all steps once without Airflow
├── tests/
│   ├── test_pipeline.py    # unit tests + end-to-end tests
│   └── mock_site.py        # local imitation of a JavaScript-rendered tender list (offline testing)
└── data/
    ├── output.db           # the SQLite database (created by the pipeline)
    ├── raw/                # scraper output, one JSON per run
    ├── processed/          # cleaner output, one CSV per run
    └── debug/              # screenshot + HTML of the first page of the last run
```

---

## 3. Database schema

The full script is `sql/create_tables.sql`. Create the database with `python -m src.create_db`
(the DAG also does it in its first task).

**Table `tenders`**: one row per lot. Primary key `lot_id`. Each run UPSERTs by `lot_id`: new lots
are inserted, lots seen again are updated, `first_loaded_at` is kept.

| column | type | notes |
|---|---|---|
| lot_id | INTEGER PK | numeric id from the lot URL |
| url | TEXT NOT NULL UNIQUE | lot page |
| title | TEXT NOT NULL | normalised title |
| section | TEXT | listing page the lot was found on (`lots`, `goszakup`, …) |
| lot_number, customer | TEXT | NULL when shown only to subscribers |
| region | TEXT NOT NULL | canonical region, or 'Не указано' |
| platform | TEXT | source platform, if shown |
| status | TEXT NOT NULL | standardised status, or 'Не указано' |
| price_kzt | REAL | CHECK > 0 or NULL |
| quantity | REAL | CHECK > 0 or NULL |
| unit | TEXT | 'шт.', 'Одна услуга', … |
| unit_price_kzt | REAL | price_kzt / quantity |
| start_date, end_date | TEXT | ISO dates `YYYY-MM-DD` |
| duration_days, days_left | INTEGER | derived |
| is_active, has_price | INTEGER 0/1 | derived flags |
| price_bucket | TEXT | 'до 100 тыс.', '100 тыс. – 1 млн', '1 – 10 млн', 'более 10 млн' |
| scraped_at, first_loaded_at, last_loaded_at | TEXT | UTC timestamps |

Indexes on `end_date`, `region`, `status`.

**Table `pipeline_runs`**: one row per run (Airflow run id, file names, raw/clean/inserted/updated
row counts, total rows). This is an audit trail proving each run went end to end.

---

## 4. Setup

Airflow runs on **Linux or macOS**. On **Windows, use WSL2** (Ubuntu) and run everything inside it.
Python **3.10–3.13**.

```bash
cd tenderbot_pipeline
python3 -m venv .venv
source .venv/bin/activate

# 1) Airflow, with its official constraints file (prevents dependency conflicts)
PY=$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
pip install "apache-airflow==3.4.0" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-${PY}.txt"

# 2) project libraries
pip install -r requirements.txt

# 3) the browser Playwright drives (--with-deps also installs system libraries; may ask for sudo)
playwright install --with-deps chromium
```

The DAG also works with Airflow 2.4+ if your course uses Airflow 2.

---

## 5. How to run the scraping (without Airflow)

Run from the project folder with the virtual environment active.

```bash
python -m src.create_db                    # create data/output.db and the tables

python -m src.scraper                      # scrape (headless) → data/raw/lots_raw_<timestamp>.json
python -m src.scraper --headed --target 50 # watch the browser work, stop after 50 lots

python -m src.cleaner data/raw/lots_raw_<timestamp>.json         # → data/processed/lots_clean_<timestamp>.csv
python -m src.loader  data/processed/lots_clean_<timestamp>.csv  # → data/output.db, then verify

python -m src.run_pipeline                 # all four steps in one go
```

**After the first real run**, open `data/debug/first_page.png` to see what the browser saw, and look
at a few records in `data/raw/*.json` (the `card_text` field holds the full text of each card).

---

## 6. How to run Airflow

Use one terminal for Airflow. **Activate the virtual environment first**: `airflow standalone`
starts its components with the `airflow` command from your `PATH`.

```bash
cd tenderbot_pipeline
source .venv/bin/activate
export AIRFLOW_HOME="$PWD/airflow_home"        # Airflow's config, metadata DB and logs live here
export AIRFLOW__CORE__DAGS_FOLDER="$PWD"       # Airflow reads airflow_dag.py from this folder
export AIRFLOW__CORE__LOAD_EXAMPLES=False

airflow standalone
```

1. Open **http://localhost:8080**. User **admin**; the password is printed the first time and saved in
   `airflow_home/simple_auth_manager_passwords.json.generated`.
2. Find **tenderbot_pipeline**, switch it **on** (unpause), then press **Trigger** (▶) to run it now.
   Unpausing also creates the most recent scheduled run (`catchup=False`, so only one).
3. Open the run → Graph view → click a task → **Logs**.

The same from a second terminal (with the same `source` and `export` lines):

```bash
airflow dags unpause tenderbot_pipeline
airflow dags trigger tenderbot_pipeline
airflow dags list-runs tenderbot_pipeline
```

Quick one-off run without the scheduler (useful while developing): `airflow dags test tenderbot_pipeline`.

Log files are also on disk:
`airflow_home/logs/dag_id=tenderbot_pipeline/run_id=<run>/task_id=<task>/attempt=<n>.log`

### DAG settings

| setting | value |
|---|---|
| schedule | `0 6 * * *`: once a day at 06:00, Asia/Almaty |
| catchup / max_active_runs | False / 1 |
| retries | 2 per task (scrape: 3), delay 3 min with exponential back-off, max 15 min |
| timeouts | 30 min per task (scrape: 60 min), 2 h per run |
| failure handling | `on_failure_callback` logs task, try number and exception |
| data passing | file paths through XCom |

---

## 7. Expected output

After a successful run:

* `data/raw/lots_raw_<timestamp>.json`: every card seen, including repeats (with a `meta` block);
* `data/processed/lots_clean_<timestamp>.csv`: cleaned data, **≥ 200 rows** (the clean step fails otherwise);
* `data/output.db`: tables `tenders` (≥ 200 rows) and `pipeline_runs` (one row per run);
* `data/debug/first_page.png` and `.html`: snapshot of the first listing page;
* in Airflow: all five tasks green.

Each task logs clear start/finish lines with counts. The format looks like this (your numbers will differ):

```
=== SCRAPE START: target=400 records, max 25 pages/section, sections=['/lots', ...] ===
[/lots] page 1: 25 cards, 25 new, 25 unique so far (25 rows incl. repeats)
[/lots] page 2: 25 cards, 23 new, 48 unique so far (50 rows incl. repeats)
...
=== SCRAPE DONE: 425 raw rows (400 unique lots) saved to .../data/raw/lots_raw_20261130_060004.json ===
=== CLEAN START: .../data/raw/lots_raw_20261130_060004.json ===
[clean] step 1 text normalisation: ... titles changed (whitespace / repeats / case)
[clean] step 2 missing values: ... paywalled lot numbers and ... paywalled customers -> NULL; ... rows dropped
[clean] step 3 type conversion: price parsed for ... rows, quantity for ..., start date ..., end date ...
[clean] step 4 standardisation: region found for ... rows, ... distinct statuses
[clean] step 5 validation: ... non-positive prices, ... non-positive quantities, ... end-before-start dates set to NULL
[clean] step 6 de-duplication: ... duplicate rows removed (same lot_id seen on several pages)
=== CLEAN DONE: ... clean records saved to .../data/processed/lots_clean_20261130_060004.csv ===
=== LOAD DONE: ... rows processed, ... inserted, ... updated, ... total rows in tenders ===
=== VERIFY: ... rows in tenders ===
=== VERIFY PASSED: pipeline finished successfully ===
```

Inspect the database:

```bash
sqlite3 data/output.db "SELECT COUNT(*) FROM tenders;"
sqlite3 -header -column data/output.db \
  "SELECT region, COUNT(*) AS lots, ROUND(AVG(price_kzt)) AS avg_price FROM tenders GROUP BY region ORDER BY lots DESC LIMIT 10;"
sqlite3 -header -column data/output.db "SELECT * FROM pipeline_runs ORDER BY run_id DESC LIMIT 5;"
```

(No `sqlite3` command? `python -c "import sqlite3; print(sqlite3.connect('data/output.db').execute('SELECT COUNT(*) FROM tenders').fetchone())"`)

---

## 8. Cleaning and preprocessing (src/cleaner.py)

| step | what happens |
|---|---|
| 1. Text normalisation | Unicode NFKC, non-breaking and zero-width spaces removed, whitespace collapsed, titles that repeat themselves fixed ("Услуги связи Услуги связи" → "Услуги связи"), first letter capitalised |
| 2. Missing values | "Доступно только по подписке", "Не указано", "—", "" → NULL. Rows without `lot_id`, `title` or `url` are dropped (they can't be identified). Prices and quantities are **not** imputed (inventing them would fabricate data); `region` and `status` get the explicit category "Не указано" |
| 3. Type conversion | "1 288 793,10 ₸" → 1288793.1 · "20 шт." → 20.0 + "шт." · "14.10.2026" → date · "Осталось 3 дня" → 3 |
| 4. Standardisation | region found in the card text and mapped to one canonical name ("г.Шымкент" → "г. Шымкент", "ВКО" → "Восточно-Казахстанская область"); status mapped to a fixed set |
| 5. Validation | non-positive prices/quantities, implausible dates and end-before-start dates → NULL |
| 6. De-duplication | the same lot appears on several pages/sections; only the latest sighting per `lot_id` is kept |
| 7. Derived columns | duration_days, days_left (computed from end date when not shown), unit_price_kzt, price_bucket, has_price, is_active |

---

## 9. Configuration

All settings are in `src/config.py` and can be overridden with environment variables:

| variable | default | meaning |
|---|---|---|
| TENDERBOT_TARGET_RECORDS | 400 | stop after this many unique lots |
| TENDERBOT_MAX_PAGES | 25 | max pages per listing section |
| TENDERBOT_MIN_RECORDS | 200 | clean/verify steps fail below this |
| TENDERBOT_LIST_PATHS | /lots,/goszakup,/tendery-samruk-kazyna,… | listing pages, visited in order until the target is reached |
| TENDERBOT_HEADLESS | 1 | 0 shows the browser |
| TENDERBOT_DELAY_MIN / _MAX | 2.0 / 4.0 | seconds between page loads |
| TENDERBOT_PAGE_TIMEOUT_MS / TENDERBOT_PAGE_RETRIES | 45000 / 3 | per-page wait and retries |
| TENDERBOT_RESPECT_ROBOTS | 1 | check robots.txt |
| TENDERBOT_DB_PATH | data/output.db | database file |
| TENDERBOT_BASE_URL | https://tenderbot.kz | only changed for offline tests |

---

## 10. Tests

```bash
pytest -v
```

Unit tests cover parsing and cleaning. Two end-to-end tests start `tests/mock_site.py`, a local page
that, like tenderbot.kz, loads its lot cards with JavaScript after a delay. They check ?page=N
pagination across overlapping sections, the "Показать ещё" (show more) fallback, cleaning, loading
and re-loading (UPSERT). They need Playwright's Chromium and are skipped without it.

To try the whole Airflow DAG offline: run `python -m tests.mock_site 8765` in one terminal, then in
another `TENDERBOT_BASE_URL=http://127.0.0.1:8765 TENDERBOT_LIST_PATHS=/lots,/goszakup airflow dags test tenderbot_pipeline`.
**For your submission, run against the real site** (don't set TENDERBOT_BASE_URL).

---

## 11. Troubleshooting

| problem | fix |
|---|---|
| `RuntimeError: No lot cards appeared` | Open `data/debug/failed_lots.png`. If tenders are visible, right-click a tender title → Inspect, copy its link (`href`) and make sure it matches a pattern in `LOT_LINK_PATTERNS` in `src/config.py`; add one if needed. If you see a captcha or "access denied" page, stop: don't try to get around it, and tell your instructor. |
| Fields like price or dates are mostly empty | Open `data/raw/*.json` and read `card_text` for a few records. If the labels differ from "Кол-во", "Начало", "Окончание", …, adjust `_LABELLED_FIELDS` / the regexes at the top of the field-extraction part of `src/scraper.py`. |
| `ValueError: Only N clean records` | Raise `TENDERBOT_MAX_PAGES` / `TENDERBOT_TARGET_RECORDS`, or keep more sections in `TENDERBOT_LIST_PATHS`. |
| `FileNotFoundError: ... 'airflow'` in `airflow standalone` | The virtual environment is not active: `source .venv/bin/activate`. |
| DAG not in the UI | Check `AIRFLOW__CORE__DAGS_FOLDER` points to this folder; run `airflow dags list-import-errors`. |
| Run stays "queued" | The DAG is paused: switch it on. |
| `Executable doesn't exist` / missing libraries (Playwright) | `playwright install --with-deps chromium` |
| Windows | Use WSL2; Airflow does not run natively on Windows. |

---

## 12. Submission checklist

- [ ] At least one **successful** DAG run against the real site (all five tasks green): screenshot the Grid and Graph views.
- [ ] Logs of `scrape`, `clean`, `load` and `verify` showing the `=== ... DONE ===` / `VERIFY PASSED` lines: screenshot or export them.
- [ ] `data/output.db` committed, with **≥ 200** rows: `SELECT COUNT(*) FROM tenders;`
- [ ] `sql/create_tables.sql`, all source code, this README.

`.gitignore` excludes `airflow_home/`, `data/raw/`, `data/processed/` and `data/debug/`; remove those
lines if your instructor wants the intermediate files too.
