"""Step 1 - scrape tender lots from tenderbot.kz with Playwright.

Why a real browser is needed
----------------------------
The lot list on tenderbot.kz is rendered by JavaScript (the site is a Nuxt app).
The HTML the server sends contains only the filter panel and a "Ищем…" (searching)
placeholder. The lot cards are requested from the site's API and inserted into the
page after it loads, so a plain HTTP request (requests + BeautifulSoup) gets zero lots.

How dynamic content is handled
------------------------------
1. ``wait_for_function``  - wait until at least one lot link exists in the DOM.
2. stabilisation loop     - wait until the number of cards stops changing.
3. scrolling              - scroll to the bottom to trigger lazy / infinite loading.
4. pagination             - ``?page=N`` URLs; if that does not change the list, fall back
                            to clicking the on-page "next" / "show more" control.
5. retries                - each page is retried with back-off on timeouts.

Card detection does not depend on CSS class names (which change on every Nuxt build).
Each lot card contains a link to the lot page (``/tender/<slug>-<id>``); the scraper
finds those links and climbs the DOM to the largest element that contains exactly one
lot - that element is the card. Fields are then read from the card's visible text by
their Russian labels ("Кол-во", "Начало", "Окончание", ...).

Run standalone:  python -m src.scraper --target 300
"""
from __future__ import annotations

import argparse
import json
import logging
import random
import re
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.robotparser import RobotFileParser

from src import config

log = logging.getLogger(__name__)

# ------------------------------------------------------------------ JavaScript helpers
# All helpers receive the list of lot-link regex patterns as their argument.

_JS_COMMON = r"""
  const regs = patterns.map(p => new RegExp(p));
  const toPath = (h) => { try { return new URL(h, location.origin).pathname; } catch (e) { return ''; } };
  const isLot = (h) => !!h && regs.some(r => r.test(toPath(h)));
  const lotKey = (h) => location.origin + toPath(h);
  const lotAnchors = () => Array.from(document.querySelectorAll('a[href]'))
      .filter(a => isLot(a.getAttribute('href')));
"""

COUNT_JS = "(patterns) => {" + _JS_COMMON + """
  return new Set(lotAnchors().map(a => lotKey(a.getAttribute('href')))).size;
}"""

WAIT_FOR_LOTS_JS = "(patterns) => {" + _JS_COMMON + """
  return lotAnchors().length > 0;
}"""

# true when at least one lot that was not on the page before is now present
LIST_CHANGED_JS = "([patterns, before]) => {" + _JS_COMMON + """
  const seen = new Set(before);
  return lotAnchors().some(a => !seen.has(lotKey(a.getAttribute('href'))));
}"""

EXTRACT_JS = "(patterns) => {" + _JS_COMMON + """
  const groups = new Map();
  for (const a of lotAnchors()) {
    const key = lotKey(a.getAttribute('href'));
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(a);
  }
  const lotsInside = (el) => {
    const s = new Set();
    el.querySelectorAll('a[href]').forEach(x => {
      const h = x.getAttribute('href');
      if (isLot(h)) s.add(lotKey(h));
    });
    return s.size;
  };
  const out = [];
  for (const [key, links] of groups) {
    // climb to the largest ancestor that still contains only this one lot = the card
    let card = links[0];
    let node = card.parentElement;
    while (node && node !== document.body && lotsInside(node) <= 1) {
      card = node;
      node = node.parentElement;
    }
    const heading = card.querySelector('h1,h2,h3,h4,h5,h6');
    const linkTexts = links.map(a => (a.innerText || a.textContent || '').trim()).filter(Boolean);
    out.push({
      url: key,
      heading: heading ? (heading.innerText || '').trim() : '',
      link_texts: linkTexts,
      card_text: (card.innerText || '').trim(),
    });
  }
  return out;
}"""

# Controls that move the list to the next page / load more items, most specific first.
NEXT_CONTROL_SELECTORS = [
    'a[rel="next"]',
    'button:has-text("Показать ещё")',
    'button:has-text("Показать еще")',
    'button:has-text("Загрузить ещё")',
    'button:has-text("Загрузить еще")',
    '[aria-label*="next" i]:not([disabled])',
    '[aria-label*="следующ" i]:not([disabled])',
    '[class*="pagination" i] a:has-text("›")',
    '[class*="pagination" i] button:has-text("›")',
    '[class*="pagination" i] a:has-text("»")',
    '[class*="pagination" i] button:has-text("»")',
    '[class*="pagination" i] a:has-text("Следующая")',
]

# ------------------------------------------------------------------ text field extraction
_DATE = r"(\d{2}\.\d{2}\.\d{4}(?:[ ,T]+\d{1,2}:\d{2})?)"
_AMOUNT = r"[-−]?\d[\d \u00a0\u202f]*(?:[.,]\d{1,2})?"   # sign kept so the cleaner can reject it
_CURRENCY = r"(?:₸|тг\b\.?|тенге|KZT)"

_LABELLED_FIELDS = {
    "lot_number_raw": r"№\s*лота",
    "quantity_raw": r"Кол-?во",
    "customer_raw": r"Заказчик",
    "status_raw": r"Статус",
    "platform_raw": r"(?:Площадка|Источник)",
    "region_raw": r"Регион",
    "delivery_place_raw": r"Место поставки",
    "method_raw": r"Способ закупки",
}


def _labelled(text: str, label: str) -> str | None:
    """Value written after 'Label:' on the same line or on the next line."""
    m = re.search(
        rf"(?:^|\n)[ \t]*{label}[ \t]*:?[ \t]*(?:\n[ \t]*)?([^\n]+)", text, flags=re.IGNORECASE
    )
    if not m:
        return None
    value = m.group(1).strip()
    return None if not value or value.endswith(":") else value


def parse_card_text(text: str) -> dict[str, Any]:
    """Extract raw (still uncleaned) field strings from the visible text of one card."""
    out: dict[str, Any] = {key: _labelled(text, label) for key, label in _LABELLED_FIELDS.items()}

    m = re.search(r"(?:Начало|Дата начала|Опубликован\w*)[^\d]{0,60}?" + _DATE, text, re.I)
    out["start_date_raw"] = m.group(1) if m else None
    m = re.search(r"(?:Окончание|Дата окончания|Завершение|при[её]м до)[^\d]{0,60}?" + _DATE, text, re.I)
    out["end_date_raw"] = m.group(1) if m else None

    # price: prefer an amount labelled "Сумма", else the largest amount with a currency sign
    m = re.search(rf"Сумма[^\d\n]{{0,40}}?({_AMOUNT})", text, re.I)
    if m:
        out["price_raw"] = m.group(1).strip()
    else:
        amounts = re.findall(rf"({_AMOUNT})[ \u00a0]*{_CURRENCY}", text, re.I)
        out["price_raw"] = (
            max(amounts, key=lambda a: float(re.sub(r"[^\d.]", "", a.replace(",", ".")) or 0)).strip()
            if amounts
            else None
        )

    m = re.search(rf"{_CURRENCY}\s*\(([^)\n]{{1,40}})\)", text, re.I)
    out["unit_raw"] = m.group(1).strip() if m else None

    m = re.search(r"(Остал(?:ось|ся|ись)\s+\d+\s+\w+)", text, re.I)
    out["days_left_raw"] = m.group(1) if m else None
    return out


# link texts that are buttons, not lot titles
GENERIC_LINK_TEXTS = {"подробнее", "перейти", "открыть", "смотреть", "детали", "читать далее"}


def build_record(card: dict[str, str], section: str, page_no: int, scraped_at: str) -> dict[str, Any]:
    url = card["url"]
    m = re.search(r"(\d+)/?$", url)
    # title = card heading, else the longest link text that is not a generic button label
    candidates = [t for t in card.get("link_texts", []) if t.strip().lower() not in GENERIC_LINK_TEXTS]
    link_text = max(candidates, key=len) if candidates else ""
    record = {
        "lot_id": m.group(1) if m else None,
        "url": url,
        "title_raw": card.get("heading") or link_text or None,
    }
    record.update(parse_card_text(card["card_text"]))
    record.update(
        {"section": section, "page": page_no, "card_text": card["card_text"], "scraped_at": scraped_at}
    )
    return record


# ------------------------------------------------------------------ robots.txt
class RobotsPolicy:
    """Reads robots.txt once. If it cannot be read, everything is allowed (and a warning logged)."""

    def __init__(self) -> None:
        self._parser: RobotFileParser | None = None
        if not config.RESPECT_ROBOTS_TXT:
            log.info("robots.txt check disabled by configuration")
            return
        robots_url = f"{config.BASE_URL}/robots.txt"
        try:
            req = urllib.request.Request(robots_url, headers={"User-Agent": config.USER_AGENT})
            with urllib.request.urlopen(req, timeout=15) as resp:
                lines = resp.read().decode("utf-8", errors="ignore").splitlines()
            self._parser = RobotFileParser()
            self._parser.parse(lines)
            log.info("Loaded %s (%d lines)", robots_url, len(lines))
        except Exception as exc:  # network error, 404, ...
            log.warning("Could not read %s (%s); continuing without robots rules", robots_url, exc)

    def allowed(self, url: str) -> bool:
        return True if self._parser is None else self._parser.can_fetch("*", url)


# ------------------------------------------------------------------ browser helpers
def _polite_delay() -> None:
    time.sleep(random.uniform(config.DELAY_MIN, config.DELAY_MAX))


def _wait_until_stable(page, patterns, timeout_s: float = 10, interval_ms: int = 500, rounds: int = 3) -> int:
    """Wait until the number of lot cards stops changing (the list finished rendering)."""
    last, same = -1, 0
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        count = page.evaluate(COUNT_JS, patterns)
        if count == last:
            same += 1
            if same >= rounds:
                return count
        else:
            last, same = count, 0
        page.wait_for_timeout(interval_ms)
    return last


def _scroll_to_bottom(page, patterns, max_rounds: int = 6) -> None:
    """Scroll down step by step so lazy-loaded / infinite-scroll items get rendered."""
    previous = page.evaluate(COUNT_JS, patterns)
    for _ in range(max_rounds):
        page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
        page.wait_for_timeout(1200)
        current = page.evaluate(COUNT_JS, patterns)
        if current <= previous:
            break
        log.info("Scrolling loaded more lots: %d -> %d", previous, current)
        previous = current
    page.evaluate("window.scrollTo(0, 0)")


def _load_listing(page, url: str, patterns) -> bool:
    """Open a listing URL and wait for the JavaScript-rendered lots. Retries on timeout."""
    from playwright.sync_api import TimeoutError as PlaywrightTimeoutError

    for attempt in range(1, config.PAGE_RETRIES + 1):
        try:
            log.info("GET %s (attempt %d/%d)", url, attempt, config.PAGE_RETRIES)
            page.goto(url, wait_until="domcontentloaded", timeout=config.PAGE_TIMEOUT_MS)
            page.wait_for_function(WAIT_FOR_LOTS_JS, arg=patterns, timeout=config.PAGE_TIMEOUT_MS)
            count = _wait_until_stable(page, patterns)
            _scroll_to_bottom(page, patterns)
            log.info("Rendered %d lot cards", count)
            return True
        except PlaywrightTimeoutError:
            log.warning("Timed out waiting for lots on %s (attempt %d)", url, attempt)
            if attempt < config.PAGE_RETRIES:
                time.sleep(5 * attempt)  # back-off: 5 s, 10 s, ...
    return False


def _click_next(page, patterns) -> bool:
    """Click the paginator's 'next' / 'show more' control and wait for new lots."""
    before = [c["url"] for c in page.evaluate(EXTRACT_JS, patterns)]
    for selector in NEXT_CONTROL_SELECTORS:
        control = page.locator(selector).first
        try:
            if control.count() == 0 or not control.is_visible() or not control.is_enabled():
                continue
            control.scroll_into_view_if_needed(timeout=3000)
            control.click(timeout=5000)
            page.wait_for_function(LIST_CHANGED_JS, arg=[patterns, before], timeout=20000)
            _wait_until_stable(page, patterns)
            _scroll_to_bottom(page, patterns)
            log.info("Moved to the next page with control %r", selector)
            return True
        except Exception as exc:  # not clickable / list did not change -> try the next selector
            log.debug("Control %r did not work: %s", selector, exc)
    return False


def _save_debug(page, name: str) -> None:
    try:
        page.screenshot(path=str(config.DEBUG_DIR / f"{name}.png"), full_page=True)
        (config.DEBUG_DIR / f"{name}.html").write_text(page.content(), encoding="utf-8")
        log.info("Saved debug snapshot: data/debug/%s.png / .html", name)
    except Exception as exc:
        log.warning("Could not save debug snapshot: %s", exc)


# ------------------------------------------------------------------ main logic
def _scrape_section(page, section: str, records: list, seen: set, target: int, max_pages: int,
                    robots: RobotsPolicy, is_first: bool) -> None:
    """Scrape one listing section. Every card occurrence is appended to ``records``
    (the same lot can appear in several sections; the cleaner removes those duplicates).
    ``seen`` holds unique lot URLs and drives pagination / the stop condition."""
    patterns = config.LOT_LINK_PATTERNS
    first_url = f"{config.BASE_URL}{section}"
    if not robots.allowed(first_url):
        log.warning("robots.txt disallows %s, skipping this section", first_url)
        return
    if not _load_listing(page, first_url, patterns):
        _save_debug(page, f"failed_{section.strip('/').replace('/', '_') or 'root'}")
        if is_first:
            raise RuntimeError(
                f"No lot cards appeared on {first_url}. Open data/debug/ to see what the browser "
                "got, and check LOT_LINK_PATTERNS in src/config.py against a real lot link."
            )
        return
    if is_first:
        _save_debug(page, "first_page")

    page_no, mode = 1, "url"
    previous_urls: set[str] = set()
    while True:
        scraped_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        cards = page.evaluate(EXTRACT_JS, patterns)
        page_urls = {c["url"] for c in cards}
        new = 0
        for card in cards:
            if mode == "click" and card["url"] in previous_urls:
                continue  # "show more" appends: cards from earlier clicks are still on the page
            records.append(build_record(card, section, page_no, scraped_at))
            if card["url"] not in seen:
                seen.add(card["url"])
                new += 1
        log.info("[%s] page %d: %d cards, %d new, %d unique so far (%d rows incl. repeats)",
                 section, page_no, len(cards), new, len(seen), len(records))

        if len(seen) >= target:
            log.info("Target of %d records reached", target)
            return
        if page_no >= max_pages:
            log.info("[%s] reached the page limit (%d)", section, max_pages)
            return

        # Pagination check: did this page show anything the previous page did not?
        # (Comparing with the previous page, not with all lots seen, because sections overlap.)
        if page_no > 1 and page_urls <= previous_urls:
            if mode == "click":
                log.info("[%s] list did not change after clicking 'next': end of list", section)
                return
            log.info("[%s] ?page=%d shows the same lots as the previous page; the site ignores the "
                     "parameter, switching to clicking the paginator", section, page_no)
            mode = "click"
        previous_urls = page_urls

        _polite_delay()
        page_no += 1
        if mode == "url":
            next_url = f"{config.BASE_URL}{section}?page={page_no}"
            if not robots.allowed(next_url):
                log.info("robots.txt disallows %s; switching to clicking the paginator", next_url)
                mode = "click"
            elif not _load_listing(page, next_url, patterns):
                log.info("[%s] no lots appeared on page %d (end of the list or the page failed "
                         "after retries); finishing this section", section, page_no)
                return
        if mode == "click" and not _click_next(page, patterns):
            log.info("[%s] no working 'next' control found: end of list", section)
            return


def scrape(target: int | None = None, max_pages: int | None = None, output_path: Path | None = None) -> Path:
    """Scrape lots and write them to a JSON file. Returns the file path."""
    from playwright.sync_api import sync_playwright

    config.ensure_dirs()
    target = target or config.TARGET_RAW_RECORDS
    max_pages = max_pages or config.MAX_PAGES_PER_SECTION
    started = datetime.now(timezone.utc)
    log.info("=== SCRAPE START: target=%d records, max %d pages/section, sections=%s ===",
             target, max_pages, config.LIST_PATHS)

    robots = RobotsPolicy()
    records: list[dict] = []
    seen: set[str] = set()
    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=config.HEADLESS)
        context = browser.new_context(
            user_agent=config.USER_AGENT, locale="ru-RU", viewport={"width": 1366, "height": 900}
        )
        page = context.new_page()
        page.set_default_timeout(config.PAGE_TIMEOUT_MS)
        try:
            for i, section in enumerate(config.LIST_PATHS):
                if len(seen) >= target:
                    break
                _scrape_section(page, section, records, seen, target, max_pages, robots, is_first=(i == 0))
        finally:
            context.close()
            browser.close()

    if not records:
        raise RuntimeError("Scraper finished with 0 records; see data/debug/ for the page snapshot")

    output_path = output_path or config.RAW_DIR / f"lots_raw_{started:%Y%m%d_%H%M%S}.json"
    payload = {
        "meta": {
            "source": config.BASE_URL,
            "sections": config.LIST_PATHS,
            "started_at": started.isoformat(timespec="seconds"),
            "finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "record_count": len(records),
            "unique_lots": len(seen),
        },
        "records": records,
    }
    output_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    log.info("=== SCRAPE DONE: %d raw rows (%d unique lots) saved to %s ===", len(records), len(seen), output_path)
    return output_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Scrape tender lots from tenderbot.kz")
    parser.add_argument("--target", type=int, help="stop after this many records")
    parser.add_argument("--max-pages", type=int, help="max pages per listing section")
    parser.add_argument("--headed", action="store_true", help="show the browser window")
    args = parser.parse_args()
    if args.headed:
        config.HEADLESS = False
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    print(scrape(target=args.target, max_pages=args.max_pages))


if __name__ == "__main__":
    main()
