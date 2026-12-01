"""A tiny local imitation of a JavaScript-rendered tender list, for offline tests.

The HTML page is served empty (just a "Ищем…" placeholder, like tenderbot.kz) and the
lot cards are fetched from /api/lots and inserted by JavaScript after a delay, so a
scraper that does not wait for dynamic content finds nothing.

Sections:
  /lots, /goszakup  - paginated with ?page=N (the two sections share some lots)
  /clicklots        - ignores ?page; more lots load only by clicking "Показать ещё"

Run standalone (e.g. to test the Airflow DAG without internet):
    python -m tests.mock_site 8765
    TENDERBOT_BASE_URL=http://127.0.0.1:8765 airflow dags test tenderbot_pipeline
"""
from __future__ import annotations

import json
import random
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

PAGE_SIZE = 25
SECTIONS = {"/lots": (1000, 14), "/goszakup": (1250, 10), "/clicklots": (5000, 8)}  # first id, pages
TITLES = ["Ведро", "Бумага для офисного оборудования формат А4", "Услуги связи Услуги связи",
          "Работы по изготовлению мебели Работы по изготовлению мебели по ТЗ заказчика",
          "Кассовая техника (г. Алматы)", "Молоко концентрированное", "Кефир", "Страхование ГПО",
          "Ремонт кровли, Павлодарская область", "  Мешок   для мусора  ", "Бензин АИ-95"]
STATUSES = ["Опубликовано прием заявок", "Опубликован", "Прием заявок", "Итоги", "Не указано"]
UNITS = ["(Одна услуга)", "(Штука)", "", ""]

HTML = """<!doctype html><html lang="ru"><head><meta charset="utf-8"><title>Тендеры</title></head>
<body>
<nav><a href="/lots">Актуальные тендеры</a> <a href="/lots/unactual">Итоги тендеров</a>
<a href="/goszakup">Госзакупки</a> <a href="/tender/">Тендеры</a></nav>
<h1>Тендеры в Казахстане</h1>
<button id="placeholder">Ищем…</button>
<div id="results"></div>
<div id="pager"></div>
<script>
const section = location.pathname;
const clickMode = section === '/clicklots';
let page = clickMode ? 1 : parseInt(new URLSearchParams(location.search).get('page') || '1');
function card(l) {
  return `<div class="lot-card__a8f3"><h3><a href="/tender/${l.slug}-${l.id}">${l.title}</a></h3>
    <div><b>№ лота:</b> ${l.number}</div><div><b>Кол-во:</b> ${l.qty}</div>
    <div><b>Заказчик:</b> ${l.customer}</div><div><b>Начало:</b> ${l.start}</div>
    <div><b>Окончание:</b> ${l.end}</div><div class="p">${l.price}</div>
    <div>Статус: ${l.status}</div><div>${l.left}</div>
    <a href="/tender/${l.slug}-${l.id}">Подробнее</a></div>`;
}
async function render(p, append) {
  const r = await fetch(`/api/lots?section=${encodeURIComponent(section)}&page=${p}`);
  const data = await r.json();
  const box = document.getElementById('results');
  if (!append) box.innerHTML = '';
  box.insertAdjacentHTML('beforeend', data.lots.map(card).join(''));
  document.getElementById('placeholder').textContent = 'Найти';
  const pager = document.getElementById('pager');
  pager.innerHTML = '';
  if (clickMode && data.has_more) {
    const b = document.createElement('button');
    b.textContent = 'Показать ещё';
    b.onclick = () => { page += 1; setTimeout(() => render(page, true), 400); };
    pager.appendChild(b);
  }
}
setTimeout(() => render(page, false), 700);   // lots appear only after JavaScript runs
</script></body></html>"""


def _lots(section: str, page: int) -> dict:
    first_id, pages = SECTIONS.get(section, (1000, 0))
    if page < 1 or page > pages:
        return {"lots": [], "has_more": False}
    rng = random.Random(f"{section}-{page}")
    ids = list(range(first_id + (page - 1) * PAGE_SIZE, first_id + page * PAGE_SIZE))
    if page > 1:                       # repeat two lots from the previous page -> duplicates
        ids[:2] = [ids[0] - 1, ids[0] - 2]
    lots = []
    for lot_id in ids:
        r = random.Random(lot_id)
        price = r.choice([r.uniform(1_000, 50_000_000), None, -5.0])
        price_txt = "Не указана" if price is None else f"{price:,.2f}".replace(",", "\u00a0").replace(".", ",") + " ₸ " + r.choice(UNITS)
        start_day = r.randint(1, 20)
        lots.append({
            "id": lot_id, "slug": f"lot-{lot_id}",
            "title": "" if lot_id % 97 == 0 else r.choice(TITLES),   # a few cards without title text
            "number": "Доступно только по подписке", "customer": "Доступно только по подписке",
            "qty": r.choice(["1", "20 шт.", "6", "200", "0"]),
            "start": f"{start_day:02d}.11.2026", "end": f"{start_day + r.randint(2, 9):02d}.11.2026",
            "price": price_txt, "status": r.choice(STATUSES), "left": r.choice(["Осталось 3 дня", "Остался 1 день", ""]),
        })
    return {"lots": lots, "has_more": page < pages}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):  # keep test output quiet
        pass

    def _send(self, code: int, body: str, ctype: str) -> None:
        data = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):  # noqa: N802
        url = urlparse(self.path)
        if url.path == "/api/lots":
            q = parse_qs(url.query)
            payload = _lots(q.get("section", ["/lots"])[0], int(q.get("page", ["1"])[0]))
            self._send(200, json.dumps(payload, ensure_ascii=False), "application/json; charset=utf-8")
        elif url.path in SECTIONS:
            self._send(200, HTML, "text/html; charset=utf-8")
        else:
            self._send(404, "not found", "text/plain")


def start_mock_server(port: int = 0) -> tuple[ThreadingHTTPServer, str]:
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_address[1]}"


if __name__ == "__main__":
    srv, base = start_mock_server(int(sys.argv[1]) if len(sys.argv) > 1 else 8765)
    print(f"Mock site running at {base}  (Ctrl+C to stop)")
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        srv.shutdown()
