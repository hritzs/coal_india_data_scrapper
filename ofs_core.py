#!/usr/bin/env python3
"""
Shared engine for the live OFS dashboards.

  general_ofs_dashboard.py  -> category "general" (Non-Retail), port 8000
  retail_ofs_dashboard.py   -> category "retail",               port 8001

Nothing is hard-coded per stock. Every day the engine discovers ALL active
OFS issues by itself:
  * NSE: /api/live-ofs-active-issues   (symbol, offer dates, sizes, floor...)
  * BSE: the "Offer For Sale" landing page (scrip codes + bid-detail links)
NSE and BSE issues are matched by company name, and each issue gets a
consolidated NSE + BSE order book. Discovery re-runs every few minutes, so a
dashboard left running picks up the next day's issues automatically.

Speed:
  * NSE bids come from NSE's own JSON feed, called from inside an open
    browser (same call the page's refresh button makes): ~0.3 s per update,
    no page reloads.
  * BSE's bid page is built by JavaScript, so it is refreshed in a headless
    browser and read as soon as the table has rows: ~0.5-1.5 s per update.
  * The browser receives full data only when numbers actually change; the
    clock ticks with tiny heartbeat messages in between.
"""

import os
import re
import json
import time
import socket
import asyncio
import threading

from io import StringIO
from datetime import datetime, date

import pandas as pd

from selenium import webdriver
from selenium.webdriver.chrome.options import Options

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, Response, StreamingResponse

import uvicorn


# =========================================================
# CONFIG
# =========================================================

NSE_HOME = "https://www.nseindia.com"
NSE_OFS_LIST_PAGE = NSE_HOME + "/market-data/all-upcoming-issues-ofs"
BSE_OFS_LIST_PAGE = "https://www.bseindia.com/markets/PublicIssues/OFSIssuse_new"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)

CATEGORIES = {
    "general": {
        "label": "General (Non-Retail)",
        "nse_series": "IS",                  # NSE series for non-retail
        "nse_bid_api": "ofs-activeissues-dd",
    },
    "retail": {
        "label": "Retail",
        "nse_series": "RS",                  # NSE series for retail
        "nse_bid_api": "ofs-activeissues-dr",
    },
}

NSE_API_INTERVAL = 0.3            # seconds between NSE bid polls
NSE_API_FAILS_BEFORE_RELOAD = 5   # consecutive failures -> reload page for fresh cookies
NSE_DISCOVERY_INTERVAL = 30       # re-read NSE active-OFS list (also refreshes indicative price)
BSE_DISCOVERY_INTERVAL = 120      # re-read BSE OFS landing page
BSE_API_INTERVAL = 0.3            # seconds between BSE bid-feed polls
BSE_VERIFY_INTERVAL = 300         # re-check BSE feed against the BSE page every 5 min
BSE_REFRESH_INTERVAL = 0.5        # page-refresh fallback: min seconds between refreshes
BSE_TABLE_WAIT = 4                # max seconds to wait for BSE rows after a refresh
HEARTBEAT_INTERVAL = 0.25         # clock tick to the browser
SANITY_SHRINK_FACTOR = 0.7        # reject half-rendered BSE reads

# Optional manual sizes (shares) when an exchange hasn't published them yet:
#   {"SYMBOL": {"general": (base, total_incl_green_shoe), "retail": (base, total)}}
# Exchange-published numbers always take priority over these.
SIZE_OVERRIDES = {
    "SAIL": {"general": (130111546, 260223092), "retail": (14456838, 28913677)},
}

# Optional NSE symbol -> BSE scrip code, only needed if automatic name
# matching ever fails for an issue.
BSE_SCRIP_OVERRIDES = {
    "SAIL": "500113",
}

RAW_COLS = [
    "Price Interval", "No. of Bids", "Qty Confirmed", "Qty Yet to Confirm",
    "Total Qty", "Cum. Confirmed", "Cum. Yet to Confirm", "Cum. Total Qty",
]


# =========================================================
# HELPERS
# =========================================================

def local_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def to_int(v):
    try:
        s = str(v).replace(",", "").strip()
        if not s or s in ("-", "--", "-#", "None", "null"):
            return None
        return int(float(s))
    except Exception:
        return None


def to_float(v):
    try:
        s = str(v).replace(",", "").strip()
        if not s or s in ("-", "--", "-#", "None", "null"):
            return None
        return float(s)
    except Exception:
        return None


def parse_nse_date(s):
    try:
        return datetime.strptime(str(s).strip(), "%d-%b-%Y").date()
    except Exception:
        return None


def hhmmss(ts):
    if not ts:
        return None
    m = re.search(r"(\d{2}:\d{2}(?::\d{2})?)", str(ts))
    return m.group(1) if m else str(ts)


_STOP = {"LTD", "LIMITED", "THE", "OF", "AND", "CO", "COMPANY",
         "CORPORATION", "CORP", "INC", "PVT", "PRIVATE"}


def norm_name(s):
    return " ".join(
        w for w in re.sub(r"[^A-Z0-9 ]", " ", str(s).upper()).split()
        if w not in _STOP
    )


def json_safe(obj):
    if isinstance(obj, dict):
        return {str(k): json_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [json_safe(v) for v in obj]
    if isinstance(obj, float) and (obj != obj or obj in (float("inf"), float("-inf"))):
        return None
    if isinstance(obj, (date, datetime)):
        return obj.isoformat()
    if hasattr(obj, "item"):          # numpy scalars
        try:
            return json_safe(obj.item())
        except Exception:
            return str(obj)
    return obj


def get_driver():
    opts = Options()
    for a in [
        "--headless=new", "--window-size=1920,1080", "--no-sandbox",
        "--disable-dev-shm-usage", "--log-level=3",
        "--disable-application-cache", "--disable-cache", "--disk-cache-size=0",
        "--disable-background-timer-throttling",
        "--disable-backgrounding-occluded-windows",
        "--disable-renderer-backgrounding",
        "--disable-blink-features=AutomationControlled",
        "--blink-settings=imagesEnabled=false",
        "--disable-extensions", "--disable-gpu",
        f"user-agent={UA}",
    ]:
        opts.add_argument(a)
    opts.add_experimental_option("excludeSwitches", ["enable-automation", "enable-logging"])
    opts.add_experimental_option("useAutomationExtension", False)
    d = webdriver.Chrome(options=opts)
    d.execute_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined})")
    d.set_page_load_timeout(25)
    d.set_script_timeout(10)
    return d


def quit_driver(d):
    if d is not None:
        try:
            d.quit()
        except Exception:
            pass


def dismiss_alert(d):
    try:
        d.switch_to.alert.accept()
    except Exception:
        pass


def to_df(html):
    try:
        dfs = pd.read_html(StringIO(str(html)))
        if not dfs:
            return None
        df = dfs[0].dropna(how="all")
        if isinstance(df.columns, pd.MultiIndex):
            df.columns = [" ".join(str(x).strip() for x in col if "Unnamed" not in str(x))
                          for col in df.columns]
        else:
            df.columns = [str(c) for c in df.columns]
        return df
    except Exception:
        return None


def standardize_raw(df):
    """Give raw tables the same column names on both exchanges (positional)."""
    df = df.copy()
    n = min(len(df.columns), len(RAW_COLS))
    df = df.iloc[:, :n]
    df.columns = RAW_COLS[:n]
    return df


def clean_bid_table(df):
    """Positional parse: Price, Bids, Qty_Conf, Qty_Yet, Qty_Total.
    'Cut Off price' rows are kept as their own bucket (Price = NaN);
    exchange 'Total' rows and blanks are dropped."""
    if df is None or df.empty or len(df.columns) < 5:
        return pd.DataFrame()
    df = df.iloc[:, :5].copy()
    df.columns = ["Price", "Bids", "Qty_Conf", "Qty_Yet", "Qty_Total"]
    raw = df["Price"].astype(str)
    is_cut = raw.str.contains(r"cut\s*-?\s*off", case=False, regex=True, na=False)
    df["IsCutoff"] = is_cut
    df["Price"] = pd.to_numeric(raw.str.replace(",", "", regex=False), errors="coerce")
    df.loc[is_cut, "Price"] = float("nan")
    df = df[df["IsCutoff"] | (df["Price"] > 0.0)]
    for c in ["Bids", "Qty_Conf", "Qty_Yet", "Qty_Total"]:
        df[c] = pd.to_numeric(
            df[c].astype(str).str.replace(",", "", regex=False).str.replace("-", "0", regex=False),
            errors="coerce",
        ).fillna(0)
    return df


# =========================================================
# BROWSER-SIDE SCRIPTS
# =========================================================

FETCH_JSON_JS = r"""
const done = arguments[arguments.length - 1];
const url = arguments[0] + (arguments[0].includes('?') ? '&' : '?') + '_=' + Date.now();
fetch(url, {credentials: 'include', cache: 'no-store',
            headers: {'Accept': 'application/json, text/plain, */*',
                      'X-Requested-With': 'XMLHttpRequest'}})
  .then(r => r.ok ? r.text() : Promise.reject('HTTP ' + r.status))
  .then(t => done({text: t}))
  .catch(e => done({err: String(e).slice(0, 120)}));
"""

# Fetch bid books for several NSE symbols in parallel, inside the page.
NSE_BIDS_JS = r"""
const done = arguments[arguments.length - 1];
const targets = arguments[0], api = arguments[1], idx = arguments[2];
const opt = {credentials: 'include', cache: 'no-store',
             headers: {'Accept': 'application/json, text/plain, */*',
                       'X-Requested-With': 'XMLHttpRequest'}};
(async () => {
  try {
    if (!window.__ofsCols || !window.__ofsCols.length) {
      try {
        const rc = await fetch('/json/liveMarket/ofs-bid-details.json', opt);
        const jc = await rc.json();
        window.__ofsCols = (jc.columns || []).filter(c => !c.hide && c.name);
      } catch (e) { window.__ofsCols = []; }
    }
    const cols = window.__ofsCols || [];
    const one = async (t) => {
      const sym = t[0], dt = t[1];
      try {
        const q = 'symbol=' + encodeURIComponent(sym);
        const [r, rs] = await Promise.all([
          fetch('/api/' + api + '?' + q + '&offerdate=' + dt + '&_=' + Date.now(), opt),
          fetch('/api/live-ofs-active-issues-ss?index=' + idx + '&' + q + '&offer_date=' + dt + '&_=' + Date.now(), opt)
            .catch(() => null),
        ]);
        if (!r.ok) return {sym, err: 'NSE API HTTP ' + r.status};
        const data = await r.json();
        const list = Array.isArray(data) ? data : (data.data || []);
        let ts = null;
        try { if (rs && rs.ok) { const js = await rs.json(); ts = js.timestamp || null; } } catch (e) {}
        let rows;
        if (cols.length >= 5) {
          rows = list.map(row => cols.map(c => {
            let v = row[c.name];
            if (c.name === 'pri' && Number(v) === -1) v = 'Cut Off price';
            return v;
          }));
        } else {
          rows = list.map(row => Object.keys(row).map(k =>
            (k === 'pri' && Number(row[k]) === -1) ? 'Cut Off price' : row[k]));
        }
        return {sym, rows, ts};
      } catch (e) { return {sym, err: String(e).slice(0, 80)}; }
    };
    done(await Promise.all(targets.map(one)));
  } catch (e) { done([{sym: null, err: String(e).slice(0, 80)}]); }
})();
"""

# Visible bid table + page timestamp in one round-trip. `ready` is true once
# the table has a real price row (not the "No Record Found" placeholder).
VISIBLE_TABLE_JS = r"""
const tabs = Array.from(document.querySelectorAll('table'))
  .filter(t => t.offsetParent !== null && !t.querySelector('table'));
let html = null, ready = false;
for (const t of tabs) {
  const tx = (t.innerText || '').toUpperCase();
  if (!(tx.includes('PRICE INTERVAL') || tx.includes('NO. OF BIDS'))) continue;
  html = t.outerHTML;
  ready = Array.from(t.querySelectorAll('tbody tr')).some(tr => {
    const c = tr.querySelector('td');
    const s = c ? (c.innerText || '').trim() : '';
    return /^\d/.test(s) || /cut/i.test(s);
  });
  break;
}
const body = document.body ? document.body.innerText : '';
const m = body.match(/Last updated on\s+\d{1,2}[-\s][A-Za-z]{3}[-\s]\d{4}\s*\|\s*(\d{2}:\d{2}(?::\d{2})?)/i)
       || body.match(/As on\s+\d{1,2}[-\s][A-Za-z]{3}[-\s]\d{4}\s+(\d{2}:\d{2}:\d{2})/i);
return [html, ready, m ? m[1] : null];
"""

# Poll BSE's own bid feed(s) - the exact URL the BSE page itself calls,
# captured from the page's network log - from inside a BSE page.
BSE_API_JS = r"""
const done = arguments[arguments.length - 1];
const targets = arguments[0];
Promise.all(targets.map(async (t) => {
  const sc = t[0], u = t[1];
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), 6000);   // never let one hung request block the loop
  try {
    const r = await fetch(u + (u.includes('?') ? '&' : '?') + '_=' + Date.now(),
                          {cache: 'no-store', signal: ac.signal,
                           headers: {'Accept': 'application/json, text/plain, */*'}});
    if (!r.ok) return {sc, err: 'BSE API HTTP ' + r.status};
    const j = await r.json();
    return {sc, table: j.Table || j.table || (Array.isArray(j) ? j : null)};
  } catch (e) { return {sc, err: (e && e.name === 'AbortError') ? 'BSE API timeout - retrying' : String(e).slice(0, 80)}; }
  finally { clearTimeout(timer); }
})).then(done);
"""

BSE_FEED_URL_JS = r"""
return performance.getEntriesByType('resource').map(e => e.name)
  .filter(n => /BseIndiaAPI\/api\/bsebidofs/i.test(n)).pop() || null;
"""


def bse_feed_rows(table):
    """BSE feed rows -> positional rows matching RAW_COLS. Returns (rows, ts)
    or (None, None) if the feed doesn't look like a bid table."""
    if not isinstance(table, list):
        return None, None
    rows, ts = [], None
    for t in table:
        if not isinstance(t, dict) or "OE_PRICE" not in t or "TOTAL_QTY" not in t:
            return None, None
        p = t.get("OE_PRICE")
        pf = to_float(p)
        if (isinstance(p, str) and re.search(r"cut", p, re.I)) or (pf is not None and pf <= 0):
            price = "Cut Off price"
        elif pf is None:
            continue
        else:
            price = pf
        rows.append([price, t.get("BIDS"), t.get("CONFIRMEDQTY"), t.get("UNC_QTY"), t.get("TOTAL_QTY"),
                     t.get("CUM_CONFIRMQTY"), t.get("CUM_UNC_QTY"), t.get("TOTAL_CUMM")])
        ts = ts or t.get("DTTM")
    return rows, ts


def book_total(df):
    try:
        c = clean_bid_table(df)
        return float(c["Qty_Total"].sum()) if not c.empty else 0.0
    except Exception:
        return 0.0


BSE_LIST_ROWS_JS = r"""
return Array.from(document.querySelectorAll('table tr'))
  .map(tr => [(tr.innerText || '').replace(/\s+/g, ' ').trim(),
              Array.from(tr.querySelectorAll('a')).map(a => a.href)])
  .filter(x => x[1].length);
"""


# =========================================================
# SSE HUB + APP
# =========================================================

class Hub:
    """Holds the latest serialized payload; version bumps only on change."""

    def __init__(self):
        self.lock = threading.Lock()
        self.json = "{}"
        self.version = 0

    def set(self, payload):
        s = json.dumps(json_safe(payload), ensure_ascii=False)
        with self.lock:
            if s != self.json:
                self.json = s
                self.version += 1

    def get(self):
        with self.lock:
            return self.version, self.json


def make_app(hub, html_fn):
    app = FastAPI()

    @app.get("/", response_class=HTMLResponse)
    def index():
        return html_fn()

    @app.get("/api/data")
    def api_data():
        return Response(content=hub.get()[1], media_type="application/json")

    @app.get("/stream")
    async def stream():
        async def gen():
            last_v, last_beat = -1, 0.0
            while True:
                v, payload = hub.get()
                now = time.time()
                if v != last_v:
                    yield f"data: {payload}\n\n"
                    last_v = v
                elif now - last_beat >= HEARTBEAT_INTERVAL:
                    ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
                    yield f'data: {{"ts": "{ts}"}}\n\n'
                    last_beat = now
                await asyncio.sleep(0.02)

        return StreamingResponse(gen(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    return app


# =========================================================
# OFS ENGINE
# =========================================================

def _new_src_state():
    return {"bid": None, "last_update": None, "error": None, "url": None,
            "ok": 0.0, "alive": 0.0, "rows": 0, "qty": 0.0}


class OFSEngine:

    def __init__(self, category):
        assert category in CATEGORIES
        self.cat = category
        self.cfg = CATEGORIES[category]
        self.lock = threading.Lock()
        self.hub = Hub()
        self.nse_found = {}        # symbol -> discovery info
        self.bse_found = {}        # scrip  -> discovery info
        self.nse_list_ts = None
        self.state = {"nse": {}, "bse": {}}
        self.errors = {"nse_discovery": None, "bse_discovery": None}
        self.discovered_at = {"nse": None, "bse": None}

    # ---------------- discovery parsing ----------------

    def _parse_nse_active(self, js):
        today = date.today()
        rows_by_sym, company = {}, {}
        for grp in js.get("data", []) or []:
            sym = grp.get("symbol")
            rows = grp.get("rows") or grp.get("data") or []
            for r in rows:
                s = sym or r.get("symbol")
                if not s:
                    continue
                rows_by_sym.setdefault(s, []).append(r)
                company[s] = grp.get("company") or company.get(s) or s

        def sizes_for(rows, series):
            base = total = None
            for r in rows:
                if str(r.get("series", "")).upper() != series:
                    continue
                b = to_int(r.get("issueSize"))
                if b and not base:
                    base = b
                t = to_int(r.get("totissueSize"))
                g = to_int(r.get("gsIssueSize"))
                if t and not total:
                    total = t
                elif b and g and not total:
                    total = b + g
            return base, total

        out = {}
        series = self.cfg["nse_series"]
        for sym, rows in rows_by_sym.items():
            cands = [r for r in rows if str(r.get("series", "")).upper() == series]
            if not cands:
                continue
            todays = [r for r in cands if parse_nse_date(r.get("offerDate")) == today]
            if todays:
                row = todays[0]
            else:
                past = [r for r in cands if (parse_nse_date(r.get("offerDate")) or date.max) <= today]
                pool = past or cands
                row = max(pool, key=lambda r: parse_nse_date(r.get("offerDate")) or date.min) if past \
                    else min(pool, key=lambda r: parse_nse_date(r.get("offerDate")) or date.max)

            base, total = sizes_for(rows, series)
            src = "exchange" if base else None
            if not base:
                gb, gt = sizes_for(rows, "IS")
                rb, rt = sizes_for(rows, "RS")
                if self.cat == "retail" and gb:
                    base, total = round(gb / 9), (round(gt / 9) if gt else None)
                    src = "derived (10% of offer)"
                elif self.cat == "general" and rb:
                    base, total = rb * 9, (rt * 9 if rt else None)
                    src = "derived (90% of offer)"

            info_row = next((r for r in rows if to_float(r.get("indicative_Price"))), row)
            out[sym] = {
                "symbol": sym,
                "company": company.get(sym, sym),
                "offer_date": row.get("offerDate"),
                "floor": to_float(row.get("floorPrice")) or to_float(info_row.get("floorPrice")),
                "indicative": to_float(row.get("indicative_Price")),
                "times": row.get("noOfTimes"),
                "nse_base": base,
                "nse_total": total,
                "size_src": src,
                "start": row.get("ofsStartDate"),
                "end": row.get("ofsEndDate"),
            }
        return out

    def _parse_bse_list(self, rows):
        found, names = {}, {}
        date_re = re.compile(r"(\d{2})-(\d{2})-(\d{4})")
        row_re = re.compile(
            r"(\d{2}-\d{2}-\d{4})\s+([\d.,]+)\s+([\d.,-]+)\s+(Non Retail|Retail)\s+([\d.,-]+)\s+([\d,-]+)",
            re.I)
        for text, links in rows:
            for l in links:
                md = re.search(r"ofsdisp\?id=(\d+)", l, re.I)
                if md:
                    names[md.group(1)] = re.split(r"\s\d{2}-\d{2}-\d{4}", text)[0].strip()
            dm = date_re.search(text)
            row_date = date(int(dm.group(3)), int(dm.group(2)), int(dm.group(1))) if dm else None
            rm = row_re.search(text)
            for l in links:
                mm = re.search(r"BSEBidDetails_ofs(_T)?\?flag=(NR|R)&Scripcode=(\d+)", l, re.I)
                if not mm:
                    continue
                day = "T1" if mm.group(1) else "T"
                flag = mm.group(2).upper()
                scrip = mm.group(3)
                e = found.setdefault(scrip, {"scrip": scrip, "name": None, "links": {},
                                             "t_date": None, "t1_date": None,
                                             "floor": None, "sizes": {}})
                e["links"][f"{day}_{flag}"] = l
                if row_date:
                    if day == "T":
                        e["t_date"] = row_date
                    elif flag == "R":
                        e["t1_date"] = row_date
                if rm:
                    e["floor"] = e["floor"] or to_float(rm.group(2))
                    cat = "general" if rm.group(4).lower().startswith("non") else "retail"
                    sz = to_int(rm.group(6))
                    if sz:
                        e["sizes"][cat] = sz
        for scrip, e in found.items():
            e["name"] = names.get(scrip, f"BSE {scrip}")
        return found

    def _bse_url_for(self, e):
        links, today = e["links"], date.today()
        if self.cat == "general":
            if e.get("t1_date") and today >= e["t1_date"] and "T1_NR" in links:
                return links["T1_NR"]
            return links.get("T_NR") or links.get("T1_NR")
        return links.get("T1_R") or links.get("T_R")

    def _match_bse(self, scrip, e, nse_items):
        for sym, sc in BSE_SCRIP_OVERRIDES.items():
            if sc == scrip and sym in nse_items:
                return sym
        bn = norm_name(e["name"])
        for sym, n in nse_items.items():
            nn = norm_name(n["company"])
            if bn and nn and (bn == nn or bn.startswith(nn) or nn.startswith(bn)):
                return sym
        return None

    # ---------------- state / publish ----------------

    def _src(self, src, key):
        return self.state[src].setdefault(key, _new_src_state())

    def commit(self, src, key, df, ts, check_shrink):
        """Validate a freshly read table and publish it."""
        now = time.time()
        ok = partial = False
        rows = qty = 0
        if df is not None and not df.empty:
            try:
                chk = clean_bid_table(df)
                if not chk.empty and chk["Qty_Total"].sum() > 0:
                    rows, qty = len(chk), float(chk["Qty_Total"].sum())
                    with self.lock:
                        st = self._src(src, key)
                        if (check_shrink and st["rows"] > 0 and
                                (rows < st["rows"] * SANITY_SHRINK_FACTOR or
                                 qty < st["qty"] * SANITY_SHRINK_FACTOR)):
                            partial = True
                        else:
                            ok = True
            except Exception:
                ok = False
        with self.lock:
            st = self._src(src, key)
            st["alive"] = now
            if ok:
                recs = standardize_raw(df).to_dict("records")
                # BSE's timestamp is just the time of the query, so it moves on
                # every poll. Show instead the time the BSE book last actually
                # changed (first poll that saw the new data).
                changed = src != "bse" or recs != st["bid"] or not st["last_update"]
                st["bid"] = recs
                if changed:
                    st["last_update"] = hhmmss(ts) or datetime.now().strftime("%H:%M:%S")
                st["error"] = None
                st["ok"] = now
                st["rows"], st["qty"] = rows, qty
            elif partial:
                st["error"] = "Partial read discarded - showing cached data"
            else:
                st["error"] = "No bids yet" if st["bid"] is None else "Empty read - showing cached data"
        self.publish()
        return ok

    def set_error(self, src, key, msg):
        with self.lock:
            self._src(src, key)["error"] = msg
        self.publish()

    def issues_view(self):
        """Merge NSE + BSE discovery into one list of issues (call with lock)."""
        items = {}
        for sym, n in self.nse_found.items():
            items[sym] = {
                "key": sym, "symbol": sym, "company": n["company"],
                "offer_date": n["offer_date"], "floor": n["floor"],
                "indicative": n["indicative"], "times": n["times"],
                "base": n["nse_base"], "total": n["nse_total"],
                "size_src": n["size_src"], "bse_scrip": None,
            }
        for scrip, e in self.bse_found.items():
            sym = self._match_bse(scrip, e, self.nse_found)
            if sym:
                it = items[sym]
            else:
                sym = f"BSE-{scrip}"
                it = items.setdefault(sym, {
                    "key": sym, "symbol": e["name"], "company": e["name"],
                    "offer_date": (e["t1_date"] if self.cat == "retail" else e["t_date"]),
                    "floor": e["floor"], "indicative": None, "times": None,
                    "base": None, "total": None, "size_src": None,
                })
            it["bse_scrip"] = scrip
            if it.get("floor") is None:
                it["floor"] = e["floor"]
            if not it.get("base") and e["sizes"].get(self.cat):
                it["base"], it["size_src"] = e["sizes"][self.cat], "exchange (BSE)"

        for sym, it in items.items():
            ov = SIZE_OVERRIDES.get(sym, {}).get(self.cat)
            if ov:
                if not it.get("base"):
                    it["base"], it["size_src"] = ov[0], "manual override"
                if not it.get("total"):
                    it["total"] = ov[1]
            if not it.get("total"):
                it["total"] = it.get("base")

            now = time.time()
            nse = self.state["nse"].get(sym) if sym in self.nse_found else None
            if sym in self.nse_found:
                nse = nse or _new_src_state()
            bse = None
            if it.get("bse_scrip"):
                bse = self.state["bse"].get(it["bse_scrip"]) or _new_src_state()

            def pub(st, window):
                if st is None:
                    return None
                return {"bid": st["bid"], "last_update": st["last_update"], "error": st["error"],
                        "url": st["url"], "connected": (now - st["alive"] < window)}

            it["nse"] = pub(nse, 5)
            it["bse"] = pub(bse, 12)
        return sorted(items.values(), key=lambda x: x["symbol"])

    def publish(self):
        with self.lock:
            payload = {
                "category": self.cat,
                "label": self.cfg["label"],
                "today": date.today().strftime("%d-%b-%Y"),
                "nse_list_ts": self.nse_list_ts,
                "discovered_at": self.discovered_at,
                "errors": self.errors,
                "issues": self.issues_view(),
            }
        self.hub.set(payload)

    # ---------------- NSE thread ----------------

    def nse_loop(self):
        d, setup, fails, last_disc, last_poll = None, True, 0, 0.0, 0.0
        api, idx = self.cfg["nse_bid_api"], self.cfg["nse_series"]
        while True:
            try:
                if setup:
                    quit_driver(d)
                    d = get_driver()
                    d.get(NSE_HOME)
                    time.sleep(1)
                    d.get(NSE_OFS_LIST_PAGE)
                    dismiss_alert(d)
                    setup, fails, last_disc = False, 0, 0.0

                if time.time() - last_disc >= NSE_DISCOVERY_INTERVAL:
                    res = d.execute_async_script(FETCH_JSON_JS, "/api/live-ofs-active-issues")
                    if res and res.get("text"):
                        js = json.loads(res["text"])
                        found = self._parse_nse_active(js)
                        with self.lock:
                            miss = self.__dict__.setdefault("_nse_missing", {})
                            merged = dict(found)
                            for s, e in self.nse_found.items():
                                if s in found:
                                    miss.pop(s, None)
                                else:
                                    miss[s] = miss.get(s, 0) + 1
                                    if miss[s] < 3:
                                        merged[s] = e
                            found = merged
                            if set(found) != set(self.nse_found):
                                log(f"NSE active {self.cat} OFS: {sorted(found) or 'none'}")
                            self.nse_found = found
                            self.nse_list_ts = js.get("timestamp")
                            self.discovered_at["nse"] = datetime.now().strftime("%H:%M:%S")
                            self.errors["nse_discovery"] = None
                        self.publish()
                        last_disc = time.time()
                    else:
                        with self.lock:
                            self.errors["nse_discovery"] = (res or {}).get("err") or "no response"
                        fails += 1
                        last_disc = time.time() - NSE_DISCOVERY_INTERVAL + 5   # retry in 5 s

                with self.lock:
                    targets = [[s, n["offer_date"]] for s, n in self.nse_found.items() if n.get("offer_date")]
                if not targets:
                    time.sleep(1)
                    continue

                wait = NSE_API_INTERVAL - (time.time() - last_poll)
                if wait > 0:
                    time.sleep(wait)
                last_poll = time.time()

                results = d.execute_async_script(NSE_BIDS_JS, targets, api, idx) or []
                any_ok = False
                for r in results:
                    sym = r.get("sym")
                    if not sym:
                        continue
                    with self.lock:
                        self._src("nse", sym)["url"] = (
                            f"{NSE_HOME}/market-data/ofs-information?symbol={sym}"
                            f"&offerDate={dict(targets).get(sym)}&type=Active")
                    if r.get("err"):
                        self.set_error("nse", sym, r["err"])
                        continue
                    any_ok = True
                    rows = r.get("rows") or []
                    df = pd.DataFrame(rows) if rows else None
                    self.commit("nse", sym, df, r.get("ts"), check_shrink=False)

                fails = 0 if any_ok else fails + 1
                if fails >= NSE_API_FAILS_BEFORE_RELOAD:
                    log("NSE: repeated API failures - reloading page")
                    fails = 0
                    try:
                        d.get(NSE_OFS_LIST_PAGE)
                        dismiss_alert(d)
                    except Exception:
                        setup = True

            except Exception as e:
                msg = f"{type(e).__name__}: {str(e)[:80]}"
                with self.lock:
                    for sym in self.nse_found:
                        self._src("nse", sym)["error"] = msg
                self.publish()
                if any(t in str(e).lower() for t in
                       ["disconnected", "reachable", "closed", "session", "refused", "memory", "timeout", "alert"]):
                    dismiss_alert(d) if d else None
                    if "alert" not in str(e).lower():
                        setup = True
                time.sleep(0.5)

    # ---------------- BSE thread ----------------

    def _bse_read_page(self, d, url):
        """Load a BSE bid page, wait for its table, return (df_or_None, ts, feed_url)."""
        d.get(url)
        html, ready, ts = None, False, None
        t_end = time.time() + BSE_TABLE_WAIT + 2
        while time.time() < t_end:
            html, ready, ts = d.execute_script(VISIBLE_TABLE_JS)
            if ready:
                break
            time.sleep(0.05)
        feed = None
        try:
            feed = d.execute_script(BSE_FEED_URL_JS)
        except Exception:
            pass
        return (to_df(html) if (html and ready) else None), ts, feed, bool(html)

    def bse_loop(self):
        """Fast path: poll BSE's own bid feed every BSE_API_INTERVAL seconds
        (captured from the BSE page, so the URL is always the one BSE uses).
        On first connect and every BSE_VERIFY_INTERVAL the feed is checked
        against the rendered page; if they ever disagree, that issue falls
        back to refreshing the page and reading the table."""
        d, setup, last_disc = None, True, 0.0
        feeds = {}          # scrip -> {"page": url, "feed": api url, "verified": ts}
        page_mode = set()   # scrips that must be read from the page
        bse_missing = {}    # scrip -> consecutive discoveries it was absent from
        last_poll = last_refresh = 0.0
        while True:
            try:
                if setup:
                    quit_driver(d)
                    d = get_driver()
                    setup, last_disc = False, 0.0
                    feeds.clear()

                if time.time() - last_disc >= BSE_DISCOVERY_INTERVAL:
                    d.get(BSE_OFS_LIST_PAGE)
                    rows, t_end = [], time.time() + 12
                    while time.time() < t_end:
                        rows = d.execute_script(BSE_LIST_ROWS_JS) or []
                        if any("BSEBidDetails" in l for _, ls in rows for l in ls):
                            break
                        time.sleep(0.3)
                    found = self._parse_bse_list(rows)
                    with self.lock:
                        # A slow/blank list page must not wipe out live issues:
                        # keep a known scrip until it is missing 3 reads in a row.
                        merged = dict(found)
                        for sc, e in self.bse_found.items():
                            if sc in found:
                                bse_missing.pop(sc, None)
                            else:
                                bse_missing[sc] = bse_missing.get(sc, 0) + 1
                                if bse_missing[sc] < 3:
                                    merged[sc] = e
                        if not found and self.bse_found:
                            log("BSE OFS list came back empty - keeping current issues")
                        if set(merged) != set(self.bse_found):
                            log(f"BSE active OFS scrips: {sorted(merged) or 'none'}")
                        self.bse_found = merged
                        self.discovered_at["bse"] = datetime.now().strftime("%H:%M:%S")
                        self.errors["bse_discovery"] = None
                    self.publish()
                    last_disc = time.time()

                with self.lock:
                    targets = {sc: self._bse_url_for(e) for sc, e in self.bse_found.items()}
                targets = {sc: u for sc, u in targets.items() if u}
                if not targets:
                    time.sleep(1)
                    continue

                # (re)capture + verify feeds for new / changed / due targets
                for sc, url in targets.items():
                    f = feeds.get(sc)
                    due = (f is None or f["page"] != url or
                           time.time() - f["verified"] >= (60 if sc in page_mode else BSE_VERIFY_INTERVAL))
                    if not due:
                        continue
                    with self.lock:
                        self._src("bse", sc)["url"] = url

                    def feed_total(feed_url):
                        for _try in range(3):           # a slow/timed-out request is not a format problem
                            res = (d.execute_async_script(BSE_API_JS, [[sc, feed_url]]) or [{}])[0]
                            if not res.get("err"):
                                break
                        if res.get("err"):
                            return "err"
                        rows, _ = bse_feed_rows(res.get("table"))
                        if rows is None:
                            return None
                        return book_total(pd.DataFrame(rows)) if rows else 0.0

                    # The book is live, so bids can land between the page read and
                    # the feed read. Bracket the page with a feed read before and
                    # after, and only call it a mismatch if the page total falls
                    # outside that range on 3 attempts in a row.
                    feed = feeds.get(sc, {}).get("feed")
                    verdict, detail = None, ""
                    for attempt in range(3):
                        before = feed_total(feed) if feed else None
                        if before == "err":
                            before = None
                        df, ts, cap, has_table = self._bse_read_page(d, url)
                        feed = cap or feed
                        if df is not None:
                            self.commit("bse", sc, df, ts, check_shrink=True)
                        elif has_table:
                            self.commit("bse", sc, None, ts, check_shrink=True)
                        if not feed:
                            verdict = "nofeed"
                            break
                        after = feed_total(feed)
                        if after == "err":
                            verdict, detail = "bad", "feed not responding"
                            continue
                        if after is None:
                            verdict, detail = "bad", "unexpected feed format"
                            break
                        page_total = book_total(df) if df is not None else 0.0
                        if not page_total:
                            verdict = "ok"          # nothing rendered to compare against
                            break
                        lo = min(x for x in (before, after) if x is not None)
                        hi = max(x for x in (before, after) if x is not None)
                        tol = max(1.0, 0.005 * page_total)
                        # BSE serves this feed with Cache-Control max-age=60, so the
                        # page often shows a copy up to a minute old, while we
                        # cache-bust and get the live book. The page may lag the
                        # feed; it should never be ahead of it.
                        if page_total <= hi + tol:
                            verdict = "ok"
                            break
                        verdict = "bad"
                        detail = f"feed {lo:,.0f}-{hi:,.0f} vs page {page_total:,.0f}"

                    if verdict == "nofeed":
                        if sc not in page_mode:
                            log(f"BSE {sc}: feed URL not found - reading the page instead")
                        page_mode.add(sc)
                    elif verdict == "bad":
                        log(f"BSE {sc}: feed does not match the page ({detail}) - using page refresh")
                        page_mode.add(sc)
                    else:
                        if sc in page_mode:
                            log(f"BSE {sc}: feed matches the page again - back to fast feed polling")
                        page_mode.discard(sc)
                    feeds[sc] = {"page": url, "feed": feed, "verified": time.time()}

                for sc in list(feeds):
                    if sc not in targets:
                        feeds.pop(sc, None)
                        page_mode.discard(sc)

                # fast path: all feed-mode issues in one parallel call
                fast = [[sc, feeds[sc]["feed"]] for sc in targets
                        if sc not in page_mode and feeds.get(sc, {}).get("feed")]
                if fast:
                    wait = BSE_API_INTERVAL - (time.time() - last_poll)
                    if wait > 0:
                        time.sleep(wait)
                    last_poll = time.time()
                    for r in d.execute_async_script(BSE_API_JS, fast) or []:
                        sc = r.get("sc")
                        if r.get("err"):
                            self.set_error("bse", sc, r["err"])
                            continue
                        rows, ts = bse_feed_rows(r.get("table"))
                        if rows is None:
                            log(f"BSE {sc}: unexpected feed format - using page refresh")
                            page_mode.add(sc)
                            continue
                        self.commit("bse", sc, pd.DataFrame(rows) if rows else None, ts, check_shrink=False)

                # slow path: page refresh for issues whose feed can't be used
                for sc in [s for s in targets if s in page_mode]:
                    wait = BSE_REFRESH_INTERVAL - (time.time() - last_refresh)
                    if wait > 0:
                        time.sleep(wait)
                    last_refresh = time.time()
                    df, ts, _, has_table = self._bse_read_page(d, targets[sc])
                    if has_table:
                        self.commit("bse", sc, df, ts, check_shrink=True)
                    else:
                        self.set_error("bse", sc, "BSE table not rendered yet")

            except Exception as e:
                msg = f"{type(e).__name__}: {str(e)[:80]}"
                with self.lock:
                    self.errors["bse_discovery"] = msg
                self.publish()
                if any(t in str(e).lower() for t in
                       ["disconnected", "reachable", "closed", "session", "refused", "memory", "timeout"]):
                    setup = True
                time.sleep(0.5)

    # ---------------- monitor ----------------

    def monitor_loop(self):
        while True:
            try:
                self.publish()      # refreshes connected flags
                with self.lock:
                    now = time.time()
                    parts = []
                    for sym in sorted(self.nse_found):
                        st = self.state["nse"].get(sym)
                        age = f"{now - st['alive']:.1f}s" if st and st["alive"] else "-"
                        parts.append(f"NSE {sym} {age}")
                    for sc in sorted(self.bse_found):
                        st = self.state["bse"].get(sc)
                        age = f"{now - st['alive']:.1f}s" if st and st["alive"] else "-"
                        parts.append(f"BSE {sc} {age}")
                log(f"{self.cat.upper()} | " + (" | ".join(parts) if parts else "no active OFS found yet"))
            except Exception:
                pass
            time.sleep(1)

    # ---------------- run ----------------

    def html(self, port):
        return (OFS_HTML
                .replace("__CAT_LABEL__", self.cfg["label"])
                .replace("__LAN__", f"http://{local_ip()}:{port}"))

    def run(self, port):
        self.publish()
        for target in (self.nse_loop, self.bse_loop, self.monitor_loop):
            threading.Thread(target=target, daemon=True).start()
        app = make_app(self.hub, lambda: self.html(port))
        log(f"{self.cfg['label']} OFS dashboard on http://{local_ip()}:{port}")
        uvicorn.run(app, host="0.0.0.0", port=port, log_level="warning")


def run_dashboard(category, default_port):
    port = int(os.environ.get("OFS_PORT", str(default_port)))
    OFSEngine(category).run(port)


# =========================================================
# HTML
# =========================================================

OFS_HTML = r"""<!doctype html>
<html>
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>OFS Live - __CAT_LABEL__</title>
<style>
body { margin:0; font-family:Inter,Arial,sans-serif; background:#0b1220; color:#e5eefc; }
.header { padding:14px 18px; background:#111a2e; border-bottom:1px solid #22314f; }
h1 { margin:0; font-size:20px; }
.sub { color:#9db0d1; font-size:13px; margin-top:4px; }
.wrap { padding:14px; max-width:1320px; margin:0 auto; }
.tabs { display:flex; gap:8px; flex-wrap:wrap; margin-bottom:12px; }
.tab { padding:7px 14px; border-radius:8px; border:1px solid #22314f; background:#121b2d; color:#9ed0ff; cursor:pointer; font-weight:600; }
.tab.active { background:#2b4d7a; color:#fff; }
.cards { display:grid; grid-template-columns:repeat(4,1fr); gap:10px; margin-bottom:12px; }
.card { background:#121b2d; border:1px solid #22314f; border-radius:10px; padding:12px; }
.label { font-size:11px; color:#8ea2c8; text-transform:uppercase; letter-spacing:.08em; }
.value { font-size:22px; font-weight:700; margin-top:4px; word-break:break-word; }
.small { font-size:12px; color:#9db0d1; margin-top:4px; word-break:break-word; }
.panel { background:#121b2d; border:1px solid #22314f; border-radius:10px; padding:10px; overflow:auto; }
table { width:100%; border-collapse:collapse; font-size:13px; }
th,td { border-bottom:1px solid #22314f; padding:9px 10px; white-space:nowrap; text-align:right; }
th:first-child, td:first-child { text-align:left; }
th { position:sticky; top:0; background:#16213a; color:#9db0d1; }
tr:hover { background:#1a2744; }
.status { margin-bottom:10px; color:#9db0d1; }
.breach-base { background-color:#1b3824 !important; font-weight:bold; border-left:3px solid #3fb950; }
.breach-total { background-color:#162f52 !important; font-weight:bold; border-left:3px solid #58a6ff; }
.breach-base td { color:#56d364; }
.breach-total td { color:#79c0ff; }
.cutoff-row { font-weight:bold; }
.badge { display:inline-block; padding:4px 8px; border-radius:999px; background:#183153; color:#9ed0ff; font-size:12px; }
.mode-badge { display:inline-block; padding:4px 10px; border-radius:999px; background:#2b4d7a; color:#fff; font-size:12px; font-weight:600; }
.ok { color:#56d364; } .bad { color:#f85149; }
a { color:#79c0ff; }
button.raw { padding:5px 10px; cursor:pointer; border-radius:5px; border:1px solid #22314f; background:#183153; color:#9ed0ff; }
@media(max-width:1100px) { .cards { grid-template-columns:repeat(2,1fr) } }
</style>
</head>
<body>
<div class="header">
  <h1>OFS Live Dashboard <span class="mode-badge">__CAT_LABEL__</span></h1>
  <div class="sub">
    Consolidated Order Book (NSE + BSE) | Auto-discovers all active OFS daily |
    LAN: <span class="badge">__LAN__</span> |
    Today: <span id="today">--</span> |
    NSE list as on: <span id="nse_list_ts">--</span>
  </div>
</div>

<div class="wrap">
  <div class="status">Clock: <span id="ts">--</span> | Error: <span id="err">None</span></div>
  <div class="tabs" id="tabs"></div>
  <div id="none" class="panel" style="display:none">No active __CAT_LABEL__ OFS found today on NSE or BSE. The list is re-checked automatically every few minutes.</div>

  <div id="issue" style="display:none">
    <div class="cards">
      <div class="card"><div class="label">Issue</div><div class="value" id="c_name" style="font-size:17px">--</div><div class="small" id="c_date">--</div></div>
      <div class="card"><div class="label">Floor Price</div><div class="value" id="c_floor">--</div><div class="small" id="c_ind">Indicative (NSE): --</div></div>
      <div class="card"><div class="label">Base Issue Breach</div><div class="value" id="base_breach">--</div><div class="small" id="base_thr">Threshold: --</div></div>
      <div class="card"><div class="label">Total Issue Breach</div><div class="value" id="total_breach">--</div><div class="small" id="total_thr">Threshold: --</div></div>
      <div class="card"><div class="label">Price Intervals</div><div class="value" id="rows">--</div><div class="small" id="c_demand">Total demand: --</div></div>
      <div class="card"><div class="label">Status</div><div class="value" id="status_box">--</div><div class="small" id="c_times">NSE subscription: --</div></div>
      <div class="card"><div class="label">NSE Last Update</div><div class="value" id="nse_last_update" style="font-size:17px">--</div><div class="small" id="nse_link">Exchange Timestamp</div></div>
      <div class="card"><div class="label">BSE Last Update</div><div class="value" id="bse_last_update" style="font-size:17px">--</div><div class="small" id="bse_link">Exchange Timestamp</div></div>
    </div>

    <div class="panel">
      <div style="display:flex; justify-content:space-between; align-items:center;">
        <h3 style="margin-top:5px; color:#58a6ff;">Consolidated Bid Details - __CAT_LABEL__</h3>
        <button class="raw" id="toggle-raw-btn">Show Raw Data</button>
      </div>
      <div id="merged">Loading...</div>
    </div>

    <div id="raw-data-container" style="display:none; margin-top:12px; grid-template-columns:1fr 1fr; gap:10px;">
      <div class="panel"><h3 style="margin-top:5px; color:#58a6ff;">NSE Raw Data</h3><div id="nse-raw"></div></div>
      <div class="panel"><h3 style="margin-top:5px; color:#58a6ff;">BSE Raw Data</h3><div id="bse-raw"></div></div>
    </div>
  </div>
</div>

<script>
const $ = id => document.getElementById(id);
const fmt = n => (n === null || n === undefined) ? '--' : Number(n).toLocaleString('en-IN');
let DATA = null, selected = localStorage.getItem('ofs_sel_' + location.port) || null;
let lastMergedSig = null, lastRawSig = {nse: null, bse: null}, lastTabsSig = null;

function cleanBidTable(records) {
    if (!records || !Array.isArray(records) || records.length === 0) return [];
    const out = [];
    for (const row of records) {
        const v = Object.values(row);
        const priceRaw = String(v[0] ?? '').trim();
        const isCut = /cut\s*-?\s*off/i.test(priceRaw);
        const price = isCut ? null : parseFloat(priceRaw.replace(/,/g, ''));
        const num = x => parseInt(String(x ?? 0).replace(/,/g, '')) || 0;
        const r = { isCutoff: isCut, Price: (!isCut && !isNaN(price) && price > 0) ? price : null,
                    Bids: num(v[1]), Qty_Conf: num(v[2]), Qty_Yet: num(v[3]), Qty_Total: num(v[4]) };
        if (r.isCutoff || r.Price !== null) out.push(r);   // drops exchange "Total" rows
    }
    return out;
}

function mergeBids(nseBid, bseBid, BASE, TOTAL) {
    const all = cleanBidTable(nseBid).concat(cleanBidTable(bseBid));
    if (!all.length) return { merged: [], baseBreach: 'Not Breached', totalBreach: 'Not Breached', demand: 0 };
    let cB = 0, cC = 0, cY = 0, cT = 0;
    const priceMap = new Map();
    for (const r of all) {
        if (r.isCutoff) { cB += r.Bids; cC += r.Qty_Conf; cY += r.Qty_Yet; cT += r.Qty_Total; continue; }
        let e = priceMap.get(r.Price);
        if (!e) { e = { Price: r.Price, Bids: 0, Qty_Conf: 0, Qty_Yet: 0, Qty_Total: 0 }; priceMap.set(r.Price, e); }
        e.Bids += r.Bids; e.Qty_Conf += r.Qty_Conf; e.Qty_Yet += r.Qty_Yet; e.Qty_Total += r.Qty_Total;
    }
    const merged = Array.from(priceMap.values()).sort((a, b) => b.Price - a.Price);
    // cut-off demand counts at every price, so it seeds the cumulative
    let cum = cT, cumC = cC, cumY = cY;
    let baseBreach = (BASE && cT >= BASE) ? 'Cut-off' : 'Not Breached';
    let totalBreach = (TOTAL && cT >= TOTAL) ? 'Cut-off' : 'Not Breached';
    const result = [];
    for (const r of merged) {
        cum += r.Qty_Total; cumC += r.Qty_Conf; cumY += r.Qty_Yet;
        if (BASE && cum >= BASE && baseBreach === 'Not Breached')
            baseBreach = '₹ ' + r.Price.toFixed(2);       // row where cumulative demand first covers the size
        if (TOTAL && cum >= TOTAL && totalBreach === 'Not Breached')
            totalBreach = '₹ ' + r.Price.toFixed(2);
        result.push({
            'Price Interval': r.Price.toFixed(2), 'No. of Bids': fmt(r.Bids),
            'Qty Confirmed': fmt(r.Qty_Conf), 'Qty Yet to Confirm': fmt(r.Qty_Yet), 'Total Qty': fmt(r.Qty_Total),
            'Cum. Confirmed': fmt(cumC), 'Cum. Yet to Confirm': fmt(cumY), 'Cum. Total Qty': fmt(cum)
        });
    }
    result.sort((a, b) => parseFloat(a['Price Interval']) - parseFloat(b['Price Interval']));
    if (cT > 0 || cB > 0) {
        result.unshift({
            'Price Interval': 'Cut-off', 'No. of Bids': fmt(cB), 'Qty Confirmed': fmt(cC),
            'Qty Yet to Confirm': fmt(cY), 'Total Qty': fmt(cT),
            'Cum. Confirmed': fmt(cumC), 'Cum. Yet to Confirm': fmt(cumY), 'Cum. Total Qty': fmt(cum)
        });
    }
    return { merged: result, baseBreach, totalBreach, demand: cum };
}

function renderTable(rows, baseBreach, totalBreach) {
    if (!rows || !rows.length) return '<div class="small">No data yet.</div>';
    const cols = Object.keys(rows[0]);
    const bPx = (baseBreach || '').replace('₹', '').trim();
    const tPx = (totalBreach || '').replace('₹', '').trim();
    const p = ['<table><thead><tr>'];
    for (const c of cols) p.push('<th>' + c + '</th>');
    p.push('</tr></thead><tbody>');
    for (const r of rows) {
        let cls = '';
        if (r['Price Interval'] === 'Cut-off') cls = 'cutoff-row';
        else if (bPx && r['Price Interval'] === bPx) cls = 'breach-base';
        else if (tPx && r['Price Interval'] === tPx) cls = 'breach-total';
        p.push('<tr class="' + cls + '">');
        for (const c of cols) p.push('<td>' + (r[c] === null || r[c] === undefined ? '-' : r[c]) + '</td>');
        p.push('</tr>');
    }
    p.push('</tbody></table>');
    return p.join('');
}

function renderTabs(issues) {
    const sig = issues.map(i => i.key).join('|') + '#' + selected;
    if (sig === lastTabsSig) return;
    lastTabsSig = sig;
    $('tabs').innerHTML = issues.map(i =>
        '<button class="tab' + (i.key === selected ? ' active' : '') + '" data-k="' + i.key + '">' +
        i.symbol + (i.bse_scrip ? ' <span class="small">(' + i.bse_scrip + ')</span>' : '') + '</button>').join('');
    for (const b of $('tabs').querySelectorAll('.tab')) b.onclick = () => {
        selected = b.dataset.k; localStorage.setItem('ofs_sel_' + location.port, selected);
        lastMergedSig = null; lastRawSig = {nse: null, bse: null}; render();
    };
}

function renderRaw(is) {
    if ($('raw-data-container').style.display === 'none') return;
    for (const src of ['nse', 'bse']) {
        const rows = is[src] ? is[src].bid : null;
        const sig = JSON.stringify(rows);
        if (sig !== lastRawSig[src]) {
            $(src + '-raw').innerHTML = is[src] ? renderTable(rows) : '<div class="small">Not listed on ' + src.toUpperCase() + '.</div>';
            lastRawSig[src] = sig;
        }
    }
}

function render() {
    if (!DATA) return;
    $('today').textContent = DATA.today || '--';
    $('nse_list_ts').textContent = DATA.nse_list_ts || '--';
    const issues = DATA.issues || [];
    if (!issues.length) { $('none').style.display = ''; $('issue').style.display = 'none'; $('tabs').innerHTML = ''; lastTabsSig = null; return; }
    $('none').style.display = 'none'; $('issue').style.display = '';
    if (!issues.find(i => i.key === selected)) selected = issues[0].key;
    renderTabs(issues);
    const is = issues.find(i => i.key === selected);

    $('c_name').textContent = is.company || is.symbol;
    $('c_date').textContent = 'Offer date: ' + (is.offer_date || '--') + (is.bse_scrip ? ' | BSE ' + is.bse_scrip : '');
    $('c_floor').textContent = is.floor ? '₹ ' + Number(is.floor).toFixed(2) : '--';
    $('c_ind').textContent = 'Indicative (NSE): ' + (is.indicative ? '₹ ' + Number(is.indicative).toFixed(2) : '--');
    $('c_times').textContent = 'NSE subscription: ' + (is.times && is.times !== '-' ? is.times + 'x' : '--');
    $('base_thr').textContent = 'Threshold: ' + fmt(is.base) + (is.size_src ? ' (' + is.size_src + ')' : '');
    $('total_thr').textContent = 'Threshold: ' + fmt(is.total) + ' (incl. green shoe)';

    const nse = is.nse, bse = is.bse;
    const m = mergeBids(nse && nse.bid, bse && bse.bid, is.base, is.total);
    $('base_breach').textContent = m.baseBreach;
    $('total_breach').textContent = m.totalBreach;
    $('rows').textContent = m.merged.length || '--';
    $('c_demand').textContent = 'Total demand: ' + fmt(m.demand) + (is.base ? ' (' + (m.demand / is.base).toFixed(2) + 'x base)' : '');
    $('nse_last_update').textContent = nse ? (nse.last_update || '--') : 'Not on NSE';
    $('bse_last_update').textContent = bse ? (bse.last_update || '--') : 'Not on BSE';
    $('nse_link').innerHTML = nse && nse.url ? '<a href="' + nse.url + '" target="_blank">NSE page</a>' : 'Exchange Timestamp';
    $('bse_link').innerHTML = bse && bse.url ? '<a href="' + bse.url + '" target="_blank">BSE page</a>' : 'Exchange Timestamp';

    const sig = JSON.stringify(m.merged) + m.baseBreach + m.totalBreach;
    if (sig !== lastMergedSig) { $('merged').innerHTML = renderTable(m.merged, m.baseBreach, m.totalBreach); lastMergedSig = sig; }

    const nseOk = !nse || nse.connected, bseOk = !bse || bse.connected;
    let st = 'LIVE';
    if (!nseOk) st += ' | NSE DOWN';
    if (!bseOk) st += ' | BSE DOWN';
    $('status_box').textContent = st;
    $('status_box').className = 'value ' + ((nseOk && bseOk) ? 'ok' : 'bad');
    const errs = [];
    if (nse && nse.error) errs.push('NSE: ' + nse.error);
    if (bse && bse.error) errs.push('BSE: ' + bse.error);
    if (DATA.errors) for (const [k, v] of Object.entries(DATA.errors)) if (v) errs.push(k + ': ' + v);
    $('err').textContent = errs.join(' | ') || 'None';

    renderRaw(is);
}

const evt = new EventSource('/stream');
evt.onmessage = (e) => {
    const d = JSON.parse(e.data);
    if (!('issues' in d)) { if (d.ts) $('ts').textContent = d.ts; return; }   // heartbeat
    DATA = d;
    render();
};
evt.onerror = () => { $('status_box').textContent = 'Disconnected'; $('status_box').className = 'value bad'; };

$('toggle-raw-btn').addEventListener('click', function () {
    const c = $('raw-data-container');
    if (c.style.display === 'none') {
        c.style.display = 'grid'; this.textContent = 'Hide Raw Data';
        lastRawSig = {nse: null, bse: null};
        if (DATA) render();                      // draw immediately, don't wait for next update
    } else {
        c.style.display = 'none'; this.textContent = 'Show Raw Data';
    }
});
</script>
</body>
</html>
"""
