#!/usr/bin/env python3
"""Live Rights Issue dashboard - all active rights issues (NSE feed).

Run:  python rights_dashboard.py              -> http://<this-pc>:8002
Port can be changed with the OFS_PORT environment variable.

Rights issues are at a fixed price, so there is no price-wise order book
like an OFS. What is live is the bid quantity: NSE's own bid quantity and
the combined NSE + BSE cumulative quantity, which this page shows against
the issue size as a subscription figure.
"""

import os
import re
import json
import time
import threading
from datetime import datetime, date

from ofs_core import (
    NSE_HOME, FETCH_JSON_JS, Hub, make_app, get_driver, quit_driver,
    dismiss_alert, local_ip, log, to_int, parse_nse_date,
)

import uvicorn

NSE_RIGHTS_PAGE = NSE_HOME + "/market-data/all-upcoming-issues-ofs-rights"
RIGHTS_POLL_INTERVAL = 1.0        # seconds between live-quantity polls
RIGHTS_DETAIL_INTERVAL = 300      # refresh issue size / price every 5 min


class RightsEngine:

    def __init__(self):
        self.hub = Hub()
        self.lock = threading.Lock()
        self.rows = []
        self.detail = {}          # symbol -> {"size": int, "price": str, "period": str}
        self.ts = {"nse": None, "cumu": None}
        self.error = None
        self.alive = 0.0

    def publish(self):
        with self.lock:
            today = date.today()
            issues = []
            for r in self.rows:
                sym = r.get("symbol")
                det = self.detail.get(sym, {})
                size = det.get("size")
                bid = to_int(r.get("bidQty"))
                cumu = to_int(r.get("nse_bse_cumu"))
                end = parse_nse_date(r.get("rightEndDate"))
                issues.append({
                    "company": r.get("company"),
                    "symbol": sym,
                    "re_symbol": r.get("symbol_re"),
                    "start": r.get("rightStartDate"),
                    "end": r.get("rightEndDate"),
                    "days_left": (end - today).days if end else None,
                    "status": r.get("status"),
                    "price": det.get("price"),
                    "size": size,
                    "nse_bid": bid,
                    "cumu": cumu,
                    "sub_cumu": (cumu / size) if (cumu and size) else None,
                    "sub_nse": (bid / size) if (bid and size) else None,
                    "url": f"{NSE_HOME}/market-data/issue-information?symbol={sym}&type=Active&rights",
                })
            payload = {
                "issues": issues,
                "nse_ts": self.ts["nse"],
                "cumu_ts": self.ts["cumu"],
                "error": self.error,
                "connected": time.time() - self.alive < 5,
                "today": today.strftime("%d-%b-%Y"),
            }
        self.hub.set(payload)

    def fetch_details(self, d, symbols):
        for sym in symbols:
            res = d.execute_async_script(FETCH_JSON_JS, f"/api/ipo-detail-rights?symbol={sym}&appType=rights")
            if not res or not res.get("text"):
                continue
            try:
                items = json.loads(res["text"]).get("issueInfo", {}).get("dataList", [])
            except Exception:
                continue
            info = {}
            for it in items:
                title = str(it.get("title", "")).strip().lower()
                val = str(it.get("value", "")).strip().strip('"')
                if title == "issue size":
                    m = re.search(r"([\d,]+)\s+(?:fully|partly)?\s*paid", val, re.I) or \
                        re.search(r"issue of\s+([\d,]+)", val, re.I)
                    if m:
                        info["size"] = to_int(m.group(1))
                    info["size_text"] = val
                elif title.startswith("issue price"):
                    info["price"] = val
                elif title == "issue period":
                    info["period"] = val
            with self.lock:
                self.detail[sym] = info

    def loop(self):
        d, setup, last_detail, fails = None, True, 0.0, 0
        while True:
            try:
                if setup:
                    quit_driver(d)
                    d = get_driver()
                    d.get(NSE_HOME)
                    time.sleep(1)
                    d.get(NSE_RIGHTS_PAGE)
                    dismiss_alert(d)
                    setup, last_detail, fails = False, 0.0, 0

                t0 = time.time()
                res = d.execute_async_script(FETCH_JSON_JS, "/api/liveWatchRights-issues?index=activeIssues")
                if res and res.get("text"):
                    js = json.loads(res["text"])
                    rows = js.get("data", []) or []
                    with self.lock:
                        if [r.get("symbol") for r in rows] != [r.get("symbol") for r in self.rows]:
                            log(f"Active rights issues: {[r.get('symbol') for r in rows] or 'none'}")
                            last_detail = 0.0
                        self.rows = rows
                        self.ts = {"nse": js.get("nse_timestamp"), "cumu": js.get("nse_cumu_timestamp")}
                        self.error = None
                        self.alive = time.time()
                    fails = 0
                else:
                    fails += 1
                    with self.lock:
                        self.error = (res or {}).get("err") or "no response"
                    if fails >= 5:
                        fails = 0
                        d.get(NSE_RIGHTS_PAGE)
                        dismiss_alert(d)

                if time.time() - last_detail >= RIGHTS_DETAIL_INTERVAL:
                    with self.lock:
                        syms = [r.get("symbol") for r in self.rows if r.get("symbol")]
                    self.fetch_details(d, syms)
                    last_detail = time.time()

                self.publish()
                wait = RIGHTS_POLL_INTERVAL - (time.time() - t0)
                if wait > 0:
                    time.sleep(wait)

            except Exception as e:
                with self.lock:
                    self.error = f"{type(e).__name__}: {str(e)[:80]}"
                self.publish()
                if any(t in str(e).lower() for t in
                       ["disconnected", "reachable", "closed", "session", "refused", "memory", "timeout"]):
                    setup = True
                time.sleep(1)

    def monitor(self):
        while True:
            self.publish()
            with self.lock:
                n, age = len(self.rows), time.time() - self.alive
            log(f"RIGHTS | {n} active | feed age {age:.1f}s")
            time.sleep(5)

    def run(self, port):
        self.publish()
        threading.Thread(target=self.loop, daemon=True).start()
        threading.Thread(target=self.monitor, daemon=True).start()
        html = RIGHTS_HTML.replace("__LAN__", f"http://{local_ip()}:{port}")
        app = make_app(self.hub, lambda: html)
        log(f"Rights issue dashboard on http://{local_ip()}:{port}")
        uvicorn.run(app, host="0.0.0.0", port=port, log_level="warning")


RIGHTS_HTML = r"""<!doctype html>
<html>
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Rights Issues Live</title>
<style>
body { margin:0; font-family:Inter,Arial,sans-serif; background:#0b1220; color:#e5eefc; }
.header { padding:14px 18px; background:#111a2e; border-bottom:1px solid #22314f; }
h1 { margin:0; font-size:20px; }
.sub { color:#9db0d1; font-size:13px; margin-top:4px; }
.wrap { padding:14px; max-width:1400px; margin:0 auto; }
.panel { background:#121b2d; border:1px solid #22314f; border-radius:10px; padding:10px; overflow:auto; }
table { width:100%; border-collapse:collapse; font-size:13px; }
th,td { border-bottom:1px solid #22314f; padding:9px 10px; white-space:nowrap; text-align:right; }
th:nth-child(-n+3), td:nth-child(-n+3) { text-align:left; }
th { position:sticky; top:0; background:#16213a; color:#9db0d1; }
tr:hover { background:#1a2744; }
.status { margin-bottom:10px; color:#9db0d1; }
.badge { display:inline-block; padding:4px 8px; border-radius:999px; background:#183153; color:#9ed0ff; font-size:12px; }
.over { color:#56d364; font-weight:bold; } .under { color:#e3b341; }
.ok { color:#56d364; } .bad { color:#f85149; }
a { color:#79c0ff; }
</style>
</head>
<body>
<div class="header">
  <h1>Rights Issues - Live Bids</h1>
  <div class="sub">All active rights issues (NSE feed; cumulative = NSE + BSE) | LAN: <span class="badge">__LAN__</span> | Today: <span id="today">--</span></div>
</div>
<div class="wrap">
  <div class="status">
    Clock: <span id="ts">--</span> |
    NSE bid qty as on: <span id="nse_ts">--</span> |
    Cumulative as on: <span id="cumu_ts">--</span> |
    Feed: <span id="conn">--</span> |
    Error: <span id="err">None</span>
  </div>
  <div class="panel" id="tbl">Loading...</div>
</div>
<script>
const $ = id => document.getElementById(id);
const fmt = n => (n === null || n === undefined) ? '-' : Number(n).toLocaleString('en-IN');
const x = v => (v === null || v === undefined) ? '-' : '<span class="' + (v >= 1 ? 'over' : 'under') + '">' + v.toFixed(2) + 'x</span>';
let lastSig = null;
const evt = new EventSource('/stream');
evt.onmessage = (e) => {
    const d = JSON.parse(e.data);
    if (!('issues' in d)) { if (d.ts) $('ts').textContent = d.ts; return; }
    $('today').textContent = d.today || '--';
    $('nse_ts').textContent = d.nse_ts || '--';
    $('cumu_ts').textContent = d.cumu_ts || '--';
    $('conn').textContent = d.connected ? 'LIVE' : 'DOWN';
    $('conn').className = d.connected ? 'ok' : 'bad';
    $('err').textContent = d.error || 'None';
    const sig = JSON.stringify(d.issues);
    if (sig === lastSig) return;
    lastSig = sig;
    if (!d.issues.length) { $('tbl').innerHTML = '<div class="small">No active rights issues today.</div>'; return; }
    const h = ['<table><thead><tr><th>Company</th><th>Symbol</th><th>RE Symbol</th><th>Open</th><th>Close</th><th>Days Left</th>',
               '<th>Issue Price</th><th>Issue Size (shares)</th><th>NSE Bid Qty</th><th>NSE Subs.</th>',
               '<th>Cumulative Qty (NSE+BSE)</th><th>Total Subs.</th></tr></thead><tbody>'];
    for (const r of d.issues) {
        h.push('<tr><td><a href="' + r.url + '" target="_blank">' + (r.company || '') + '</a></td><td>' + r.symbol + '</td><td>' + (r.re_symbol || '-') +
               '</td><td>' + (r.start || '-') + '</td><td>' + (r.end || '-') + '</td><td>' + (r.days_left ?? '-') +
               '</td><td>' + (r.price || '-') + '</td><td>' + fmt(r.size) + '</td><td>' + fmt(r.nse_bid) + '</td><td>' + x(r.sub_nse) +
               '</td><td>' + fmt(r.cumu) + '</td><td>' + x(r.sub_cumu) + '</td></tr>');
    }
    h.push('</tbody></table>');
    $('tbl').innerHTML = h.join('');
};
evt.onerror = () => { $('conn').textContent = 'Disconnected'; $('conn').className = 'bad'; };
</script>
</body>
</html>
"""


if __name__ == "__main__":
    RightsEngine().run(int(os.environ.get("OFS_PORT", "8002")))
