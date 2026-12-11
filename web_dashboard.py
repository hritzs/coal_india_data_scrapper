#!/usr/bin/env python3
import sys
import time
import socket
import threading
import subprocess
import json
from io import StringIO
from datetime import datetime

REQUIRED = ["pandas", "beautifulsoup4", "selenium", "fastapi", "uvicorn", "lxml", "requests"]
for pkg in REQUIRED:
    try:
        __import__(pkg.replace("beautifulsoup4", "bs4"))
    except Exception:
        subprocess.check_call([sys.executable, "-m", "pip", "install", pkg, "-q"])

import pandas as pd
import requests
from bs4 import BeautifulSoup
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, Response
import uvicorn

NSE_URL = "https://www.nseindia.com/market-data/ofs-information?symbol=COALINDIA&offerDate=27-May-2026&type=Active"
BSE_URL = "https://www.bseindia.com/markets/publicissues/bsebiddetails_ofs?flag=NR&Scripcode=533278"
HOME = "https://www.nseindia.com"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
POLL = 1

session = requests.Session()
session.headers.update({
    "User-Agent": UA,
    "Accept-Language": "en-US,en;q=0.9",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Referer": HOME,
})

DATA = {
    "ts": None,
    "merged": None,
    "error": None,
}
LOCK = threading.Lock()

def local_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"

def bootstrap_nse():
    try:
        session.get(HOME, timeout=10)
        session.get(NSE_URL, timeout=10)
    except Exception:
        pass

def get_driver():
    opts = Options()
    opts.add_argument("--headless=new")
    opts.add_argument("--window-size=1920,1080")
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")
    opts.add_argument("--disable-blink-features=AutomationControlled")
    opts.add_experimental_option("excludeSwitches", ["enable-automation"])
    opts.add_experimental_option("useAutomationExtension", False)
    opts.add_argument(f"user-agent={UA}")
    d = webdriver.Chrome(options=opts)
    d.execute_script("Object.defineProperty(navigator, 'webdriver', {get: () => undefined})")
    return d

def clean_cell(x):
    if pd.isna(x):
        return None
    if isinstance(x, str):
        x = x.replace("\xa0", " ").strip()
        return x if x else None
    return x

def flatten_columns(cols):
    out = []
    for c in cols:
        if isinstance(c, tuple):
            parts = [str(x).strip() for x in c if str(x).strip() and not str(x).startswith("Unnamed")]
            out.append(" / ".join(parts) if parts else "Column")
        else:
            s = str(c).strip()
            out.append(s if s and not s.startswith("Unnamed") else "Column")
    return out

def normalize_df(df):
    if df is None or df.empty:
        return None
    df = df.copy()
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = flatten_columns(df.columns)
    else:
        df.columns = [str(c).strip() for c in df.columns]
    df = df.rename(columns=lambda c: c.replace("\n", " ").strip())
    df = df.applymap(clean_cell)
    df = df.where(pd.notnull(df), None)
    df = df.dropna(how="all")
    return df if not df.empty else None

def to_df(table):
    try:
        dfs = pd.read_html(StringIO(str(table)))
        if not dfs:
            return None
        return normalize_df(dfs[0])
    except Exception:
        return None

def scrape_nse_once():
    d = get_driver()
    try:
        d.get(HOME)
        time.sleep(0.8)
        d.get(NSE_URL)
        wait = WebDriverWait(d, 25)
        selectors = [
            (By.XPATH, "//*[contains(normalize-space(), 'General Category')]"),
            (By.CSS_SELECTOR, "#cigeneral"),
            (By.CSS_SELECTOR, "#ofsGeneralTable"),
            (By.XPATH, "//*[contains(@id,'general') or contains(@href,'general')]"),
        ]
        for by, sel in selectors:
            try:
                el = wait.until(EC.presence_of_element_located((by, sel)))
                d.execute_script("arguments[0].scrollIntoView({block:'center'});", el)
                time.sleep(0.2)
                try:
                    el.click()
                except Exception:
                    d.execute_script("arguments[0].click();", el)
                break
            except Exception:
                pass
        time.sleep(1.5)
        soup = BeautifulSoup(d.page_source, "html.parser")
        main_table = soup.find(id="ofsGeneralTable") or soup.find(id="cigeneral")
        main_df = to_df(main_table) if main_table else None
        bid_df = None
        for table in soup.find_all("table"):
            txt = table.get_text(" ", strip=True).upper()
            if "PRICE INTERVAL" in txt or "NO. OF BIDS" in txt or "CUMULATIVE QUANTITY" in txt:
                bid_df = to_df(table)
                if bid_df is not None:
                    break
        return main_df, bid_df
    finally:
        d.quit()

def scrape_bse_once():
    try:
        r = session.get(BSE_URL, timeout=20)
        if r.status_code != 200:
            return None
        soup = BeautifulSoup(r.text, "html.parser")
        table = soup.find("table", id="grdSummary")
        if table is not None:
            return to_df(table)
        best = None
        for table in soup.find_all("table"):
            txt = table.get_text(" ", strip=True).upper()
            if "PRICE INTERVAL" in txt or "NO. OF BIDS" in txt or "CUMULATIVE QUANTITY" in txt:
                best = table
                break
        return to_df(best) if best is not None else None
    except Exception:
        return None

def build_merged_table(nse_main, nse_bid, bse_bid):
    frames = []
    if nse_main is not None and len(nse_main):
        x = nse_main.copy()
        x.insert(0, "Source", "NSE Main")
        frames.append(x)
    if nse_bid is not None and len(nse_bid):
        x = nse_bid.copy()
        x.insert(0, "Source", "NSE Bid")
        frames.append(x)
    if bse_bid is not None and len(bse_bid):
        x = bse_bid.copy()
        x.insert(0, "Source", "BSE Bid")
        frames.append(x)

    if not frames:
        return None

    merged = pd.concat(frames, ignore_index=True, sort=False)

    merged = merged.loc[:, ~merged.columns.duplicated()]
    merged.columns = [str(c).replace("\n", " ").strip() for c in merged.columns]
    merged = merged.applymap(clean_cell)
    merged = merged.fillna("")
    merged = merged.astype(str).replace("nan", "")
    return merged

def df_to_records(df):
    if df is None or df.empty:
        return None
    df = normalize_df(df)
    if df is None:
        return None
    df = df.where(pd.notnull(df), None)
    return df.to_dict("records")

def json_safe(obj):
    if isinstance(obj, dict):
        return {k: json_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [json_safe(v) for v in obj]
    if isinstance(obj, float) and (pd.isna(obj) or obj != obj or obj in (float("inf"), float("-inf"))):
        return None
    return obj

def updater():
    bootstrap_nse()
    while True:
        try:
            nse_main, nse_bid = scrape_nse_once()
            bse_bid = scrape_bse_once()
            merged = build_merged_table(nse_main, nse_bid, bse_bid)

            with LOCK:
                DATA["ts"] = datetime.now().strftime("%H:%M:%S")
                DATA["merged"] = df_to_records(merged)
                DATA["error"] = None
        except Exception as e:
            with LOCK:
                DATA["error"] = f"{type(e).__name__}: {e}"
        time.sleep(POLL)

app = FastAPI()

@app.get("/api/data")
def api_data():
    with LOCK:
        payload = json_safe(DATA)
    return Response(content=json.dumps(payload, ensure_ascii=False), media_type="application/json")

@app.get("/", response_class=HTMLResponse)
def index():
    ip = local_ip()
    return f"""<!doctype html>
<html>
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>COALINDIA OFS Merged</title>
<style>
body{{margin:0;font-family:Arial,sans-serif;background:#0b1220;color:#e5eefc}}
.header{{padding:14px 18px;background:#111a2e;border-bottom:1px solid #22314f}}
h1{{margin:0;font-size:20px}}
.sub{{color:#9db0d1;font-size:13px;margin-top:4px}}
.wrap{{padding:14px;max-width:1600px;margin:0 auto}}
.panel{{background:#121b2d;border:1px solid #22314f;border-radius:10px;padding:10px;overflow:auto}}
table{{width:100%;border-collapse:collapse;font-size:13px}}
th,td{{border-bottom:1px solid #22314f;padding:8px 10px;white-space:nowrap;text-align:left}}
th{{position:sticky;top:0;background:#16213a}}
.status{{margin-bottom:10px;color:#9db0d1}}
.badge{{display:inline-block;padding:4px 8px;border-radius:999px;background:#183153;color:#9ed0ff;font-size:12px}}
</style>
</head>
<body>
<div class="header">
  <h1>COALINDIA OFS Live Dashboard</h1>
  <div class="sub">Merged table only | LAN: <span class="badge">http://{ip}:8000</span></div>
</div>
<div class="wrap">
  <div class="status">Last update: <span id="ts">--</span> | Auto refresh: 1 second | Error: <span id="err">None</span></div>
  <div class="panel">
    <div id="merged">Loading...</div>
  </div>
</div>
<script>
function renderTable(rows) {{
  if (!rows || !rows.length) return '<div class="small">No data</div>';
  const cols = Object.keys(rows[0]);
  let html = '<table><thead><tr>' + cols.map(c => `<th>${{c}}</th>`).join('') + '</tr></thead><tbody>';
  for (const r of rows) {{
    html += '<tr>' + cols.map(c => `<td>${{r[c] === null || r[c] === undefined ? '' : r[c]}}</td>`).join('') + '</tr>';
  }}
  html += '</tbody></table>';
  return html;
}}

async function refresh() {{
  try {{
    const r = await fetch('/api/data', {{cache:'no-store'}});
    if (!r.ok) throw new Error(`HTTP ${{r.status}}`);
    const d = await r.json();
    document.getElementById('ts').textContent = d.ts || '--';
    document.getElementById('err').textContent = d.error || 'None';
    document.getElementById('merged').innerHTML = renderTable(d.merged || []);
  }} catch (e) {{
    document.getElementById('err').textContent = e.toString();
  }}
}}

refresh();
setInterval(refresh, 1000);
</script>
</body>
</html>"""

def run():
    t = threading.Thread(target=updater, daemon=True)
    t.start()
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="warning")

if __name__ == "__main__":
    run()