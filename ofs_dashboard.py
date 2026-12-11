#!/usr/bin/env python3
"""
NSE OFS General Category Live Dashboard
COALINDIA - 27-May-2026
Run: python ofs_dashboard.py
"""

# ─────────────────────────────────────────────────────────────
# AUTO INSTALL DEPENDENCIES
# ─────────────────────────────────────────────────────────────
import subprocess, sys

def install(pkg):
    subprocess.check_call([sys.executable, "-m", "pip", "install", pkg, "-q"])

for pkg in ["requests", "beautifulsoup4", "lxml", "pandas", "streamlit", "playwright"]:
    try:
        __import__(pkg.replace("-","_").split("[")[0])
    except ImportError:
        print(f"Installing {pkg}...")
        install(pkg)

# Install playwright chromium browser (only once)
try:
    subprocess.check_call(
        [sys.executable, "-m", "playwright", "install", "chromium", "--with-deps"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
except Exception:
    pass

# ─────────────────────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────────────────────
import time
import re
import json
import threading
import traceback
from datetime import datetime
from io import StringIO

import requests
import pandas as pd
from bs4 import BeautifulSoup

# ─────────────────────────────────────────────────────────────
# CONFIG — edit these
# ─────────────────────────────────────────────────────────────
SYMBOL     = "COALINDIA"
OFFER_DATE = "27-May-2026"
TYPE       = "Active"
POLL_SECS  = 1          # poll interval in seconds
SAVE_CSV   = True       # save snapshot CSV on every change
LOG_FILE   = "ofs_log.csv"

BASE_URL  = "https://www.nseindia.com"
OFS_URL   = f"{BASE_URL}/market-data/ofs-information"
API_URL   = f"{BASE_URL}/api/ofs-bid-summary"   # NSE hidden JSON endpoint

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
    "Referer": BASE_URL + "/",
}

JSON_HEADERS = {
    **HEADERS,
    "Accept": "application/json, text/plain, */*",
    "X-Requested-With": "XMLHttpRequest",
}

# ─────────────────────────────────────────────────────────────
# SESSION MANAGEMENT
# ─────────────────────────────────────────────────────────────
session = requests.Session()
session.headers.update(HEADERS)

def bootstrap_session():
    """Warm up cookies by visiting NSE homepage then OFS page."""
    for url in [
        BASE_URL,
        BASE_URL + "/market-data/live-equity-market",
        f"{OFS_URL}?symbol={SYMBOL}&offerDate={OFFER_DATE}&type={TYPE}",
    ]:
        try:
            session.get(url, timeout=12)
            time.sleep(0.3)
        except Exception:
            pass

# ─────────────────────────────────────────────────────────────
# FAST JSON API FETCHER (primary — fastest path)
# ─────────────────────────────────────────────────────────────
def fetch_json():
    """
    Tries NSE's hidden JSON API endpoint first.
    Returns list of dicts or None.
    """
    params = {
        "symbol": SYMBOL,
        "date":   OFFER_DATE,
        "type":   "generalCategory",   # or "retailCategory"
    }
    try:
        r = session.get(
            API_URL,
            params=params,
            headers=JSON_HEADERS,
            timeout=8,
        )
        if r.status_code == 200:
            data = r.json()
            # API may return {"data": [...]} or a list directly
            if isinstance(data, list):
                return data
            if isinstance(data, dict):
                for k in ("data", "bidSummary", "generalCategory", "records"):
                    if k in data and isinstance(data[k], list):
                        return data[k]
    except Exception:
        pass
    return None

# ─────────────────────────────────────────────────────────────
# HTML SCRAPER FALLBACK (secondary — parse rendered page)
# ─────────────────────────────────────────────────────────────
def _clean(x):
    return re.sub(r"\s+", " ", str(x)).strip()

def fetch_html_table():
    """
    Falls back to scraping the HTML page directly.
    Targets <div id='ofsGeneralTable'> or <div id='cigeneral'>.
    """
    params = {
        "symbol":    SYMBOL,
        "offerDate": OFFER_DATE,
        "type":      TYPE,
    }
    r = session.get(OFS_URL, params=params, timeout=15)
    if r.status_code in (403, 429):
        bootstrap_session()
        r = session.get(OFS_URL, params=params, timeout=15)
    r.raise_for_status()
    soup = BeautifulSoup(r.text, "lxml")

    # Primary target: ofsGeneralTable or cigeneral section
    for target_id in ("ofsGeneralTable", "cigeneral"):
        container = soup.find(id=target_id)
        if container:
            tables = container.find_all("table")
            for tbl in tables:
                try:
                    dfs = pd.read_html(StringIO(str(tbl)))
                    if dfs and len(dfs[0]) > 0:
                        df = dfs[0]
                        df.columns = [_clean(c) for c in df.columns]
                        return df
                except Exception:
                    continue

    # Wider fallback: search all tables for price/bid-like columns
    for tbl in soup.find_all("table"):
        text = tbl.get_text(" ", strip=True).lower()
        if any(k in text for k in ["price interval", "no. of bids", "cumulative"]):
            try:
                dfs = pd.read_html(StringIO(str(tbl)))
                if dfs and len(dfs[0]) > 1:
                    df = dfs[0]
                    df.columns = [_clean(c) for c in df.columns]
                    return df
            except Exception:
                continue
    return None

# ─────────────────────────────────────────────────────────────
# PLAYWRIGHT FALLBACK (tertiary — JS-rendered full DOM)
# ─────────────────────────────────────────────────────────────
_playwright_df_cache = {"df": None, "ts": None, "error": None}
_playwright_thread   = None

def _playwright_worker():
    from playwright.sync_api import sync_playwright
    url = f"{OFS_URL}?symbol={SYMBOL}&offerDate={OFFER_DATE}&type={TYPE}"
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True, args=["--no-sandbox"])
        ctx = browser.new_context(
            user_agent=HEADERS["User-Agent"],
            viewport={"width": 1920, "height": 1080},
        )
        page = ctx.new_page()
        page.goto(BASE_URL, wait_until="domcontentloaded", timeout=20000)
        time.sleep(1)
        page.goto(url, wait_until="networkidle", timeout=30000)

        # Click "General Category" tab
        try:
            page.click("#GeneralCategory", timeout=5000)
            time.sleep(0.5)
        except Exception:
            pass

        while True:
            try:
                page.wait_for_selector("#ofsGeneralTable, #cigeneral table", timeout=8000)
                html = page.inner_html("#cigeneral") if page.query_selector("#cigeneral") else page.content()
                soup = BeautifulSoup(html, "lxml")
                tables = soup.find_all("table")
                for tbl in tables:
                    txt = tbl.get_text(" ").lower()
                    if any(k in txt for k in ["price interval", "no. of bids", "cumulative"]):
                        dfs = pd.read_html(StringIO(str(tbl)))
                        if dfs and len(dfs[0]) > 1:
                            df = dfs[0]
                            df.columns = [_clean(c) for c in df.columns]
                            _playwright_df_cache["df"] = df
                            _playwright_df_cache["ts"] = datetime.now()
                            _playwright_df_cache["error"] = None
                            break
                page.reload(wait_until="networkidle", timeout=20000)
            except Exception as e:
                _playwright_df_cache["error"] = str(e)
            time.sleep(POLL_SECS)

def start_playwright_worker():
    global _playwright_thread
    if _playwright_thread is None or not _playwright_thread.is_alive():
        _playwright_thread = threading.Thread(target=_playwright_worker, daemon=True)
        _playwright_thread.start()

# ─────────────────────────────────────────────────────────────
# UNIFIED FETCHER — tries JSON → HTML → Playwright in order
# ─────────────────────────────────────────────────────────────
_last_hash = None

def get_general_category_df() -> tuple:
    """
    Returns (df, source_label) where source is 'json', 'html', or 'playwright'.
    Raises on total failure.
    """
    # 1. JSON API — fastest
    data = fetch_json()
    if data:
        try:
            df = pd.DataFrame(data)
            df.columns = [_clean(c) for c in df.columns]
            return df, "JSON API"
        except Exception:
            pass

    # 2. HTML scrape
    try:
        df = fetch_html_table()
        if df is not None and len(df) > 0:
            return df, "HTML Scrape"
    except Exception:
        pass

    # 3. Playwright (background worker shares cache)
    if _playwright_df_cache["df"] is not None:
        return _playwright_df_cache["df"].copy(), "Playwright"

    start_playwright_worker()
    return None, "Playwright (loading...)"

# ─────────────────────────────────────────────────────────────
# CSV LOGGER
# ─────────────────────────────────────────────────────────────
def log_to_csv(df: pd.DataFrame, source: str):
    df2 = df.copy()
    df2.insert(0, "fetched_at", datetime.now().strftime("%H:%M:%S"))
    df2.insert(1, "source", source)
    df2.to_csv(LOG_FILE, mode="a", index=False,
               header=not __import__("os").path.exists(LOG_FILE))

# ─────────────────────────────────────────────────────────────
# TERMINAL DASHBOARD (no Streamlit — runs standalone)
# ─────────────────────────────────────────────────────────────
def run_terminal_dashboard():
    """Live terminal dashboard. Ctrl+C to stop."""
    bootstrap_session()
    last_hash = None
    print("=" * 100)
    print(f"  NSE OFS LIVE | {SYMBOL} | {OFFER_DATE} | General Category")
    print("=" * 100)
    while True:
        t0 = time.perf_counter()
        try:
            df, src = get_general_category_df()
            elapsed = (time.perf_counter() - t0) * 1000

            if df is None:
                print(f"\r[{datetime.now():%H:%M:%S}] Waiting for data... ({src})", end="", flush=True)
            else:
                h = pd.util.hash_pandas_object(df, index=True).sum()
                ts = datetime.now().strftime("%H:%M:%S")
                if h != last_hash:
                    last_hash = h
                    sys.stdout.write("\033[2J\033[H")  # clear screen
                    print(f"  NSE OFS | {SYMBOL} | {OFFER_DATE} | General Category  [{src}]  Fetch: {elapsed:.0f}ms")
                    print(f"  Updated: {ts}  |  Rows: {len(df)}  |  Press Ctrl+C to stop")
                    print("─" * 100)
                    pd.set_option("display.max_rows", 50)
                    pd.set_option("display.width", 120)
                    print(df.head(40).to_string(index=False))
                    print("─" * 100)
                    if SAVE_CSV:
                        log_to_csv(df, src)
                else:
                    print(f"\r[{ts}] No change | Source: {src} | Fetch: {elapsed:.0f}ms    ", end="", flush=True)

        except KeyboardInterrupt:
            print("\nStopped.")
            break
        except Exception as e:
            print(f"[ERROR] {e}")
            try:
                bootstrap_session()
            except Exception:
                pass
        time.sleep(POLL_SECS)

# ─────────────────────────────────────────────────────────────
# STREAMLIT DASHBOARD (rich web UI)
# ─────────────────────────────────────────────────────────────
def run_streamlit_dashboard():
    import streamlit as st

    st.set_page_config(
        page_title=f"NSE OFS | {SYMBOL}",
        page_icon="📊",
        layout="wide",
    )

    # ── Custom dark HFT style ──────────────────────────────
    st.markdown("""
    <style>
    body, .stApp { background: #0d1117; color: #c9d1d9; }
    h1, h2, h3 { color: #58a6ff; }
    .metric-box {
        background: #161b22;
        border: 1px solid #30363d;
        border-radius: 8px;
        padding: 14px 18px;
        text-align: center;
    }
    .metric-label { font-size: 11px; color: #8b949e; text-transform: uppercase; letter-spacing: 1px; }
    .metric-value { font-size: 26px; font-weight: 700; color: #58a6ff; }
    .metric-sub   { font-size: 12px; color: #3fb950; margin-top: 2px; }
    .stDataFrame  { font-size: 13px; }
    .status-ok   { color: #3fb950; font-weight: 600; }
    .status-wait { color: #d29922; font-weight: 600; }
    .status-err  { color: #f85149; font-weight: 600; }
    footer { visibility: hidden; }
    </style>
    """, unsafe_allow_html=True)

    st.title(f"📊 NSE OFS Live Dashboard — {SYMBOL}")
    st.caption(f"Offer Date: **{OFFER_DATE}** | Category: **General** | Auto-refresh every {POLL_SECS}s")

    # ── State ─────────────────────────────────────────────
    if "bootstrapped" not in st.session_state:
        with st.spinner("Bootstrapping NSE session..."):
            bootstrap_session()
        st.session_state.bootstrapped = True

    if "history" not in st.session_state:
        st.session_state.history = []   # list of dicts for trend chart

    # ── Header row ────────────────────────────────────────
    col_refresh, col_src, col_poll = st.columns([1, 2, 1])
    with col_poll:
        interval = st.slider("Poll interval (s)", 1, 10, POLL_SECS, key="interval")

    # ── Fetch ─────────────────────────────────────────────
    t0  = time.perf_counter()
    df, src = get_general_category_df()
    elapsed = (time.perf_counter() - t0) * 1000

    ts_now = datetime.now().strftime("%H:%M:%S")

    with col_src:
        if df is not None:
            st.markdown(f'<span class="status-ok">✅ LIVE | Source: {src} | Fetch: {elapsed:.0f} ms | {ts_now}</span>', unsafe_allow_html=True)
        else:
            st.markdown(f'<span class="status-wait">⏳ Waiting... | {src}</span>', unsafe_allow_html=True)

    with col_refresh:
        if st.button("🔄 Refresh Now"):
            st.rerun()

    # ── KPI tiles ─────────────────────────────────────────
    if df is not None and len(df) > 0:
        # Try to extract summary row (top row usually has totals)
        top = df.iloc[0]
        cols = df.columns.tolist()

        def safe_val(col_hint):
            for c in cols:
                if col_hint.lower() in c.lower():
                    return str(top[c])
            return "—"

        kpis = st.columns(6)
        labels = [
            ("Company",        "company"),
            ("LTP",            "ltp"),
            ("Floor Price",    "floor"),
            ("Indicative Px",  "indicative"),
            ("Issue Size",     "issuesize"),
            ("Cumul Qty",      "cumu"),
        ]
        for i, (label, hint) in enumerate(labels):
            with kpis[i]:
                st.markdown(f"""
                <div class='metric-box'>
                  <div class='metric-label'>{label}</div>
                  <div class='metric-value'>{safe_val(hint)}</div>
                </div>
                """, unsafe_allow_html=True)

        st.markdown("---")

        # ── Bid ladder table ──────────────────────────────
        tab1, tab2, tab3 = st.tabs(["📋 Bid Ladder", "📈 Trend Chart", "📥 Download"])

        with tab1:
            st.subheader("General Category — Bid Summary")
            # Highlight the bid table cleanly
            st.dataframe(
                df,
                use_container_width=True,
                height=520,
            )

        with tab2:
            # Track subscription over time
            try:
                for c in cols:
                    if "cumu" in c.lower() and "total" in c.lower():
                        val = float(str(df[c].iloc[0]).replace(",", ""))
                        st.session_state.history.append({
                            "time": ts_now,
                            "cumulative_qty": val,
                        })
                        break
                if st.session_state.history:
                    hist_df = pd.DataFrame(st.session_state.history)
                    st.subheader("Cumulative Qty Over Time")
                    st.line_chart(hist_df.set_index("time")["cumulative_qty"])
                else:
                    st.info("Collecting data for trend chart...")
            except Exception:
                st.info("Collecting trend data...")

        with tab3:
            csv_bytes = df.to_csv(index=False).encode()
            st.download_button(
                label="⬇️ Download Current Snapshot as CSV",
                data=csv_bytes,
                file_name=f"OFS_General_{SYMBOL}_{datetime.now():%Y%m%d_%H%M%S}.csv",
                mime="text/csv",
            )
            if SAVE_CSV:
                log_to_csv(df, src)
                st.success(f"Auto-logged to `{LOG_FILE}`")

    else:
        st.warning("⏳ General Category data not available yet. Page may be loading via Playwright...")
        if _playwright_df_cache.get("error"):
            st.error(f"Playwright error: {_playwright_df_cache['error']}")

    # ── Auto-rerun ────────────────────────────────────────
    time.sleep(interval)
    st.rerun()


# ─────────────────────────────────────────────────────────────
# ENTRY POINT
# ─────────────────────────────────────────────────────────────
if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "streamlit"

    if mode == "terminal":
        # python ofs_dashboard.py terminal
        run_terminal_dashboard()
    else:
        # python ofs_dashboard.py  OR  python ofs_dashboard.py streamlit
        # Launches Streamlit automatically
        import os
        script = os.path.abspath(__file__)
        os.execv(sys.executable, [
            sys.executable, "-m", "streamlit", "run", script,
            "--", "streamlit",
            "--server.headless", "true",
            "--server.port", "8501",
            "--browser.gatherUsageStats", "false",
        ])