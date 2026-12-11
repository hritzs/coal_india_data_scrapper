#!/usr/bin/env python3

import time
import socket
import threading
import json
import re
import asyncio

from io import StringIO
from datetime import datetime

import pandas as pd
import requests

from bs4 import BeautifulSoup

from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC

from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from fastapi.responses import Response
from fastapi.responses import StreamingResponse

import uvicorn

# =========================================================
# CONFIG (GENERAL / NON-RETAIL ONLY)
# =========================================================

NSE_URL = "https://nseindia.in/market-data/ofs-information?symbol=KRT&offerDate=31-Aug-2026&type=Active"

BSE_URL = "https://www.bseindia.com/markets/publicissues/bsebiddetails_ofs?flag=NR&scripcode=544481"

HOME = "https://www.nseindia.com"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)

POLL = 0.08

BASE_ISSUE_SIZE = 666000000
TOTAL_ISSUE_SIZE = 999000000

# =========================================================
# SESSION
# =========================================================

session = requests.Session()

session.headers.update({
    "User-Agent": UA,
    "Accept-Language": "en-US,en;q=0.9",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Referer": HOME,
})

BSE_HOME = "https://www.bseindia.com"

bse_session = requests.Session()

bse_session.headers.update({
    "User-Agent": UA,
    "Accept-Language": "en-US,en;q=0.9",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Referer": BSE_HOME,
})

# =========================================================
# GLOBAL DATA
# =========================================================

DATA = {
    "ts": None,
    "mode": "general",
    "nse_bid": None,
    "bse_bid": None,
    "nse_last_update": "N/A",
    "bse_last_update": "N/A",
    "nse_connected": False,
    "bse_connected": False,
    "nse_error": None,
    "bse_error": None,
}

LOCK = threading.Lock()

# =========================================================
# LAST VALID SNAPSHOTS
# =========================================================

LAST_VALID_NSE = None
LAST_VALID_BSE = None

LAST_NSE_OK = 0
LAST_BSE_OK = 0

# Sanity-check baselines: reject a freshly-scraped table if it looks like a
# partial/mid-refresh capture (far fewer rows or far less total qty than the
# last accepted table), instead of overwriting good cached data with it.
LAST_NSE_ROWS = 0
LAST_NSE_QTY = 0
LAST_BSE_ROWS = 0
LAST_BSE_QTY = 0

# How much a new table is allowed to shrink vs the last accepted one before
# it's treated as a partial/bad read and discarded in favor of the cache.
SANITY_SHRINK_FACTOR = 0.7

# BSE fetch mode: prefer fast plain-HTTP polling; only fall back to the
# heavier Selenium browser path if BSE stops serving usable HTML over HTTP.
BSE_HTTP_MODE = True
BSE_HTTP_FAIL_STREAK = 0
BSE_HTTP_FAIL_LIMIT = 6          # consecutive HTTP misses before falling back to Selenium
BSE_HTTP_RETRY_AFTER = 20        # seconds to wait before trying HTTP mode again from Selenium fallback

NSE_DRIVER = None
BSE_DRIVER = None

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

def bootstrap_nse():

    try:

        session.get(HOME, timeout=10)

        session.get(NSE_URL, timeout=10)

    except Exception:

        pass

def bootstrap_bse():

    try:

        bse_session.get(BSE_HOME, timeout=8)

        bse_session.get(BSE_URL, timeout=8)

    except Exception:

        pass

def get_driver():

    opts = Options()

    opts.add_argument("--headless=new")

    opts.add_argument("--window-size=1920,1080")

    opts.add_argument("--no-sandbox")

    opts.add_argument("--disable-dev-shm-usage")

    opts.add_argument("--log-level=3")

    opts.add_argument("--disable-application-cache")

    opts.add_argument("--disable-cache")

    opts.add_argument("--disk-cache-size=0")

    opts.add_argument("--disable-background-timer-throttling")

    opts.add_argument("--disable-backgrounding-occluded-windows")

    opts.add_argument("--disable-renderer-backgrounding")

    opts.add_argument("--disable-blink-features=AutomationControlled")

    # Speed: don't load images, we only need the bid tables
    opts.add_argument("--blink-settings=imagesEnabled=false")

    opts.add_experimental_option(
        "excludeSwitches",
        ["enable-automation"]
    )

    opts.add_experimental_option(
        "useAutomationExtension",
        False
    )

    opts.add_argument(f"user-agent={UA}")

    d = webdriver.Chrome(options=opts)

    d.execute_script(
        "Object.defineProperty(navigator, 'webdriver', {get: () => undefined})"
    )

    # Hard timeouts so a frozen page/script raises instead of hanging forever
    d.set_page_load_timeout(8)
    d.set_script_timeout(8)

    return d

def to_df(table):

    try:

        dfs = pd.read_html(
            StringIO(str(table))
        )

        if not dfs:
            return None

        df = dfs[0].dropna(how="all")

        # Flatten MultiIndex columns to strings to prevent JSON serialization errors
        if isinstance(df.columns, pd.MultiIndex):
            df.columns = [
                " ".join([str(x).strip() for x in col if "Unnamed" not in str(x)])
                for col in df.columns
            ]
        else:
            df.columns = [str(c) for c in df.columns]

        return df

    except Exception:

        return None

def extract_as_on(text):

    m = re.search(
        r"As on\s+[0-9]{1,2}[-\s][A-Za-z]{3}[-\s][0-9]{4}\s+([0-9]{2}:[0-9]{2}:[0-9]{2})\s+IST",
        text,
        re.IGNORECASE
    )

    if m:
        return m.group(1)

    return None

def extract_last_updated(text):

    m = re.search(
        r"Last updated on\s+[0-9]{1,2}[-\s][A-Za-z]{3}[-\s][0-9]{4}\s*\|\s*([0-9]{2}:[0-9]{2}(?::[0-9]{2})?)",
        text,
        re.IGNORECASE
    )

    if m:
        return m.group(1)

    return None

def clean_bid_table(df):

    if df is None or df.empty:
        return pd.DataFrame()

    if len(df.columns) < 5:
        return pd.DataFrame()

    df = df.iloc[:, :5].copy()

    df.columns = [
        "Price",
        "Bids",
        "Qty_Conf",
        "Qty_Yet",
        "Qty_Total"
    ]

    raw_price_str = df["Price"].astype(str)
    is_cutoff = raw_price_str.str.contains(r"cut\s*-?\s*off", case=False, regex=True, na=False)

    df["Price"] = pd.to_numeric(
        raw_price_str
        .str.replace(",", "", regex=False)
        .str.replace("-", "0", regex=False),
        errors="coerce"
    )

    if is_cutoff.any():
        numeric_prices = df["Price"].where(~is_cutoff)
        next_valid_price = numeric_prices.bfill()
        df.loc[is_cutoff, "Price"] = next_valid_price[is_cutoff]

    df = df.dropna(subset=["Price"])

    df = df[df["Price"] > 0.0]

    for c in [
        "Bids",
        "Qty_Conf",
        "Qty_Yet",
        "Qty_Total"
    ]:

        df[c] = pd.to_numeric(
            df[c]
            .astype(str)
            .str.replace(",", "", regex=False)
            .str.replace("-", "0", regex=False),
            errors="coerce"
        ).fillna(0)

    return df

def json_safe(obj):

    if isinstance(obj, dict):

        return {
            str(k): json_safe(v)
            for k, v in obj.items()
        }

    if isinstance(obj, list):

        return [json_safe(v) for v in obj]

    if (
        isinstance(obj, float)
        and (
            obj != obj
            or obj in (
                float("inf"),
                float("-inf")
            )
        )
    ):
        return None

    return obj

def find_bid_table(soup):

    for table in soup.find_all("table"):
        if table.find("table"):
            continue
        txt = table.get_text(" ", strip=True).upper()
        if (
            "PRICE INTERVAL" in txt
            or "NO. OF BIDS" in txt
        ):
            return to_df(table)
    return None

def click_if_present(driver, selectors):

    for by, sel in selectors:
        try:
            el = WebDriverWait(driver, 3).until(EC.presence_of_element_located((by, sel)))
            driver.execute_script("arguments[0].click();", el)
            time.sleep(0.8)
            return True
        except Exception:
            pass
    return False

def commit_bse_table(temp_bse_bid, p2):
    """Sanity-check a freshly scraped BSE table and, if it passes, write it
    into DATA/cache. Shared by both the HTTP fetch path and the Selenium
    fallback path so behavior is identical either way."""

    global LAST_VALID_BSE, LAST_BSE_OK, LAST_BSE_ROWS, LAST_BSE_QTY

    bse_ok = False
    bse_partial = False

    if temp_bse_bid is not None and not temp_bse_bid.empty:
        try:
            chk = clean_bid_table(temp_bse_bid)
            if not chk.empty and chk["Qty_Total"].sum() > 0:
                new_rows = len(chk)
                new_qty = float(chk["Qty_Total"].sum())

                if (
                    LAST_BSE_ROWS > 0
                    and (
                        new_rows < LAST_BSE_ROWS * SANITY_SHRINK_FACTOR
                        or new_qty < LAST_BSE_QTY * SANITY_SHRINK_FACTOR
                    )
                ):
                    bse_partial = True
                else:
                    bse_ok = True
        except:
            bse_ok = False

    with LOCK:
        if bse_ok:
            LAST_VALID_BSE = temp_bse_bid.copy()
            LAST_BSE_OK = time.time()
            LAST_BSE_ROWS = new_rows
            LAST_BSE_QTY = new_qty
            DATA["bse_bid"] = LAST_VALID_BSE.to_dict("records")
            DATA["bse_last_update"] = p2 if p2 else datetime.now().strftime("%H:%M:%S")
            DATA["bse_error"] = None
        else:
            DATA["bse_bid"] = LAST_VALID_BSE.to_dict("records") if LAST_VALID_BSE is not None else None
            DATA["bse_error"] = "Partial read discarded - showing cached data" if bse_partial else "Table parse failed"

        DATA["bse_connected"] = (time.time() - LAST_BSE_OK < 5)

    return bse_ok

# =========================================================
# MAIN UPDATER - NSE (GENERAL ONLY)
# =========================================================

NSE_CATEGORY_XPATH = (
    "//*[contains(normalize-space(), 'General Category')] "
    "| //*[contains(normalize-space(), 'Non Retail')] "
    "| //*[contains(normalize-space(), 'Non-Retail')] "
    "| //*[@id='cigeneral']"
)

def nse_fetcher():
    """Dedicated thread for NSE data fetching - General/Non-Retail Category only"""

    global LAST_VALID_NSE, LAST_NSE_OK, NSE_DRIVER, LAST_NSE_ROWS, LAST_NSE_QTY

    bootstrap_nse()
    d = None
    needs_setup = True
    last_nse_refresh = 0
    last_nse_hard_refresh = 0

    while True:
        try:
            if needs_setup:
                if d is not None:
                    try:
                        d.quit()
                    except:
                        pass

                d = get_driver()
                NSE_DRIVER = d
                d.get(HOME)
                time.sleep(1)
                d.get(NSE_URL)

                wait = WebDriverWait(d, 8)
                try:
                    el = wait.until(
                        EC.presence_of_element_located((By.XPATH, NSE_CATEGORY_XPATH))
                    )
                    d.execute_script(
                        "arguments[0].click();",
                        el
                    )
                    time.sleep(1)
                    try:
                        expand = d.find_element(
                            By.CSS_SELECTOR,
                            'button[aria-label="Bid Detail"]'
                        )
                        d.execute_script(
                            "arguments[0].click();",
                            expand
                        )
                    except:
                        pass
                except:
                    pass

                needs_setup = False
                LAST_NSE_OK = time.time()
                last_nse_refresh = time.time()
                last_nse_hard_refresh = time.time()

            # HARD RELOAD FALLBACK: if AJAX refresh silently stops working,
            # force a full page reload every ~6s and re-select the category
            if time.time() - last_nse_hard_refresh >= 6:
                try:
                    d.get(NSE_URL)
                    click_if_present(d, [(By.XPATH, NSE_CATEGORY_XPATH)])
                    try:
                        expand = d.find_element(By.CSS_SELECTOR, 'button[aria-label="Bid Detail"]')
                        d.execute_script("arguments[0].click();", expand)
                    except:
                        pass
                except Exception:
                    needs_setup = True
                last_nse_hard_refresh = time.time()
                last_nse_refresh = time.time()

            # NSE FETCH with periodic soft refresh (AJAX) - fired very frequently for real-time updates
            if time.time() - last_nse_refresh >= 0.4:
                try:
                    # Trigger the internal AJAX refresh instead of wiping the DOM
                    d.execute_script("if(typeof refreshdd === 'function') { refreshdd(); }")
                except:
                    pass

                try:
                    # Ensure accordion stays open
                    d.execute_script("""
                        let btn = document.querySelector('button[aria-label="Bid Detail"], img[alt="Bid Detail"]');
                        if (btn && btn.getAttribute('aria-expanded') !== 'true') { btn.click(); }
                    """)
                except:
                    pass
                last_nse_refresh = time.time()
                time.sleep(0.1)

            soup = BeautifulSoup(
                d.page_source,
                "html.parser"
            )
            page_text = soup.get_text(
                " ",
                strip=True
            )
            p = extract_as_on(page_text)
            temp_nse_bid = None
            for table in soup.find_all("table"):
                if table.find("table"):  # Skip complex outer layout tables
                    continue
                txt = table.get_text(
                    " ",
                    strip=True
                ).upper()
                if (
                    "PRICE INTERVAL" in txt
                    or "NO. OF BIDS" in txt
                ):
                    temp_nse_bid = to_df(table)
                    if temp_nse_bid is not None:
                        break

            # NSE VALIDATION
            nse_ok = False
            nse_partial = False
            if (
                temp_nse_bid is not None
                and not temp_nse_bid.empty
            ):
                try:
                    chk = clean_bid_table(temp_nse_bid)
                    if (
                        not chk.empty
                        and chk["Qty_Total"].sum() > 0
                    ):
                        new_rows = len(chk)
                        new_qty = float(chk["Qty_Total"].sum())

                        # Reject tables that look like a partial mid-refresh
                        # capture instead of clobbering good cached data.
                        if (
                            LAST_NSE_ROWS > 0
                            and (
                                new_rows < LAST_NSE_ROWS * SANITY_SHRINK_FACTOR
                                or new_qty < LAST_NSE_QTY * SANITY_SHRINK_FACTOR
                            )
                        ):
                            nse_partial = True
                        else:
                            nse_ok = True
                except:
                    nse_ok = False

            with LOCK:
                if nse_ok:
                    LAST_VALID_NSE = temp_nse_bid.copy()
                    LAST_NSE_OK = time.time()
                    LAST_NSE_ROWS = new_rows
                    LAST_NSE_QTY = new_qty
                    DATA["nse_bid"] = LAST_VALID_NSE.to_dict("records")
                    DATA["nse_last_update"] = p if p else datetime.now().strftime("%H:%M:%S")
                    DATA["nse_error"] = None
                else:
                    DATA["nse_bid"] = LAST_VALID_NSE.to_dict("records") if LAST_VALID_NSE is not None else None
                    DATA["nse_error"] = "Partial read discarded - showing cached data" if nse_partial else "Table parse failed"

                DATA["nse_connected"] = (time.time() - LAST_NSE_OK < 5)

                # Auto-recover if data is completely frozen
                if time.time() - LAST_NSE_OK > 6:
                    needs_setup = True

        except Exception as e:
            with LOCK:
                DATA["nse_error"] = f"{type(e).__name__}: {str(e)[:50]}"

            err_msg = str(e).lower()
            if any(term in err_msg for term in ["disconnected", "reachable", "closed", "session", "refused", "memory", "timeout"]):
                needs_setup = True

        time.sleep(POLL)

# =========================================================
# MAIN UPDATER - BSE (GENERAL / NON-RETAIL ONLY)
# =========================================================

def bse_fetcher():
    """Dedicated thread for BSE data fetching - Non-Retail (flag=NR) URL only.

    Primary path: plain HTTP GET (fast, sub-second). BSE's OFS bid-details
    page is server-rendered HTML, so a browser isn't actually needed for it -
    only NSE requires Selenium for its JS/anti-bot challenge. Full Selenium
    reloads take multiple seconds each; HTTP requests take a few hundred ms,
    so this is the fix for real-time BSE speed.

    Falls back to the Selenium browser path automatically if BSE ever starts
    blocking/serving unusable HTML to plain requests, and periodically
    retries the fast HTTP path in case it starts working again.
    """

    global LAST_BSE_OK, BSE_DRIVER, BSE_HTTP_MODE, BSE_HTTP_FAIL_STREAK

    bootstrap_bse()

    d = None
    needs_setup = True
    last_bse_fetch = 0
    last_http_retry = 0

    while True:
        try:
            # ---------------- FAST PATH: plain HTTP ----------------
            if BSE_HTTP_MODE:
                if time.time() - last_bse_fetch >= 0.25:
                    last_bse_fetch = time.time()
                    try:
                        resp = bse_session.get(BSE_URL, timeout=4)
                        html = resp.text if resp.status_code == 200 else ""

                        if html and (
                            "PRICE INTERVAL" in html.upper()
                            or "NO. OF BIDS" in html.upper()
                        ):
                            bsoup = BeautifulSoup(html, "html.parser")
                            btext = bsoup.get_text(" ", strip=True)
                            p2 = extract_last_updated(btext) or extract_as_on(btext)
                            temp_bse_bid = find_bid_table(bsoup)

                            ok = commit_bse_table(temp_bse_bid, p2)

                            if ok or temp_bse_bid is not None:
                                # got real HTML with a real (or partial-rejected) table -> HTTP path is healthy
                                BSE_HTTP_FAIL_STREAK = 0
                            else:
                                BSE_HTTP_FAIL_STREAK += 1
                        else:
                            BSE_HTTP_FAIL_STREAK += 1
                            with LOCK:
                                DATA["bse_error"] = "HTTP fetch returned no table"
                                DATA["bse_connected"] = (time.time() - LAST_BSE_OK < 5)

                    except Exception as e:
                        BSE_HTTP_FAIL_STREAK += 1
                        with LOCK:
                            DATA["bse_error"] = f"{type(e).__name__}: {str(e)[:50]}"
                            DATA["bse_connected"] = (time.time() - LAST_BSE_OK < 5)

                    if BSE_HTTP_FAIL_STREAK >= BSE_HTTP_FAIL_LIMIT:
                        BSE_HTTP_MODE = False
                        needs_setup = True
                        BSE_HTTP_FAIL_STREAK = 0

                time.sleep(0.05)
                continue

            # ---------------- FALLBACK PATH: Selenium ----------------
            if needs_setup:
                if d is not None:
                    try:
                        d.quit()
                    except:
                        pass

                d = get_driver()
                BSE_DRIVER = d
                d.get(HOME)
                time.sleep(1)
                d.get(BSE_URL)

                needs_setup = False
                LAST_BSE_OK = time.time()
                last_bse_fetch = time.time()
                last_http_retry = time.time()

            if time.time() - last_bse_fetch >= 0.5:
                d.refresh()

                try:
                    WebDriverWait(d, 3).until(
                        EC.presence_of_element_located((
                            By.TAG_NAME,
                            "table"
                        ))
                    )

                    bsoup = BeautifulSoup(d.page_source, "html.parser")
                    btext = bsoup.get_text(" ", strip=True)
                    p2 = extract_last_updated(btext) or extract_as_on(btext)
                    temp_bse_bid = find_bid_table(bsoup)

                    commit_bse_table(temp_bse_bid, p2)

                    last_bse_fetch = time.time()

                    if time.time() - LAST_BSE_OK > 6:
                        needs_setup = True

                except Exception as e:
                    with LOCK:
                        DATA["bse_error"] = f"{type(e).__name__}: {str(e)[:50]}"
                        DATA["bse_connected"] = (time.time() - LAST_BSE_OK < 5)

                    if time.time() - LAST_BSE_OK > 6:
                        needs_setup = True

            # Periodically retry the fast HTTP path so we hop back onto it
            # as soon as BSE stops blocking plain requests again.
            if time.time() - last_http_retry >= BSE_HTTP_RETRY_AFTER:
                BSE_HTTP_MODE = True
                BSE_HTTP_FAIL_STREAK = 0
                last_http_retry = time.time()

        except Exception as e:
            with LOCK:
                DATA["bse_error"] = f"{type(e).__name__}: {str(e)[:50]}"

            err_msg = str(e).lower()
            if any(term in err_msg for term in ["disconnected", "reachable", "closed", "session", "refused", "memory", "timeout"]):
                needs_setup = True

        time.sleep(POLL)

def monitor():
    """Monitor thread to log status"""
    fetch_count = 0

    while True:
        try:
            with LOCK:
                nse_ok = DATA.get("nse_connected", False)
                bse_ok = DATA.get("bse_connected", False)

            fetch_count += 1
            print(
                f"[{datetime.now().strftime('%H:%M:%S')}] "
                f"Fetch #{fetch_count} | "
                f"Mode: GENERAL | "
                f"NSE: {'OK' if nse_ok else 'DOWN'} | "
                f"BSE: {'OK' if bse_ok else 'DOWN'}",
                flush=True
            )
        except:
            pass

        time.sleep(1)

def updater():
    """Legacy updater - now just manages timestamp"""
    while True:
        try:
            with LOCK:
                DATA["ts"] = datetime.now().strftime("%H:%M:%S.%f")[:-3]
        except:
            pass
        time.sleep(0.1)

# =========================================================
# FASTAPI
# =========================================================

app = FastAPI()

@app.get("/api/data")
def api_data():

    with LOCK:

        payload = json_safe(DATA)

    return Response(
        content=json.dumps(
            payload,
            ensure_ascii=False
        ),
        media_type="application/json"
    )

# =========================================================
# SSE STREAM
# =========================================================

@app.get("/stream")
async def stream():

    async def event_stream():

        while True:

            with LOCK:

                payload = json.dumps(
                    json_safe(DATA)
                )

            yield f"data: {payload}\n\n"

            await asyncio.sleep(0.05)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream"
    )

# =========================================================
# HTML
# =========================================================

@app.get("/", response_class=HTMLResponse)
def index():

    ip = local_ip()

    return f"""
<!doctype html>

<html>

<head>

<meta charset="utf-8">

<meta name="viewport" content="width=device-width, initial-scale=1">

<title>OFS Dashboard</title>

<style>

body {{
    margin:0;
    font-family:Inter,Arial,sans-serif;
    background:#0b1220;
    color:#e5eefc;
}}

.header {{
    padding:14px 18px;
    background:#111a2e;
    border-bottom:1px solid #22314f;
}}

h1 {{
    margin:0;
    font-size:20px;
}}

.sub {{
    color:#9db0d1;
    font-size:13px;
    margin-top:4px;
}}

.wrap {{
    padding:14px;
    max-width:1320px;
    margin:0 auto;
}}

.cards {{
    display:grid;
    grid-template-columns:repeat(3,1fr);
    gap:10px;
    margin-bottom:12px;
}}

.card {{
    background:#121b2d;
    border:1px solid #22314f;
    border-radius:10px;
    padding:12px;
}}

.label {{
    font-size:11px;
    color:#8ea2c8;
    text-transform:uppercase;
    letter-spacing:.08em;
}}

.value {{
    font-size:24px;
    font-weight:700;
    margin-top:4px;
    word-break:break-word;
}}

.small {{
    font-size:12px;
    color:#9db0d1;
    margin-top:4px;
    word-break:break-word;
}}

.panel {{
    background:#121b2d;
    border:1px solid #22314f;
    border-radius:10px;
    padding:10px;
    overflow:auto;
}}

table {{
    width:100%;
    border-collapse:collapse;
    font-size:13px;
}}

th,td {{
    border-bottom:1px solid #22314f;
    padding:10px 10px;
    white-space:nowrap;
    text-align:right;
}}

th:first-child,
td:first-child {{
    text-align:left;
}}

th {{
    position:sticky;
    top:0;
    background:#16213a;
    color:#9db0d1;
}}

tr:hover {{
    background:#1a2744;
}}

.status {{
    margin-bottom:10px;
    color:#9db0d1;
}}

.breach-base {{
    background-color:#1b3824 !important;
    font-weight:bold;
    border-left:3px solid #3fb950;
}}

.breach-total {{
    background-color:#162f52 !important;
    font-weight:bold;
    border-left:3px solid #58a6ff;
}}

.breach-base td {{
    color:#56d364;
}}

.breach-total td {{
    color:#79c0ff;
}}

.badge {{
    display:inline-block;
    padding:4px 8px;
    border-radius:999px;
    background:#183153;
    color:#9ed0ff;
    font-size:12px;
}}

@media(max-width:1100px) {{
    .cards {{
        grid-template-columns:repeat(2,1fr)
    }}
}}

</style>

</head>

<body>

<div class="header">

  <h1>OFS Live Dashboard</h1>

  <div class="sub">
    Consolidated Order Book (NSE + BSE) | Parallel Fetch
    |
    LAN:
    <span class="badge">
        http://{ip}:8000
    </span>
  </div>

</div>

<div class="wrap">

<div class="status">

Last update:
<span id="ts">--</span>

|

Error:
<span id="err">None</span>

</div>

<div class="cards">

<div class="card">
<div class="label">Price Intervals</div>
<div class="value" id="rows">--</div>
<div class="small">Unique price points</div>
</div>

<div class="card">
<div class="label">Base Issue Breach</div>
<div class="value" id="base_breach">--</div>
<div class="small">Threshold: 66,60,00,000</div>
</div>

<div class="card">
<div class="label">Total Issue Breach</div>
<div class="value" id="total_breach">--</div>
<div class="small">Threshold: 99.90.00.000</div>
</div>

<div class="card">
<div class="label">Status</div>
<div class="value" id="status_box" style="color:#58a6ff;">Live</div>
<div class="small" id="status_sub">Realtime Stream</div>
</div>

<div class="card">
<div class="label">NSE Last Update</div>
<div class="value" id="nse_last_update" style="font-size:17px; margin-top:10px;">--</div>
<div class="small">Exchange Timestamp</div>
</div>

<div class="card">
<div class="label">BSE Last Update</div>
<div class="value" id="bse_last_update" style="font-size:17px; margin-top:10px;">--</div>
<div class="small">Exchange Timestamp</div>
</div>

</div>

<div class="panel">

<div style="display: flex; justify-content: space-between; align-items: center;">
    <h3 style="margin-top:5px; color:#58a6ff;">Consolidated Bid Details</h3>
    <button id="toggle-raw-btn" style="padding: 5px 10px; cursor: pointer; border-radius: 5px; border: 1px solid #22314f; background: #183153; color: #9ed0ff;">Show Raw Data</button>
</div>

<div id="merged">Loading...</div>

</div>

<div id="raw-data-container" style="display:none; margin-top: 12px; grid-template-columns: 1fr 1fr; gap: 10px;">
    <div class="panel">
        <h3 style="margin-top:5px; color:#58a6ff;">NSE Raw Data</h3>
        <div id="nse-raw"></div>
    </div>
    <div class="panel">
        <h3 style="margin-top:5px; color:#58a6ff;">BSE Raw Data</h3>
        <div id="bse-raw"></div>
    </div>
</div>

</div>

<script>

// Configuration
const BASE_ISSUE_SIZE = 666000000;
const TOTAL_ISSUE_SIZE = 999000000;

function cleanBidTable(records) {{
    if (!records || !Array.isArray(records) || records.length === 0) return [];
    const raw = [];
    for (const row of records) {{
        const vals = Object.values(row);
        const priceRaw = String(row['Price'] || vals[0] || '').trim();
        const isCutoff = /cut\\s*-?\\s*off/i.test(priceRaw);
        const price = isCutoff ? null : parseFloat(priceRaw.replace(/,/g, ''));
        raw.push({{
            isCutoff: isCutoff,
            Price: (!isCutoff && !isNaN(price) && price > 0) ? price : null,
            Bids: parseInt(String(row['Bids'] || vals[1] || 0).replace(/,/g, '')) || 0,
            Qty_Conf: parseInt(String(row['Qty_Conf'] || vals[2] || 0).replace(/,/g, '')) || 0,
            Qty_Yet: parseInt(String(row['Qty_Yet'] || vals[3] || 0).replace(/,/g, '')) || 0,
            Qty_Total: parseInt(String(row['Qty_Total'] || vals[4] || 0).replace(/,/g, '')) || 0,
        }});
    }}
    for (let i = 0; i < raw.length; i++) {{
        if (raw[i].isCutoff) {{
            for (let j = i + 1; j < raw.length; j++) {{
                if (raw[j].Price !== null) {{
                    raw[i].Price = raw[j].Price;
                    break;
                }}
            }}
        }}
    }}
    return raw.filter(r => r.Price !== null && r.Price > 0).map(r => ({{
        'Price': r.Price,
        'Bids': r.Bids,
        'Qty_Conf': r.Qty_Conf,
        'Qty_Yet': r.Qty_Yet,
        'Qty_Total': r.Qty_Total,
    }}));
}}

function mergeBids(nseBid, bseBid) {{
    const nseClean = cleanBidTable(nseBid);
    const bseClean = cleanBidTable(bseBid);
    if (nseClean.length === 0 && bseClean.length === 0) {{
        return {{ merged: [], baseBreach: 'Not Breached', totalBreach: 'Not Breached' }};
    }}
    const priceMap = new Map();
    for (const row of [...nseClean, ...bseClean]) {{
        const p = row['Price'];
        if (!priceMap.has(p)) {{
            priceMap.set(p, {{ 'Price': p, 'Bids': 0, 'Qty_Conf': 0, 'Qty_Yet': 0, 'Qty_Total': 0 }});
        }}
        const existing = priceMap.get(p);
        existing['Bids'] += row['Bids'];
        existing['Qty_Conf'] += row['Qty_Conf'];
        existing['Qty_Yet'] += row['Qty_Yet'];
        existing['Qty_Total'] += row['Qty_Total'];
    }}
    let merged = Array.from(priceMap.values());
    merged.sort((a, b) => b['Price'] - a['Price']);
    let cumulativeTotal = 0;
    let baseBreach = 'Not Breached';
    let totalBreach = 'Not Breached';
    const result = [];
    let prevPrice = null;
    for (const row of merged) {{
        cumulativeTotal += row['Qty_Total'];
        if (cumulativeTotal >= BASE_ISSUE_SIZE && baseBreach === 'Not Breached') {{
            if (prevPrice !== null) {{
                baseBreach = '₹ ' + prevPrice.toFixed(2);
            }} else {{
                baseBreach = '₹ ' + row['Price'].toFixed(2);
            }}
        }}
        if (cumulativeTotal >= TOTAL_ISSUE_SIZE && totalBreach === 'Not Breached') {{
            if (prevPrice !== null) {{
                totalBreach = '₹ ' + prevPrice.toFixed(2);
            }} else {{
                totalBreach = '₹ ' + row['Price'].toFixed(2);
            }}
        }}
        result.push({{
            'Price Interval': row['Price'].toFixed(2),
            'No. of Bids': row['Bids'].toLocaleString(),
            'Qty Confirmed': row['Qty_Conf'].toLocaleString(),
            'Qty Yet to Confirm': row['Qty_Yet'].toLocaleString(),
            'Total Qty': row['Qty_Total'].toLocaleString(),
            'Cum. Confirmed': row['Qty_Conf'],
            'Cum. Yet to Confirm': row['Qty_Yet'],
            'Cum. Total Qty': cumulativeTotal.toLocaleString()
        }});
        prevPrice = row['Price'];
    }}
    let cumConf = 0, cumYet = 0;
    for (const row of result) {{
        cumConf += parseInt(String(row['Qty Confirmed']).replace(/,/g, '')) || 0;
        cumYet += parseInt(String(row['Qty Yet to Confirm']).replace(/,/g, '')) || 0;
        row['Cum. Confirmed'] = cumConf.toLocaleString();
        row['Cum. Yet to Confirm'] = cumYet.toLocaleString();
    }}
    result.sort((a, b) => parseFloat(a['Price Interval']) - parseFloat(b['Price Interval']));
    return {{ merged: result, baseBreach, totalBreach }};
}}

function renderTable(rows, baseBreach, totalBreach) {{
    if (!rows || !rows.length) return '<div class="small">No data yet.</div>';
    const cols = Object.keys(rows[0]);
    let html = '<table><thead><tr>' + cols.map(c => '<th>' + c + '</th>').join('') + '</tr></thead><tbody>';
    const bPx = (baseBreach || '').replace('₹', '').trim();
    const tPx = (totalBreach || '').replace('₹', '').trim();
    for (const r of rows) {{
        let cls = '';
        if (r['Price Interval'] === bPx) cls = 'breach-base';
        else if (r['Price Interval'] === tPx) cls = 'breach-total';
        html += '<tr class="' + cls + '">' + cols.map(c => '<td>' + r[c] + '</td>').join('') + '</tr>';
    }}
    html += '</tbody></table>';
    return html;
}}

const evt = new EventSource('/stream');
evt.onmessage = (event) => {{
    const d = JSON.parse(event.data);
    document.getElementById('ts').textContent = d.ts || '--';
    const merged_result = mergeBids(d.nse_bid, d.bse_bid);
    document.getElementById('base_breach').textContent = merged_result.baseBreach || '--';
    document.getElementById('total_breach').textContent = merged_result.totalBreach || '--';
    document.getElementById('nse_last_update').textContent = d.nse_last_update || '--';
    document.getElementById('bse_last_update').textContent = d.bse_last_update || '--';
    document.getElementById('rows').textContent = merged_result.merged.length || '--';
    document.getElementById('merged').innerHTML = renderTable(merged_result.merged, merged_result.baseBreach, merged_result.totalBreach);
    const nseOk = d.nse_connected;
    const bseOk = d.bse_connected;
    let statusText = 'LIVE';
    if (!nseOk) statusText += ' | NSE DOWN';
    if (!bseOk) statusText += ' | BSE DOWN';
    document.getElementById('status_box').textContent = statusText;
    document.getElementById('status_box').style.color = (nseOk && bseOk) ? '#58a6ff' : '#f85149';
    const errMsg = d.nse_error || d.bse_error;
    document.getElementById('err').textContent = errMsg || 'None';
    document.getElementById('nse-raw').innerHTML = renderTable(d.nse_bid);
    document.getElementById('bse-raw').innerHTML = renderTable(d.bse_bid);
}};
evt.onerror = () => {{
    document.getElementById('status_box').textContent = 'Disconnected';
    document.getElementById('status_box').style.color = '#f85149';
}};

</script>
<script>
document.getElementById('toggle-raw-btn').addEventListener('click', function() {{
    const container = document.getElementById('raw-data-container');
    if (container.style.display === 'none') {{
        container.style.display = 'grid';
        this.textContent = 'Hide Raw Data';
    }} else {{
        container.style.display = 'none';
        this.textContent = 'Show Raw Data';
    }}
}});
</script>

</body>

</html>
"""

# =========================================================
# RUN
# =========================================================

def run():

    # Start NSE fetcher thread
    t_nse = threading.Thread(
        target=nse_fetcher,
        daemon=True
    )
    t_nse.start()

    # Start BSE fetcher thread
    t_bse = threading.Thread(
        target=bse_fetcher,
        daemon=True
    )
    t_bse.start()

    # Start monitor thread
    t_monitor = threading.Thread(
        target=monitor,
        daemon=True
    )
    t_monitor.start()

    # Start timestamp updater thread
    t_updater = threading.Thread(
        target=updater,
        daemon=True
    )
    t_updater.start()

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8000,
        log_level="warning"
    )

if __name__ == "__main__":

    run()