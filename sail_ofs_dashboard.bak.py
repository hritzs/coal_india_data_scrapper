#!/usr/bin/env python3

import os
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

NSE_URL = "https://www.nseindia.com/market-data/ofs-information?symbol=SAIL&offerDate=10-Dec-2026&type=Active"

BSE_URL = "https://www.bseindia.com/markets/publicissues/bsebiddetails_ofs_t?strflag=N&scripcode=500113"

HOME = "https://www.nseindia.com"

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)

# ---- SPEED TUNING ----
# Main worker-loop sleep. Lower = more CPU wakeups but tighter latency.
POLL = 0.05

# SAIL OFS (Dec 2026), floor Rs 148. Equity 4,13,05,25,289 shares.
# Base offer 3.5% = 14,45,68,385 sh; green shoe +3.5% -> 28,91,36,770 sh.
# Non-retail (General) = offer minus 10% retail.
# Retail would be 14,456,838 (base) / 28,913,677 (incl. green shoe).
BASE_ISSUE_SIZE = 130111547    # non-retail portion of base offer
TOTAL_ISSUE_SIZE = 260223093   # non-retail portion incl. green shoe
FLOOR_PRICE = 148.0

# False = BSE is forced to 0: no fetching and no cached rows, so the
# consolidated book is NSE only. Set to True to bring the BSE feed back.
BSE_ENABLED = False

PORT = int(os.environ.get("OFS_PORT", "8000"))


# =========================================================
# SESSION (connection pooling + keep-alive for low-latency HTTP)
# =========================================================

session = requests.Session()

_nse_adapter = requests.adapters.HTTPAdapter(
    pool_connections=4,
    pool_maxsize=8,
    max_retries=0,
)
session.mount("https://", _nse_adapter)
session.mount("http://", _nse_adapter)

session.headers.update({
    "User-Agent": UA,
    "Accept-Language": "en-US,en;q=0.9",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Referer": HOME,
    "Connection": "keep-alive",
})

BSE_HOME = "https://www.bseindia.com"

bse_session = requests.Session()

_bse_adapter = requests.adapters.HTTPAdapter(
    pool_connections=4,
    pool_maxsize=8,
    max_retries=0,
)
bse_session.mount("https://", _bse_adapter)
bse_session.mount("http://", _bse_adapter)

bse_session.headers.update({
    "User-Agent": UA,
    "Accept-Language": "en-US,en;q=0.9",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Referer": BSE_HOME,
    "Connection": "keep-alive",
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

# Pre-serialized JSON payload, refreshed only when DATA actually changes.
# The /stream and /api/data endpoints read this string directly instead of
# re-running json.dumps/json_safe on every single tick, which is the single
# biggest win for keeping the SSE loop fast under many connected clients.
_DATA_JSON = "{}"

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

# Cached lxml parser availability check (avoids repeated bs4 feature probing)
try:
    import lxml  # noqa: F401
    HTML_PARSER = "lxml"
except ImportError:
    HTML_PARSER = "html.parser"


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

    # Speed: skip extensions / GPU work that's irrelevant headless
    opts.add_argument("--disable-extensions")
    opts.add_argument("--disable-gpu")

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
    """Parse a raw scraped bid table.

    IMPORTANT: 'Cut Off price' / 'Cut-off' is its OWN bucket, not a bid at
    whatever the first numeric price happens to be. A cut-off bidder is
    filled at whatever the final OFS price turns out to be, so its quantity
    must never be merged into a specific price row (e.g. 108.51) - that
    silently inflates that price level. Cut-off rows are kept, tagged via
    IsCutoff, and their Price is left as NaN (never back-filled).
    """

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

    df["IsCutoff"] = is_cutoff

    df["Price"] = pd.to_numeric(
        raw_price_str
        .str.replace(",", "", regex=False)
        .str.replace("-", "0", regex=False),
        errors="coerce"
    )

    # Cut-off rows never take on a numeric price - they stay their own bucket.
    df.loc[is_cutoff, "Price"] = float("nan")

    # Keep cut-off rows (any Price) + numeric rows with a real positive price.
    df = df[df["IsCutoff"] | (df["Price"] > 0.0)]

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


def _refresh_data_json():
    """Rebuild the cached JSON string. Must be called while holding LOCK,
    right after any mutation to DATA, so /stream and /api/data never pay
    the json_safe()+dumps() cost per request/tick."""
    global _DATA_JSON
    _DATA_JSON = json.dumps(json_safe(DATA), ensure_ascii=False)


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


def commit_bse_table(temp_bse_bid, p2):
    """Sanity-check a freshly scraped BSE table and, if it passes, write it
    into DATA/cache. Shared by both the HTTP fetch path and the Selenium
    fallback path so behavior is identical either way."""

    global LAST_VALID_BSE, LAST_BSE_OK, LAST_BSE_ROWS, LAST_BSE_QTY

    bse_ok = False
    bse_partial = False
    new_rows = LAST_BSE_ROWS
    new_qty = LAST_BSE_QTY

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
        except Exception:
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
        _refresh_data_json()

    return bse_ok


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


def get_category_from_page(driver):
    try:
        click_if_present(driver, [
            (By.ID, "General_Category"),
            (By.CSS_SELECTOR, "a#General_Category"),
            (By.XPATH, "//*[contains(normalize-space(), 'General Category')]")
        ])
    except Exception:
        pass


def parse_nse_tables(driver):
    soup = BeautifulSoup(driver.page_source, HTML_PARSER)
    page_text = soup.get_text(" ", strip=True)
    p = extract_as_on(page_text)
    return p, find_bid_table(soup)


def find_visible_bid_table_html(driver):
    """Return the outerHTML of the currently VISIBLE bid table only.

    CRITICAL: NSE's page keeps BOTH the Retail Category and General Category
    bid tables in the DOM at all times - clicking a tab only toggles CSS
    visibility, it does not remove/add the other table. BeautifulSoup on
    driver.page_source has no notion of CSS display state, so searching
    page_source for "the first table containing PRICE INTERVAL" can silently
    grab the General Category table even when Retail Category is the active
    tab on screen. Only Selenium's real rendered visibility (is_displayed())
    can tell the two apart correctly, so table selection MUST go through
    Selenium, not static HTML parsing.
    """
    try:
        tables = driver.find_elements(By.TAG_NAME, "table")
    except Exception:
        return None

    for t in tables:
        try:
            if not t.is_displayed():
                continue
            txt = t.text.upper()
            if "PRICE INTERVAL" not in txt and "NO. OF BIDS" not in txt:
                continue
            # skip nested/summary tables the same way the old bs4 logic did
            if t.find_elements(By.TAG_NAME, "table"):
                continue
            html = t.get_attribute("outerHTML")
            if html:
                return html
        except Exception:
            continue
    return None


def ensure_general_active(driver):
    """Cheap per-cycle guard: confirm the General Category tab is actually
    the selected/active one before scraping. An AJAX soft-refresh can reset
    the page's active tab back to its default (often General Category)
    without raising any error, so this check has to run every cycle, not
    just on the periodic hard reload."""
    try:
        state = driver.execute_script(
            """
            let el = document.getElementById('General_Category');
            if (!el) return null;
            return (el.className || '') + '|' + (el.getAttribute('aria-selected') || '');
            """
        )
        if state is None:
            return
        low = state.lower()
        if "active" in low or "true" in low:
            return
        el = driver.find_element(By.ID, "General_Category")
        driver.execute_script("arguments[0].click();", el)
        time.sleep(0.3)
    except Exception:
        pass


# =========================================================
# MAIN UPDATER - NSE (GENERAL / NON-RETAIL ONLY)
# =========================================================

def nse_fetcher():
    """Dedicated thread for NSE data fetching - General Category only"""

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
                    except Exception:
                        pass

                d = get_driver()
                NSE_DRIVER = d
                d.get(HOME)
                time.sleep(1)
                d.get(NSE_URL)

                wait = WebDriverWait(d, 8)
                try:
                    el = wait.until(
                        EC.presence_of_element_located((
                            By.XPATH,
                            "//*[contains(normalize-space(), 'General Category')] | //*[@id='General_Category']"
                        ))
                    )
                    d.execute_script(
                        "arguments[0].click();",
                        el
                    )
                    time.sleep(1)
                    ensure_general_active(d)
                    try:
                        expand = d.find_element(
                            By.CSS_SELECTOR,
                            'button[aria-label="Bid Detail"]'
                        )
                        d.execute_script(
                            "arguments[0].click();",
                            expand
                        )
                    except Exception:
                        pass
                except Exception:
                    pass

                needs_setup = False
                LAST_NSE_OK = time.time()
                last_nse_refresh = time.time()
                last_nse_hard_refresh = time.time()

            # HARD RELOAD FALLBACK: if AJAX refresh silently stops working,
            # force a full page reload every ~6s and re-select General Category
            if time.time() - last_nse_hard_refresh >= 6:
                try:
                    d.get(NSE_URL)
                    click_if_present(d, [
                        (By.XPATH, "//*[contains(normalize-space(), 'General Category')] | //*[@id='General_Category']")
                    ])
                    ensure_general_active(d)
                    try:
                        expand = d.find_element(By.CSS_SELECTOR, 'button[aria-label="Bid Detail"]')
                        d.execute_script("arguments[0].click();", expand)
                    except Exception:
                        pass
                except Exception:
                    needs_setup = True
                last_nse_hard_refresh = time.time()
                last_nse_refresh = time.time()

            # NSE FETCH with periodic soft refresh (AJAX) - fired very frequently for real-time updates
            if time.time() - last_nse_refresh >= 0.4:
                try:
                    d.execute_script("if(typeof refreshdd === 'function') { refreshdd(); }")
                except Exception:
                    pass

                try:
                    d.execute_script("""
                        let btn = document.querySelector('button[aria-label="Bid Detail"], img[alt="Bid Detail"]');
                        if (btn && btn.getAttribute('aria-expanded') !== 'true') { btn.click(); }
                    """)
                except Exception:
                    pass
                last_nse_refresh = time.time()

            # NO CATEGORY SWITCHING - stays on General the whole session.
            # Guard against the AJAX refresh silently resetting the active
            # tab before we scrape.
            ensure_general_active(d)

            # Timestamp text is visible regardless of which tab is active,
            # so full-page soup is fine for that part only.
            soup = BeautifulSoup(
                d.page_source,
                HTML_PARSER
            )
            page_text = soup.get_text(
                " ",
                strip=True
            )
            p = extract_as_on(page_text)

            # The bid TABLE itself must come from Selenium's rendered
            # visibility, not from static page_source - see
            # find_visible_bid_table_html() docstring for why.
            temp_nse_bid = None
            visible_html = find_visible_bid_table_html(d)
            if visible_html:
                temp_nse_bid = to_df(visible_html)

            nse_ok = False
            nse_partial = False
            new_rows = LAST_NSE_ROWS
            new_qty = LAST_NSE_QTY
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
                except Exception:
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
                _refresh_data_json()

                if time.time() - LAST_NSE_OK > 6:
                    needs_setup = True

        except Exception as e:
            with LOCK:
                DATA["nse_error"] = f"{type(e).__name__}: {str(e)[:50]}"
                _refresh_data_json()

            err_msg = str(e).lower()
            if any(term in err_msg for term in ["disconnected", "reachable", "closed", "session", "refused", "memory", "timeout"]):
                needs_setup = True

        time.sleep(POLL)


# =========================================================
# MAIN UPDATER - BSE (GENERAL / NON-RETAIL ONLY)
# =========================================================

def bse_fetcher():
    """Dedicated thread for BSE data fetching - General Category URL only.

    Primary path: plain HTTP GET (fast, sub-second). BSE's OFS bid-details
    page is server-rendered HTML, so a browser isn't actually needed for it -
    only NSE requires Selenium for its JS/anti-bot challenge. Full Selenium
    reloads take multiple seconds each; HTTP requests take a few hundred ms,
    so this is the fast path and is used whenever possible.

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
                if time.time() - last_bse_fetch >= 0.2:
                    last_bse_fetch = time.time()
                    try:
                        resp = bse_session.get(BSE_URL, timeout=4)
                        html = resp.text if resp.status_code == 200 else ""

                        if html and (
                            "PRICE INTERVAL" in html.upper()
                            or "NO. OF BIDS" in html.upper()
                        ):
                            bsoup = BeautifulSoup(html, HTML_PARSER)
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
                                _refresh_data_json()

                    except Exception as e:
                        BSE_HTTP_FAIL_STREAK += 1
                        with LOCK:
                            DATA["bse_error"] = f"{type(e).__name__}: {str(e)[:50]}"
                            DATA["bse_connected"] = (time.time() - LAST_BSE_OK < 5)
                            _refresh_data_json()

                    if BSE_HTTP_FAIL_STREAK >= BSE_HTTP_FAIL_LIMIT:
                        BSE_HTTP_MODE = False
                        needs_setup = True
                        BSE_HTTP_FAIL_STREAK = 0

                time.sleep(0.03)
                continue

            # ---------------- FALLBACK PATH: Selenium ----------------
            if needs_setup:
                if d is not None:
                    try:
                        d.quit()
                    except Exception:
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

                    bsoup = BeautifulSoup(d.page_source, HTML_PARSER)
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
                        _refresh_data_json()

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
                _refresh_data_json()

            err_msg = str(e).lower()
            if any(term in err_msg for term in ["disconnected", "reachable", "closed", "session", "refused", "memory", "timeout"]):
                needs_setup = True

        time.sleep(POLL)


# =========================================================
# MONITOR / UPDATER
# =========================================================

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
        except Exception:
            pass

        time.sleep(1)


def updater():
    """Ticks the timestamp field at high frequency for a live-feeling clock."""
    while True:
        try:
            with LOCK:
                DATA["ts"] = datetime.now().strftime("%H:%M:%S.%f")[:-3]
                _refresh_data_json()
        except Exception:
            pass
        time.sleep(0.1)


# =========================================================
# FASTAPI
# =========================================================

app = FastAPI()


@app.get("/api/data")
def api_data():

    with LOCK:
        payload = _DATA_JSON

    return Response(
        content=payload,
        media_type="application/json"
    )


# =========================================================
# SSE STREAM
# =========================================================

@app.get("/stream")
async def stream():

    async def event_stream():

        last_sent = None

        while True:

            with LOCK:
                payload = _DATA_JSON

            # Only push a frame when something actually changed since the
            # last tick - avoids flooding the client/browser with identical
            # frames and keeps the event loop free for real updates.
            if payload != last_sent:
                yield f"data: {payload}\n\n"
                last_sent = payload

            await asyncio.sleep(0.03)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


# =========================================================
# HTML
# =========================================================

@app.get("/", response_class=HTMLResponse)
def index():

    ip = local_ip()

    mode_label = "General Category"

    return f"""
<!doctype html>

<html>

<head>

<meta charset="utf-8">

<meta name="viewport" content="width=device-width, initial-scale=1">

<title>SAIL OFS - {mode_label}</title>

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

.cutoff-row {{
    font-weight:bold;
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

.mode-badge {{
    display:inline-block;
    padding:4px 10px;
    border-radius:999px;
    background:#2b4d7a;
    color:#ffffff;
    font-size:12px;
    font-weight:600;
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

  <h1>SAIL OFS Live Dashboard <span class="badge">Floor ₹{FLOOR_PRICE:.2f}</span></h1>

  <div class="sub">
    Consolidated Order Book (NSE + BSE) | Parallel Fetch
    |
    Mode: <span class="mode-badge">{mode_label}</span>
    |
    LAN:
    <span class="badge">
        http://{ip}:{PORT}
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
<div class="small">Threshold: {BASE_ISSUE_SIZE:,}</div>
</div>

<div class="card">
<div class="label">Total Issue Breach</div>
<div class="value" id="total_breach">--</div>
<div class="small">Threshold: {TOTAL_ISSUE_SIZE:,} (incl. green shoe)</div>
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
    <h3 style="margin-top:5px; color:#58a6ff;">Consolidated Bid Details - {mode_label}</h3>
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

const BASE_ISSUE_SIZE = {BASE_ISSUE_SIZE};
const TOTAL_ISSUE_SIZE = {TOTAL_ISSUE_SIZE};

// ---- perf: reuse buffers / avoid re-allocating on every tick ----
let lastMergedSignature = null;
let lastRawNseSig = null;
let lastRawBseSig = null;

function cleanBidTable(records) {{
    if (!records || !Array.isArray(records) || records.length === 0) return [];
    const raw = [];
    for (const row of records) {{
        const vals = Object.values(row);
        const priceRaw = String(row['Price'] ?? vals[0] ?? '').trim();
        const isCutoffFlag = (row['IsCutoff'] === true) || /cut\\s*-?\\s*off/i.test(priceRaw);
        const price = isCutoffFlag ? null : parseFloat(priceRaw.replace(/,/g, ''));
        raw.push({{
            isCutoff: isCutoffFlag,
            Price: (!isCutoffFlag && !isNaN(price) && price > 0) ? price : null,
            Bids: parseInt(String(row['Bids'] || vals[1] || 0).replace(/,/g, '')) || 0,
            Qty_Conf: parseInt(String(row['Qty_Conf'] || vals[2] || 0).replace(/,/g, '')) || 0,
            Qty_Yet: parseInt(String(row['Qty_Yet'] || vals[3] || 0).replace(/,/g, '')) || 0,
            Qty_Total: parseInt(String(row['Qty_Total'] || vals[4] || 0).replace(/,/g, '')) || 0,
        }});
    }}
    // Cut-off rows are returned as their own entries (Price:null) and are
    // NEVER folded into the next numeric price - that was the bug that made
    // NSE Cut-off demand silently inflate the 108.51 row.
    return raw.filter(r => r.isCutoff || (r.Price !== null && r.Price > 0));
}}

function mergeBids(nseBid, bseBid) {{
    const nseClean = cleanBidTable(nseBid);
    const bseClean = cleanBidTable(bseBid);
    if (nseClean.length === 0 && bseClean.length === 0) {{
        return {{ merged: [], baseBreach: 'Not Breached', totalBreach: 'Not Breached' }};
    }}

    // --- Cut-off: NSE + BSE cut-off combined into ONE distinct row ---
    let cutoffBids = 0, cutoffConf = 0, cutoffYet = 0, cutoffTotal = 0;
    for (const row of nseClean) {{
        if (row.isCutoff) {{
            cutoffBids += row['Bids'];
            cutoffConf += row['Qty_Conf'];
            cutoffYet += row['Qty_Yet'];
            cutoffTotal += row['Qty_Total'];
        }}
    }}
    for (const row of bseClean) {{
        if (row.isCutoff) {{
            cutoffBids += row['Bids'];
            cutoffConf += row['Qty_Conf'];
            cutoffYet += row['Qty_Yet'];
            cutoffTotal += row['Qty_Total'];
        }}
    }}
    const hasCutoff = cutoffTotal > 0 || cutoffBids > 0;

    // --- specific price levels only (cut-off excluded here) ---
    const priceMap = new Map();
    for (const row of nseClean) {{
        if (row.isCutoff) continue;
        const p = row['Price'];
        let e = priceMap.get(p);
        if (!e) {{ e = {{ Price: p, Bids: 0, Qty_Conf: 0, Qty_Yet: 0, Qty_Total: 0 }}; priceMap.set(p, e); }}
        e.Bids += row['Bids']; e.Qty_Conf += row['Qty_Conf']; e.Qty_Yet += row['Qty_Yet']; e.Qty_Total += row['Qty_Total'];
    }}
    for (const row of bseClean) {{
        if (row.isCutoff) continue;
        const p = row['Price'];
        let e = priceMap.get(p);
        if (!e) {{ e = {{ Price: p, Bids: 0, Qty_Conf: 0, Qty_Yet: 0, Qty_Total: 0 }}; priceMap.set(p, e); }}
        e.Bids += row['Bids']; e.Qty_Conf += row['Qty_Conf']; e.Qty_Yet += row['Qty_Yet']; e.Qty_Total += row['Qty_Total'];
    }}

    let merged = Array.from(priceMap.values());
    merged.sort((a, b) => b.Price - a.Price);   // highest price first

    // Cut-off demand exists at EVERY price level (a cut-off bidder is filled
    // regardless of the final price), so it seeds the cumulative before any
    // specific price row is folded in.
    let cumulativeTotal = cutoffTotal;
    let cumConf = cutoffConf;
    let cumYet = cutoffYet;
    let baseBreach = cutoffTotal >= BASE_ISSUE_SIZE ? 'Cut-off' : 'Not Breached';
    let totalBreach = cutoffTotal >= TOTAL_ISSUE_SIZE ? 'Cut-off' : 'Not Breached';
    const result = [];
    let prevPrice = null;

    for (const row of merged) {{
        cumulativeTotal += row.Qty_Total;
        cumConf += row.Qty_Conf;
        cumYet += row.Qty_Yet;

        if (cumulativeTotal >= BASE_ISSUE_SIZE && baseBreach === 'Not Breached') {{
            baseBreach = '\u20b9 ' + (prevPrice !== null ? prevPrice : row.Price).toFixed(2);
        }}
        if (cumulativeTotal >= TOTAL_ISSUE_SIZE && totalBreach === 'Not Breached') {{
            totalBreach = '\u20b9 ' + (prevPrice !== null ? prevPrice : row.Price).toFixed(2);
        }}

        result.push({{
            'Price Interval': row.Price.toFixed(2),
            'No. of Bids': row.Bids.toLocaleString(),
            'Qty Confirmed': row.Qty_Conf.toLocaleString(),
            'Qty Yet to Confirm': row.Qty_Yet.toLocaleString(),
            'Total Qty': row.Qty_Total.toLocaleString(),
            'Cum. Confirmed': cumConf.toLocaleString(),
            'Cum. Yet to Confirm': cumYet.toLocaleString(),
            'Cum. Total Qty': cumulativeTotal.toLocaleString()
        }});
        prevPrice = row.Price;
    }}

    result.sort((a, b) => parseFloat(a['Price Interval']) - parseFloat(b['Price Interval']));

    // Cut-off shown as its own top row with its true own qty - matches how
    // NSE itself lists "Cut Off price" as a distinct line, not folded into
    // whatever the first numeric price is.
    if (hasCutoff) {{
        result.unshift({{
            'Price Interval': 'Cut-off',
            'No. of Bids': cutoffBids.toLocaleString(),
            'Qty Confirmed': cutoffConf.toLocaleString(),
            'Qty Yet to Confirm': cutoffYet.toLocaleString(),
            'Total Qty': cutoffTotal.toLocaleString(),
            'Cum. Confirmed': cumConf.toLocaleString(),
            'Cum. Yet to Confirm': cumYet.toLocaleString(),
            'Cum. Total Qty': cumulativeTotal.toLocaleString()
        }});
    }}

    return {{ merged: result, baseBreach, totalBreach }};
}}

function renderTable(rows, baseBreach, totalBreach) {{
    if (!rows || !rows.length) return '<div class="small">No data yet.</div>';
    const cols = Object.keys(rows[0]);
    const bPx = (baseBreach || '').replace('\u20b9', '').trim();
    const tPx = (totalBreach || '').replace('\u20b9', '').trim();
    const parts = ['<table><thead><tr>'];
    for (const c of cols) parts.push('<th>' + c + '</th>');
    parts.push('</tr></thead><tbody>');
    for (const r of rows) {{
        let cls = '';
        if (r['Price Interval'] === 'Cut-off') cls = 'cutoff-row';
        else if (r['Price Interval'] === bPx) cls = 'breach-base';
        else if (r['Price Interval'] === tPx) cls = 'breach-total';
        parts.push('<tr class="' + cls + '">');
        for (const c of cols) parts.push('<td>' + r[c] + '</td>');
        parts.push('</tr>');
    }}
    parts.push('</tbody></table>');
    return parts.join('');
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

    // Only touch the DOM for the big table when its content actually changed
    const sig = JSON.stringify(merged_result.merged) + merged_result.baseBreach + merged_result.totalBreach;
    if (sig !== lastMergedSignature) {{
        document.getElementById('merged').innerHTML = renderTable(merged_result.merged, merged_result.baseBreach, merged_result.totalBreach);
        lastMergedSignature = sig;
    }}

    const nseOk = d.nse_connected;
    const bseOk = d.bse_connected;
    let statusText = 'LIVE';
    if (!nseOk) statusText += ' | NSE DOWN';
    if (!bseOk) statusText += ' | BSE DOWN';
    document.getElementById('status_box').textContent = statusText;
    document.getElementById('status_box').style.color = (nseOk && bseOk) ? '#58a6ff' : '#f85149';
    const errMsg = d.nse_error || d.bse_error;
    document.getElementById('err').textContent = errMsg || 'None';

    // Raw panels are hidden by default - skip rendering them unless visible
    const rawContainer = document.getElementById('raw-data-container');
    if (rawContainer.style.display !== 'none') {{
        const nseSig = JSON.stringify(d.nse_bid);
        if (nseSig !== lastRawNseSig) {{
            document.getElementById('nse-raw').innerHTML = renderTable(d.nse_bid);
            lastRawNseSig = nseSig;
        }}
        const bseSig = JSON.stringify(d.bse_bid);
        if (bseSig !== lastRawBseSig) {{
            document.getElementById('bse-raw').innerHTML = renderTable(d.bse_bid);
            lastRawBseSig = bseSig;
        }}
    }}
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
        lastRawNseSig = null;
        lastRawBseSig = null;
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

    t_nse = threading.Thread(
        target=nse_fetcher,
        daemon=True
    )
    t_nse.start()

    if BSE_ENABLED:
        t_bse = threading.Thread(
            target=bse_fetcher,
            daemon=True
        )
        t_bse.start()
    else:
        with LOCK:
            DATA["bse_bid"] = []
            DATA["bse_last_update"] = "0 - BSE off"
            DATA["bse_connected"] = True
            DATA["bse_error"] = None
            _refresh_data_json()

    t_monitor = threading.Thread(
        target=monitor,
        daemon=True
    )
    t_monitor.start()

    t_updater = threading.Thread(
        target=updater,
        daemon=True
    )
    t_updater.start()

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=PORT,
        log_level="warning"
    )


if __name__ == "__main__":

    run()
