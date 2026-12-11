# Coal India Data Scrapper: Live OFS & Rights Issue Dashboards

Live web dashboards that track bids in **Offer For Sale (OFS)** and **Rights
Issues** on the **NSE** and **BSE** in real time. They combine both exchanges
into one order book and show, as bids arrive, the price at which demand covers
the issue size.

The project began as a single-stock scraper for the Coal India OFS
(27-May-2026). That is where the name comes from. It is now a general engine
that finds every active OFS on its own each day.

The repo also holds two offline research scripts (`backtest.py` and
`summary.py`) for a NIFTY options strategy. They are unrelated to the dashboards
and are described in [Options backtest](#options-backtest-unrelated-to-the-dashboards).

---

## Contents

- [What the dashboards show](#what-the-dashboards-show)
- [Requirements](#requirements)
- [Installation](#installation)
- [Running the dashboards](#running-the-dashboards)
- [Configuration](#configuration)
- [How it works](#how-it-works)
- [HTTP endpoints](#http-endpoints)
- [Project files](#project-files)
- [Options backtest (unrelated to the dashboards)](#options-backtest-unrelated-to-the-dashboards)
- [Troubleshooting](#troubleshooting)
- [Disclaimer](#disclaimer)

---

## What the dashboards show

| Dashboard | Script | Default URL | Covers |
|---|---|---|---|
| General (Non-Retail) OFS | `general_ofs_dashboard.py` | http://localhost:8000 | All active non-retail OFS issues, NSE + BSE |
| Retail OFS | `retail_ofs_dashboard.py` | http://localhost:8001 | All active retail OFS issues, NSE + BSE |
| Rights issues | `rights_dashboard.py` | http://localhost:8002 | All active rights issues |

### OFS dashboards (General and Retail)

- **Automatic discovery.** No stock name or date is hard-coded. The engine reads
  NSE's list of active OFS issues and BSE's "Offer For Sale" page, then matches
  issues across the two exchanges by company name. It re-checks every 30 s
  (NSE) and every 120 s (BSE). A dashboard left running overnight picks up the
  next day's issues by itself.
- **One tab per active issue** when several OFS run on the same day.
- **Combined NSE + BSE order book.** Bids from both exchanges are merged by
  price. The table lists, for each price: number of bids, quantity confirmed,
  quantity yet to confirm, total quantity, and running (cumulative) totals.
  Cumulative totals run from the highest price down.
- **Cut-off bids** are shown in their own row. They count towards demand at
  every price.
- **Breach prices:**
  - *Base Issue Breach* is the highest price at which cumulative demand first
    covers the base issue size. This row is highlighted green.
  - *Total Issue Breach* is the same, but for the total size including the
    green-shoe option. This row is highlighted blue.
  - If cut-off bids alone already cover the size, the breach shows `Cut-off`.
- **Summary cards:** floor price, NSE indicative price, NSE subscription (×),
  total demand, number of price intervals, and the exchange timestamp of the
  latest NSE and BSE update.
- **Live updates** stream to the browser (Server-Sent Events). The page only
  receives new data when a number actually changes, so it stays fast.
- **LAN access.** The page prints this PC's network address, so anyone on the
  same network can open the dashboard from their phone or laptop.

### Rights issue dashboard

Rights issues have a fixed price, so there is no price-wise order book. This
dashboard shows each active rights issue with:

- Issue price, issue size and offer period. These are refreshed every 5 minutes.
- NSE bid quantity and the combined NSE + BSE cumulative bid quantity. These
  are refreshed every second.
- Subscription (×) against the issue size, for NSE alone and for both
  exchanges combined.

---

## Requirements

### Software

| Requirement | Version | Why |
|---|---|---|
| **Python** | 3.11 recommended (developed and tested on 3.11.9) | Runs everything |
| **Google Chrome** | Any recent version | NSE and BSE pages are built by JavaScript and protected against plain HTTP requests, so the scrapers drive a hidden (headless) Chrome through Selenium |
| **ChromeDriver** | Matching your Chrome version | Selenium 4.6+ downloads it automatically (Selenium Manager). You don't need to install it yourself, but the first run needs internet access to fetch it |
| **pip** | Any recent version | Installs the Python packages |

Tested on **Windows 10/11**. The dashboards also run on Linux and macOS if
Chrome is installed. The `.bat` launcher is Windows-only.

### Network

- Internet access to `https://www.nseindia.com` and `https://www.bseindia.com`.
  NSE sometimes blocks requests from data-centre or foreign IP addresses, so
  run the scripts from a normal Indian internet connection.
- To open the dashboards from other devices on your network, allow inbound
  TCP ports **8000, 8001 and 8002** in Windows Defender Firewall. Windows
  usually asks the first time Python starts listening; choose *Allow* for
  private networks.

### Hardware

Each dashboard runs its own headless Chrome (two windows for the OFS
dashboards: NSE and BSE). Running all three at once needs about **1.5-2 GB of
free RAM**. Any recent dual-core CPU is enough.

### Python packages (dashboards)

These are all listed in [`requirements.txt`](requirements.txt):

| Package | Used for |
|---|---|
| `pandas` | Parsing and cleaning the bid tables |
| `lxml` | Fast HTML table parsing for `pandas.read_html` |
| `beautifulsoup4` | HTML parsing in the older single-stock scripts |
| `selenium` | Driving headless Chrome to read NSE/BSE |
| `requests` | Plain HTTP calls in the older single-stock scripts |
| `fastapi` | The web server behind each dashboard |
| `uvicorn` | Runs the FastAPI app |
| `webdriver-manager` | Listed but not used by the current scripts; Selenium Manager handles ChromeDriver. Safe to keep |

### Extra Python packages (optional scripts only)

These are **not** needed for the three live dashboards:

| Package | Needed by |
|---|---|
| `numpy`, `numba`, `tqdm`, `pyarrow` | `backtest.py` |
| `polars` (optional, faster loading) | `backtest.py` |
| `numpy`, `pyarrow`, `openpyxl` | `summary.py` |
| `rich` | `python_script.py` (terminal dashboard) |
| `streamlit`, `playwright` | `ofs_dashboard.py` (installs these itself on first run) |

---

## Installation

```bash
# 1. Get the code
git clone https://github.com/hritzs/coal_india_data_scrapper.git
cd coal_india_data_scrapper

# 2. (Recommended) create a virtual environment
python -m venv .venv
# Windows:
.venv\Scripts\activate
# Linux / macOS:
source .venv/bin/activate

# 3. Install the dashboard requirements
pip install -r requirements.txt

# 4. (Only if you use the backtest / legacy scripts)
pip install numpy numba tqdm pyarrow polars openpyxl rich
```

Make sure Google Chrome is installed. Nothing else needs to be set up.

---

## Running the dashboards

### Start all three at once (Windows)

Double-click **`start_all_dashboards.bat`**, or run it from a terminal. It opens
three command windows, one per dashboard:

| Window | URL |
|---|---|
| OFS General :8000 | http://localhost:8000 |
| OFS Retail :8001 | http://localhost:8001 |
| Rights :8002 | http://localhost:8002 |

Close a window to stop that dashboard.

### Start one at a time

```bash
python general_ofs_dashboard.py   # -> http://localhost:8000
python retail_ofs_dashboard.py    # -> http://localhost:8001
python rights_dashboard.py        # -> http://localhost:8002
```

When a dashboard starts, it prints its network address, for example
`General (Non-Retail) OFS dashboard on http://192.168.1.20:8000`. Open that
address from any device on the same network.

If no OFS is active that day, the page says so and keeps checking
automatically.

---

## Configuration

### Port

Each dashboard reads the `OFS_PORT` environment variable:

```bat
:: Windows (cmd)
set OFS_PORT=9000 && python general_ofs_dashboard.py
```
```powershell
# Windows (PowerShell)
$env:OFS_PORT = 9000; python general_ofs_dashboard.py
```
```bash
# Linux / macOS
OFS_PORT=9000 python general_ofs_dashboard.py
```

### Engine settings (`ofs_core.py`)

Settings are constants at the top of [`ofs_core.py`](ofs_core.py):

| Setting | Default | Meaning |
|---|---|---|
| `NSE_API_INTERVAL` | `0.3` s | Time between NSE bid polls |
| `NSE_API_FAILS_BEFORE_RELOAD` | `5` | Consecutive NSE failures before the page is reloaded for fresh cookies |
| `NSE_DISCOVERY_INTERVAL` | `30` s | How often the NSE list of active OFS issues is re-read (also refreshes the indicative price) |
| `BSE_DISCOVERY_INTERVAL` | `120` s | How often the BSE OFS page is re-read |
| `BSE_API_INTERVAL` | `0.3` s | Time between BSE bid polls |
| `BSE_VERIFY_INTERVAL` | `300` s | How often the BSE feed is cross-checked against the BSE page |
| `BSE_REFRESH_INTERVAL` | `0.5` s | Minimum time between BSE page refreshes (fallback mode) |
| `BSE_TABLE_WAIT` | `4` s | Maximum wait for BSE table rows after a refresh |
| `HEARTBEAT_INTERVAL` | `0.25` s | Clock tick sent to the browser |
| `SANITY_SHRINK_FACTOR` | `0.7` | A BSE read whose total drops below 70% of the previous one is treated as half-loaded and ignored |

### Manual overrides

Use these only when an exchange hasn't published something yet, or automatic
matching fails. Numbers published by an exchange always take priority.

```python
# Issue sizes in shares: (base, total including green shoe)
SIZE_OVERRIDES = {
    "SAIL": {"general": (130111546, 260223092), "retail": (14456838, 28913677)},
}

# NSE symbol -> BSE scrip code, if company-name matching fails
BSE_SCRIP_OVERRIDES = {
    "SAIL": "500113",
}
```

If an exchange publishes only the non-retail size, the retail dashboard
estimates the retail size as 10% of the offer, and labels it as an estimate.

### Rights dashboard settings (`rights_dashboard.py`)

| Setting | Default | Meaning |
|---|---|---|
| `RIGHTS_POLL_INTERVAL` | `1.0` s | Time between live bid-quantity polls |
| `RIGHTS_DETAIL_INTERVAL` | `300` s | How often issue size and price are refreshed |

---

## How it works

```
                 ┌──────────────────── ofs_core.py (OFSEngine) ────────────────────┐
 NSE website ──► │ NSE thread: headless Chrome, calls NSE's own JSON feed          │
                 │   (/api/live-ofs-active-issues + bid feed) every 0.3 s          │
 BSE website ──► │ BSE thread: headless Chrome, reads BSE bid page / feed          │
                 │ Monitor thread: logs each source's freshness every second       │
                 │                         │                                       │
                 │                         ▼                                       │
                 │                 Hub (latest snapshot, version bumps on change)  │
                 └─────────────────────────┬───────────────────────────────────────┘
                                           │ FastAPI + uvicorn
                              /  (page)    /api/data (JSON)    /stream (SSE)
                                           │
                                           ▼
                           Browser: merges NSE + BSE by price,
                           computes cumulative demand and breach prices
```

- **NSE:** Chrome opens the NSE OFS page once to get valid cookies. From then
  on the scraper calls NSE's JSON bid feed from inside that page, the same call
  the page's refresh button makes. Each update takes about 0.3 s and needs no
  page reload. After 5 failures in a row the page reloads to renew cookies.
- **BSE:** The bid page is built by JavaScript, so a headless Chrome refreshes it
  and reads the table as soon as rows appear (about 0.5-1.5 s per update). Reads
  that look half-loaded are rejected.
- **Browser side:** the page receives the raw NSE and BSE rows, merges them by
  price, adds cut-off demand, and works out the cumulative quantities and
  breach prices.
- `general_ofs_dashboard.py` and `retail_ofs_dashboard.py` are 10-line
  launchers. All the logic is in `ofs_core.py`. The two categories differ only
  in the NSE series they read: `IS` for non-retail, `RS` for retail.
- `rights_dashboard.py` reuses the same engine pieces (browser, Hub, web
  server). It reads NSE's `/api/liveWatchRights-issues` and
  `/api/ipo-detail-rights` feeds.

---

## HTTP endpoints

Every dashboard serves:

| Path | Returns |
|---|---|
| `GET /` | The dashboard page |
| `GET /api/data` | The latest snapshot as JSON, for use in your own scripts or Excel |
| `GET /stream` | A Server-Sent Events stream: full data on every change, plus a small heartbeat message every 0.25 s |

---

## Project files

### Current (use these)

| File | Purpose |
|---|---|
| `ofs_core.py` | Shared engine: discovery, NSE/BSE scraping, web server, dashboard HTML |
| `general_ofs_dashboard.py` | Launcher: General (Non-Retail) OFS on port 8000 |
| `retail_ofs_dashboard.py` | Launcher: Retail OFS on port 8001 |
| `rights_dashboard.py` | Rights issue dashboard on port 8002 |
| `start_all_dashboards.bat` | Starts all three dashboards on Windows |
| `requirements.txt` | Python packages for the dashboards |

### Older single-stock versions (kept for reference)

These came before `ofs_core.py`. Each one has a hard-coded stock symbol, offer
date and exchange URLs at the top. To reuse one, edit `NSE_URL` / `BSE_URL`
first.

| File | Notes |
|---|---|
| `python_script.py` | First version: Coal India OFS in a terminal dashboard (`rich`) |
| `web_dashboard.py` | Coal India OFS, NSE + BSE, web page on port 8000 |
| `ofs_dashboard.py` | Coal India OFS using Streamlit + Playwright. Run with `streamlit run ofs_dashboard.py` |
| `merged_ofs_dashboard_backup.py` | NHPC OFS, NSE + BSE merged |
| `merged_ofs_dashboard_fixed.py` | KRT OFS, General category |
| `merged_ofs_dashboard.py` | SHREEJISPG OFS, Retail category |
| `sail_ofs_dashboard.py` | SAIL OFS (10-Dec-2026), General category |
| `sail_ofs_dashboard.bak.py` | Backup of the SAIL version |

### Other

| File / folder | Notes |
|---|---|
| `backtest.py`, `summary.py` | Options backtest (see below) |
| `OFS - Latest OFS ... NSE India.html` + `_files/` | Saved copy of the NSE OFS page, used while building the scraper |
| `LIVE Stock_Share Market ... BSE ....html` + `_files/` | Saved copy of a BSE page, used while building the scraper |
| `.vscode/settings.json` | Editor settings (points to a local Python 3.11 install) |

---

## Options backtest (unrelated to the dashboards)

Two batch scripts for researching an intraday **NIFTY ATM straddle** strategy on
tick data. They use multiple processes and work on large Parquet files.

### `backtest.py`

- Reads tick-level NIFTY option data (`<root>/<DDMMYYYY>/NIFTY.parquet`), daily
  close data (`Alldata.parquet`) and an IV history file
  (`nifty_idv_history.csv`).
- Uses Black-Scholes pricing, an implied-volatility solver and Greeks, sped up
  with `numba`.
- Simulates the straddle with rolling and option hedging over a grid of
  parameters:
  - roll divisor: `1, 1.5, 2, 0.2`
  - hedge divisor: `57`
  - hedge fraction: `1.0, 0.5`
  - strike distance: `4, 5, 6`
- Writes one Parquet file per day and per parameter set to
  `<output>/rd{roll}_hd{hedge}_hf{frac}_sd{dist}/indexdf{date}.parquet`.

### `summary.py`

- Reads the backtest output folders and applies exit rules over a grid of:
  - book-profit target in bps: `90`
  - stop-loss in bps: `11-20`
  - low IV filter: `0.06, 0.07`
  - high IV filter: `0.3, 0.5`
- Exit rules: stop-loss, profit target, a daily time cut-off, straddle
  compression, and too many rolls.
- Writes per-trade results and summary statistics (trades, win rate, average
  PnL, cumulative PnL, max drawdown) as Parquet and Excel.

### Before running

The input and output paths are hard-coded to a private network share and will
not exist on your machine. Edit them first:

- `backtest.py`: `path_alldata`, `path_idv` and `root_dir` in `main()`, and
  `base_output_dir` in `process_single_file()`.
- `summary.py`: `BASE_INPUT_ROOT`, `BASE_OUTPUT_ROOT`, `ALLDATA_PATH`,
  `DIST_SUMMARY_PATH` and `DIST_DAY_GLOB` at the top of the file.

The input data is **not** included in this repository.

```bash
pip install pandas numpy numba tqdm pyarrow polars openpyxl
python backtest.py
python summary.py
```

---

## Troubleshooting

| Problem | Fix |
|---|---|
| `SessionNotCreatedException` / ChromeDriver version error | Update Google Chrome and upgrade Selenium: `pip install -U selenium` |
| Dashboard says "No active OFS found today" | Normal outside OFS days or market hours (OFS bidding runs roughly 09:15-15:30 IST). The list is re-checked automatically |
| NSE side shows errors or stays empty | NSE may be blocking your IP or rate-limiting you. Use a normal Indian connection, not a VPN or cloud server. The engine reloads the page for fresh cookies by itself |
| BSE side lags or skips updates | The BSE page is slow to render. Raise `BSE_TABLE_WAIT` in `ofs_core.py` |
| Other devices can't open the dashboard | Allow ports 8000-8002 through Windows Firewall, and make sure both devices are on the same network |
| `Address already in use` | That dashboard is already running, or another program is using the port. Close it or set `OFS_PORT` |
| Issue size shows `--` | The exchange hasn't published it yet. Add it to `SIZE_OVERRIDES` in `ofs_core.py` |
| NSE and BSE issues not matched | Add the NSE symbol to `BSE_SCRIP_OVERRIDES` with its BSE scrip code |

---

## Disclaimer

This project is for personal research and education. It reads publicly
visible pages of NSE and BSE. The data belongs to the exchanges, and you are
responsible for following their terms of use. Keep polling rates reasonable.
Nothing here is investment advice, and the authors accept no responsibility for
trading decisions made with it.
