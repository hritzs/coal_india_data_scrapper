#!/usr/bin/env python3
"""Live Retail OFS dashboard - all active OFS issues, NSE + BSE.

Run:  python retail_ofs_dashboard.py         -> http://<this-pc>:8001
Port can be changed with the OFS_PORT environment variable.
All logic lives in ofs_core.py.
"""
from ofs_core import run_dashboard

if __name__ == "__main__":
    run_dashboard("retail", default_port=8001)
