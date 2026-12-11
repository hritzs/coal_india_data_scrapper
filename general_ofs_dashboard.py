#!/usr/bin/env python3
"""Live General (Non-Retail) OFS dashboard - all active OFS issues, NSE + BSE.

Run:  python general_ofs_dashboard.py        -> http://<this-pc>:8000
Port can be changed with the OFS_PORT environment variable.
All logic lives in ofs_core.py.
"""
from ofs_core import run_dashboard

if __name__ == "__main__":
    run_dashboard("general", default_port=8000)
