@echo off
REM Starts all live dashboards, each in its own window.
REM   General (Non-Retail) OFS : http://localhost:8000
REM   Retail OFS               : http://localhost:8001
REM   Rights issues            : http://localhost:8002
cd /d "%~dp0"
start "OFS General :8000" cmd /k python general_ofs_dashboard.py
start "OFS Retail :8001"  cmd /k python retail_ofs_dashboard.py
start "Rights :8002"      cmd /k python rights_dashboard.py
