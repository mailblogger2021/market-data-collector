@echo off
REM End-of-day order book / trades / positions snapshot (only needed once you trade).
cd /d "%~dp0"
if not exist logs mkdir logs
call .venv\Scripts\activate.bat
python orders.py save >> logs\orders_save.log 2>&1
