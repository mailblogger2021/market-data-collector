@echo off
REM Evening sync (Task Scheduler 18:30 Mon-Fri): prices -> fundamentals -> extra -> more -> coverage report
cd /d "%~dp0"
if not exist logs mkdir logs
call .venv\Scripts\activate.bat
for /f %%i in ('powershell -NoProfile -Command "Get-Date -Format yyyyMMdd"') do set D=%%i
python sync_open.py --max-hours 3 >> logs\evening_%D%.log 2>&1
REM v2.6 open source first, then Angel only for what is missing
python sync_all.py --max-hours 8 >> logs\evening_%D%.log 2>&1
python sync_fundamentals.py --max-hours 3 >> logs\evening_%D%.log 2>&1
python sync_extra.py --max-hours 3 >> logs\evening_%D%.log 2>&1
python sync_more.py --max-hours 3 >> logs\evening_%D%.log 2>&1
python check_coverage.py >> logs\evening_%D%.log 2>&1
