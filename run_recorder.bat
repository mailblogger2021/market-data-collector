@echo off
REM Market-hours recorder (Task Scheduler 09:05 Mon-Fri). Log: logs\recorder_YYYYMMDD.log
cd /d "%~dp0"
if not exist logs mkdir logs
call .venv\Scripts\activate.bat
for /f %%i in ('powershell -NoProfile -Command "Get-Date -Format yyyyMMdd"') do set D=%%i
python market_recorder.py >> logs\recorder_%D%.log 2>&1
