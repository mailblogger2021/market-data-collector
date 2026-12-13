# Market Data Collector (India stocks, F&O, fundamentals, macro, global events)

Everything runs on your Windows PC. 5 main commands + 1 coverage check, 2 scheduled tasks.

| When | Command | Collects |
|---|---|---|
| 09:05 Mon-Fri (auto) | `python market_recorder.py` | LIVE: 1-min bars with intraday OI + best-5 depth (3,000 tokens), option chain + IV/Greeks every 5 min |
| 18:30 Mon-Fri (auto) | `python sync_all.py` | Prices: NSE bhavcopy (stocks + all F&O incl. expired, from 2000), 1-min stocks/indices (from 2016), 1-min NFO/BFO/MCX/CDS contracts |
| after it | `python sync_fundamentals.py` | Results/EPS/growth (XBRL), shareholding, corporate actions, board meetings, insider trades, announcements, bulk/block deals, delivery % |
| after it | `python sync_extra.py` | NSE/BSE daily reports, surveillance, IPOs, index lists, macro (FRED/Yahoo), GDELT conflict timelines, PortWatch shipping, news RSS, derived tables |
| after it | `python sync_more.py` | RBI/Fed policy rates, India macro, MF NAV + portfolios, NSDL FPI, monsoon rainfall, SPAN margins, index-change history, transcripts, credit ratings, ROE/ROCE ratios, EPS surprise proxy, sentiment |
| after it | `python check_coverage.py` | Report: every planned dataset -> OK / STALE / NOT YET (data/coverage_report.csv) |

## 1. Setup (once)
```powershell
cd <this folder>
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env      # fill: API key, client code, 4-digit PIN, TOTP secret
python login_test.py
```

## 2. Check every source (5 min) - do this first, send the output if something FAILs
```powershell
python sync_fundamentals.py --probe
python sync_extra.py --probe
python sync_more.py --probe
python market_recorder.py --plan          # which 3,000 tokens the recorder will use
python sync_all.py --dry-run
```

## 3. First-time backfill (run over several nights; Ctrl+C anytime, rerun continues)
```powershell
python sync_all.py --steps fno                       # FIRST: live contracts disappear after expiry
python sync_all.py --steps eod
python sync_extra.py --max-hours 6
python sync_more.py --max-hours 6
python check_coverage.py                             # what is still missing
python sync_fundamentals.py --max-hours 10           # repeat nightly until "0 requests due"
python sync_all.py --steps intraday --max-hours 10   # repeat nightly until "0 need backfill"
```

## 4. Schedule (after backfill)
```powershell
powershell -ExecutionPolicy Bypass -File .\setup_tasks.ps1          # add -WithOrders once you trade
```
PC must be ON and not sleeping at 09:05-15:35 and in the evening.

## 5. Use the data
`python read_data.py` prints an inventory. In Python: `from read_data import *` (see its docstring).

## Manual inputs
`inbox/mf_portfolios/YYYY-MM/` (AMC Excel files), `inbox/index_press_releases/` (NSE Indices PDFs), `events_calendar.csv`.
Optional paid: `upstox_expired.py` (expired-contract 1-minute data, needs Upstox Plus).

## Settings files
`sync_config.yaml`, `fundamentals_config.yaml`, `extra_config.yaml` (all URLs editable), `recorder_config.yaml`, `more_config.yaml`,
`events_calendar.csv` (your manual RBI/Fed/budget/election/war dates).

## Rules
* Run only ONE copy of each script at a time (`run_evening.bat` runs them one after another).
* Never share `.env`. Values in XBRL are as filed (usually rupees).
* Use `first_broadcast` (announcement date), not quarter end, in backtests.
* Orders need your registered static IP; data collection does not.
