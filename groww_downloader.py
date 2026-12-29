"""Download OHLC candles for NIFTY, BANKNIFTY and NSE F&O stocks from Groww.

Every setting can come from a CLI flag or an environment variable (used by
.github/workflows/groww.yml). Empty env values fall back to the defaults.

  Env var        Flag            Default        Meaning
  SYMBOLS        --symbols       ALL            ALL | FNO | INDICES | comma list (NIFTY,RELIANCE,...)
  INTERVALS      --intervals     all            all | comma list of 1min,5min,15min,30min,1h,4h,1d,1w,1mo
  START_DATE     --start         2000-01-01     YYYY-MM-DD
  END_DATE       --end           today (IST)    YYYY-MM-DD
  INCREMENTAL    --incremental   true           true: only fetch after the last saved candle
  OUTPUT_DIR     --out-dir       data/groww     files go to <OUTPUT_DIR>/<interval>/<SYMBOL>.csv
  OUTPUT_FORMAT  --format        csv            csv | parquet
  WORKERS        --workers       4              parallel downloads
  PAUSE          --pause         0.3            seconds between requests per worker

  ALL     = INDICES + F&O list
  FNO     = NSE F&O list (fo_mktlots.csv, falls back to fno_symbols.txt)
  INDICES = NIFTY, BANKNIFTY, FINNIFTY, MIDCPNIFTY, NIFTYNXT50

History kept by Groww: 1min..4h ~ last 1 year, 1d/1w/1mo since Sep 2015.
Run it regularly with INCREMENTAL=true to build a longer intraday history.

Examples:
    python groww_downloader.py --symbols NIFTY,BANKNIFTY --intervals 1min,15min
    python groww_downloader.py --symbols ALL --intervals all
"""
import argparse
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

import pandas as pd
import requests

BASE_URL = "https://groww.in/v1/api/charting_service/v4/chart/exchange/NSE/segment/CASH/{symbol}"
FNO_URL = "https://nsearchives.nseindia.com/content/fo/fo_mktlots.csv"
FNO_FILE = Path(__file__).with_name("fno_symbols.txt")
HEADERS = {"User-Agent": "Mozilla/5.0", "Accept": "application/json, text/plain, */*"}
IST = timezone(timedelta(hours=5, minutes=30))

INDICES = ["NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "NIFTYNXT50"]
INTERVALS = {"1min": 1, "5min": 5, "15min": 15, "30min": 30, "1h": 60, "4h": 240,
             "1d": 1440, "1w": 10080, "1mo": 43200}
# Calendar days per request, kept well below Groww's ~2,700-candle cap per response.
CHUNK_DAYS = {1: 7, 5: 40, 15: 120, 30: 250, 60: 400, 240: 2000,
              1440: 3650, 10080: 5000, 43200: 5000}
EMPTY_STOP_DAYS = 30  # stop walking back after this many days without any candle
COLUMNS = ["datetime", "open", "high", "low", "close", "volume"]

_local = threading.local()


def env(name, default):
    value = os.environ.get(name, "").strip()
    return value if value else default


def session():
    if not hasattr(_local, "s"):
        _local.s = requests.Session()
        _local.s.headers.update(HEADERS)
    return _local.s


def chunk_days(minutes):
    return CHUNK_DAYS.get(minutes, max(1, int(minutes * 7)))


def parse_interval(value):
    value = value.strip()
    if value in INTERVALS:
        return value, INTERVALS[value]
    minutes = int(value)
    name = next((k for k, v in INTERVALS.items() if v == minutes), f"{minutes}min")
    return name, minutes


def fno_symbols():
    try:
        r = requests.get(FNO_URL, headers={"User-Agent": "Mozilla/5.0"}, timeout=30)
        r.raise_for_status()
        syms = [line.split(",")[1].strip() for line in r.text.splitlines()[1:] if line.count(",") > 1]
        syms = [s for s in syms if s and s.upper() != "SYMBOL"]
        if len(syms) > 50:
            print(f"F&O list from NSE: {len(syms)} symbols")
            return syms
    except requests.RequestException as e:
        print(f"NSE F&O list unavailable ({e}); using {FNO_FILE.name}")
    return [s.strip() for s in FNO_FILE.read_text().splitlines() if s.strip() and not s.startswith("#")]


def resolve_symbols(spec):
    out = []
    for token in (t.strip().upper() for t in spec.split(",")):
        if token == "ALL":
            out += INDICES + fno_symbols()
        elif token == "FNO":
            out += fno_symbols()
        elif token == "INDICES":
            out += INDICES
        elif token:
            out.append(token)
    return list(dict.fromkeys(out))


def fetch(symbol, minutes, start, end, retries=4):
    params = {"startTimeInMillis": int(start.timestamp() * 1000),
              "endTimeInMillis": int(end.timestamp() * 1000),
              "intervalInMinutes": minutes}
    url = BASE_URL.format(symbol=quote(symbol, safe=""))
    for attempt in range(1, retries + 1):
        try:
            r = session().get(url, params=params, timeout=30)
            if r.status_code == 429 or r.status_code >= 500:
                raise requests.HTTPError(f"HTTP {r.status_code}")
            r.raise_for_status()
            return r.json().get("candles") or []
        except (requests.RequestException, ValueError) as e:
            if attempt == retries:
                raise
            time.sleep(3 * attempt)
    return []


def download(symbol, minutes, start, end, pause):
    """Walk backward from `end` to `start`, stopping early once history runs out."""
    step = timedelta(days=chunk_days(minutes))
    rows, cur, empty_since = [], end, None
    while cur > start:
        prev = max(cur - step, start)
        candles = fetch(symbol, minutes, prev, cur)
        time.sleep(pause)
        if candles:
            rows.extend(candles)
            empty_since = None
            first = datetime.fromtimestamp(min(c[0] for c in candles), IST)
            # Response truncated to the newest candles: continue from the oldest one received.
            cur = first if first - prev > timedelta(days=1) and len(candles) >= 2000 else prev
        else:
            empty_since = empty_since or cur
            if empty_since - prev >= timedelta(days=EMPTY_STOP_DAYS):
                break
            cur = prev
    df = pd.DataFrame(rows, columns=["ts", "open", "high", "low", "close", "volume"])
    df["datetime"] = pd.to_datetime(df["ts"], unit="s", utc=True).dt.tz_convert(IST).dt.tz_localize(None)
    return df[COLUMNS]


def read_existing(path, fmt):
    if not path.exists():
        return None
    df = pd.read_parquet(path) if fmt == "parquet" else pd.read_csv(path)
    df["datetime"] = pd.to_datetime(df["datetime"])
    return df


def process(symbol, name, minutes, start, end, cfg):
    path = Path(cfg.out_dir) / name / f"{symbol}.{cfg.format}"
    old = read_existing(path, cfg.format)
    fetch_start = start
    if cfg.incremental and old is not None and len(old):
        overlap = max(timedelta(days=3), timedelta(minutes=2 * minutes))
        fetch_start = max(start, old["datetime"].max().to_pydatetime().replace(tzinfo=IST) - overlap)

    new = download(symbol, minutes, fetch_start, end, cfg.pause)
    frames = [d for d in (old, new) if d is not None and len(d)]
    if not frames:
        return dict(symbol=symbol, interval=name, rows=0, new=0, first="", last="", status="no data")

    df = pd.concat(frames).drop_duplicates("datetime", keep="last").sort_values("datetime").reset_index(drop=True)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    df.to_parquet(tmp, index=False) if cfg.format == "parquet" else df.to_csv(tmp, index=False)
    os.replace(tmp, path)
    return dict(symbol=symbol, interval=name, rows=len(df), new=len(new),
                first=str(df["datetime"].min()), last=str(df["datetime"].max()), status="ok")


def markdown(df):
    cols = list(df.columns)
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    lines += ["| " + " | ".join(str(v) for v in row) + " |" for row in df.itertuples(index=False)]
    return "\n".join(lines) + "\n"


def write_summary(results, out_dir):
    summary = pd.DataFrame(results).sort_values(["interval", "symbol"])
    Path(out_dir).mkdir(parents=True, exist_ok=True)
    summary.to_csv(Path(out_dir) / "summary.csv", index=False)

    by_iv = summary.groupby("interval", sort=False).agg(
        symbols=("symbol", "count"), ok=("status", lambda s: (s == "ok").sum()),
        rows=("rows", "sum"), new=("new", "sum"),
        first=("first", lambda s: min((x for x in s if x), default="")),
        last=("last", lambda s: max((x for x in s if x), default="")))
    print("\n" + by_iv.to_string())

    failed = summary[summary["status"] != "ok"]
    gh_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if gh_summary:
        with open(gh_summary, "a", encoding="utf-8") as f:
            f.write("## Groww download\n\n" + markdown(by_iv.reset_index()) + "\n")
            if len(failed):
                f.write(f"### Not ok ({len(failed)})\n\n" + markdown(failed) + "\n")
    return failed


def main():
    today = datetime.now(IST).strftime("%Y-%m-%d")
    p = argparse.ArgumentParser(description="Groww candle downloader")
    p.add_argument("--symbols", "--symbol", default=env("SYMBOLS", "ALL"))
    p.add_argument("--intervals", "--interval", default=env("INTERVALS", "all"))
    p.add_argument("--start", default=env("START_DATE", "2000-01-01"))
    p.add_argument("--end", default=env("END_DATE", today))
    p.add_argument("--incremental", default=env("INCREMENTAL", "true"))
    p.add_argument("--out-dir", default=env("OUTPUT_DIR", "data/groww"))
    p.add_argument("--format", default=env("OUTPUT_FORMAT", "csv"), choices=["csv", "parquet"])
    p.add_argument("--workers", type=int, default=int(env("WORKERS", "4")))
    p.add_argument("--pause", type=float, default=float(env("PAUSE", "0.3")))
    cfg = p.parse_args()
    cfg.incremental = str(cfg.incremental).lower() in ("1", "true", "yes", "y")

    start = datetime.strptime(cfg.start, "%Y-%m-%d").replace(tzinfo=IST)
    end = datetime.strptime(cfg.end, "%Y-%m-%d").replace(tzinfo=IST) + timedelta(days=1)
    intervals = (list(INTERVALS.items()) if cfg.intervals.strip().lower() == "all"
                 else [parse_interval(i) for i in cfg.intervals.split(",") if i.strip()])
    symbols = resolve_symbols(cfg.symbols)
    tasks = [(s, n, m) for s in symbols for n, m in intervals]
    print(f"{len(symbols)} symbols x {len(intervals)} intervals = {len(tasks)} downloads, "
          f"{cfg.start} -> {cfg.end}, incremental={cfg.incremental}, workers={cfg.workers}")

    results = []
    with ThreadPoolExecutor(max_workers=cfg.workers) as pool:
        futures = {pool.submit(process, s, n, m, start, end, cfg): (s, n) for s, n, m in tasks}
        for i, fut in enumerate(as_completed(futures), 1):
            s, n = futures[fut]
            try:
                r = fut.result()
            except Exception as e:
                r = dict(symbol=s, interval=n, rows=0, new=0, first="", last="", status=f"error: {e}")
            results.append(r)
            print(f"[{i}/{len(tasks)}] {s:<12} {n:<5} {r['status']:<8} rows={r['rows']} new={r['new']} "
                  f"{r['first']} -> {r['last']}")

    failed = write_summary(results, cfg.out_dir)
    if len(failed) == len(results):
        sys.exit("All downloads failed")


if __name__ == "__main__":
    main()
