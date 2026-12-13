"""Ad-hoc candle download for a few symbols (the full daily sync is sync_all.py).

  python download_history.py --symbols RELIANCE TCS --interval ONE_DAY --days 2000
  python download_history.py --index "Nifty 50" "Nifty Bank" --interval FIFTEEN_MINUTE --days 180
  python download_history.py --fut NIFTY BANKNIFTY --interval FIVE_MINUTE --days 30
"""
import argparse, os, time
import pandas as pd
from common import login, load_master, DATA_DIR

MAX_DAYS = {"ONE_MINUTE": 30, "THREE_MINUTE": 60, "FIVE_MINUTE": 100, "TEN_MINUTE": 100,
            "FIFTEEN_MINUTE": 200, "THIRTY_MINUTE": 200, "ONE_HOUR": 400, "ONE_DAY": 2000}


def fetch(api, exchange, token, interval, start, end):
    frames, step, cur = [], pd.Timedelta(days=MAX_DAYS[interval]), start
    while cur < end:
        nxt = min(cur + step, end)
        p = {"exchange": exchange, "symboltoken": str(token), "interval": interval,
             "fromdate": cur.strftime("%Y-%m-%d %H:%M"), "todate": nxt.strftime("%Y-%m-%d %H:%M")}
        for attempt in range(3):
            try:
                r = api.getCandleData(p)
                if r and r.get("data"):
                    frames.append(pd.DataFrame(r["data"], columns=["ts", "open", "high", "low", "close", "volume"]))
                break
            except Exception as e:
                print(f"   retry {attempt + 1}: {e}")
                time.sleep(2)
        time.sleep(0.5)
        cur = nxt
    if not frames:
        return pd.DataFrame()
    df = pd.concat(frames)
    df["ts"] = pd.to_datetime(df["ts"])
    for c in ["open", "high", "low", "close"]:
        df[c] = df[c].astype("float64").round(2)
    return df.drop_duplicates("ts").sort_values("ts").reset_index(drop=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--symbols", nargs="*", default=[])
    ap.add_argument("--index", nargs="*", default=[])
    ap.add_argument("--fut", nargs="*", default=[])
    ap.add_argument("--interval", default="ONE_DAY", choices=list(MAX_DAYS))
    ap.add_argument("--days", type=int, default=365)
    a = ap.parse_args()
    m = load_master()
    jobs = []
    for s in a.symbols:
        jobs.append(("NSE", s.upper(), m[(m.exch_seg == "NSE") & (m.symbol == f"{s.upper()}-EQ")]))
    for s in a.index:
        row = m[(m.exch_seg == "NSE") & (m.instrumenttype == "AMXIDX") &
                ((m.name.str.lower() == s.lower()) | (m.symbol.str.lower() == s.lower()))]
        jobs.append(("NSE", s.replace(" ", "_"), row))
    today = pd.Timestamp.now().normalize()
    for s in a.fut:
        f = m[(m.exch_seg == "NFO") & (m.name == s.upper()) & m.instrumenttype.isin(["FUTIDX", "FUTSTK"])
              & (m.expiry_dt >= today)].sort_values("expiry_dt")
        jobs.append(("NFO", f"{s.upper()}_FUT", f.head(1)))
    if not jobs:
        ap.error("Give at least one of --symbols / --index / --fut")
    api, _ = login()
    end = pd.Timestamp.now()
    start = end - pd.Timedelta(days=a.days)
    out_dir = os.path.join(DATA_DIR, "adhoc")
    os.makedirs(out_dir, exist_ok=True)
    for exch, name, row in jobs:
        if row.empty:
            print(f"[skip] {name}: not found in instrument master")
            continue
        token = row.iloc[0]["token"]
        print(f"[get ] {name} ({row.iloc[0]['symbol']}, token {token}) {a.interval}")
        df = fetch(api, exch, token, a.interval, start, end)
        if df.empty:
            print("   no data returned")
            continue
        out = os.path.join(out_dir, f"{name}_{a.interval}.parquet")
        df.to_parquet(out, index=False)
        print(f"   saved {len(df)} rows -> {out}")


if __name__ == "__main__":
    main()
