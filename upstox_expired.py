"""OPTIONAL (PAID): 1-minute history of EXPIRED F&O contracts via Upstox Expired Instruments API.
Needs an Upstox account with the Upstox Plus plan + a daily access token. NOT tested on a real account.

  .env:  UPSTOX_ACCESS_TOKEN=...      (generate daily via Upstox login flow)
  python upstox_expired.py --underlying "NSE_INDEX|Nifty 50" --expiries 4 --strikes 20
  python upstox_expired.py --underlying "NSE_INDEX|Nifty Bank" --from-expiry 2025-01-01

Output: data/1m/expired/<UNDERLYING>/<EXPIRY>.parquet  (ts, open, high, low, close, volume, oi, contract)
If Upstox changes an endpoint, edit the URLS below (see Upstox developer docs > Expired Instruments).
"""
import argparse, os, sys, time
import pandas as pd
import requests
from dotenv import load_dotenv

ROOT = os.path.dirname(os.path.abspath(__file__))
API = "https://api.upstox.com/v2"
URLS = {"expiries": API + "/expired-instruments/expiries",
        "options": API + "/expired-instruments/option/contract",
        "futures": API + "/expired-instruments/future/contract",
        "candles": API + "/expired-instruments/historical-candle/{key}/1minute/{to}/{frm}"}


def get(s, url, params=None):
    for attempt in range(5):
        r = s.get(url, params=params, timeout=60)
        if r.status_code == 429:
            time.sleep(5 * (attempt + 1))
            continue
        if r.status_code == 401:
            sys.exit("Upstox: unauthorized - refresh UPSTOX_ACCESS_TOKEN (Plus plan required for expired data)")
        r.raise_for_status()
        return r.json().get("data")
    raise RuntimeError(f"{url}: rate limited")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--underlying", required=True, help='Upstox instrument key, e.g. "NSE_INDEX|Nifty 50"')
    ap.add_argument("--expiries", type=int, default=4, help="latest N expired expiries")
    ap.add_argument("--from-expiry", help="all expiries on/after YYYY-MM-DD (overrides --expiries)")
    ap.add_argument("--strikes", type=int, default=20, help="strikes each side of the expiry-day futures/ATM")
    ap.add_argument("--futures-only", action="store_true")
    a = ap.parse_args()
    load_dotenv(os.path.join(ROOT, ".env"))
    tok = os.getenv("UPSTOX_ACCESS_TOKEN")
    if not tok:
        sys.exit("Set UPSTOX_ACCESS_TOKEN in .env (Upstox Plus plan needed)")
    s = requests.Session()
    s.headers.update({"Accept": "application/json", "Authorization": f"Bearer {tok}"})
    exps = sorted(get(s, URLS["expiries"], {"instrument_key": a.underlying}) or [])
    exps = [e for e in exps if e >= a.from_expiry] if a.from_expiry else exps[-a.expiries:]
    name = a.underlying.split("|")[-1].replace(" ", "_")
    print(f"{len(exps)} expiries: {exps[:3]} ... {exps[-3:]}")
    for e in exps:
        out = os.path.join(ROOT, "data", "1m", "expired", name, f"{e}.parquet")
        if os.path.exists(out):
            continue
        futs = get(s, URLS["futures"], {"instrument_key": a.underlying, "expiry_date": e}) or []
        opts = [] if a.futures_only else (get(s, URLS["options"], {"instrument_key": a.underlying, "expiry_date": e}) or [])
        if opts and a.strikes:
            strikes = sorted({o.get("strike_price") for o in opts if o.get("strike_price") is not None})
            ref = None
            if futs:                                      # ATM from the future's last close
                c = get(s, URLS["candles"].format(key=futs[0]["instrument_key"], to=e,
                                                  frm=(pd.Timestamp(e) - pd.Timedelta(days=3)).date()))
                ref = c["candles"][0][4] if c and c.get("candles") else None
            if ref and strikes:
                i = strikes.index(min(strikes, key=lambda k: abs(k - ref)))
                keep = set(strikes[max(0, i - a.strikes): i + a.strikes + 1])
                opts = [o for o in opts if o.get("strike_price") in keep]
        frames = []
        for c in futs + opts:
            key = c.get("instrument_key")
            frm = (pd.Timestamp(e) - pd.Timedelta(days=95)).date()
            data = get(s, URLS["candles"].format(key=key, to=e, frm=frm)) or {}
            rows = data.get("candles") or []
            if rows:
                df = pd.DataFrame(rows, columns=["ts", "open", "high", "low", "close", "volume", "oi"][:len(rows[0])])
                df["contract"] = c.get("trading_symbol")
                df["strike"] = c.get("strike_price")
                df["opt_type"] = c.get("instrument_type")
                frames.append(df)
            time.sleep(0.3)
        if frames:
            os.makedirs(os.path.dirname(out), exist_ok=True)
            pd.concat(frames, ignore_index=True).to_parquet(out, index=False)
            print(f"{e}: {len(frames)} contracts saved")


if __name__ == "__main__":
    main()
