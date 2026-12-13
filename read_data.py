"""Helpers to load everything you collected.   python read_data.py   (prints a quick inventory)

  from read_data import *
  df  = eq_1m("RELIANCE", years=[2025, 2026], adjusted=True)   # split/bonus adjusted
  opt = fno_1m("NIFTY", "2026-12-30")                          # exchange="BFO" for SENSEX
  eod_fo = eod("fo", "2026-12-01", "2026-12-11")               # all F&O contracts incl. expired
  live = live_bars("2026-12-11"); chain = live_chain("2026-12-11")
  q = quarterly_results("RELIANCE"); gold = macro_yahoo("gold_fut"); oil = gdelt("oil_shipping_shock")
"""
import glob, os
import pandas as pd

D = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
X, F = os.path.join(D, "extra"), os.path.join(D, "fundamentals")


def _cat(files):
    files = [f for f in files if os.path.exists(f)]
    return pd.concat(map(pd.read_parquet, files), ignore_index=True) if files else pd.DataFrame()


def adjust(df, symbol, cols=("open", "high", "low", "close")):
    """Multiply prices before each split/bonus ex-date (volume divided)."""
    p = os.path.join(X, "derived", "adjustment_factors.parquet")
    if df.empty or not os.path.exists(p):
        return df
    a = pd.read_parquet(p)
    a = a[a.symbol == symbol]
    df = df.copy()
    ts = pd.to_datetime(df["ts"] if "ts" in df else df["date"])
    ts = ts.dt.tz_localize(None) if getattr(ts.dt, "tz", None) is not None else ts
    for r in a.itertuples():
        before = ts < pd.Timestamp(r.ex_date)
        for c in cols:
            if c in df:
                df.loc[before, c] = df.loc[before, c] * r.price_multiplier
        if "volume" in df:
            df.loc[before, "volume"] = df.loc[before, "volume"] / r.price_multiplier
    return df


def eq_1m(symbol, years=None, adjusted=False):
    files = sorted(glob.glob(os.path.join(D, "1m", "equity", symbol, "*.parquet")))
    if years:
        files = [f for f in files if int(os.path.basename(f)[:4]) in years]
    df = _cat(files)
    return adjust(df, symbol) if adjusted else df


def index_1m(name, years=None):
    files = sorted(glob.glob(os.path.join(D, "1m", "index", name.replace(" ", "_"), "*.parquet")))
    return _cat([f for f in files if not years or int(os.path.basename(f)[:4]) in years])


def fno_1m(underlying, expiry, exchange="NFO"):
    sub = "fno" if exchange == "NFO" else f"fno_{exchange.lower()}"
    return _cat([os.path.join(D, "1m", sub, underlying, f"{expiry}.parquet")])


def eod(kind, start, end):                       # kind: cm | fo | index
    return _cat([os.path.join(D, "eod", kind, str(d.year), f"{d:%Y%m%d}.parquet") for d in pd.bdate_range(start, end)])


def daily_report(name, start, end):              # e.g. participant_oi, fo_ban_list, price_bands, var_margins
    return _cat([os.path.join(X, "daily", name, str(d.year), f"{d:%Y%m%d}.parquet") for d in pd.bdate_range(start, end)])


def live_bars(day):
    return _cat([os.path.join(D, "live", day, "bars_1m.parquet")])


def live_chain(day):
    return _cat(sorted(glob.glob(os.path.join(D, "live", day, "chain", "*.parquet"))))


def quarterly_results(symbol=None):
    q = _cat([os.path.join(F, "derived", "quarterly_results.parquet")])
    return q[q.symbol == symbol] if symbol and not q.empty else q


def macro_yahoo(name):
    return _cat([os.path.join(X, "macro", "yahoo", f"{name}.parquet")])


def macro_fred(name):
    return _cat([os.path.join(X, "macro", "fred", f"{name}.parquet")])


def gdelt(topic):
    return _cat([os.path.join(X, "events", "gdelt_timeline", f"{topic}.parquet")])


def derived(name):                               # market_breadth, symbol_history, index_changes, events_calendar ...
    p = os.path.join(X, "derived", f"{name}.parquet")
    if name == "fo_daily_stats":
        return _cat(sorted(glob.glob(os.path.join(X, "derived", "fo_daily_stats", "*.parquet"))))
    return _cat([p])


M = os.path.join(D, "more")


def more(name):                                  # annual_ratios, eps_surprise_proxy, news_sentiment_daily ...
    return _cat([os.path.join(M, "derived", f"{name}.parquet")])


def policy_rate(name="rbi_repo_rate"):           # rbi_repo_rate, us_fed_funds_target, ecb_rate, _rate_changes
    return _cat([os.path.join(M, "policy_rates", f"{name}.parquet")])


def monsoon():
    return _cat([os.path.join(M, "rainfall", "monsoon_season.parquet")])


def span(day):                                   # 'YYYY-MM-DD'
    d = pd.Timestamp(day)
    return _cat([os.path.join(M, "span", str(d.year), f"{d:%Y%m%d}.parquet")])


def mf_holdings():
    return _cat([os.path.join(M, "mf", "holdings_by_stock.parquet")])


def credit_ratings():
    return _cat([os.path.join(M, "filings", "credit_ratings.parquet")])


def transcript_text(symbol):
    import gzip
    out = {}
    for f in sorted(glob.glob(os.path.join(M, "filings", "transcript", symbol, "*.gz"))):
        out[os.path.basename(f)] = gzip.open(f, "rt", encoding="utf-8").read()
    return out


if __name__ == "__main__":
    def size(p):
        n = s = 0
        for r, _, fs in os.walk(p):
            for f in fs:
                n += 1
                s += os.path.getsize(os.path.join(r, f))
        return n, s / 1e9
    print(f"{'folder':40s} {'files':>9s} {'GB':>8s}")
    for sub in ["eod/cm", "eod/fo", "eod/index", "1m/equity", "1m/index", "1m/fno", "1m/fno_bfo", "1m/fno_mcx",
                "1m/fno_cds", "live", "fundamentals", "extra/daily", "extra/snapshots", "extra/macro", "extra/events",
                "extra/derived", "more", "trading_log"]:
        n, gb = size(os.path.join(D, sub))
        print(f"{sub:40s} {n:9,d} {gb:8.2f}")
