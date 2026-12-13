"""v2.6: open-source first. Run once:  python fix_v2_6.py
sync_all.py
  * stocks/indices: Angel backfills only the years OLDER than what sync_open.py got from NSE chart,
    and skips symbols already up to date
  * F&O: skips contracts sync_open.py already downloaded; first download of a contract starts at the day it
    first traded (from NSE EOD) instead of searching backwards -> about half the Angel requests
run_evening.bat: runs sync_open.py before sync_all.py.
Files are only changed if every edit matches and the result compiles. Backups: *.bak_v25
"""
import os, re, shutil, py_compile

ROOT = os.path.dirname(os.path.abspath(__file__))
TAG = "v2.6"


def flex(s):
    return r"\s*".join(re.escape(t) for t in s.strip().split())


def patch(fname, ops, is_py=True):
    p = os.path.join(ROOT, fname)
    if not os.path.exists(p):
        return f"SKIP  {fname}: not found"
    t = open(p, encoding="utf-8").read()
    if TAG in t:
        return f"OK    {fname}: already fixed"
    for old, new in ops:
        m = list(re.finditer(flex(old), t))
        if len(m) != 1:
            return f"FAIL  {fname}: expected 1 match, found {len(m)}: {old.strip()[:70]!r} (file NOT changed)"
        a, b = m[0].span()
        t = t[:a] + new.strip("\n").lstrip(" ") + t[b:]
    tmp = p + ".tmp_fix"
    open(tmp, "w", encoding="utf-8").write(t)
    if is_py:
        try:
            py_compile.compile(tmp, doraise=True)
        except py_compile.PyCompileError as e:
            os.remove(tmp)
            return f"FAIL  {fname}: does not compile ({str(e)[:100]}) (file NOT changed)"
    shutil.copy2(p, p + ".bak_v25")
    os.replace(tmp, p)
    return f"FIXED {fname}: {len(ops)} changes"


SYNC = [
    ("""
def eod_underlying_price(root, until):
""", """
def last_session_day():
    \"\"\"v2.6: last trading day whose session is complete (weekends / before 15:35 -> previous weekday).\"\"\"
    n = now_ist()
    d = pd.Timestamp(n.date())
    if n.weekday() >= 5 or n.time() < dt.time(15, 35):
        d = d - pd.offsets.BDay(1)
    return pd.Timestamp(d.date())


def first_traded_map(root, since_days=150):
    \"\"\"v2.6: first day each LIVE NSE F&O contract traded (NSE EOD) -> exact Angel request range.\"\"\"
    end, frames = today_ist(), []
    for d in pd.bdate_range(end - pd.Timedelta(days=since_days), end):
        p = os.path.join(root, "eod", "fo", str(d.year), f"{d:%Y%m%d}.parquet")
        if not os.path.exists(p) or os.path.getsize(p) == 0:
            continue
        try:
            f = pd.read_parquet(p, columns=["symbol", "instrument", "expiry", "strike", "opt_type", "volume"])
        except Exception:
            continue
        f = f[(pd.to_numeric(f.volume, errors="coerce").fillna(0) > 0) & (pd.to_datetime(f.expiry) >= end)]
        if len(f):
            frames.append(f.assign(day=d))
    if not frames:
        return {}
    f = pd.concat(frames, ignore_index=True)
    fut = f.instrument.astype(str).str.startswith("FUT")
    f["k_strike"] = pd.to_numeric(f.strike, errors="coerce").round(2).where(~fut, -1.0)
    f["k_type"] = f.opt_type.astype(str).where(~fut, "FUT")
    f["k_exp"] = pd.to_datetime(f.expiry).dt.normalize()
    g = f.groupby(["symbol", "k_exp", "k_strike", "k_type"]).day.min()
    return {k: v for k, v in g.items()}


def eod_underlying_price(root, until):
"""),
    ("""
        rec = dict(s.get(f"NSE:{token}", {}))
""", """
        rec = dict(s.get(f"NSE:{token}", {}))
        if rec.get("back_done") and rec.get("open_last", "") >= str(last_session_day().date()):   # v2.6
            return rec, False
"""),
    ("""
            df, failed = fetch_range(api, "NSE", token, floor, end, sym, backward_stop=it["stop_after_empty_chunks"])
""", """
            hi = pd.Timestamp(rec["open_first"]) - pd.Timedelta(days=1) if rec.get("open_first") else end   # v2.6
            df, failed = fetch_range(api, "NSE", token, floor, hi, sym, backward_stop=it["stop_after_empty_chunks"])
"""),
    ("""
    groups = sorted(nfo.groupby(["exch", "name", "expiry_dt"]),
""", """
    first_traded = first_traded_map(root)          # v2.6
    opened, done_day = s.get("_open", {}), str(last_session_day().date())
    if first_traded:
        print(f"   first-traded dates from NSE EOD: {len(first_traded):,} contracts", flush=True)
    groups = sorted(nfo.groupby(["exch", "name", "expiry_dt"]),
"""),
    ("""
            tok, key = str(r.token), state_key(exch, r.token)
""", """
            tok, key = str(r.token), state_key(exch, r.token)
            if opened.get(key, "") >= done_day:          # v2.6: already downloaded by sync_open.py
                continue
"""),
    ("""
                lo = max(end - pd.Timedelta(days=fc["max_back_days"]), pd.Timestamp("2015-01-01"))
                df, failed = fetch_range(api, exch, tok, lo, end, r.symbol, backward_stop=1)
""", """
                lo = max(end - pd.Timedelta(days=fc["max_back_days"]), pd.Timestamp("2015-01-01"))
                ft = first_traded.get((name, pd.Timestamp(exp).normalize(), r.skey, r.opt_type)) if exch == "NFO" else None
                if ft is not None:                       # v2.6: exact range, no backward search
                    df, failed = fetch_range(api, exch, tok, max(ft, lo), end, r.symbol)
                else:
                    df, failed = fetch_range(api, exch, tok, lo, end, r.symbol, backward_stop=1)
"""),
]

BAT = [("""
python sync_all.py --max-hours 8
""", """
python sync_open.py --max-hours 3 >> logs\\evening_%D%.log 2>&1
REM v2.6 open source first, then Angel only for what is missing
python sync_all.py --max-hours 8
""")]

if __name__ == "__main__":
    for r in (patch("sync_all.py", SYNC), patch("run_evening.bat", BAT, is_py=False)):
        print(" ", r)
    for f in ("sync_open.py", "open_config.yaml"):
        print(f"  {'OK   ' if os.path.exists(os.path.join(ROOT, f)) else 'MISSING'} {f}"
              + ("" if os.path.exists(os.path.join(ROOT, f)) else "  <- copy it into this folder"))
