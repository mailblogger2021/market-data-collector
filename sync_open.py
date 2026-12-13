"""OPEN SOURCE FIRST - 1-minute history from NSE's public charting site (charting.nseindia.com, the same
endpoints the open-source 'openchart' library uses). No Angel calls, no login.

    python sync_open.py --probe            # 2-3 min: what NSE chart gives (formats, history depth, time check vs Angel)
    python sync_open.py --dry-run
    python sync_open.py                    # stocks + indices + NSE F&O
    python sync_open.py --only equity index
    python sync_open.py --max-hours 6

It writes into the SAME files as sync_all.py and records what it got in data/state.json.
sync_all.py (after fix_v2_6.py) then asks Angel ONLY for what is still missing:
  * stocks/indices: only years older than the NSE-chart history, and nothing for days already done
  * F&O: contracts already downloaded today are skipped
NSE chart covers NSE only - BSE SENSEX/BANKEX, MCX, currency still come from Angel.
Never run at the same time as sync_all.py (shared state.json). Settings: open_config.yaml
"""
import argparse, os, re, sys, time, datetime as dt
import pandas as pd
import requests
import yaml

import sync_all as S

ROOT = os.path.dirname(os.path.abspath(__file__))
IST = S.IST
MON = {m: i for i, m in enumerate(["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"], 1)}
WEEKLY_M = {**{str(i): i for i in range(1, 10)}, "O": 10, "N": 11, "D": 12}
COLS = ["ts", "open", "high", "low", "close", "volume"]


# =============================================================== NSE chart client
class Chart:
    SEARCH = "https://charting.nseindia.com/v1/exchanges/symbolsDynamic"
    HIST = "https://charting.nseindia.com/v1/charts/symbolHistoricalData"

    def __init__(self, cfg, clock):
        self.s = requests.Session()
        self.s.headers.update({
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
                          "Chrome/141.0.0.0 Safari/537.36",
            "Accept": "application/json, text/plain, */*", "Accept-Language": "en-US,en;q=0.9",
            "Content-Type": "application/json", "Origin": "https://charting.nseindia.com",
            "Referer": "https://charting.nseindia.com/"})
        self.gap = 1.0 / max(float(cfg.get("requests_per_sec", 1)), 0.05)
        self.clock, self.next_t, self.calls, self.errors_in_row, self.warm_done = clock, 0.0, 0, 0, False
        self.max_errors = int(cfg.get("stop_after_errors", 20))

    def _warm(self):
        for u in ("https://www.nseindia.com", "https://charting.nseindia.com"):
            try:
                self.s.get(u, timeout=15, headers={"Accept": "text/html,*/*"})
            except requests.RequestException:
                pass
        self.warm_done = True

    def _post(self, url, payload):
        if not self.warm_done:
            self._warm()
        last = ""
        for attempt in range(4):
            self.clock.check()
            d = self.next_t - time.monotonic()
            if d > 0:
                time.sleep(d)
            self.next_t = time.monotonic() + self.gap
            self.calls += 1
            try:
                r = self.s.post(url, json=payload, timeout=30)
                if r.status_code == 200:
                    js = r.json()
                    self.errors_in_row = 0
                    return js
                last = f"HTTP {r.status_code}"
                if r.status_code in (401, 403, 429):
                    self._warm()
                    time.sleep(10 * (attempt + 1))
                    continue
            except (requests.RequestException, ValueError) as e:
                last = str(e)[:120]
            time.sleep(3 * (attempt + 1))
        self.errors_in_row += 1
        if self.errors_in_row >= self.max_errors:
            raise S.StopRun(f"NSE chart failing repeatedly ({last}) - try later / another network")
        return None                                   # None = error (different from empty data)

    def search(self, text, segment):
        js = self._post(self.SEARCH, {"symbol": text, "segment": segment})
        if js is None:
            return None
        return pd.DataFrame((js or {}).get("data") or [])

    def candles(self, info, start, end, interval=1):
        """info: dict(scripcode, symbol, type). DataFrame (maybe empty) or None on error."""
        p = {"token": str(info["scripcode"]), "fromDate": int(pd.Timestamp(start).timestamp()),
             "toDate": int(pd.Timestamp(end).timestamp()), "symbol": info["symbol"],
             "symbolType": info["type"], "chartType": "I", "timeInterval": interval}
        js = self._post(self.HIST, p)
        if js is None:
            return None
        rows = (js or {}).get("data") or []
        if not rows:
            return pd.DataFrame(columns=COLS)
        df = pd.DataFrame(rows).rename(columns={"time": "ts"})
        t = pd.to_datetime(df["ts"], unit="ms", utc=True).dt.tz_localize(None)
        # NSE chart sends IST clock time as 'UTC' epoch; if it ever sends real UTC (hours < 9), convert
        if t.dt.hour.median() < 8.5:
            t = t.dt.tz_localize("UTC").dt.tz_convert(IST).dt.tz_localize(None)
        df["ts"] = t.dt.tz_localize(IST)
        out = df[[c for c in COLS if c in df.columns]].copy()
        if "volume" not in out:
            out["volume"] = 0
        return S.clean(out[COLS])


def ist_bounds(day_lo, day_hi):
    """dates -> epoch range of that IST session window (chart expects IST clock as epoch)."""
    lo = pd.Timestamp(day_lo).replace(hour=9, minute=0)
    hi = pd.Timestamp(day_hi).replace(hour=15, minute=31)
    return lo.tz_localize("UTC"), hi.tz_localize("UTC")


def fetch_span(ch, info, start, end, chunk, backward_stop=None):
    """like sync_all.fetch_range but for NSE chart. Returns (df, failed)."""
    frames, failed = [], False
    if backward_stop:
        empty, hi = 0, end
        while hi >= start and empty < backward_stop:
            lo = max(start, hi - pd.Timedelta(days=chunk - 1))
            df = ch.candles(info, *ist_bounds(lo, hi))
            if df is None:
                failed = True
                break
            if df.empty:
                empty += 1
            else:
                empty = 0
                frames.append(df)
            hi = lo - pd.Timedelta(days=1)
    else:
        lo = start
        while lo <= end:
            hi = min(end, lo + pd.Timedelta(days=chunk - 1))
            df = ch.candles(info, *ist_bounds(lo, hi))
            if df is None:
                failed = True
                break
            if not df.empty:
                frames.append(df)
            lo = hi + pd.Timedelta(days=1)
    out = pd.concat(frames, ignore_index=True).drop_duplicates("ts") if frames else pd.DataFrame(columns=COLS)
    return out, failed


def last_complete_day():
    return S.last_session_day()


# =============================================================== symbol resolution
def norm_name(x):
    return re.sub(r"[^A-Z0-9]", "", str(x).upper())


def resolve_cash(ch, smap, seg_kind, angel_name, angel_symbol):
    """Angel name/symbol -> NSE chart info (cached in state)."""
    key = f"{seg_kind}:{angel_symbol}"
    if key in smap:
        return smap[key] or None
    if seg_kind == "equity":
        res = ch.search(angel_name, "EQ")
        want = [f"{angel_name}-EQ".upper(), f"{angel_name}-BE".upper(), angel_name.upper()]
    else:
        res = ch.search(angel_symbol.upper(), "IDX")
        want = [angel_symbol.upper()]
    if res is None:
        return None                                   # error - don't cache, retry next run
    info = None
    if not res.empty and "symbol" in res:
        up = res.symbol.astype(str).str.upper()
        for w in want:
            hit = res[up == w]
            if hit.empty and seg_kind == "index":
                hit = res[res.symbol.map(norm_name) == norm_name(w)]
            if not hit.empty:
                r = hit.iloc[0]
                info = {"scripcode": str(r["scripcode"]), "symbol": r["symbol"], "type": r.get("type", "")}
                break
    smap[key] = info or {}
    return info


def parse_fo_symbol(sym, und, angel):
    """NSE-chart F&O symbol -> Angel row (or None). angel: live NFO contracts of this underlying."""
    s = str(sym).upper().replace(" ", "")
    if not s.startswith(und):
        return None
    rest = s[len(und):]
    exp = angel.expiry_dt.dt.normalize()

    def pick(mask):
        c = angel[mask]
        return c.iloc[0] if len(c) == 1 else None

    m = re.fullmatch(r"(\d{2})([A-Z]{3})FUT", rest)                       # NIFTY26JANFUT
    if m:
        y, mo = 2000 + int(m.group(1)), MON.get(m.group(2))
        return pick((angel.opt_type == "FUT") & (exp.dt.year == y) & (exp.dt.month == mo)) if mo else None
    m = re.fullmatch(r"(\d{2})([A-Z]{3})(\d{2})FUT", rest)                 # NIFTY30DEC26FUT
    if m and MON.get(m.group(2)):
        d = pd.Timestamp(2000 + int(m.group(3)), MON[m.group(2)], int(m.group(1)))
        return pick((angel.opt_type == "FUT") & (exp == d))
    m = re.fullmatch(r"(\d{2})([1-9OND])(\d{2})([\d.]+)(CE|PE)", rest)      # weekly NIFTY26D1526000CE
    if m:
        try:
            d = pd.Timestamp(2000 + int(m.group(1)), WEEKLY_M[m.group(2)], int(m.group(3)))
            return pick((angel.opt_type == m.group(5)) & (exp == d) & (angel.skey == round(float(m.group(4)), 2)))
        except ValueError:
            pass
    m = re.fullmatch(r"(\d{2})([A-Z]{3})(\d{2})([\d.]+)(CE|PE)", rest)     # 30DEC26 26000 CE
    if m and MON.get(m.group(2)):
        try:
            d = pd.Timestamp(2000 + int(m.group(3)), MON[m.group(2)], int(m.group(1)))
            r = pick((angel.opt_type == m.group(5)) & (exp == d) & (angel.skey == round(float(m.group(4)), 2)))
            if r is not None:
                return r
        except ValueError:
            pass
    m = re.fullmatch(r"(\d{2})([A-Z]{3})([\d.]+)(CE|PE)", rest)            # monthly NIFTY26DEC26000CE
    if m and MON.get(m.group(2)):
        y, mo = 2000 + int(m.group(1)), MON[m.group(2)]
        c = angel[(angel.opt_type == m.group(4)) & (exp.dt.year == y) & (exp.dt.month == mo)
                  & (angel.skey == round(float(m.group(3)), 2))]
        return c.sort_values("expiry_dt").iloc[-1] if len(c) else None    # monthly = last expiry of month
    return None


# =============================================================== steps
def step_cash(ch, ocfg, scfg, st, root, m, dry, kinds):
    s = st.sec("intraday")
    smap = st.sec("open_map")
    eq, idx = S.universe_static(m, scfg)
    jobs = ([("equity", r.token, r.name, r.symbol) for r in eq.itertuples()] if "equity" in kinds else []) + \
           ([("index", r.token, r.symbol, r.symbol) for r in idx.itertuples()] if "index" in kinds else [])
    floor = pd.Timestamp(scfg["intraday"]["floor_date"])
    end = last_complete_day()
    angel_start = pd.Timestamp(ocfg.get("angel_history_start", "2016-10-01"))
    chunk = int(ocfg.get("chunk_days", 30))
    todo = [j for j in jobs if s.get(f"NSE:{j[1]}", {}).get("open_last", "") < str(end.date())
            and not s.get(f"NSE:{j[1]}", {}).get("open_none")]
    print(f"   NSE chart cash: {len(jobs):,} symbols, {len(todo):,} to update (up to {end.date()})", flush=True)
    if dry:
        return
    got = none = 0
    for i, (seg, token, name, sym) in enumerate(todo, 1):
        key = f"NSE:{token}"
        rec = dict(s.get(key, {}))
        info = resolve_cash(ch, smap, seg, name, sym)
        if info is None:
            if smap.get(f"{seg}:{sym}") == {}:
                rec["open_none"] = True                 # NSE chart does not know this symbol -> Angel does it
                none += 1
                s[key] = rec
            continue
        if rec.get("open_back_done"):
            df, failed = fetch_span(ch, info, pd.Timestamp(rec["open_last"]), end, chunk)
        else:
            df, failed = fetch_span(ch, info, floor, end, chunk, backward_stop=int(ocfg.get("stop_after_empty_chunks", 3)))
        if not df.empty:
            df["symbol"], df["src"] = sym, "nse_chart"
            for yr, g in df.groupby(df.ts.dt.year):
                S.merge_write(g, os.path.join(root, "1m", seg, S.safe(name), f"{yr}.parquet"), ["ts"])
            first = str(df.ts.min().date())
            last = min(str(df.ts.max().date()), str(end.date()))
            rec["open_first"] = min(first, rec.get("open_first", first))
            if not failed:
                rec["open_last"] = max(last, rec.get("open_last", last))
                rec["open_back_done"] = True
                rec["last"] = max(rec["open_last"], rec.get("last", rec["open_last"]))
                rec["first"] = min(rec["open_first"], rec.get("first", rec["open_first"]))
                if pd.Timestamp(rec["open_first"]) <= angel_start + pd.Timedelta(days=10):
                    rec["back_done"] = True              # NSE chart already reaches Angel's start -> no Angel backfill
            got += 1
        elif not failed and not rec.get("open_back_done"):
            rec["open_none"] = True
            none += 1
        s[key] = rec
        st.save()
        if i % 25 == 0 or i == len(todo):
            print(f"   NSE chart cash: {i:,}/{len(todo):,} ({sym})  saved {got:,}, not on NSE chart {none:,}, "
                  f"requests {ch.calls:,}", flush=True)
    st.save(force=True)


def step_fno(ch, ocfg, scfg, st, root, m, dry):
    fo = ocfg.get("fno") or {}
    if not fo.get("enabled", True):
        return
    sf = st.sec("fno")
    opened = sf.setdefault("_open", {})
    fmap = st.sec("open_fno_map")
    end = last_complete_day()
    today = S.today_ist()
    live = m[(m.exch_seg == "NFO") & (m.expiry_dt >= today)].copy()
    is_opt = live.instrumenttype.astype(str).str.startswith("OPT")
    live["opt_type"] = live.symbol.str[-2:].where(is_opt, "FUT")
    live["skey"] = [-1.0 if t == "FUT" else round(float(x), 2) for t, x in zip(live.opt_type, live.strike)]
    px = S.eod_underlying_price(root, today)
    first_traded = S.first_traded_map(root) if hasattr(S, "first_traded_map") else {}
    groups = []
    idx_names = [u.upper() for u in fo.get("index_underlyings", [])]
    for name, g in live.groupby("name"):
        is_idx = name in idx_names
        k = int(fo.get("index_strikes_each_side" if is_idx else "stock_strikes_each_side", 5))
        ne = int(fo.get("index_expiries" if is_idx else "stock_expiries", 1))
        keep_exp = set(sorted(g.expiry_dt.unique())[:ne])
        g = g[g.expiry_dt.isin(keep_exp) | (g.opt_type == "FUT")]
        if name in px:
            parts = [g[g.opt_type == "FUT"]]
            for e, ge in g[g.opt_type != "FUT"].groupby("expiry_dt"):
                strikes = sorted(ge.strike.unique())
                i = strikes.index(min(strikes, key=lambda x: abs(x - px[name])))
                parts.append(ge[ge.strike.isin(strikes[max(0, i - k): i + k + 1])])
            g = pd.concat(parts)
        elif not fo.get("all_strikes_without_eod", False):
            g = g[g.opt_type == "FUT"]                   # no ATM reference yet -> futures only
        groups.append((name, g))
    want = sum(len(g) for _, g in groups)
    todo_n = sum(1 for _, g in groups for t in g.token if opened.get(str(t), "") < str(end.date()))
    print(f"   NSE chart F&O: {len(groups)} underlyings, {want:,} contracts selected, {todo_n:,} to update"
          + ("" if px else "  [no NSE EOD F&O file yet -> futures only; run sync_all.py --steps eod first]"), flush=True)
    if dry:
        return
    chunk = int(ocfg.get("chunk_days", 30))
    max_back = int(scfg["fno"].get("max_back_days", 400))
    unmapped = saved = 0
    for gi, (name, g) in enumerate(groups, 1):
        if all(opened.get(str(t), "") >= str(end.date()) for t in g.token):
            continue
        if name not in fmap:                              # one search per underlying, cached
            res = ch.search(name, "FO")
            if res is None:
                continue
            fmap[name] = res.to_dict("records") if not res.empty else []
        rows = fmap[name]
        allu = live[live.name == name]
        tok2info = {}
        for r in rows:
            a = parse_fo_symbol(r.get("symbol", ""), name, allu)
            if a is not None:
                tok2info[str(a.token)] = {"scripcode": str(r["scripcode"]), "symbol": r["symbol"], "type": r.get("type", "")}
        frames, upd = {}, {}
        for r in g.itertuples():
            tok = str(r.token)
            if opened.get(tok, "") >= str(end.date()):
                continue
            info = tok2info.get(tok)
            if not info:
                unmapped += 1
                continue
            if tok in sf and sf[tok] != "":
                lo = pd.Timestamp(sf[tok])
            else:
                ft = first_traded.get((name, pd.Timestamp(r.expiry_dt).normalize(), r.skey, r.opt_type))
                lo = max(ft if ft is not None else end - pd.Timedelta(days=max_back), end - pd.Timedelta(days=max_back))
            df, failed = fetch_span(ch, info, lo, end, chunk)
            if not df.empty:
                df["symbol"], df["token"], df["strike"], df["opt_type"], df["src"] = r.symbol, tok, r.skey, r.opt_type, "nse_chart"
                frames.setdefault(pd.Timestamp(r.expiry_dt), []).append(df)
            if not failed:
                upd[tok] = str(end.date())
        for exp, fl in frames.items():
            out = pd.concat(fl, ignore_index=True)
            out["expiry"] = exp
            S.merge_write(out, os.path.join(root, "1m", "fno", S.safe(name), f"{exp:%Y-%m-%d}.parquet"), ["token", "ts"])
            saved += len(fl)
        for tok, d in upd.items():
            opened[tok] = d
            sf[tok] = max(d, sf.get(tok, d)) if tok in sf else d
        st.save()
        print(f"   NSE chart F&O: {gi}/{len(groups)} {name}: {len(tok2info)}/{len(rows)} chart symbols matched, "
              f"saved {sum(len(v) for v in frames.values())}  (total saved {saved:,}, not matched {unmapped:,}, "
              f"requests {ch.calls:,})", flush=True)
    st.save(force=True)


# =============================================================== probe
def probe(ch, root, m):
    print("NSE chart probe (charting.nseindia.com)\n")
    for txt, seg in (("NIFTY 50", "IDX"), ("RELIANCE", "EQ"), ("NIFTY", "FO")):
        r = ch.search(txt, seg)
        if r is None:
            print(f"  FAIL search {txt} {seg}: request failed")
            continue
        print(f"  search {txt!r} {seg}: {len(r)} results")
        if len(r):
            print("    " + r.head(6)[[c for c in ("symbol", "scripcode", "type", "description") if c in r]].to_string(index=False).replace("\n", "\n    "))
    smap = {}
    info = resolve_cash(ch, smap, "equity", "RELIANCE", "RELIANCE-EQ")
    if not info:
        print("\n  FAIL: RELIANCE not resolvable - stop here and send this output")
        return
    end = last_complete_day()
    df = ch.candles(info, *ist_bounds(end - pd.Timedelta(days=6), end))
    print(f"\n  RELIANCE 1m last week: {0 if df is None else len(df)} rows"
          + (f", {df.ts.min()} .. {df.ts.max()}" if df is not None and len(df) else ""))
    print("\n  History depth (5-day windows):")
    for label, d in (("1 month ago", end - pd.Timedelta(days=30)), ("6 months ago", end - pd.Timedelta(days=182)),
                     ("1 year ago", end - pd.Timedelta(days=365)), ("2 years ago", end - pd.Timedelta(days=730)),
                     ("3 years ago", end - pd.Timedelta(days=1095)), ("2020-06", pd.Timestamp("2020-06-15")),
                     ("2017-06", pd.Timestamp("2017-06-15")), ("2015-06", pd.Timestamp("2015-06-15"))):
        x = ch.candles(info, *ist_bounds(d, d + pd.Timedelta(days=6)))
        print(f"    {label:13s} {d.date()}: {'ERROR' if x is None else f'{len(x)} rows'}")
    print("\n  Max window per request:")
    for days in (30, 60, 100, 200):
        x = ch.candles(info, *ist_bounds(end - pd.Timedelta(days=days - 1), end))
        exp = int(days * 5 / 7 * 375 * 0.95)
        print(f"    {days:3d} days: {'ERROR' if x is None else f'{len(x):,} rows (full ~{exp:,})'}")
    p = os.path.join(root, "1m", "equity", "RELIANCE")
    if df is not None and len(df) and os.path.isdir(p):
        a = pd.concat([pd.read_parquet(os.path.join(p, f)) for f in os.listdir(p)], ignore_index=True)
        a["ts"] = S.norm_ts(a["ts"])
        best = None
        for sh in (0, -1, 1):
            b = df.assign(ts=df.ts + pd.Timedelta(minutes=sh)).merge(a[["ts", "close"]], on="ts", suffixes=("", "_a"))
            if len(b):
                ok = ((b.close - b.close_a).abs() <= 0.05).mean()
                print(f"    vs Angel RELIANCE, shift {sh:+d} min: {len(b):,} common minutes, close equal {ok:.0%}")
                best = max(best or (0, 0), (ok, sh))
        if best:
            print(f"  -> timestamps {'MATCH Angel' if best[1] == 0 and best[0] > 0.9 else 'DIFFER - send this output'}")
    else:
        print("\n  (no overlapping Angel RELIANCE data to compare timestamps)")
    live = m[(m.exch_seg == "NFO") & (m.name == "NIFTY") & (m.expiry_dt >= S.today_ist())].copy()
    if len(live):
        is_opt = live.instrumenttype.astype(str).str.startswith("OPT")
        live["opt_type"] = live.symbol.str[-2:].where(is_opt, "FUT")
        live["skey"] = [-1.0 if t == "FUT" else round(float(x), 2) for t, x in zip(live.opt_type, live.strike)]
        r = ch.search("NIFTY", "FO")
        if r is not None and len(r):
            hits = [(row["symbol"], parse_fo_symbol(row["symbol"], "NIFTY", live)) for row in r.to_dict("records")]
            ok = [(s, a) for s, a in hits if a is not None]
            print(f"\n  F&O mapping NIFTY: {len(ok)}/{len(hits)} chart symbols matched to Angel contracts")
            for s, a in ok[:3]:
                print(f"    {s} -> {a.symbol} (token {a.token})")
            for s, a in [h for h in hits if h[1] is None][:3]:
                print(f"    NOT matched: {s}")
            if ok:
                s0 = next(x for x in r.to_dict("records") if x["symbol"] == ok[0][0])
                x = ch.candles({"scripcode": s0["scripcode"], "symbol": s0["symbol"], "type": s0.get("type", "")},
                               *ist_bounds(end - pd.Timedelta(days=6), end))
                print(f"    1m data {ok[0][0]}: {'ERROR' if x is None else f'{len(x)} rows'}")
    print(f"\n  requests used: {ch.calls}")


# =============================================================== main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default=os.path.join(ROOT, "open_config.yaml"))
    ap.add_argument("--only", nargs="*", choices=["equity", "index", "fno"])
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--probe", action="store_true")
    ap.add_argument("--max-hours", type=float)
    a = ap.parse_args()
    if not hasattr(S, "first_traded_map"):
        sys.exit("Run fix_v2_6.py first (sync_all.py needs the v2.6 changes).")
    ocfg = yaml.safe_load(open(a.config))
    scfg = yaml.safe_load(open(os.path.join(ROOT, "sync_config.yaml")))
    root = scfg["data_dir"] if os.path.isabs(scfg["data_dir"]) else os.path.join(ROOT, scfg["data_dir"])
    clock = S.Clock(a.max_hours)
    ch = Chart(ocfg, clock)
    from common import load_master
    m = load_master()
    m["token"] = m.token.astype(str)
    if a.probe:
        probe(ch, root, m)
        return
    st = S.State(os.path.join(root, "state.json"))
    parts = a.only or ocfg.get("parts", ["equity", "index", "fno"])
    t0 = time.time()
    print(f"sync_open  {S.now_ist():%Y-%m-%d %H:%M}  parts={parts}  data={root}{'  DRY-RUN' if a.dry_run else ''}")
    try:
        kinds = [p for p in parts if p in ("equity", "index")]
        if kinds:
            step_cash(ch, ocfg, scfg, st, root, m, a.dry_run, kinds)
        if "fno" in parts:
            step_fno(ch, ocfg, scfg, st, root, m, a.dry_run)
    except (S.StopRun, KeyboardInterrupt) as e:
        print(f"\nStopped ({e or 'Ctrl+C'}). Progress saved - run the same command again to continue.")
    finally:
        st.save(force=True)
    print(f"\nDone in {(time.time() - t0) / 60:.1f} min, {ch.calls:,} NSE chart requests, 0 Angel requests")


if __name__ == "__main__":
    main()
