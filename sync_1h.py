"""1-HOUR BARS - stocks, indices, ALL futures and ALL option strikes/expiries (harvested before expiry).

    python sync_1h.py --dry-run
    python sync_1h.py                       # first run = history, later = only new bars
    python sync_1h.py --only cash futures   # parts: cash futures options
    python sync_1h.py --max-hours 2

Source order: NSE chart (charting.nseindia.com, 0 Angel calls) -> Angel ONE_HOUR (1 request covers ~390 days).
Options: every live contract is fetched ONCE when its expiry is within `harvest_days` (all strikes, all expiries),
         plus an expiry-day top-up for strikes near ATM. Contracts not harvested before expiry are lost
         (no free 1h source for expired contracts) - the run prints how many.
Output: data/1h/equity/SYMBOL/YYYY.parquet, data/1h/index/NAME/YYYY.parquet,
        data/1h/fno[_bfo|_mcx|_cds]/UNDERLYING/EXPIRY.parquet          state: data/h1_state.json
Needs: sync_all.py with v2.5 + v2.6 fixes, sync_open.py (optional, for NSE chart). Settings: h1_config.yaml
Never run at the same time as sync_all.py / sync_open.py (same Angel account).
"""
import argparse, os, sys, time
import pandas as pd
import yaml

import sync_all as S

try:
    import sync_open as O
except Exception:                       # NSE chart optional
    O = None

ROOT = os.path.dirname(os.path.abspath(__file__))
COLS = S.COLS
SEGDIR = {"NFO": "fno", "BFO": "fno_bfo", "MCX": "fno_mcx", "CDS": "fno_cds"}


def patch_interval():
    """Angel's candle call is hard-coded to ONE_MINUTE in sync_all -> switch the request to ONE_HOUR here."""
    from SmartApi import SmartConnect
    if getattr(SmartConnect, "_h1_patched", False):
        return
    orig = SmartConnect.getCandleData

    def one_hour(self, params):
        q = dict(params)
        q["interval"] = "ONE_HOUR"
        return orig(self, q)

    SmartConnect.getCandleData = one_hour
    SmartConnect._h1_patched = True


class Src:
    """NSE chart first, Angel as fallback. Chart is switched off for the run after repeated failures."""

    def __init__(self, cfg, scfg, clock):
        self.cfg, self.clock = cfg, clock
        self.api, self.logged = S.Angel(scfg, clock, 1), False
        cc = cfg.get("chart") or {}
        self.ch = O.Chart(cc, clock) if (O and cc.get("enabled", True)) else None
        self.chunk = int(cc.get("chunk_days", 90))
        self.stats = {"chart": 0, "angel": 0}

    def _chart(self, fn, *a):
        if self.ch is None:
            return None
        try:
            return fn(*a)
        except S.StopRun as e:
            if "chart" in str(e).lower():
                print(f"   [warn] {e} -> NSE chart off for this run, using Angel", flush=True)
                self.ch = None
                return None
            raise

    def chart_span(self, info, lo, hi):
        def go():
            frames, d = [], lo
            while d <= hi:
                e = min(hi, d + pd.Timedelta(days=self.chunk - 1))
                df = self.ch.candles(info, *O.ist_bounds(d, e), interval=60)
                if df is None:
                    return None
                if len(df):
                    frames.append(df)
                d = e + pd.Timedelta(days=1)
            return pd.concat(frames, ignore_index=True).drop_duplicates("ts") if frames else pd.DataFrame(columns=COLS)
        return self._chart(go)

    def chart_back(self, info, floor, hi, stop_empty):
        def go():
            frames, empty, e = [], 0, hi
            while e >= floor and empty < stop_empty:
                d = max(floor, e - pd.Timedelta(days=self.chunk - 1))
                df = self.ch.candles(info, *O.ist_bounds(d, e), interval=60)
                if df is None:
                    return None
                if df.empty:
                    empty += 1
                else:
                    empty = 0
                    frames.append(df)
                e = d - pd.Timedelta(days=1)
            return pd.concat(frames, ignore_index=True).drop_duplicates("ts") if frames else pd.DataFrame(columns=COLS)
        return self._chart(go)

    def angel(self, exch, tok, lo, hi, label, backward_stop=None):
        if not self.logged:
            self.api.ensure_login()
            self.logged = True
        df, failed = S.fetch_range(self.api, exch, tok, lo, hi, label, backward_stop=backward_stop)
        self.stats["angel"] += 1
        return df, failed


def day(ts_series):
    return ts_series.dt.tz_localize(None).dt.normalize() if getattr(ts_series.dt, "tz", None) is not None else ts_series.dt.normalize()


# =============================================================== cash: stocks + indices
def step_cash(src, cfg, scfg, st, root, m, dry):
    cc = cfg.get("cash") or {}
    if not cc.get("enabled", True):
        return
    s, smap = st.sec("cash"), st.sec("chart_map")
    ucfg = {"intraday": {**scfg["intraday"], "equity_universe": cc.get("equity_universe", "fno"),
                         "indices": cc.get("indices", "all")}}
    eq, idx = S.universe_static(m, ucfg)
    jobs = [("equity", str(r.token), r.name, r.symbol) for r in eq.itertuples()] + \
           [("index", str(r.token), r.symbol, r.symbol) for r in idx.itertuples()]
    end = S.last_session_day()
    floor = pd.Timestamp(cc.get("floor_date", "2016-01-01"))
    angel_start = pd.Timestamp(cc.get("angel_history_start", "2016-10-01"))
    todo = [j for j in jobs if s.get(f"NSE:{j[1]}", {}).get("last", "") < str(end.date())]
    print(f"   1h cash: {len(jobs):,} symbols, {len(todo):,} to update (up to {end.date()})", flush=True)
    if dry:
        return
    for i, (seg, tok, name, sym) in enumerate(todo, 1):
        key = f"NSE:{tok}"
        rec = dict(s.get(key, {}))
        info = None
        if src.ch is not None:
            info = src._chart(O.resolve_cash, src.ch, smap, seg, name, sym)
        failed = False
        if rec.get("back_done"):
            lo = pd.Timestamp(rec["last"])
            df = src.chart_span(info, lo, end) if info else None
            if df is not None and len(df):
                src.stats["chart"] += 1
                df["src"] = "nse_chart"
            else:
                df, failed = src.angel("NSE", tok, lo, end, sym)
                df["src"] = "angel"
        else:
            df = src.chart_back(info, floor, end, int(cc.get("stop_after_empty_chunks", 3))) if info else None
            parts = []
            older_hi = end
            if df is not None and len(df):
                src.stats["chart"] += 1
                parts.append(df.assign(src="nse_chart"))
                older_hi = day(df.ts).min() - pd.Timedelta(days=1)
            if cc.get("angel_backfill", True) and older_hi >= floor and older_hi > angel_start:
                a, failed = src.angel("NSE", tok, floor, older_hi, sym, backward_stop=2)
                if len(a):
                    parts.append(a.assign(src="angel"))
            df = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=COLS + ["src"])
        if len(df):
            df["symbol"] = sym
            for yr, g in df.groupby(df.ts.dt.year):
                S.merge_write(g, os.path.join(root, "1h", seg, S.safe(name), f"{yr}.parquet"), ["ts"])
            last = str(min(day(df.ts).max(), end).date())
            rec["first"] = min(str(day(df.ts).min().date()), rec.get("first", "9999"))
            if not failed:
                rec["last"] = max(last, rec.get("last", ""))
                rec["back_done"] = True
        elif not failed:
            rec["last"], rec["back_done"] = str(end.date()), True
        s[key] = rec
        st.save()
        if i % 25 == 0 or i == len(todo):
            print(f"   1h cash: {i:,}/{len(todo):,} ({sym})  chart {src.stats['chart']:,}, angel {src.stats['angel']:,}", flush=True)
    st.save(force=True)


# =============================================================== F&O helpers
def live_contracts(m, exchanges, today):
    df = m[m.exch_seg.isin(exchanges) & (m.expiry_dt >= today)].copy()
    it = df.instrumenttype.astype(str)
    df = df[it.str.startswith("FUT") | it.str.startswith("OPT")].copy()
    is_opt = df.instrumenttype.astype(str).str.startswith("OPT")
    df["opt_type"] = df.symbol.str[-2:].where(is_opt, "FUT")
    df["skey"] = [-1.0 if t == "FUT" else round(float(x), 2) for t, x in zip(df.opt_type, df.strike)]
    df["token"] = df.token.astype(str)
    return df


class ChartFO:
    """per-run cache: underlying -> {angel token: chart info} (NFO only)"""

    def __init__(self, src, live):
        self.src, self.live, self.cache = src, live, {}

    def info(self, name, tok):
        if self.src.ch is None:
            return None
        if name not in self.cache:
            res = self.src._chart(self.src.ch.search, name, "FO")
            allu = self.live[(self.live.exch_seg == "NFO") & (self.live.name == name)]
            mp = {}
            if res is not None and len(res):
                for r in res.to_dict("records"):
                    a = O.parse_fo_symbol(r.get("symbol", ""), name, allu)
                    if a is not None:
                        mp[str(a.token)] = {"scripcode": str(r["scripcode"]), "symbol": r["symbol"], "type": r.get("type", "")}
            self.cache[name] = mp
        return self.cache[name].get(str(tok))


class Writer:
    """collect bars per (exchange, underlying, expiry); write + commit state together (no state without data)."""

    def __init__(self, root, state_sec, st):
        self.root, self.sec, self.st, self.buf, self.upd, self.n = root, state_sec, st, {}, {}, 0

    def add(self, r, df, key, done_day):
        if len(df):
            df = df.copy()
            df["symbol"], df["token"], df["strike"], df["opt_type"] = r.symbol, str(r.token), r.skey, r.opt_type
            self.buf.setdefault((r.exch_seg, r.name, pd.Timestamp(r.expiry_dt)), []).append(df)
        self.upd[key] = done_day
        self.n += 1
        if self.n >= 150:
            self.flush()

    def flush(self):
        for (exch, name, exp), frames in self.buf.items():
            out = pd.concat(frames, ignore_index=True)
            out["expiry"] = exp
            S.merge_write(out, os.path.join(self.root, "1h", SEGDIR.get(exch, "fno_" + exch.lower()), S.safe(name),
                                            f"{exp:%Y-%m-%d}.parquet"), ["token", "ts"])
        self.sec.update(self.upd)
        self.buf, self.upd, self.n = {}, {}, 0
        self.st.save(force=True)


def fetch_contract(src, chfo, r, lo, end):
    info = chfo.info(r.name, r.token) if r.exch_seg == "NFO" else None
    if info:
        df = src.chart_span(info, lo, end)
        if df is not None and len(df):
            src.stats["chart"] += 1
            return df.assign(src="nse_chart"), False
    df, failed = src.angel(r.exch_seg, r.token, lo, end, r.symbol)
    return df.assign(src="angel"), failed


def ref_prices(src, root, live, today):
    px = dict(S.eod_underlying_price(root, today))
    other = live[(live.exch_seg != "NFO") & (live.opt_type == "FUT")].sort_values("expiry_dt").drop_duplicates(["exch_seg", "name"])
    try:
        if len(other):
            src.api.ensure_login()
            src.logged = True
            for exch, g in other.groupby("exch_seg"):
                lt = src.api.ltp({exch: list(g.token)})
                px.update({n: lt[t] for n, t in zip(g.name, g.token) if t in lt})
    except Exception as e:
        print(f"   [warn] reference prices: {str(e)[:100]}")
    return px


# =============================================================== futures
def step_futures(src, cfg, st, root, m, dry, first_traded):
    fc = cfg.get("futures") or {}
    if not fc.get("enabled", True):
        return
    s = st.sec("fut")
    end, today = S.last_session_day(), S.today_ist()
    live = live_contracts(m, fc.get("exchanges", ["NFO", "BFO", "MCX", "CDS"]), today)
    fut = live[live.opt_type == "FUT"]
    todo = [r for r in fut.itertuples() if s.get(f"{r.exch_seg}:{r.token}", "") < str(end.date())]
    print(f"   1h futures: {len(fut):,} live, {len(todo):,} to update", flush=True)
    if dry:
        return
    chfo, w = ChartFO(src, live), Writer(root, s, st)
    try:
        for i, r in enumerate(todo, 1):
            key = f"{r.exch_seg}:{r.token}"
            if s.get(key):
                lo = pd.Timestamp(s[key])
            else:
                ft = first_traded.get((r.name, pd.Timestamp(r.expiry_dt).normalize(), r.skey, r.opt_type))
                lo = max(ft, end - pd.Timedelta(days=389)) if ft is not None else end - pd.Timedelta(days=389)
            df, failed = fetch_contract(src, chfo, r, lo, end)
            if failed:
                continue
            w.add(r, df, key, str(end.date()))
            if i % 100 == 0 or i == len(todo):
                print(f"   1h futures: {i:,}/{len(todo):,}  chart {src.stats['chart']:,}, angel {src.stats['angel']:,}", flush=True)
    finally:
        w.flush()


# =============================================================== options (harvest before expiry)
def step_options(src, cfg, st, root, m, dry, first_traded):
    oc = cfg.get("options") or {}
    if not oc.get("enabled", True):
        return
    s = st.sec("opt")
    end, today = S.last_session_day(), S.today_ist()
    live = live_contracts(m, oc.get("exchanges", ["NFO", "BFO"]), today)
    opt = live[live.opt_type != "FUT"].copy()
    horizon = today + pd.Timedelta(days=int(oc.get("harvest_days", 7)))
    cand = opt[opt.expiry_dt.dt.normalize() <= horizon].copy()
    px = ref_prices(src, root, live, today) if not dry else dict(S.eod_underlying_price(root, today))
    cand["dist"] = [abs(k - px[n]) / px[n] if n in px and px[n] else 9.0 for k, n in zip(cand.strike, cand.name)]
    topk = int(oc.get("topup_strikes_each_side", 20))

    def needs(r):
        key = f"{r.exch_seg}:{r.token}"
        got = s.get(key, "")
        if not got:
            return "new"
        exp = pd.Timestamp(r.expiry_dt).normalize()
        if topk and exp <= end and got < str(end.date()) and r.rank_atm <= topk:
            return "topup"
        return None

    cand = cand.sort_values(["expiry_dt", "name", "dist"])
    cand["rank_atm"] = cand.groupby(["exch_seg", "name", "expiry_dt", "opt_type"]).dist.rank(method="first")
    cand["need"] = [needs(r) for r in cand.itertuples()]
    todo = cand[cand.need.notna()]
    budget = int(oc.get("max_contracts_per_run", 4000))
    print(f"   1h options: {len(opt):,} live, {len(cand):,} expire within {oc.get('harvest_days', 7)} days, "
          f"{(todo.need == 'new').sum():,} to harvest + {(todo.need == 'topup').sum():,} expiry-day top-ups "
          f"(budget {budget:,}/run)", flush=True)
    if dry:
        return
    chfo, w = ChartFO(src, live), Writer(root, s, st)
    done = 0
    try:
        for r in todo.head(budget).itertuples():
            key = f"{r.exch_seg}:{r.token}"
            if r.need == "topup":
                lo = pd.Timestamp(s[key])
            else:
                ft = first_traded.get((r.name, pd.Timestamp(r.expiry_dt).normalize(), r.skey, r.opt_type))
                lo = max(ft, end - pd.Timedelta(days=389)) if ft is not None else end - pd.Timedelta(days=389)
            df, failed = fetch_contract(src, chfo, r, lo, end)
            if failed:
                continue
            w.add(r, df, key, str(end.date()))
            done += 1
            if done % 200 == 0:
                print(f"   1h options: {done:,}/{min(len(todo), budget):,}  chart {src.stats['chart']:,}, "
                      f"angel {src.stats['angel']:,}", flush=True)
    finally:
        w.flush()
        last = cand[(cand.expiry_dt.dt.normalize() <= today) & ~cand.apply(lambda r: f"{r.exch_seg}:{r.token}" in s, axis=1)]
        if len(last):
            print(f"   [warn] {len(last):,} options expire today and were NOT harvested - their 1h history will be lost. "
                  f"Raise max_contracts_per_run / harvest_days or run longer.", flush=True)
        print(f"   1h options: {done:,} contracts saved this run", flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default=os.path.join(ROOT, "h1_config.yaml"))
    ap.add_argument("--only", nargs="*", choices=["cash", "futures", "options"])
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--max-hours", type=float)
    a = ap.parse_args()
    if not hasattr(S, "first_traded_map") or not hasattr(S, "last_session_day"):
        sys.exit("sync_all.py needs the v2.6 fix first:  python fix_v2_6.py")
    cfg = yaml.safe_load(open(a.config))
    scfg = yaml.safe_load(open(os.path.join(ROOT, "sync_config.yaml")))
    root = scfg["data_dir"] if os.path.isabs(scfg["data_dir"]) else os.path.join(ROOT, scfg["data_dir"])
    os.makedirs(root, exist_ok=True)
    S.CHUNK_DAYS = 390                           # ONE_HOUR: ~400 days per Angel request
    patch_interval()
    clock = S.Clock(a.max_hours)
    src = Src(cfg, scfg, clock)
    from common import load_master
    m = load_master()
    m["token"] = m.token.astype(str)
    st = S.State(os.path.join(root, "h1_state.json"))
    parts = a.only or ["cash", "futures", "options"]
    t0 = time.time()
    print(f"sync_1h  {S.now_ist():%Y-%m-%d %H:%M}  parts={parts}  chart={'on' if src.ch else 'off'}"
          f"{'  DRY-RUN' if a.dry_run else ''}")
    first_traded = S.first_traded_map(root) if ({"futures", "options"} & set(parts)) else {}
    try:
        if "cash" in parts:
            step_cash(src, cfg, scfg, st, root, m, a.dry_run)
        if "futures" in parts:
            step_futures(src, cfg, st, root, m, a.dry_run, first_traded)
        if "options" in parts:
            step_options(src, cfg, st, root, m, a.dry_run, first_traded)
    except (S.StopRun, KeyboardInterrupt) as e:
        print(f"\nStopped ({getattr(src.api, 'stop_reason', '') or e or 'Ctrl+C'}). Progress saved - run again to continue.")
    finally:
        st.save(force=True)
    print(f"\nDone in {(time.time() - t0) / 60:.1f} min | NSE chart fetches {src.stats['chart']:,}, "
          f"Angel fetches {src.stats['angel']:,} ({getattr(src.api, 'calls', 0):,} requests)")


if __name__ == "__main__":
    main()
