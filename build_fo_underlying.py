"""F&O UNDERLYING PRICE + LOT SIZE for every day since 2000 - offline, no downloads, no Angel calls.

    python build_fo_underlying.py              # process new days (first run = all history)
    python build_fo_underlying.py --rebuild    # recompute everything
    python build_fo_underlying.py --report     # coverage / accuracy summary only
    python build_fo_underlying.py --install    # add to run_evening.bat + check_coverage.py (once)

Inputs (already downloaded by  python sync_all.py --steps eod):
    data/eod/fo/YYYY/*.parquet      NSE F&O bhavcopy (all contracts incl. expired)
    data/eod/cm/YYYY/*.parquet      NSE equity bhavcopy  (stock close = underlying)
    data/eod/index/YYYY/*.parquet   NSE index close file (index close = underlying)

Outputs (data/extra/derived/):
    fo_underlying_lot/YYYY.parquet  one row per date + underlying:
        underlying_price, underlying_source (bhavcopy | equity_close | index_close | near_future),
        near_future_close, basis_pct, lot_size (nearest expiry), lot_source
    fo_lot_by_expiry/YYYY.parquet   one row per date + underlying + expiry: lot_size, lot_source, checks
    fo_lot_changes.parquet          every lot-size change detected (symbol, expiry, old -> new, first date)

Lot size, how:
    Jul-2024 onward: taken from the bhavcopy (exact)                      lot_source = bhavcopy
    before        : open interest is always a whole number of lots, so the greatest common divisor of all
                    OI / change-in-OI values of one contract series = lot size. Verified against
                    traded value / (contracts x price) of the futures:          oi_gcd_verified
                    gcd was k x lot (rare) -> divided by k:                        oi_gcd_divided
                    gcd not usable -> traded-value estimate (+-2%):                value_estimate
                    estimate replaced by the identical verified lot on both sides: filled_from_neighbours
                    gcd only, no futures traded to verify:                         oi_gcd_unverified

Use in Python:
    from build_fo_underlying import fo_with_underlying
    df = fo_with_underlying("2010-01-01", "2010-03-31")   # bhavcopy rows + underlying_price + lot_size
"""
import argparse, json, os, re, sys, time
import numpy as np
import pandas as pd

ROOT = os.path.dirname(os.path.abspath(__file__))
VERSION = "fo_underlying v1.0"

INDEX_NAMES = {   # F&O symbol -> normalised index names (current first, older NSE names after)
    "NIFTY": ["nifty50", "nifty"], "MINIFTY": ["nifty50", "nifty"],
    "BANKNIFTY": ["niftybank", "banknifty", "bank"],
    "FINNIFTY": ["niftyfinancialservices", "niftyfinservice", "niftyfinance", "finance"],
    "MIDCPNIFTY": ["niftymidcapselect", "midcapselect"],
    "NIFTYNXT50": ["niftynext50", "niftyjunior", "junior"], "JUNIOR": ["niftynext50", "niftyjunior", "junior"],
    "NIFTYIT": ["niftyit", "it"], "CNXIT": ["niftyit", "it"],
    "NFTYMCAP50": ["niftymidcap50", "midcap50"], "NIFTYMCAP50": ["niftymidcap50", "midcap50"],
    "CNX100": ["nifty100", "100"], "NIFTY100": ["nifty100", "100"],
    "CNXINFRA": ["niftyinfrastructure", "infrastructure", "infra"],
    "CNXPSE": ["niftypse", "pse"], "NIFTYPSE": ["niftypse", "pse"],
    "INDIAVIX": ["indiavix", "vix"], "NIFTYINFRA": ["niftyinfrastructure", "infrastructure"],
}


# =============================================================== small helpers
def data_dir():
    try:
        import yaml
        c = yaml.safe_load(open(os.path.join(ROOT, "sync_config.yaml")))
        d = c.get("data_dir", "data")
    except Exception:
        d = "data"
    return d if os.path.isabs(d) else os.path.join(ROOT, d)


def norm_index(s):
    s = str(s).lower().replace("s&p", "")
    s = re.sub(r"\b(cnx|index|nse)\b", "", s)
    return re.sub(r"[^a-z0-9]", "", s)


def day_files(base, kind):
    d = os.path.join(base, "eod", kind)
    out = {}
    if os.path.isdir(d):
        for y in os.listdir(d):
            yd = os.path.join(d, y)
            if os.path.isdir(yd):
                for f in os.listdir(yd):
                    if f.endswith(".parquet") and re.fullmatch(r"\d{8}\.parquet", f):
                        out[f[:8]] = os.path.join(yd, f)
    return out


def num(s):
    return pd.to_numeric(s, errors="coerce")


def atomic(df, path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    df.to_parquet(tmp, index=False, compression="zstd")
    os.replace(tmp, path)


# =============================================================== lot size per (symbol, expiry) for one day
def gcd_by_group(keys, values):
    """keys: DataFrame of group columns, values: positive int64 -> DataFrame(keys..., gcd, n)"""
    k = keys.copy()
    k["_v"] = values
    k = k.sort_values(list(keys.columns), kind="mergesort").reset_index(drop=True)
    grp = k.groupby(list(keys.columns), sort=False)
    starts = grp.indices
    first = np.array(sorted(i[0] for i in starts.values()))
    g = np.gcd.reduceat(k["_v"].to_numpy(dtype=np.int64), first)
    out = k.iloc[first][list(keys.columns)].reset_index(drop=True)
    out["gcd"] = g
    out["n_oi_values"] = np.diff(np.append(first, len(k)))
    return out


def lots_for_day(fo):
    """fo: one day's bhavcopy (normalised by sync_all). -> per (symbol, expiry) lot."""
    f = fo.copy()
    f["expiry"] = pd.to_datetime(f["expiry"]).dt.normalize()
    is_fut = f.instrument.astype(str).str.startswith("FUT")
    udiff = "lot_size" in f.columns and num(f["lot_size"]).gt(0).any()
    keys = ["symbol", "expiry"]
    res = f[keys].drop_duplicates().reset_index(drop=True)

    # 1) exact from bhavcopy (UDiFF)
    if udiff:
        b = f.assign(_l=num(f["lot_size"])).dropna(subset=["_l"])
        b = b[b._l > 0].groupby(keys)._l.median().rename("lot_bhavcopy").reset_index()
        res = res.merge(b, on=keys, how="left")
    else:
        res["lot_bhavcopy"] = np.nan

    # 2) gcd of OI and change in OI (each is a whole number of lots)
    vals = []
    for col in ("oi", "oi_change"):
        if col in f:
            v = num(f[col]).abs()
            ok = v.notna() & (v > 0) & (v < 9e15) & (v == v.round())
            vals.append(pd.DataFrame({"symbol": f.symbol[ok], "expiry": f.expiry[ok], "v": v[ok].astype("int64")}))
    if vals and sum(len(x) for x in vals):
        v = pd.concat(vals, ignore_index=True)
        g = gcd_by_group(v[keys], v["v"].to_numpy())
        res = res.merge(g, on=keys, how="left")
    else:
        res["gcd"], res["n_oi_values"] = np.nan, 0

    # 3) traded value / (contracts x typical price) of futures
    fut = f[is_fut].copy()
    if len(fut) and not udiff:
        vol, val = num(fut["volume"]), num(fut["value"]) * 1e5          # legacy: value in lakhs
        px = (num(fut["high"]) + num(fut["low"]) + num(fut["close"])) / 3
        px = px.where(px > 0, num(fut.get("settle", fut["close"])))
        est = val / (vol * px)
        ok = (vol > 0) & (px > 0) & est.notna() & (est > 0)
        e = pd.DataFrame({"symbol": fut.symbol[ok], "expiry": fut.expiry[ok], "est": est[ok], "w": vol[ok]})
        res = res.merge(e.groupby(keys).est.median().rename("lot_value_est").reset_index(), on=keys, how="left")
        day_est = ((e.est * e.w).groupby(e.symbol).sum() / e.w.groupby(e.symbol).sum()) if len(e) else pd.Series(dtype=float)
        res["lot_value_est_symbol"] = res.symbol.map(day_est)
    else:
        res["lot_value_est"] = np.nan
        res["lot_value_est_symbol"] = np.nan

    # decide
    ref = res.lot_value_est.fillna(res.lot_value_est_symbol)
    g = res.gcd
    lot = pd.Series(np.nan, index=res.index)
    src = pd.Series("", index=res.index, dtype=object)

    has_b = res.lot_bhavcopy.notna()
    lot[has_b], src[has_b] = res.lot_bhavcopy[has_b], "bhavcopy"

    rest = ~has_b
    ratio = g / ref
    ok_v = rest & g.notna() & ref.notna() & ((ratio - 1).abs() < 0.08)
    lot[ok_v], src[ok_v] = g[ok_v], "oi_gcd_verified"

    k = ratio.round()
    ok_k = rest & ~ok_v & g.notna() & ref.notna() & (k >= 2) & ((ratio - k).abs() / k < 0.04) & (g % k.fillna(1) == 0)
    lot[ok_k], src[ok_k] = g[ok_k] / k[ok_k], "oi_gcd_divided"

    est_only = rest & ~ok_v & ~ok_k & ref.notna()
    lot[est_only], src[est_only] = ref[est_only].round(), "value_estimate"

    g_only = rest & ~ok_v & ~ok_k & ~est_only & g.notna() & (res.n_oi_values >= 3)
    lot[g_only], src[g_only] = g[g_only], "oi_gcd_unverified"

    res["lot_size"], res["lot_source"] = lot, src
    # quality check on UDiFF days: does the gcd method agree with NSE's own lot size?
    res["check_gcd_equals_bhavcopy"] = np.where(has_b & g.notna(), (g == res.lot_bhavcopy), None)
    return res


# =============================================================== underlying price for one day
def index_close_map(idx_df):
    if idx_df is None or idx_df.empty:
        return {}
    name_c = next((c for c in idx_df.columns if "index_name" in c or c in ("indexname", "index")), None)
    close_c = next((c for c in idx_df.columns if "clos" in c), None)
    if not name_c or not close_c:
        return {}
    v = num(idx_df[close_c])
    return {norm_index(n): x for n, x in zip(idx_df[name_c], v) if pd.notna(x) and x > 0}


def underlying_for_day(fo, cm, idx_map):
    f = fo.copy()
    f["expiry"] = pd.to_datetime(f["expiry"]).dt.normalize()
    syms = f.groupby("symbol").instrument.first().astype(str)
    out = pd.DataFrame({"symbol": syms.index, "is_index": syms.str.contains("IDX").to_numpy()})

    fut = f[f.instrument.astype(str).str.startswith("FUT")].copy()
    fut["_c"] = num(fut["close"]).where(num(fut["close"]) > 0, num(fut.get("settle", fut["close"])))
    fut = fut[fut._c > 0].sort_values("expiry")
    near = fut.groupby("symbol").agg(near_future_close=("_c", "first"), near_expiry=("expiry", "first"))
    out = out.join(near, on="symbol")

    px = pd.Series(np.nan, index=out.index)
    src = pd.Series("", index=out.index, dtype=object)

    if "underlying_price" in f.columns:
        u = f.assign(_u=num(f.underlying_price))
        u = u[u._u > 0].groupby("symbol")._u.median()
        m = out.symbol.map(u)
        hit = m.notna()
        px[hit], src[hit] = m[hit], "bhavcopy"

    if cm is not None and not cm.empty and "close" in cm:
        c = cm.copy()
        if "series" in c:
            c["_rank"] = c.series.astype(str).str.strip().map({"EQ": 0, "BE": 1, "BZ": 2}).fillna(9)
            c = c[c._rank < 9].sort_values("_rank")
        c = c.assign(_c=num(c["close"]))
        c = c[c._c > 0].drop_duplicates("symbol")
        m = out.symbol.map(c.set_index("symbol")._c)
        hit = px.isna() & ~out.is_index & m.notna()
        px[hit], src[hit] = m[hit], "equity_close"

    if idx_map:
        def idx_px(sym):
            for n in INDEX_NAMES.get(sym, [norm_index(sym)]):
                if n in idx_map:
                    return idx_map[n]
            return np.nan
        m = out.symbol.map(idx_px)
        hit = px.isna() & out.is_index & m.notna()
        px[hit], src[hit] = m[hit], "index_close"

    fb = px.isna() & out.near_future_close.notna()
    px[fb], src[fb] = out.near_future_close[fb], "near_future"

    out["underlying_price"], out["underlying_source"] = px.round(4), src
    out["basis_pct"] = ((out.near_future_close / out.underlying_price - 1) * 100).round(3) \
        .where(out.underlying_source.ne("near_future"))
    # a 'stock' far from its own future usually means a symbol clash / special series -> distrust
    bad = (out.basis_pct.abs() > 25) & out.underlying_source.eq("equity_close")
    out.loc[bad, ["underlying_price", "underlying_source"]] = [np.nan, ""]
    fb2 = bad & out.near_future_close.notna()
    out.loc[fb2, "underlying_price"] = out.near_future_close[fb2]
    out.loc[fb2, "underlying_source"] = "near_future"
    out.loc[out.underlying_source.isin(["near_future", ""]), "basis_pct"] = np.nan
    return out


# =============================================================== one day
def process_day(day, fo_path, cm_path, idx_path):
    fo = pd.read_parquet(fo_path)
    if fo.empty or "symbol" not in fo:
        return None, None
    fo["symbol"] = fo.symbol.astype(str).str.strip()
    cm = pd.read_parquet(cm_path) if cm_path else None
    if cm is not None and "symbol" in cm:
        cm["symbol"] = cm.symbol.astype(str).str.strip()
    idx_map = index_close_map(pd.read_parquet(idx_path)) if idx_path else {}
    lots = lots_for_day(fo)
    und = underlying_for_day(fo, cm, idx_map)
    d = pd.Timestamp(day)
    lots.insert(0, "date", d)
    und.insert(0, "date", d)
    near_lot = lots.sort_values("expiry").drop_duplicates("symbol")[["symbol", "lot_size", "lot_source"]]
    und = und.merge(near_lot, on="symbol", how="left")
    fmt = str(fo["src_format"].iloc[0]) if "src_format" in fo else ""
    und["src_format"] = lots["src_format"] = fmt
    return und, lots


def fill_from_neighbours(lots):
    """value_estimate / unverified rows between two identical verified lots of the same series -> that lot."""
    if lots.empty:
        return lots
    lots = lots.sort_values(["symbol", "expiry", "date"]).reset_index(drop=True)
    good = lots.lot_source.isin(["bhavcopy", "oi_gcd_verified", "oi_gcd_divided"])
    v = lots.lot_size.where(good)
    grp = lots.groupby(["symbol", "expiry"], sort=False)
    prev = v.groupby([lots.symbol, lots.expiry]).ffill()
    nxt = v.groupby([lots.symbol, lots.expiry]).bfill()
    weak = lots.lot_source.isin(["value_estimate", "oi_gcd_unverified"])
    close = (lots.lot_size / prev - 1).abs() < 0.05
    fix = weak & prev.notna() & (prev == nxt) & (close | lots.lot_size.isna())
    lots.loc[fix, "lot_size"] = prev[fix]
    lots.loc[fix, "lot_source"] = "filled_from_neighbours"
    del grp
    return lots


def lot_changes(base_out):
    d = os.path.join(base_out, "fo_lot_by_expiry")
    if not os.path.isdir(d):
        return pd.DataFrame()
    cols = ["date", "symbol", "expiry", "lot_size", "lot_source"]
    L = pd.concat([pd.read_parquet(os.path.join(d, f), columns=cols) for f in sorted(os.listdir(d))], ignore_index=True)
    L = L[L.lot_source.isin(["bhavcopy", "oi_gcd_verified", "oi_gcd_divided", "filled_from_neighbours"])]
    L = L.sort_values(["symbol", "date", "expiry"]).drop_duplicates(["symbol", "date"])   # nearest expiry per day
    L["prev"] = L.groupby("symbol").lot_size.shift()
    ch = L[L.prev.notna() & (L.lot_size != L.prev)]
    return ch.rename(columns={"prev": "old_lot", "lot_size": "new_lot", "date": "first_date"})[
        ["symbol", "first_date", "expiry", "old_lot", "new_lot", "lot_source"]]


# =============================================================== run
def run(rebuild=False):
    base = data_dir()
    out = os.path.join(base, "extra", "derived")
    fo_files, cm_files, idx_files = day_files(base, "fo"), day_files(base, "cm"), day_files(base, "index")
    if not fo_files:
        sys.exit(f"No F&O bhavcopy files under {base}\\eod\\fo - run:  python sync_all.py --steps eod")
    state_p = os.path.join(out, "fo_underlying_state.json")
    state = {} if rebuild or not os.path.exists(state_p) else json.load(open(state_p))
    if state.get("version") != VERSION:
        state = {"version": VERSION, "done": {}}
    done = state["done"]
    todo = sorted(d for d in fo_files if done.get(d) != os.path.getmtime(fo_files[d]))
    print(f"{VERSION}  data={base}")
    print(f"F&O days available {len(fo_files):,} | equity days {len(cm_files):,} | index days {len(idx_files):,}")
    print(f"days to process: {len(todo):,}{' (rebuild)' if rebuild else ''}")
    if not todo:
        return report(out)
    t0 = time.time()
    by_year = {}
    for d in todo:
        by_year.setdefault(d[:4], []).append(d)
    for yr, days in sorted(by_year.items()):
        U, L, n_err = [], [], 0
        for d in days:
            try:
                u, l = process_day(d, fo_files[d], cm_files.get(d), idx_files.get(d))
            except Exception as e:
                n_err += 1
                if n_err <= 3:
                    print(f"   [warn] {d}: {type(e).__name__}: {str(e)[:120]}")
                continue
            if u is not None:
                U.append(u)
                L.append(l)
        if not U:
            continue
        up = os.path.join(out, "fo_underlying_lot", f"{yr}.parquet")
        lp = os.path.join(out, "fo_lot_by_expiry", f"{yr}.parquet")
        u_new, l_new = pd.concat(U, ignore_index=True), pd.concat(L, ignore_index=True)
        if os.path.exists(up) and not rebuild:
            u_new = pd.concat([pd.read_parquet(up), u_new]).drop_duplicates(["date", "symbol"], keep="last")
        if os.path.exists(lp) and not rebuild:
            l_new = pd.concat([pd.read_parquet(lp), l_new]).drop_duplicates(["date", "symbol", "expiry"], keep="last")
        l_new = fill_from_neighbours(l_new)
        near = l_new.sort_values("expiry").drop_duplicates(["date", "symbol"])[["date", "symbol", "lot_size", "lot_source"]]
        u_new = u_new.drop(columns=["lot_size", "lot_source"]).merge(near, on=["date", "symbol"], how="left")
        atomic(u_new.sort_values(["date", "symbol"]), up)
        atomic(l_new.sort_values(["date", "symbol", "expiry"]), lp)
        for d in days:
            done[d] = os.path.getmtime(fo_files[d])
        os.makedirs(out, exist_ok=True)
        json.dump(state, open(state_p, "w"))
        print(f"   {yr}: {len(days)} days, {u_new.symbol.nunique():,} underlyings, "
              f"{(time.time() - t0) / 60:.1f} min" + (f", {n_err} days failed" if n_err else ""), flush=True)
    ch = lot_changes(out)
    if len(ch):
        atomic(ch, os.path.join(out, "fo_lot_changes.parquet"))
    report(out)


def report(out):
    d1, d2 = os.path.join(out, "fo_underlying_lot"), os.path.join(out, "fo_lot_by_expiry")
    if not os.path.isdir(d1):
        print("nothing built yet")
        return
    U = pd.concat([pd.read_parquet(os.path.join(d1, f)) for f in sorted(os.listdir(d1))], ignore_index=True)
    L = pd.concat([pd.read_parquet(os.path.join(d2, f), columns=["date", "lot_source", "check_gcd_equals_bhavcopy", "src_format"])
                   for f in sorted(os.listdir(d2))], ignore_index=True)
    print(f"\nREPORT  {U.date.min().date()} .. {U.date.max().date()}  ({U.date.nunique():,} days, "
          f"{U.symbol.nunique():,} underlyings, {len(U):,} rows)")
    print("\nUnderlying price source (% of rows):")
    s = U.underlying_source.replace("", "MISSING").value_counts(normalize=True).mul(100).round(1)
    for k, v in s.items():
        print(f"   {k:20s} {v:5.1f}%")
    b = U.basis_pct.dropna()
    if len(b):
        print(f"   check: near future vs underlying, median |basis| {b.abs().median():.2f}%  "
              f"(> 5%: {(b.abs() > 5).mean() * 100:.2f}% of rows)")
    print("\nLot size source (per symbol + expiry + day):")
    s = L.lot_source.replace("", "MISSING").value_counts(normalize=True).mul(100).round(1)
    for k, v in s.items():
        print(f"   {k:25s} {v:5.1f}%")
    c = L.check_gcd_equals_bhavcopy.dropna()
    if len(c):
        print(f"   method check on Jul-2024+ days: OI-gcd equals NSE lot size in {c.astype(bool).mean() * 100:.1f}% "
              f"of {len(c):,} series")
    p = os.path.join(out, "fo_lot_changes.parquet")
    if os.path.exists(p):
        print(f"\nLot size changes detected: {len(pd.read_parquet(p)):,}  -> {p}")
    print(f"\nOutputs: {d1}\n         {d2}")


# =============================================================== helper for analysis
def fo_with_underlying(start, end, base=None):
    """NSE F&O bhavcopy rows between dates + underlying_price, underlying_source, lot_size, lot_source."""
    base = base or data_dir()
    rows = []
    for d in pd.bdate_range(start, end):
        p = os.path.join(base, "eod", "fo", str(d.year), f"{d:%Y%m%d}.parquet")
        if os.path.exists(p):
            rows.append(pd.read_parquet(p))
    if not rows:
        return pd.DataFrame()
    fo = pd.concat(rows, ignore_index=True)
    fo["date"] = pd.to_datetime(fo["date"])
    fo["expiry"] = pd.to_datetime(fo["expiry"]).dt.normalize()
    out = os.path.join(base, "extra", "derived")
    yrs = range(pd.Timestamp(start).year, pd.Timestamp(end).year + 1)
    U = [pd.read_parquet(p) for y in yrs if os.path.exists(p := os.path.join(out, "fo_underlying_lot", f"{y}.parquet"))]
    L = [pd.read_parquet(p, columns=["date", "symbol", "expiry", "lot_size", "lot_source"])
         for y in yrs if os.path.exists(p := os.path.join(out, "fo_lot_by_expiry", f"{y}.parquet"))]
    drop = [c for c in ("underlying_price", "lot_size") if c in fo]
    fo = fo.drop(columns=drop)
    if U:
        u = pd.concat(U)[["date", "symbol", "underlying_price", "underlying_source"]]
        fo = fo.merge(u, on=["date", "symbol"], how="left")
    if L:
        fo = fo.merge(pd.concat(L), on=["date", "symbol", "expiry"], how="left")
    return fo


# =============================================================== install
def install():
    msgs = []
    bat = os.path.join(ROOT, "run_evening.bat")
    line = "python build_fo_underlying.py >> logs\\evening_%D%.log 2>&1"
    if os.path.exists(bat):
        t = open(bat, encoding="utf-8").read()
        if "build_fo_underlying" in t:
            msgs.append("run_evening.bat: already installed")
        else:
            lines = t.splitlines()
            pos = next((i for i, l in enumerate(lines) if l.strip().startswith("python sync_all.py")), None)
            if pos is None:
                lines.append(line)
            else:
                lines.insert(pos + 1, line)
            open(bat + ".bak_fo", "w", encoding="utf-8").write(t)
            open(bat, "w", encoding="utf-8").write("\n".join(lines) + "\n")
            msgs.append("run_evening.bat: added after sync_all.py")
    cc = os.path.join(ROOT, "check_coverage.py")
    if os.path.exists(cc):
        t = open(cc, encoding="utf-8").read()
        anchor = '    ("3 F&O", "PCR, max pain'
        if "fo_underlying_lot" in t:
            msgs.append("check_coverage.py: already installed")
        elif anchor in t:
            add = ('    ("3 F&O", "Underlying price + lot size per day (2000+)", "build_fo_underlying", '
                   'f"{X}/derived/fo_underlying_lot/*.parquet", DAILY, ""),\n')
            t2 = t.replace(anchor, add + anchor, 1)
            import py_compile
            tmp = cc + ".tmp"
            open(tmp, "w", encoding="utf-8").write(t2)
            try:
                py_compile.compile(tmp, doraise=True)
                open(cc + ".bak_fo", "w", encoding="utf-8").write(t)
                os.replace(tmp, cc)
                msgs.append("check_coverage.py: entry added")
            except py_compile.PyCompileError:
                os.remove(tmp)
                msgs.append("check_coverage.py: NOT changed (compile check failed)")
        else:
            msgs.append("check_coverage.py: anchor not found - not changed")
    for m in msgs:
        print("  " + m)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rebuild", action="store_true")
    ap.add_argument("--report", action="store_true")
    ap.add_argument("--install", action="store_true")
    a = ap.parse_args()
    if a.install:
        install()
        return
    if a.report:
        report(os.path.join(data_dir(), "extra", "derived"))
        return
    run(a.rebuild)


if __name__ == "__main__":
    main()
