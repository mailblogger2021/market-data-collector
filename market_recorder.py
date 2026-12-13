"""LIVE MARKET RECORDER - run every trading day 09:05 (Task Scheduler). Stops itself at stop_time.

    python market_recorder.py --plan      # show which tokens would be subscribed (no WebSocket)
    python market_recorder.py             # record today
    python market_recorder.py --force     # run even outside market hours / weekend (testing)

Records via Angel WebSocket 2.0 (up to 3 x 1,000 tokens):
  data/live/YYYY-MM-DD/bars_1m.parquet    1-minute bars per token: OHLC, volume, OI (open/close),
                                          total buy/sell qty, best bid/ask, best-5 depth qty
  data/live/YYYY-MM-DD/chain/HHMM.parquet option chain snapshots with IV, delta, gamma, theta, vega
  data/live/YYYY-MM-DD/ticks/...          raw ticks (only if save_ticks: true)
  data/live/YYYY-MM-DD/subscriptions.parquet, log.txt
Settings: recorder_config.yaml
"""
import argparse, json, math, os, threading, time, datetime as dt
import pandas as pd
import yaml

ROOT = os.path.dirname(os.path.abspath(__file__))
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
EXCH_TYPE = {"NSE": 1, "NFO": 2, "BSE": 3, "BFO": 4, "MCX": 5, "CDS": 13}
DIVISOR = {13: 1e7}                       # Angel sends prices in paise (CDS: 1e7)
MODES = {"ltp": 1, "quote": 2, "snapquote": 3}
INDEX_SPOT = {"NIFTY": ("NSE", "nifty 50"), "BANKNIFTY": ("NSE", "nifty bank"),
              "FINNIFTY": ("NSE", "nifty fin service"), "MIDCPNIFTY": ("NSE", "nifty mid select"),
              "SENSEX": ("BSE", "sensex"), "BANKEX": ("BSE", "bankex")}


def now_ist():
    return dt.datetime.now(IST).replace(tzinfo=None)


def hm(s):
    h, m = s.split(":")
    return dt.time(int(h), int(m))


# =============================================================== option maths (no scipy needed)
def ncdf(x):
    return 0.5 * (1 + math.erf(x / math.sqrt(2)))


def npdf(x):
    return math.exp(-0.5 * x * x) / math.sqrt(2 * math.pi)


def bs_price(S, K, T, r, v, cp):
    if T <= 0 or v <= 0:
        return max(0.0, (S - K) if cp == "CE" else (K - S))
    d1 = (math.log(S / K) + (r + 0.5 * v * v) * T) / (v * math.sqrt(T))
    d2 = d1 - v * math.sqrt(T)
    if cp == "CE":
        return S * ncdf(d1) - K * math.exp(-r * T) * ncdf(d2)
    return K * math.exp(-r * T) * ncdf(-d2) - S * ncdf(-d1)


def implied_vol(price, S, K, T, r, cp):
    if not (price and S and K) or T <= 0 or price <= 0:
        return None
    intrinsic = max(0.0, (S - K * math.exp(-r * T)) if cp == "CE" else (K * math.exp(-r * T) - S))
    if price < intrinsic - 1e-6:
        return None
    lo, hi = 1e-4, 5.0
    if bs_price(S, K, T, r, hi, cp) < price:
        return None
    for _ in range(80):
        mid = (lo + hi) / 2
        if bs_price(S, K, T, r, mid, cp) > price:
            hi = mid
        else:
            lo = mid
    return (lo + hi) / 2


def greeks(S, K, T, r, v, cp):
    d1 = (math.log(S / K) + (r + 0.5 * v * v) * T) / (v * math.sqrt(T))
    d2 = d1 - v * math.sqrt(T)
    delta = ncdf(d1) if cp == "CE" else ncdf(d1) - 1
    gamma = npdf(d1) / (S * v * math.sqrt(T))
    vega = S * npdf(d1) * math.sqrt(T) / 100                       # per 1 vol point
    if cp == "CE":
        theta = (-S * npdf(d1) * v / (2 * math.sqrt(T)) - r * K * math.exp(-r * T) * ncdf(d2)) / 365
    else:
        theta = (-S * npdf(d1) * v / (2 * math.sqrt(T)) + r * K * math.exp(-r * T) * ncdf(-d2)) / 365
    return delta, gamma, theta, vega


# =============================================================== token selection
def ltp_map(api, rows):
    """rows with exch_seg/token -> {token: ltp} using marketData LTP (50 per call)."""
    out = {}
    for exch, g in rows.groupby("exch_seg"):
        toks = list(g.token.astype(str))
        for k in range(0, len(toks), 50):
            try:
                r = api.getMarketData("LTP", {exch: toks[k:k + 50]})
                for x in ((r or {}).get("data") or {}).get("fetched", []):
                    out[str(x.get("symbolToken"))] = float(x.get("ltp"))
            except Exception as e:
                print(f"   [warn] LTP {exch}: {e}")
            time.sleep(1.1)
    return out


def find_index(m, exch, name):
    i = m[(m.exch_seg == exch) & (m.instrumenttype == "AMXIDX")]
    return i[(i.symbol.str.lower() == name.lower()) | (i.name.str.lower() == name.lower())].head(1)


def near_strikes(opt, ref, k):
    strikes = sorted(opt.strike.unique())
    if not strikes:
        return opt.iloc[0:0]
    i = strikes.index(min(strikes, key=lambda s: abs(s - ref)))
    order = sorted(strikes[max(0, i - k): i + k + 1], key=lambda s: abs(s - ref))   # closest first
    out = opt[opt.strike.isin(order)].copy()
    out["_rank"] = out.strike.map({s: n for n, s in enumerate(order)})
    return out.sort_values("_rank").drop(columns="_rank")


def select_tokens(m, cfg, ref_prices_fn, today):
    """Priority-ordered DataFrame of instruments to subscribe + spot token map for IV."""
    u, parts, spot_tok = cfg["universe"], [], {}

    def add(df, group):
        if df is not None and len(df):
            parts.append(df.assign(group=group))

    for n in u.get("nse_indices", []):
        add(find_index(m, "NSE", n), "index")
    for n in u.get("bse_indices", []):
        add(find_index(m, "BSE", n), "index")
    for name, (ex, iname) in INDEX_SPOT.items():
        r = find_index(m, ex, iname)
        if len(r):
            spot_tok[name] = (ex, str(r.token.iloc[0]))
    live = m[m.expiry_dt >= today]
    fut = live[live.instrumenttype.astype(str).str.startswith("FUT")]
    opt = live[live.instrumenttype.astype(str).str.startswith("OPT")]
    fi = u.get("index_futures") or {}
    f = fut[fut.exch_seg.isin(fi.get("exchanges", [])) & (fut.instrumenttype == "FUTIDX")].sort_values("expiry_dt")
    add(f.groupby(["exch_seg", "name"]).head(int(fi.get("months", 1))), "index_future")
    # reference prices for ATM: index spot (or near future), stock cash
    need = []
    for grp in u.get("index_options", []):
        for name in grp["underlyings"]:
            if name in spot_tok:
                need.append({"exch_seg": spot_tok[name][0], "token": spot_tok[name][1], "name": name})
    cash = m[(m.exch_seg == "NSE") & m.symbol.str.endswith("-EQ")]
    fno_names = set(fut[(fut.exch_seg == "NFO") & (fut.instrumenttype == "FUTSTK")].name)
    cash = cash[cash.name.isin(fno_names)].drop_duplicates("name")
    if u.get("stock_options"):
        need += [{"exch_seg": "NSE", "token": t, "name": n} for t, n in zip(cash.token, cash.name)]
    need = pd.DataFrame(need)
    ref = {}
    if len(need):
        lt = ref_prices_fn(need)
        ref = {n: lt[str(t)] for n, t in zip(need.name, need.token) if str(t) in lt}
    for grp in u.get("index_options", []):
        for name in grp["underlyings"]:
            o = opt[(opt.exch_seg == grp["exchange"]) & (opt.name == name)]
            if o.empty or name not in ref:
                if not o.empty:
                    print(f"   [warn] no reference price for {name} options - skipped")
                continue
            for e in sorted(o.expiry_dt.unique())[:int(grp.get("expiries", 1))]:
                add(near_strikes(o[o.expiry_dt == e], ref[name], int(grp.get("strikes_each_side", 10))), f"index_option:{name}")
    sf = u.get("stock_futures")
    if sf:
        f = fut[(fut.exch_seg == "NFO") & (fut.instrumenttype == "FUTSTK")].sort_values("expiry_dt")
        add(f.groupby("name").head(int(sf.get("months", 1))), "stock_future")
    if u.get("fno_stock_cash"):
        add(cash, "stock_cash")
        for n, t in zip(cash.name, cash.token):
            spot_tok.setdefault(n, ("NSE", str(t)))
    so = u.get("stock_options")
    if so:
        so_parts = []
        for name, o in opt[(opt.exch_seg == "NFO") & (opt.instrumenttype == "OPTSTK")].groupby("name"):
            if name not in ref:
                continue
            for e in sorted(o.expiry_dt.unique())[:int(so.get("expiries", 1))]:
                so_parts.append(near_strikes(o[o.expiry_dt == e], ref[name], int(so.get("strikes_each_side", 2))))
        if so_parts:
            add(pd.concat(so_parts), "stock_option")
    mcx = u.get("mcx_futures") or []
    if mcx:
        f = fut[(fut.exch_seg == "MCX") & fut.name.isin(mcx)].sort_values("expiry_dt")
        add(f.groupby("name").head(1), "mcx_future")
    sel = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
    if sel.empty:
        return sel, spot_tok, ref
    sel["token"] = sel.token.astype(str)
    sel = sel[sel.exch_seg.isin(EXCH_TYPE)].drop_duplicates(["exch_seg", "token"])
    budget = int(cfg["connections"]) * int(cfg["max_tokens_per_connection"])
    if len(sel) > budget:
        print(f"   token budget {budget:,}: dropping {len(sel) - budget:,} lowest-priority tokens "
              f"({sel.iloc[budget:].group.value_counts().to_dict()})")
        sel = sel.iloc[:budget]
    sel["etype"] = sel.exch_seg.map(EXCH_TYPE)
    sel["opt_type"] = sel.symbol.str[-2:].where(sel.instrumenttype.astype(str).str.startswith("OPT"), None)
    return sel.reset_index(drop=True), spot_tok, ref


# =============================================================== bar builder
class Bars:
    def __init__(self, day_dir, save_ticks):
        self.lock = threading.Lock()
        self.cur, self.done, self.ticks = {}, [], []
        self.last = {}                 # key -> latest state (for chain snapshots)
        self.cumvol = {}
        self.watermark = None
        self.day_dir, self.save_ticks = day_dir, save_ticks
        self.n_ticks = 0

    def on_tick(self, msg, conn_id):
        try:
            et, tok = int(msg.get("exchange_type")), str(msg.get("token")).strip("\x00").strip()
            div = DIVISOR.get(et, 100.0)
            ltp = round(float(msg.get("last_traded_price", 0)) / div, 4)
            ts_ms = msg.get("exchange_timestamp") or msg.get("last_traded_timestamp")
            ts = (dt.datetime.fromtimestamp(int(ts_ms) / 1000, IST).replace(tzinfo=None) if ts_ms else now_ist())
        except (TypeError, ValueError):
            return
        if ltp <= 0:
            return
        minute = ts.replace(second=0, microsecond=0)
        key = (et, tok)
        cum = msg.get("volume_trade_for_the_day")
        oi = msg.get("open_interest")
        b5 = msg.get("best_5_buy_data") or []
        s5 = msg.get("best_5_sell_data") or []
        bid = (round(float(b5[0].get("price", 0)) / div, 4), b5[0].get("quantity")) if b5 else (None, None)
        ask = (round(float(s5[0].get("price", 0)) / div, 4), s5[0].get("quantity")) if s5 else (None, None)
        with self.lock:
            self.n_ticks += 1
            if self.watermark is None or minute > self.watermark:
                self.watermark = minute
            b = self.cur.get(key)
            if b is not None and b["ts"] != minute:
                if minute > b["ts"]:
                    self.done.append(b)
                    b = None
                else:
                    return                          # late tick for an already closed minute: ignore
            if b is None:
                prev_cum = self.cumvol.get(key)
                b = {"ts": minute, "etype": et, "token": tok, "open": ltp, "high": ltp, "low": ltp, "close": ltp,
                     "ticks": 0, "cum_vol_start": prev_cum, "oi_open": oi}
                self.cur[key] = b
            b["high"], b["low"], b["close"] = max(b["high"], ltp), min(b["low"], ltp), ltp
            b["ticks"] += 1
            if cum is not None:
                b["cum_vol"] = int(cum)
                self.cumvol[key] = int(cum)
                if b["cum_vol_start"] is None:
                    b["cum_vol_start"] = int(cum)
            if oi is not None:
                b["oi"] = int(oi)
                if b.get("oi_open") is None:
                    b["oi_open"] = int(oi)
            for f in ("total_buy_quantity", "total_sell_quantity"):
                if msg.get(f) is not None:
                    b[f.replace("total_", "tot_").replace("_quantity", "_qty")] = float(msg[f])
            if msg.get("average_traded_price"):
                b["atp"] = float(msg["average_traded_price"]) / div
            if b5 or s5:
                b["bid"], b["bid_qty"], b["ask"], b["ask_qty"] = bid[0], bid[1], ask[0], ask[1]
                b["bid5_qty"] = sum(int(x.get("quantity", 0)) for x in b5)
                b["ask5_qty"] = sum(int(x.get("quantity", 0)) for x in s5)
            self.last[key] = {"ltp": ltp, "oi": oi, "cum_vol": cum, "bid": bid[0], "ask": ask[0], "ts": ts}
            if self.save_ticks:
                self.ticks.append({"ts": ts, "etype": et, "token": tok, "ltp": ltp, "cum_vol": cum, "oi": oi,
                                   "bid": bid[0], "ask": ask[0], "conn": conn_id})

    def flush(self, final=False):
        with self.lock:
            if final:
                self.done += list(self.cur.values())
                self.cur = {}
            elif self.watermark is not None:      # close minutes older than the newest minute seen
                old = [k for k, b in self.cur.items() if b["ts"] < self.watermark]
                for k in old:
                    self.done.append(self.cur.pop(k))
            done, self.done = self.done, []
            ticks, self.ticks = self.ticks, []
        stamp = now_ist().strftime("%H%M%S%f")
        if done:
            df = pd.DataFrame(done)
            df["volume"] = (df.get("cum_vol") - df["cum_vol_start"]) if "cum_vol" in df else None
            p = os.path.join(self.day_dir, "parts", f"bars_{stamp}.parquet")
            os.makedirs(os.path.dirname(p), exist_ok=True)
            df.to_parquet(p, index=False)
        if ticks:
            p = os.path.join(self.day_dir, "ticks", f"ticks_{stamp}.parquet")
            os.makedirs(os.path.dirname(p), exist_ok=True)
            pd.DataFrame(ticks).to_parquet(p, index=False)
        return len(done)


def compact(day_dir, subs):
    pdir = os.path.join(day_dir, "parts")
    files = sorted(os.listdir(pdir)) if os.path.isdir(pdir) else []
    if not files:
        return 0
    frames = [pd.read_parquet(os.path.join(pdir, f)) for f in files]
    out_p = os.path.join(day_dir, "bars_1m.parquet")
    if os.path.exists(out_p):
        frames.insert(0, pd.read_parquet(out_p))
    df = pd.concat(frames, ignore_index=True)
    # same minute can appear twice after a reconnect -> merge
    agg = {"open": "first", "high": "max", "low": "min", "close": "last", "ticks": "sum"}
    for c in df.columns:
        if c not in agg and c not in ("ts", "etype", "token"):
            agg[c] = "last"
    if "cum_vol_start" in df:
        agg["cum_vol_start"] = "min"
    if "oi_open" in df:
        agg["oi_open"] = "first"
    df = df.sort_values("ts").groupby(["ts", "etype", "token"], as_index=False).agg(agg)
    if "cum_vol" in df:
        df["volume"] = df["cum_vol"] - df["cum_vol_start"]
    s = subs[["etype", "token", "exch_seg", "symbol", "name", "expiry_dt", "strike", "opt_type", "group"]]
    df = df.merge(s, on=["etype", "token"], how="left").sort_values(["token", "ts"])
    tmp = out_p + ".tmp"
    df.to_parquet(tmp, index=False, compression="zstd")
    os.replace(tmp, out_p)
    for f in files:
        os.remove(os.path.join(pdir, f))
    return len(df)


# =============================================================== chain snapshot (IV / Greeks)
def chain_snapshot(bars, subs, spot_tok, r, day_dir):
    with bars.lock:
        last = dict(bars.last)
    now = now_ist()
    opts = subs[subs.opt_type.notna()]
    if opts.empty:
        return 0
    futs = subs[subs.instrumenttype.astype(str).str.startswith("FUT")].sort_values("expiry_dt")
    rows = []
    for name, g in opts.groupby("name"):
        S = None
        if name in spot_tok:
            et = EXCH_TYPE[spot_tok[name][0]]
            S = (last.get((et, spot_tok[name][1])) or {}).get("ltp")
        if not S:
            f = futs[futs.name == name]
            if len(f):
                S = (last.get((int(f.etype.iloc[0]), f.token.iloc[0])) or {}).get("ltp")
        for o in g.itertuples():
            q = last.get((int(o.etype), o.token))
            if not q:
                continue
            exp = pd.Timestamp(o.expiry_dt).to_pydatetime().replace(hour=15, minute=30)
            T = max((exp - now).total_seconds(), 60) / (365 * 24 * 3600)
            iv = implied_vol(q["ltp"], S, float(o.strike), T, r, o.opt_type) if S else None
            d = g_ = th = vg = None
            if iv:
                d, g_, th, vg = greeks(S, float(o.strike), T, r, iv, o.opt_type)
            rows.append({"snap_ts": now, "name": name, "expiry": o.expiry_dt, "strike": o.strike, "opt_type": o.opt_type,
                         "token": o.token, "ltp": q["ltp"], "oi": q["oi"], "cum_vol": q["cum_vol"], "bid": q["bid"],
                         "ask": q["ask"], "spot": S, "t_years": T, "iv": iv, "delta": d, "gamma": g_, "theta": th,
                         "vega": vg, "last_tick": q["ts"]})
    if rows:
        p = os.path.join(day_dir, "chain", f"{now:%H%M}.parquet")
        os.makedirs(os.path.dirname(p), exist_ok=True)
        pd.DataFrame(rows).to_parquet(p, index=False)
    return len(rows)


# =============================================================== WebSocket connections
class Auth:
    def __init__(self):
        self.lock = threading.Lock()
        self.refresh()

    def refresh(self):
        from common import login
        with self.lock:
            self.api, resp = login()
            d = resp["data"]
            self.jwt = d["jwtToken"]
            self.feed = d.get("feedToken") or self.api.getfeedToken()
            self.api_key = os.getenv("ANGEL_API_KEY")
            self.client = os.getenv("ANGEL_CLIENT_CODE")


class Conn:
    def __init__(self, cid, auth, bars, mode, log, stop):
        self.cid, self.auth, self.bars, self.mode, self.log, self.stop = cid, auth, bars, mode, log, stop
        self.tokens = {}               # etype -> set(tokens)
        self.ws, self.last_tick, self.connected = None, time.time(), False
        self.reconnects, self.lock = 0, threading.Lock()
        self.thread = threading.Thread(target=self.run, name=f"ws{cid}", daemon=True)

    def size(self):
        return sum(len(v) for v in self.tokens.values())

    def token_list(self, d=None):
        d = self.tokens if d is None else d
        return [{"exchangeType": et, "tokens": sorted(t)} for et, t in d.items() if t]

    def _on_data(self, wsapp, msg=None):
        msg = msg if msg is not None else wsapp
        if isinstance(msg, dict):
            self.last_tick = time.time()
            self.bars.on_tick(msg, self.cid)

    def _on_open(self, *a):
        self.connected = self.opened = True
        self.last_tick = time.time()
        tl = self.token_list()
        if tl:
            self.ws.subscribe(f"c{self.cid}", self.mode, tl)
        self.log(f"ws{self.cid}: connected, subscribed {self.size()} tokens")

    def _on_error(self, *a):
        self.log(f"ws{self.cid}: error {a[-1] if a else ''}")

    def _on_close(self, *a):
        self.connected = False

    def run(self):
        from SmartApi.smartWebSocketV2 import SmartWebSocketV2
        fails = 0
        while not self.stop.is_set():
            try:
                try:
                    self.ws = SmartWebSocketV2(self.auth.jwt, self.auth.api_key, self.auth.client, self.auth.feed,
                                               max_retry_attempt=0)
                except TypeError:
                    self.ws = SmartWebSocketV2(self.auth.jwt, self.auth.api_key, self.auth.client, self.auth.feed)
                self.ws.on_open, self.ws.on_data = self._on_open, self._on_data
                self.ws.on_error, self.ws.on_close = self._on_error, self._on_close
                self.opened = False
                self.ws.connect()                       # blocks until the connection ends
                fails = 0 if self.opened else fails + 1
            except Exception as e:
                fails += 1
                self.log(f"ws{self.cid}: connect failed: {e}")
            self.connected = False
            if self.stop.is_set():
                break
            self.reconnects += 1
            wait = 5 if not fails else min(5 * (2 ** min(fails, 4)), 60)
            self.log(f"ws{self.cid}: disconnected - reconnect in {wait}s (#{self.reconnects})")
            if fails and fails % 3 == 0:
                try:
                    self.auth.refresh()
                    self.log("re-login done")
                except Exception as e:
                    self.log(f"re-login failed: {e}")
            self.stop.wait(wait)

    def close(self):
        try:
            if self.ws:
                self.ws.close_connection()
        except Exception:
            pass

    def change(self, add=None, remove=None):
        """add/remove: {etype: set(tokens)} on the live connection."""
        with self.lock:
            if remove:
                for et, t in remove.items():
                    self.tokens.get(et, set()).difference_update(t)
                if self.connected:
                    try:
                        self.ws.unsubscribe(f"c{self.cid}", self.mode, self.token_list(remove))
                    except Exception as e:
                        self.log(f"ws{self.cid}: unsubscribe failed {e}")
            if add:
                for et, t in add.items():
                    self.tokens.setdefault(et, set()).update(t)
                if self.connected:
                    try:
                        self.ws.subscribe(f"c{self.cid}", self.mode, self.token_list(add))
                    except Exception as e:
                        self.log(f"ws{self.cid}: subscribe failed {e}")


def recentre(m, cfg, subs, conns, bars, spot_tok, log):
    """Move index-option strike windows to the current ATM. Returns updated subs."""
    with bars.lock:
        last = dict(bars.last)
    today = pd.Timestamp(now_ist().date())
    cap = int(cfg["max_tokens_per_connection"])
    live = m[(m.expiry_dt >= today) & m.instrumenttype.astype(str).str.startswith("OPT")]
    changed = 0
    for grp in cfg["universe"].get("index_options", []):
        for name in grp["underlyings"]:
            if name not in spot_tok:
                continue
            S = (last.get((EXCH_TYPE[spot_tok[name][0]], spot_tok[name][1])) or {}).get("ltp")
            if not S:
                continue
            o = live[(live.exch_seg == grp["exchange"]) & (live.name == name)]
            want = []
            for e in sorted(o.expiry_dt.unique())[:int(grp.get("expiries", 1))]:
                want.append(near_strikes(o[o.expiry_dt == e], S, int(grp.get("strikes_each_side", 10))))
            if not want:
                continue
            want = pd.concat(want)
            want["token"] = want.token.astype(str)
            have = subs[(subs.group == f"index_option:{name}")]
            add = want[~want.token.isin(set(have.token))]
            rem = have[~have.token.isin(set(want.token))]
            if add.empty:
                continue
            et = EXCH_TYPE[grp["exchange"]]
            for c in conns:                          # remove first (frees capacity)
                gone = c.tokens.get(et, set()) & set(rem.token)
                if gone:
                    c.change(remove={et: gone})
            pending = list(add.token)
            for c in sorted(conns, key=lambda c: c.size()):
                room = cap - c.size()
                if room > 0 and pending:
                    c.change(add={et: set(pending[:room])})
                    pending = pending[room:]
            add = add[~add.token.isin(pending)]
            new = add.assign(group=f"index_option:{name}", etype=et,
                             opt_type=add.symbol.str[-2:])
            subs = pd.concat([subs[~subs.token.isin(set(rem.token)) | (subs.etype != et)], new], ignore_index=True)
            changed += len(add)
            log(f"recentre {name}: spot {S:.1f}, +{len(add)} / -{len(rem)} strikes" + (f", {len(pending)} no room" if pending else ""))
    return subs, changed


# =============================================================== main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default=os.path.join(ROOT, "recorder_config.yaml"))
    ap.add_argument("--plan", action="store_true")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--until", help="HH:MM override stop time")
    a = ap.parse_args()
    cfg = yaml.safe_load(open(a.config))
    root = cfg["data_dir"] if os.path.isabs(cfg["data_dir"]) else os.path.join(ROOT, cfg["data_dir"])
    now = now_ist()
    day_dir = os.path.join(root, f"{now:%Y-%m-%d}")
    stop_t = hm(a.until or cfg["stop_time"])
    if not a.force and not a.plan:
        if now.weekday() >= 5:
            print("Weekend - nothing to record.")
            return
        if now.time() >= stop_t:
            print(f"Past stop_time {stop_t} - nothing to record.")
            return
    os.makedirs(day_dir, exist_ok=True)
    logf = open(os.path.join(day_dir, "log.txt"), "a", encoding="utf-8")

    def log(msg):
        line = f"{now_ist():%H:%M:%S} {msg}"
        print(line, flush=True)
        logf.write(line + "\n")
        logf.flush()

    from common import load_master
    m = load_master(refresh=True)
    m["token"] = m.token.astype(str)
    auth = Auth()
    subs, spot_tok, ref = select_tokens(m, cfg, lambda rows: ltp_map(auth.api, rows), pd.Timestamp(now.date()))
    if subs.empty:
        log("nothing selected - check recorder_config.yaml")
        return
    log(f"selected {len(subs):,} tokens: {subs.group.str.split(':').str[0].value_counts().to_dict()}")
    subs.to_parquet(os.path.join(day_dir, "subscriptions.parquet"), index=False)
    if a.plan:
        print(subs.groupby(["group", "exch_seg"]).size().to_string())
        return
    start_t = hm(cfg["start_time"])
    while not a.force and now_ist().time() < start_t:
        time.sleep(5)
    bars, stop = Bars(day_dir, cfg.get("save_ticks", False)), threading.Event()
    mode = MODES[cfg.get("mode", "snapquote")]
    cap, n_conn = int(cfg["max_tokens_per_connection"]), int(cfg["connections"])
    conns = [Conn(i + 1, auth, bars, mode, log, stop) for i in range(n_conn)]
    for i, r in enumerate(subs.itertuples()):
        conns[min(i // cap, n_conn - 1)].tokens.setdefault(int(r.etype), set()).add(r.token)
    conns = [c for c in conns if c.size()]
    for c in conns:
        c.thread.start()
        time.sleep(1.5)
    flush_s = float(cfg.get("flush_seconds", 60))
    chain_s = float(cfg.get("chain_snapshot_minutes", 5)) * 60
    rec_s = float(cfg.get("recentre_minutes", 15)) * 60
    wd = float(cfg.get("watchdog_seconds", 120))
    t_flush = t_chain = t_rec = t_status = time.time()
    rows_written = 0
    try:
        while now_ist().time() < stop_t:
            time.sleep(1)
            t = time.time()
            if t - t_flush >= flush_s:
                rows_written += bars.flush()
                t_flush = t
            if chain_s and t - t_chain >= chain_s:
                try:
                    n = chain_snapshot(bars, subs, spot_tok, float(cfg.get("risk_free_rate", 0.065)), day_dir)
                    log(f"chain snapshot: {n} options")
                except Exception as e:
                    log(f"chain snapshot failed: {e}")
                t_chain = t
            if rec_s and t - t_rec >= rec_s:
                try:
                    subs, ch = recentre(m, cfg, subs, conns, bars, spot_tok, log)
                    if ch:
                        subs.to_parquet(os.path.join(day_dir, "subscriptions.parquet"), index=False)
                except Exception as e:
                    log(f"recentre failed: {e}")
                t_rec = t
            for c in conns:
                if c.connected and t - c.last_tick > wd:
                    log(f"ws{c.cid}: no ticks for {wd:.0f}s - forcing reconnect")
                    c.last_tick = t
                    c.close()
            if t - t_status >= 300:
                log(f"status: {bars.n_ticks:,} ticks, {rows_written:,} bars written, "
                    f"connected {sum(c.connected for c in conns)}/{len(conns)}")
                t_status = t
    except KeyboardInterrupt:
        log("Ctrl+C - stopping")
    finally:
        stop.set()
        for c in conns:
            c.close()
        for c in conns:
            c.thread.join(timeout=10)
        rows_written += bars.flush(final=True)
        try:
            n = compact(day_dir, subs.assign(etype=subs.etype.astype(int)))
            log(f"day saved: bars_1m.parquet {n:,} rows, {bars.n_ticks:,} ticks, reconnects "
                f"{sum(c.reconnects for c in conns)}")
        except Exception as e:
            log(f"compact failed (parts kept, rerun later): {e}")
        logf.close()


if __name__ == "__main__":
    main()
