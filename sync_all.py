"""PRICES - one command, first time (full history) AND every evening (only new data).

    python sync_all.py --dry-run        # what will be downloaded + time estimate
    python sync_all.py                  # all steps
    python sync_all.py --steps eod      # only some steps: eod intraday fno
    python sync_all.py --max-hours 10   # stop cleanly; run again to continue
    python sync_all.py --workers 3      # parallel Angel requests (default 3)

Steps (settings in sync_config.yaml):
  eod       NSE bhavcopy: every stock + every F&O contract (incl. EXPIRED) daily OHLC/OI from 2000,
            + daily close / P/E / P/B / div-yield of all NSE indices from 2005
  intraday  Angel 1-minute: NSE stocks + indices (history from ~Oct 2016)
  fno       Angel 1-minute: live contracts of every configured segment
            NFO (NSE F&O), BFO (SENSEX/BANKEX), MCX (commodities), CDS (currency)
            nearest expiry first - expired contracts cannot be downloaded later

Output (data_dir):
  eod/cm|fo|index/YYYY/YYYYMMDD.parquet
  1m/equity/SYMBOL/YYYY.parquet   1m/index/NAME/YYYY.parquet
  1m/fno/NAME/EXPIRY.parquet (NFO)   1m/fno_bfo|fno_mcx|fno_cds/NAME/EXPIRY.parquet
  state.json (progress - do not delete)

Run only ONE copy at a time (state.json + Angel rate limit are shared).
"""
import argparse, io, json, os, time, zipfile, threading, datetime as dt
from collections import deque
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
import pandas as pd
import requests
import yaml

ROOT = os.path.dirname(os.path.abspath(__file__))
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
COLS = ["ts", "open", "high", "low", "close", "volume"]
CHUNK_DAYS = 30                          # Angel ONE_MINUTE max range per request
UDIFF_FROM = pd.Timestamp("2024-07-08")  # NSE bhavcopy format change
DEFAULT_PER_SEC, DEFAULT_PER_MIN, DEFAULT_PER_HOUR, DEFAULT_WORKERS = 2, 110, 4800, 3
SESSION_END = {"MCX": "23:59", "CDS": "17:00"}   # candle request end time per exchange


class StopRun(Exception):
    pass


# =============================================================== helpers
def now_ist():
    return dt.datetime.now(IST).replace(tzinfo=None)


def today_ist():
    return pd.Timestamp(now_ist().date())


def safe(name):
    return "".join(c if c.isalnum() or c in "-_&" else "_" for c in str(name)).strip("_")


def atomic_parquet(df, path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.{threading.get_ident()}.tmp"
    df.to_parquet(tmp, index=False, compression="zstd")
    os.replace(tmp, path)


def norm_ts(x):
    """Every timestamp -> tz-aware IST, nanosecond precision (same in every file)."""
    t = pd.to_datetime(x, utc=True).dt.tz_convert(IST)
    return t.dt.as_unit("ns") if hasattr(t.dt, "as_unit") else t


def merge_write(new, path, keys):
    if os.path.exists(path):
        old = pd.read_parquet(path)
        if "ts" in old:
            old["ts"] = norm_ts(old["ts"])
        new = pd.concat([old, new], ignore_index=True)
    if "ts" in new:
        new["ts"] = norm_ts(new["ts"])
    new = new.drop_duplicates(keys, keep="last").sort_values(keys).reset_index(drop=True)
    atomic_parquet(new, path)


class State:
    """Only the main thread changes state (workers return results)."""

    def __init__(self, path):
        self.path = path
        self.d = json.load(open(path)) if os.path.exists(path) else {}
        self.last_save = 0

    def sec(self, name):
        return self.d.setdefault(name, {})

    def save(self, force=False):
        if not force and time.time() - self.last_save < 5:
            return
        tmp = self.path + ".tmp"
        with open(tmp, "w") as fh:
            json.dump(self.d, fh)
        os.replace(tmp, self.path)
        self.last_save = time.time()


class Clock:
    def __init__(self, max_hours):
        self.t0, self.limit = time.time(), (max_hours * 3600 if max_hours else None)

    def check(self):
        if self.limit and time.time() - self.t0 > self.limit:
            raise StopRun("max-hours reached")


# =============================================================== Angel API (thread-safe)
class Angel:
    AUTH_CODES = {"AG8001", "AG8002", "AG8003", "AB1010", "AB1011", "AB8050", "AB8051"}

    def __init__(self, cfg, clock, workers):
        self.limits = [(float(cfg.get("rate_limit_per_sec") or DEFAULT_PER_SEC), 1.0),
                       (int(cfg.get("max_per_minute") or DEFAULT_PER_MIN), 60.0),
                       (int(min(cfg.get("max_per_hour") or DEFAULT_PER_HOUR, DEFAULT_PER_HOUR)), 3600.0)]
        self.retries, self.clock, self.workers = int(cfg.get("max_retries", 4)), clock, workers
        self.lock, self.login_lock = threading.Lock(), threading.Lock()
        self.stop = threading.Event()
        self.sent = deque()
        self.pause_until, self.rate_strikes = 0.0, 0
        self.calls, self.rate_hits, self.failed = 0, 0, []
        self.client, self.gen = None, 0
        self.t_start = time.monotonic()
        self.ok_streak, self.slow_until, self.net_fail_since, self.stop_reason = 0, 0.0, None, ""   # v2.5

    def ensure_login(self):
        if self.client is None:
            self._relogin(self.gen)

    def _relogin(self, seen_gen):
        with self.login_lock:
            if self.client is None or self.gen == seen_gen:
                if self.client is not None:
                    print("   session expired - logging in again", flush=True)
                from common import login
                self.client, _ = login()
                self.gen += 1

    def per_hour_effective(self):
        return min(lim * 3600 / win for lim, win in self.limits)

    def _sleep_until(self, t):
        while True:
            if self.stop.is_set():
                raise StopRun("stopped")
            d = t - time.monotonic()
            if d <= 0:
                return
            time.sleep(min(d, 0.5))

    def _reserve(self):
        with self.lock:
            now = time.monotonic()
            while self.sent and self.sent[0] < now - 3600:
                self.sent.popleft()
            slot = max(now, self.pause_until, self.sent[-1] if self.sent else 0.0)
            if now < self.slow_until and self.sent:      # v2.5 slow mode after throttling
                slot = max(slot, self.sent[-1] + 3.0)
            for _ in range(10):
                moved = False
                for lim, win in self.limits:
                    k = int(lim)
                    if k >= 1 and len(self.sent) >= k and self.sent[-k] > slot - win:
                        slot = self.sent[-k] + win + 0.01
                        moved = True
                if not moved:
                    break
            self.sent.append(slot)
            self.calls += 1
            return slot

    def _rate_hit(self, msg=""):
        """v2.5: one escalation per throttling episode, slow mode afterwards, stop after ~15 min."""
        with self.lock:
            now = time.monotonic()
            self.rate_hits += 1
            self.ok_streak = 0
            if now < self.pause_until - 1:                # another worker already started this pause
                return
            self.rate_strikes += 1
            if self.rate_strikes >= 5:
                self.stop_reason = ("Angel kept throttling for ~15 minutes. Run again in 1-2 hours with workers: 1. "
                                    "If it continues, contact Angel SmartAPI support with your client code and these "
                                    "times. Angel said: " + msg[:120])
                self.stop.set()
                raise StopRun(self.stop_reason)
            backoff = 60 * 2 ** (self.rate_strikes - 1)   # 60, 120, 240, 480 s
            self.pause_until = now + backoff
            self.slow_until = now + backoff + 1800        # then 1 request / 3 s for 30 min
            print(f"   [rate-limit] Angel said: {msg[:90]!r} - pause {backoff}s, then slow mode", flush=True)

    def _net_fail(self, msg=""):
        with self.lock:
            now = time.monotonic()
            if self.net_fail_since is None:
                self.net_fail_since = now
                print(f"   [network] {msg[:100]} - waiting for the connection...", flush=True)
            elif now - self.net_fail_since > 900:
                self.stop_reason = "network / Angel unreachable for 15 minutes (internet, VPN or laptop sleep?)"
                self.stop.set()
                raise StopRun(self.stop_reason)
        self._sleep_until(time.monotonic() + 30)

    def candles(self, exch, token, start, end, label=""):
        """DataFrame (maybe empty) or None if it failed after retries."""
        p = {"exchange": exch, "symboltoken": str(token), "interval": "ONE_MINUTE",
             "fromdate": f"{start:%Y-%m-%d} 09:00", "todate": f"{end:%Y-%m-%d} {SESSION_END.get(exch, '15:59')}"}
        msg, tries, rate_tries = "", 0, 0
        while tries < self.retries and rate_tries < 4:
            self.clock.check()
            self._sleep_until(self._reserve())
            client, gen = self.client, self.gen
            try:
                r = client.getCandleData(p)
            except Exception as e:
                r = {"status": False, "message": str(e)}
            if r and r.get("status"):
                with self.lock:
                    self.ok_streak += 1
                    self.net_fail_since = None
                    if self.ok_streak >= 50:
                        self.rate_strikes = 0
                return pd.DataFrame(r.get("data") or [], columns=COLS)
            msg = str((r or {}).get("message", "")).lower()
            code = str((r or {}).get("errorcode", "")).upper()
            if "no data" in msg:
                return pd.DataFrame(columns=COLS)
            if code == "AB1021" or "access rate" in msg or "too many request" in msg:
                rate_tries += 1
                self._rate_hit(msg)
                continue
            if any(k in msg for k in ("max retries exceeded", "connection", "timed out", "timeout",
                                      "name resolution", "remote end closed", "ssl")):
                self._net_fail(msg)
                continue
            if code in self.AUTH_CODES or "invalid token" in msg or "token expired" in msg:
                tries += 1
                self._relogin(gen)
                continue
            tries += 1
            self._sleep_until(time.monotonic() + 2 * tries)
        with self.lock:
            self.failed.append({"label": label, "token": str(token), "from": str(start.date()),
                                "to": str(end.date()), "error": msg[:150]})
        return None

    def ltp(self, exch_tokens):
        """{exchange: [tokens]} -> {token: ltp} using marketData LTP (50 tokens per call)."""
        self.ensure_login()
        out = {}
        for exch, toks in exch_tokens.items():
            toks = [str(t) for t in toks]
            for k in range(0, len(toks), 50):
                try:
                    r = self.client.getMarketData("LTP", {exch: toks[k:k + 50]})
                    for x in ((r or {}).get("data") or {}).get("fetched", []):
                        out[str(x.get("symbolToken"))] = float(x.get("ltp"))
                except Exception as e:
                    print(f"   [warn] LTP {exch}: {e}")
                time.sleep(1.1)
        return out

    def speed(self):
        return self.calls / max((time.monotonic() - self.t_start) / 60, 1e-6)


def clean(df):
    df = df.copy()
    df["ts"] = norm_ts(df["ts"])
    for c in ["open", "high", "low", "close"]:
        df[c] = pd.to_numeric(df[c], errors="coerce").astype("float64").round(4)
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce").fillna(0).astype("int64")
    return df


def fetch_range(api, exch, token, start, end, label, backward_stop=None):
    frames, failed = [], False
    if backward_stop:
        empty, hi = 0, end
        while hi >= start and empty < backward_stop:
            lo = max(start, hi - pd.Timedelta(days=CHUNK_DAYS - 1))
            df = api.candles(exch, token, lo, hi, label)
            if df is None:
                failed = True
            elif df.empty:
                empty += 1
            else:
                empty = 0
                frames.append(df)
            hi = lo - pd.Timedelta(days=1)
    else:
        lo = start
        while lo <= end:
            hi = min(end, lo + pd.Timedelta(days=CHUNK_DAYS - 1))
            df = api.candles(exch, token, lo, hi, label)
            if df is None:
                failed = True
            elif not df.empty:
                frames.append(df)
            lo = hi + pd.Timedelta(days=1)
    out = clean(pd.concat(frames, ignore_index=True)) if frames else pd.DataFrame(columns=COLS)
    return out, failed


def run_parallel(jobs, work, on_done, workers, api):
    ex = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="angel")
    it, pending, err = iter(jobs), {}, None

    def fill():
        while len(pending) < workers * 2 and not api.stop.is_set():
            j = next(it, None)
            if j is None:
                return
            pending[ex.submit(work, j)] = j

    try:
        fill()
        while pending:
            done, _ = wait(list(pending), timeout=1, return_when=FIRST_COMPLETED)
            for f in done:
                j = pending.pop(f)
                e = f.exception()
                if e is None:
                    on_done(j, f.result())
                elif err is None:
                    err = e
                    api.stop.set()
            if err is None:
                fill()
    except KeyboardInterrupt:
        err = KeyboardInterrupt()
        api.stop.set()
        print("\n   Ctrl+C - stopping workers...", flush=True)
    finally:
        ex.shutdown(wait=True, cancel_futures=True)
    if err is not None:
        raise err


# =============================================================== step 1: NSE EOD
MON = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"]
NSE_HOSTS = ["https://nsearchives.nseindia.com", "https://archives.nseindia.com"]


class NSE:
    def __init__(self):
        self.s = requests.Session()
        self.s.headers.update({
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                          "(KHTML, like Gecko) Chrome/141.0 Safari/537.36",
            "Accept": "*/*", "Accept-Language": "en-US,en;q=0.9", "Referer": "https://www.nseindia.com/"})
        self.warm()

    def warm(self):
        try:
            self.s.get("https://www.nseindia.com", timeout=15)
        except Exception:
            pass

    def get(self, path):
        blocked = 0
        for host in NSE_HOSTS:
            for attempt in range(3):
                try:
                    r = self.s.get(host + path, timeout=40)
                except Exception:
                    time.sleep(3 * (attempt + 1))
                    continue
                if r.status_code == 200 and len(r.content) > 200:
                    return r.content
                if r.status_code == 404:
                    break
                if r.status_code in (401, 403):
                    blocked += 1
                    self.warm()
                time.sleep(3 * (attempt + 1))
        if blocked >= 4:
            raise RuntimeError("NSE is blocking requests (403). Try later / another network.")
        return None


def eod_path(kind, d):
    m3 = MON[d.month - 1]
    if kind == "fo":
        if d >= UDIFF_FROM:
            return f"/content/fo/BhavCopy_NSE_FO_0_0_0_{d:%Y%m%d}_F_0000.csv.zip"
        return f"/content/historical/DERIVATIVES/{d.year}/{m3}/fo{d:%d}{m3}{d.year}bhav.csv.zip"
    if kind == "cm":
        if d >= UDIFF_FROM:
            return f"/content/cm/BhavCopy_NSE_CM_0_0_0_{d:%Y%m%d}_F_0000.csv.zip"
        return f"/content/historical/EQUITIES/{d.year}/{m3}/cm{d:%d}{m3}{d.year}bhav.csv.zip"
    return f"/content/indices/ind_close_all_{d:%d%m%Y}.csv"


def read_csv_bytes(b):
    if b[:2] == b"PK":
        with zipfile.ZipFile(io.BytesIO(b)) as z:
            b = z.read(z.namelist()[0])
    df = pd.read_csv(io.BytesIO(b), low_memory=False)
    df.columns = [str(c).strip() for c in df.columns]
    return df.loc[:, [c for c in df.columns if c and not c.startswith("Unnamed")]]


FO_MAP = {
    "INSTRUMENT": "instrument", "FinInstrmTp": "instrument", "SYMBOL": "symbol", "TckrSymb": "symbol",
    "EXPIRY_DT": "expiry", "XpryDt": "expiry", "STRIKE_PR": "strike", "StrkPric": "strike",
    "OPTION_TYP": "opt_type", "OptnTp": "opt_type", "OPEN": "open", "OpnPric": "open",
    "HIGH": "high", "HghPric": "high", "LOW": "low", "LwPric": "low", "CLOSE": "close", "ClsPric": "close",
    "SETTLE_PR": "settle", "SttlmPric": "settle", "CONTRACTS": "volume", "TtlTradgVol": "volume",
    "VAL_INLAKH": "value", "TtlTrfVal": "value", "OPEN_INT": "oi", "OpnIntrst": "oi",
    "CHG_IN_OI": "oi_change", "ChngInOpnIntrst": "oi_change", "FinInstrmId": "exch_token",
    "UndrlygPric": "underlying_price", "NewBrdLotQty": "lot_size",
}
CM_MAP = {
    "SYMBOL": "symbol", "TckrSymb": "symbol", "SERIES": "series", "SctySrs": "series",
    "OPEN": "open", "OpnPric": "open", "HIGH": "high", "HghPric": "high", "LOW": "low", "LwPric": "low",
    "CLOSE": "close", "ClsPric": "close", "LAST": "last", "LastPric": "last",
    "PREVCLOSE": "prev_close", "PrvsClsgPric": "prev_close", "TOTTRDQTY": "volume", "TtlTradgVol": "volume",
    "TOTTRDVAL": "value", "TtlTrfVal": "value", "TOTALTRADES": "trades", "TtlNbOfTxsExctd": "trades",
    "ISIN": "isin",
}
INSTR_MAP = {"IDO": "OPTIDX", "IDF": "FUTIDX", "STO": "OPTSTK", "STF": "FUTSTK"}


def normalize(kind, raw, d):
    if kind == "index":
        raw.columns = [safe(c).lower() for c in raw.columns]
        raw.insert(0, "date", d)
        return raw
    m = FO_MAP if kind == "fo" else CM_MAP
    df = raw.rename(columns={c: m[c] for c in raw.columns if c in m})
    df = df.loc[:, ~df.columns.duplicated()][[c for c in dict.fromkeys(m.values()) if c in df.columns]].copy()
    df.insert(0, "date", d)
    df["src_format"] = "udiff" if d >= UDIFF_FROM else "legacy"
    if kind == "fo":
        df["instrument"] = df["instrument"].astype(str).str.strip().replace(INSTR_MAP)
        df["expiry"] = pd.to_datetime(df["expiry"], errors="coerce", dayfirst=d < UDIFF_FROM)
        df["opt_type"] = df.get("opt_type", pd.Series(index=df.index, dtype=str)).fillna("XX").astype(str).str.strip()
        if "exch_token" in df:
            df["exch_token"] = df["exch_token"].astype(str)
    for c in ["symbol", "series"]:
        if c in df:
            df[c] = df[c].astype(str).str.strip()
    return df


def step_eod(cfg, st, root, dry, clock):
    e = cfg["eod"]
    miss = st.sec("eod_missing")
    end = today_ist()
    if now_ist().hour < 18:
        end -= pd.Timedelta(days=1)
    nse = None
    for kind, start in [("cm", e["equity_from"]), ("fo", e["fno_from"]), ("index", e["index_from"])]:
        known_missing = set(miss.get(kind, []))
        todo = [d for d in pd.bdate_range(start, end)
                if d.strftime("%Y-%m-%d") not in known_missing
                and not os.path.exists(os.path.join(root, "eod", kind, str(d.year), f"{d:%Y%m%d}.parquet"))]
        if dry or not todo:
            print(f"   eod {kind}: {len(todo)} days to download")
            continue
        nse = nse or NSE()
        print(f"   eod {kind}: {len(todo)} days to download ({todo[0].date()} .. {todo[-1].date()})", flush=True)
        got = 0
        for i, d in enumerate(todo, 1):
            clock.check()
            b = nse.get(eod_path(kind, d))
            if b is None:
                if (today_ist() - d).days > 7:
                    miss.setdefault(kind, []).append(d.strftime("%Y-%m-%d"))
            else:
                try:
                    atomic_parquet(normalize(kind, read_csv_bytes(b), d),
                                   os.path.join(root, "eod", kind, str(d.year), f"{d:%Y%m%d}.parquet"))
                    got += 1
                except Exception as ex:
                    print(f"   [warn] {kind} {d.date()}: {ex}")
            st.save()
            if i % 100 == 0 or i == len(todo):
                print(f"   eod {kind}: {i}/{len(todo)} checked, {got} saved", flush=True)
            time.sleep(e.get("workers_sleep_sec", 0.6))
    st.save(force=True)


# =============================================================== step 2: 1m stocks + indices
def universe_static(m, cfg):
    it = cfg["intraday"]
    eq = m[(m.exch_seg == "NSE") & m.symbol.str.endswith("-EQ")]
    u = it["equity_universe"]
    if u == "fno":
        eq = eq[eq.name.isin(set(m[(m.exch_seg == "NFO") & (m.instrumenttype == "FUTSTK")].name))]
    elif isinstance(u, list):
        eq = eq[eq.name.isin([s.upper() for s in u])]
    idx = m[(m.exch_seg == "NSE") & (m.instrumenttype == "AMXIDX")]
    if it["indices"] != "all":
        w = [x.lower() for x in it["indices"]]
        idx = idx[idx.symbol.str.lower().isin(w) | idx.name.str.lower().isin(w)]
    return eq.drop_duplicates("token"), idx.drop_duplicates("token")


def step_intraday(cfg, st, root, m, api, dry, workers):
    it = cfg["intraday"]
    eq, idx = universe_static(m, cfg)
    s = st.sec("intraday")
    floor, end = pd.Timestamp(it["floor_date"]), today_ist()
    jobs = [("equity", r.token, r.name, r.symbol) for r in eq.itertuples()] + \
           [("index", r.token, r.symbol, r.symbol) for r in idx.itertuples()]
    new = [j for j in jobs if not s.get(f"NSE:{j[1]}", {}).get("back_done")]
    old = len(jobs) - len(new)
    est = len(new) * ((end - floor).days // CHUNK_DAYS + 1) + old
    print(f"   intraday: {len(eq)} stocks + {len(idx)} indices | {len(new)} need backfill, {old} incremental")
    print(f"   intraday: up to ~{est:,} requests (backfill stops early where history ends)")
    if dry or not jobs:
        return est
    api.ensure_login()
    jobs = new + [j for j in jobs if j not in new]

    def work(job):
        seg, token, name, sym = job
        rec = dict(s.get(f"NSE:{token}", {}))
        if rec.get("back_done") and rec.get("open_last", "") >= str(last_session_day().date()):   # v2.6
            return rec, False
        if rec.get("back_done"):
            df, failed = fetch_range(api, "NSE", token, pd.Timestamp(rec["last"]), end, sym)
        else:
            hi = pd.Timestamp(rec["open_first"]) - pd.Timedelta(days=1) if rec.get("open_first") else end   # v2.6
            df, failed = fetch_range(api, "NSE", token, floor, hi, sym, backward_stop=it["stop_after_empty_chunks"])
        if not df.empty:
            df["symbol"] = sym
            for yr, g in df.groupby(df.ts.dt.year):
                merge_write(g, os.path.join(root, "1m", seg, safe(name), f"{yr}.parquet"), ["ts"])
            first, last = str(df.ts.min().date()), str(df.ts.max().date())
            rec["first"] = min(first, rec.get("first", first))
            if not failed:
                rec["last"] = max(last, rec.get("last", last))
                rec["back_done"] = True
        elif not failed and not rec.get("back_done"):
            rec["last"], rec["back_done"] = str(end.date()), True
        return rec, failed

    n, done = len(jobs), [0]

    def on_done(job, res):
        s[f"NSE:{job[1]}"] = res[0]
        st.save()
        done[0] += 1
        if done[0] % 25 == 0 or done[0] == n:
            print(f"   intraday: {done[0]}/{n} ({job[3]})  calls {api.calls:,}  {api.speed():.0f}/min  "
                  f"rate-hits {api.rate_hits}  failed {len(api.failed)}", flush=True)

    try:
        run_parallel(jobs, work, on_done, workers, api)
    finally:
        st.save(force=True)


# =============================================================== step 3: 1m derivatives (all segments)
def traded_contracts(root, since, until):
    keys, days = set(), 0
    for d in pd.bdate_range(since, until):
        p = os.path.join(root, "eod", "fo", str(d.year), f"{d:%Y%m%d}.parquet")
        if not os.path.exists(p):
            continue
        f = pd.read_parquet(p)
        f = f[pd.to_numeric(f["volume"], errors="coerce").fillna(0) > 0]
        for r in f.itertuples():
            fut = str(r.instrument).startswith("FUT")
            keys.add((r.symbol, pd.Timestamp(r.expiry).normalize(), -1.0 if fut else round(float(r.strike), 2),
                      "FUT" if fut else r.opt_type))
        days += 1
    return keys, days


def last_session_day():
    """v2.6: last trading day whose session is complete (weekends / before 15:35 -> previous weekday)."""
    n = now_ist()
    d = pd.Timestamp(n.date())
    if n.weekday() >= 5 or n.time() < dt.time(15, 35):
        d = d - pd.offsets.BDay(1)
    return pd.Timestamp(d.date())


def first_traded_map(root, since_days=150):
    """v2.6: first day each LIVE NSE F&O contract traded (NSE EOD) -> exact Angel request range."""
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
    for d in reversed(pd.bdate_range(until - pd.Timedelta(days=10), until)):
        p = os.path.join(root, "eod", "fo", str(d.year), f"{d:%Y%m%d}.parquet")
        if os.path.exists(p):
            f = pd.read_parquet(p)
            fut = f[f.instrument.astype(str).str.startswith("FUT")].sort_values("expiry")
            px = fut.groupby("symbol").close.first().to_dict()
            if "underlying_price" in f:
                px.update(f.dropna(subset=["underlying_price"]).groupby("symbol").underlying_price.first().to_dict())
            return px
    return {}


def segments_of(cfg):
    fc = cfg["fno"]
    segs = fc.get("segments") or [{"exchange": "NFO", "underlyings": fc.get("underlyings", "all"),
                                   "strikes_each_side": fc.get("strikes_each_side", "all"),
                                   "expiries": fc.get("expiries", "all")}]
    return [s for s in segs if s.get("enabled", True)]


def seg_dir(exch):
    return "fno" if exch == "NFO" else f"fno_{exch.lower()}"


def state_key(exch, tok):
    return str(tok) if exch == "NFO" else f"{exch}:{tok}"


def select_segment(m, seg, fc, root, api, st):
    exch, today = seg["exchange"], today_ist()
    df = m[(m.exch_seg == exch) & (m.expiry_dt >= today)].copy()
    it = df.instrumenttype.astype(str)
    want_fut = fc.get("include_futures", True)
    want_opt = fc.get("include_options", True) and not seg.get("futures_only", False)
    df = df[(it.str.startswith("FUT") & want_fut) | (it.str.startswith("OPT") & want_opt)]
    if seg.get("underlyings", "all") != "all":
        df = df[df.name.isin([u.upper() for u in seg["underlyings"]])]
    if seg.get("exclude"):
        df = df[~df.name.isin([u.upper() for u in seg["exclude"]])]
    if df.empty:
        return df
    ne = seg.get("expiries", "all")
    if ne != "all":
        keep = df.groupby("name").expiry_dt.apply(lambda s: set(sorted(s.unique())[:int(ne)]))
        df = df[[e in keep[n] for n, e in zip(df.name, df.expiry_dt)]]
    k = seg.get("strikes_each_side", "all")
    if k != "all" and df.instrumenttype.astype(str).str.startswith("OPT").any():
        px = eod_underlying_price(root, today) if exch == "NFO" else {}
        if not px and api is not None:      # ref price = nearest future LTP (Angel)
            futs = m[(m.exch_seg == exch) & m.instrumenttype.astype(str).str.startswith("FUT")
                     & (m.expiry_dt >= today) & m.name.isin(df.name.unique())].sort_values("expiry_dt")
            near = futs.drop_duplicates("name")
            if not near.empty:
                lt = api.ltp({exch: list(near.token)})
                px = {n: lt[str(t)] for n, t in zip(near.name, near.token) if str(t) in lt}
        keep = []
        for (n, e), g in df.groupby(["name", "expiry_dt"]):
            opt = g[g.instrumenttype.astype(str).str.startswith("OPT")]
            keep.append(g[g.instrumenttype.astype(str).str.startswith("FUT")])
            if opt.empty:
                continue
            if n not in px:
                keep.append(opt)          # no reference price -> keep all strikes
                continue
            strikes = sorted(opt.strike.unique())
            i = strikes.index(min(strikes, key=lambda s: abs(s - px[n])))
            keep.append(opt[opt.strike.isin(strikes[max(0, i - int(k)): i + int(k) + 1])])
        df = pd.concat(keep) if keep else df.iloc[0:0]
    is_opt = df.instrumenttype.astype(str).str.startswith("OPT")
    df["opt_type"] = df.symbol.str[-2:].where(is_opt, "FUT")
    df["skey"] = [-1.0 if t == "FUT" else round(float(s), 2) for t, s in zip(df.opt_type, df.strike)]
    df["exch"] = exch
    # NFO daily mode: only contracts that traded (per NSE EOD) or were never downloaded
    s = st.sec("fno")
    if exch == "NFO" and fc.get("daily_only_traded") and s.get("_last_run"):
        traded, ndays = traded_contracts(root, pd.Timestamp(s["_last_run"]), today)
        if ndays:
            kk = list(zip(df.name, df.expiry_dt.dt.normalize(), df.skey, df.opt_type))
            df = df[[(x in traded) or (state_key(exch, t) not in s) for x, t in zip(kk, df.token)]]
    return df


def step_fno(cfg, st, root, m, api, dry, workers):
    fc = cfg["fno"]
    s = st.sec("fno")
    end = today_ist()
    parts = []
    for seg in segments_of(cfg):
        sel = select_segment(m, seg, fc, root, None if dry else api, st)
        new = sum(1 for t in sel.token if state_key(seg["exchange"], t) not in s)
        print(f"   {seg['exchange']}: {len(sel):,} contracts ({sel.name.nunique() if len(sel) else 0} underlyings, "
              f"{sel.groupby(['name', 'expiry_dt']).ngroups if len(sel) else 0} expiries) | {new:,} first-time")
        parts.append(sel)
    nfo = pd.concat(parts) if parts else pd.DataFrame()
    if nfo.empty:
        return 0
    new = sum(1 for e, t in zip(nfo.exch, nfo.token) if state_key(e, t) not in s)
    est = new * max(2, fc["max_back_days"] // CHUNK_DAYS // 3) + (len(nfo) - new)
    print(f"   derivatives total: {len(nfo):,} contracts, ~{est:,} requests (rough)")
    if dry:
        return est
    api.ensure_login()
    first_traded = first_traded_map(root)          # v2.6
    opened, done_day = s.get("_open", {}), str(last_session_day().date())
    if first_traded:
        print(f"   first-traded dates from NSE EOD: {len(first_traded):,} contracts", flush=True)
    groups = sorted(nfo.groupby(["exch", "name", "expiry_dt"]), key=lambda kv: (kv[0][2], kv[0][0], kv[0][1]))

    def work(item):
        (exch, name, exp), g = item
        frames, updates = [], {}
        for r in g.itertuples():
            tok, key = str(r.token), state_key(exch, r.token)
            if opened.get(key, "") >= done_day:          # v2.6: already downloaded by sync_open.py
                continue
            if key in s:
                df, failed = fetch_range(api, exch, tok, pd.Timestamp(s[key]), end, r.symbol)
            else:
                lo = max(end - pd.Timedelta(days=fc["max_back_days"]), pd.Timestamp("2015-01-01"))
                ft = first_traded.get((name, pd.Timestamp(exp).normalize(), r.skey, r.opt_type)) if exch == "NFO" else None
                if ft is not None:                       # v2.6: exact range, no backward search
                    df, failed = fetch_range(api, exch, tok, max(ft, lo), end, r.symbol)
                else:
                    df, failed = fetch_range(api, exch, tok, lo, end, r.symbol, backward_stop=1)
            if not df.empty:
                df["symbol"], df["token"], df["strike"], df["opt_type"] = r.symbol, tok, r.skey, r.opt_type
                frames.append(df)
                if not failed:
                    updates[key] = str(df.ts.max().date())
            elif not failed and key not in s:
                updates[key] = str(end.date())
        if frames:
            out = pd.concat(frames, ignore_index=True)
            out["expiry"] = exp
            merge_write(out, os.path.join(root, "1m", seg_dir(exch), safe(name), f"{exp:%Y-%m-%d}.parquet"),
                        ["token", "ts"])
        return updates

    n, done = len(groups), [0]

    def on_done(item, updates):
        (exch, name, exp), g = item
        s.update(updates)
        st.save()
        done[0] += 1
        print(f"   fno: {done[0]}/{n} {exch} {name} {exp:%Y-%m-%d} ({len(g)})  calls {api.calls:,}  "
              f"{api.speed():.0f}/min  rate-hits {api.rate_hits}  failed {len(api.failed)}", flush=True)

    try:
        run_parallel(groups, work, on_done, workers, api)
        s["_last_run"] = str(end.date())
    finally:
        st.save(force=True)


# =============================================================== main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default=os.path.join(ROOT, "sync_config.yaml"))
    ap.add_argument("--steps", nargs="*", choices=["eod", "intraday", "fno"])
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--max-hours", type=float)
    ap.add_argument("--workers", type=int)
    a = ap.parse_args()
    cfg = yaml.safe_load(open(a.config))
    root = cfg["data_dir"] if os.path.isabs(cfg["data_dir"]) else os.path.join(ROOT, cfg["data_dir"])
    os.makedirs(root, exist_ok=True)
    steps = a.steps or cfg["steps"]
    workers = max(1, min(a.workers or cfg.get("workers") or DEFAULT_WORKERS, 6))
    st, clock = State(os.path.join(root, "state.json")), Clock(a.max_hours)
    t0 = time.time()
    print(f"sync_all  {now_ist():%Y-%m-%d %H:%M}  steps={steps}  workers={workers}  data={root}"
          f"{'  DRY-RUN' if a.dry_run else ''}")
    if now_ist().weekday() < 5 and dt.time(9, 15) <= now_ist().time() < dt.time(15, 35):
        print("[warn] market is open - today's 1m data will be partial (refetched next run)")
    api = Angel(cfg, clock, workers)
    print(f"Angel limits: ~{api.per_hour_effective():,.0f} requests/hour")
    est = 0
    try:
        if "eod" in steps:
            print("\n[1/3] NSE EOD bhavcopy")
            step_eod(cfg, st, root, a.dry_run, clock)
        m = None
        if "intraday" in steps or "fno" in steps:
            from common import load_master
            m = load_master(refresh=True)
        if "intraday" in steps:
            print("\n[2/3] 1-minute stocks + indices")
            est += step_intraday(cfg, st, root, m, api, a.dry_run, workers) or 0
        if "fno" in steps:
            print("\n[3/3] 1-minute derivatives")
            est += step_fno(cfg, st, root, m, api, a.dry_run, workers) or 0
    except (StopRun, KeyboardInterrupt) as ex:
        print(f"\nStopped ({getattr(api, 'stop_reason', '') or ex or 'Ctrl+C'}). Progress saved - run the same command again to continue.")
    finally:
        st.save(force=True)
    if a.dry_run:
        print(f"\nAngel requests (upper bound): ~{est:,} -> ~{est / api.per_hour_effective():.1f} hours")
        return
    if api.failed:
        p = os.path.join(root, f"failed_{now_ist():%Y%m%d_%H%M}.json")
        json.dump(api.failed, open(p, "w"), indent=1)
        print(f"{len(api.failed)} requests failed -> {p} (retried automatically next run)")
    print(f"\nDone in {(time.time() - t0) / 60:.1f} min, {api.calls:,} Angel calls ({api.speed():.0f}/min), "
          f"rate-limit hits {api.rate_hits}")


if __name__ == "__main__":
    main()
