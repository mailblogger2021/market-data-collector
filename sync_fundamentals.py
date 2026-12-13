"""FUNDAMENTALS - one command, first time (full history) AND every evening (only new data).

    python sync_fundamentals.py --probe                    # check every NSE endpoint (1 min)
    python sync_fundamentals.py --symbols RELIANCE TCS     # small test
    python sync_fundamentals.py --dry-run
    python sync_fundamentals.py --max-hours 10
    python sync_fundamentals.py --build-only               # rebuild analysis tables only

Parts (--only): universe events symbols xbrl delivery snapshots build
Source: NSE website (free, no login). Settings: fundamentals_config.yaml

Output (data_dir):
  universe/equity_list.parquet
  events/<dataset>/YYYY.parquet            corporate actions, board meetings, insider trades, announcements,
                                           bulk/block deals, integrated filings (results from Mar-2025)
  lists/<dataset>/SYMBOL.parquet           company info, legacy results lists, shareholding, annual reports
  xbrl_raw/... , xbrl_facts/<source>/SYMBOL.parquet  every number of every filing
  delivery/YYYY/YYYYMMDD.parquet           daily delivery %
  snapshots/<name>/YYYY-MM-DD.parquet      event calendar, FII/DII cash
  derived/quarterly_results.parquet|csv    revenue, profit, EPS, BS, CF + YoY/QoQ growth + TTM EPS
  derived/shareholding.parquet, derived/company_master.parquet
"""
import argparse, gzip, io, json, os, time, threading, datetime as dt
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
import pandas as pd
import requests
import yaml

ROOT = os.path.dirname(os.path.abspath(__file__))
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/141.0.0.0 Safari/537.36")


class StopRun(Exception):
    pass


class Blocked(Exception):
    pass


def now_ist():
    return dt.datetime.now(IST).replace(tzinfo=None)


def today():
    return pd.Timestamp(now_ist().date())


def safe(x):
    return "".join(c if c.isalnum() or c in "-_&" else "_" for c in str(x)).strip("_") or "_"


def as_text(v):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return None
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False)
    return str(v)


def text_frame(rows):
    df = pd.json_normalize(rows, sep=".") if rows else pd.DataFrame()
    for c in df.columns:
        df[c] = df[c].map(as_text).astype("object")
    return df


def atomic_parquet(df, path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.{threading.get_ident()}.tmp"
    df.to_parquet(tmp, index=False, compression="zstd")
    os.replace(tmp, path)


def merge_write(df, path, keys=None):
    if os.path.exists(path):
        df = pd.concat([pd.read_parquet(path), df], ignore_index=True)
    for c in [c for c in df.columns if df[c].dtype == object]:
        df[c] = df[c].map(as_text).astype("object")
    df = df.drop_duplicates(subset=keys if keys else None, keep="last").reset_index(drop=True)
    atomic_parquet(df, path)
    return df


def parse_date(s):
    if s is None or (isinstance(s, float) and pd.isna(s)):
        return pd.NaT
    s = str(s).strip()
    if not s or s in ("-", "None", "null"):
        return pd.NaT
    for f in ("%d-%b-%Y %H:%M:%S", "%d-%b-%Y %H:%M", "%d-%b-%Y", "%Y-%m-%d", "%Y-%m-%d %H:%M:%S",
              "%d-%m-%Y", "%d/%m/%Y", "%d-%B-%Y", "%d %b %Y", "%Y-%m-%dT%H:%M:%S"):
        try:
            return pd.Timestamp(dt.datetime.strptime(s.title() if "%b" in f or "%B" in f else s, f))
        except ValueError:
            pass
    return pd.to_datetime(s, errors="coerce", dayfirst=True)


def first_col(df, names):
    for n in names:
        if n in df.columns:
            return df[n]
    return pd.Series([None] * len(df), index=df.index, dtype=object)


class State:
    def __init__(self, path):
        self.path, self.last = path, 0
        self.d = json.load(open(path)) if os.path.exists(path) else {}

    def sec(self, *names):
        d = self.d
        for n in names:
            d = d.setdefault(n, {})
        return d

    def save(self, force=False):
        if not force and time.time() - self.last < 5:
            return
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        tmp = self.path + ".tmp"
        with open(tmp, "w") as fh:
            json.dump(self.d, fh)
        os.replace(tmp, self.path)
        self.last = time.time()


class Clock:
    def __init__(self, hours):
        self.t0, self.lim = time.time(), (hours * 3600 if hours else None)

    def check(self):
        if self.lim and time.time() - self.t0 > self.lim:
            raise StopRun("max-hours reached")


class Limiter:
    def __init__(self, per_sec):
        self.gap, self.next, self.lock = 1.0 / max(per_sec, 0.05), 0.0, threading.Lock()

    def wait(self):
        with self.lock:
            t = max(time.monotonic(), self.next)
            self.next = t + self.gap
        d = t - time.monotonic()
        if d > 0:
            time.sleep(d)


class NSE:
    """NSE website JSON API + archive files, with cookie warm-up, throttling and block detection."""

    def __init__(self, cfg, clock):
        self.hosts = list(cfg.get("nse_hosts") or ["https://www.nseindia.com"])
        self.archive_host = cfg.get("archive_host", "https://nsearchives.nseindia.com").rstrip("/")
        self.api_lim = Limiter(cfg.get("api_per_sec", 1.5))
        self.arc_lim = Limiter(cfg.get("archive_per_sec", 3))
        self.clock, self.local = clock, threading.local()
        self.host_i, self.blocks, self.calls = 0, 0, 0
        self.cookie = os.getenv("NSE_COOKIE", "")
        self.s = self._session()
        self.warm()

    def _session(self):
        s = requests.Session()
        s.headers.update({"User-Agent": UA, "Accept": "application/json, text/plain, */*",
                          "Accept-Language": "en-US,en;q=0.9", "Connection": "keep-alive"})
        if self.cookie:
            s.headers["Cookie"] = self.cookie
        return s

    @property
    def host(self):
        return self.hosts[self.host_i % len(self.hosts)]

    def warm(self):
        for path in ("/", "/companies-listing/corporate-filings-actions"):
            try:
                self.s.get(self.host + path, timeout=20, headers={"Accept": "text/html,application/xhtml+xml,*/*"})
            except Exception:
                pass

    def api(self, path, params=None):
        last = ""
        for attempt in range(6):
            self.clock.check()
            self.api_lim.wait()
            self.calls += 1
            try:
                r = self.s.get(self.host + path, params=params, timeout=60, headers={"Referer": self.host + "/"})
            except Exception as e:
                last = str(e)[:120]
                time.sleep(3 * (attempt + 1))
                if attempt == 2:
                    self.host_i += 1
                    self.warm()
                continue
            if r.status_code == 200:
                self.blocks = 0
                if not r.content.strip():
                    return None
                try:
                    return r.json()
                except ValueError:
                    last = "non-JSON answer"
                    self.warm()
                    time.sleep(2)
                    continue
            if r.status_code == 404:
                return None
            last = f"HTTP {r.status_code}"
            if r.status_code in (401, 403) and path.startswith("/api/quote"):   # v2.2: quote API needs the quote page cookie
                try:
                    self.s.get(self.host + "/get-quotes/equity", params={"symbol": (params or {}).get("symbol", "")},
                               timeout=20, headers={"Accept": "text/html,application/xhtml+xml,*/*"})
                except Exception:
                    pass
                if attempt >= 1:
                    raise RuntimeError(f"{last} - NSE quote API refused")
                time.sleep(3)
                continue
            if r.status_code in (401, 403, 429):
                self.blocks += 1
                if self.blocks >= 12:
                    raise Blocked("NSE keeps refusing (401/403). Wait 30-60 min, or set NSE_COOKIE in .env.")
                time.sleep(min(10 * 2 ** attempt, 120))
                if attempt in (1, 3):
                    self.host_i += 1
                self.warm()
            else:
                time.sleep(3 * (attempt + 1))
        raise RuntimeError(f"{path} {params}: {last}")

    def _tl_session(self):
        s = getattr(self.local, "s", None)
        if s is None:
            s = self._session()
            s.cookies.update(self.s.cookies)
            s.headers["Referer"] = self.hosts[0] + "/"
            s.headers["Accept"] = "*/*"
            self.local.s = s
        return s

    def file(self, url):
        if url.startswith("/"):
            url = self.archive_host + url
        s = self._tl_session()
        for attempt in range(4):
            self.clock.check()
            self.arc_lim.wait()
            try:
                r = s.get(url, timeout=60)
            except Exception:
                time.sleep(3 * (attempt + 1))
                continue
            if r.status_code == 200 and len(r.content) > 50:
                return r.content
            if r.status_code == 404:
                return None
            time.sleep(5 * (attempt + 1))
        return None


def rows_of(js):
    if js is None:
        return []
    if isinstance(js, list):
        return js
    if isinstance(js, dict):
        for k in ("data", "rows", "results", "Data"):
            if isinstance(js.get(k), list):
                return js[k]
        lists = [v for v in js.values() if isinstance(v, list)]
        if len(lists) == 1:
            return lists[0]
        return [js]
    return []


EVENTS = {  # name: (path, fixed params, days per request, (from, to) param names, paged)
    "integrated_filings": ("/api/integrated-filing-results",
                           {"index": "equities", "type": "Integrated Filing- Financials"}, 31,
                           ("from_date", "to_date"), True),
    "corporate_actions": ("/api/corporates-corporateActions", {"index": "equities"}, 92, ("from_date", "to_date"), False),
    "board_meetings": ("/api/corporate-board-meetings", {"index": "equities"}, 92, ("from_date", "to_date"), False),
    "insider_trading": ("/api/corporates-pit", {"index": "equities"}, 31, ("from_date", "to_date"), False),
    "announcements": ("/api/corporate-announcements", {"index": "equities"}, 7, ("from_date", "to_date"), False),
    "bulk_deals": ("/api/historicalOR/bulk-block-short-deals", {"optionType": "bulk_deals"}, 92, ("from", "to"), False),
    "block_deals": ("/api/historicalOR/bulk-block-short-deals", {"optionType": "block_deals"}, 92, ("from", "to"), False),
}
PER_SYMBOL = {
    "company_info": ("/api/quote-equity", lambda s: {"symbol": s}),
    "results_legacy_q": ("/api/corporates-financial-results", lambda s: {"index": "equities", "symbol": s, "period": "Quarterly"}),
    "results_legacy_a": ("/api/corporates-financial-results", lambda s: {"index": "equities", "symbol": s, "period": "Annual"}),
    "results_legacy_h": ("/api/corporates-financial-results", lambda s: {"index": "equities", "symbol": s, "period": "Half-Yearly"}),
    "results_comparison": ("/api/results-comparision", lambda s: {"symbol": s}),
    "shareholding": ("/api/corporate-share-holdings-master", lambda s: {"index": "equities", "symbol": s}),
    "annual_reports": ("/api/annual-reports", lambda s: {"index": "equities", "symbol": s}),
}
SNAPSHOTS = {"event_calendar": "/api/event-calendar", "fii_dii": "/api/fiidiiTradeReact"}


def fno_symbols(root):
    for p in (os.path.join(ROOT, "data", "instrument_master.parquet"),
              os.path.join(os.path.dirname(root), "instrument_master.parquet")):
        if os.path.exists(p):
            try:
                m = pd.read_parquet(p, columns=["exch_seg", "instrumenttype", "name"])
                return set(m[(m.exch_seg == "NFO") & (m.instrumenttype == "FUTSTK")].name)
            except Exception:
                pass
    return set()


def step_universe(nse, root, cfg, only_symbols):
    path = os.path.join(root, "universe", "equity_list.parquet")
    if not (os.path.exists(path) and time.time() - os.path.getmtime(path) < 20 * 3600):
        b = nse.file("/content/equities/EQUITY_L.csv")
        if b:
            df = pd.read_csv(io.BytesIO(b), dtype=str)
            df.columns = [c.strip() for c in df.columns]
            df = df.apply(lambda s: s.str.strip())
            atomic_parquet(df, path)
        elif not os.path.exists(path):
            raise RuntimeError("could not download NSE equity list (EQUITY_L.csv)")
    eq = pd.read_parquet(path)
    if "SERIES" in eq:
        eq = eq[eq.SERIES.isin(["EQ", "BE", "BZ"])]
    syms = list(eq["SYMBOL"].dropna().unique())
    fno, u = fno_symbols(root), cfg["universe"]
    if only_symbols:
        syms = [s.upper() for s in only_symbols]
    elif u == "fno":
        syms = [s for s in syms if s in fno] or sorted(fno)
    elif isinstance(u, list):
        syms = [s.upper() for s in u]
    if cfg.get("fno_first", True) and fno:
        syms = sorted(syms, key=lambda s: (s not in fno, s))
    print(f"   universe: {len(syms):,} companies ({sum(s in fno for s in syms)} F&O)")
    return syms


ALT_PARAMS = {"insider_trading": [{}, {"index": "equities", "period": "Custom"}]}   # v2.2: tried when a window is empty


def fetch_window(nse, name, lo, hi):
    path, fixed, _, (pf, pt), paged = EVENTS[name]
    p = dict(fixed)
    p[pf], p[pt] = f"{lo:%d-%m-%Y}", f"{hi:%d-%m-%Y}"
    if not paged:
        rows = rows_of(nse.api(path, p))
        for alt in (ALT_PARAMS.get(name, []) if not rows else []):
            q = dict(alt)
            q[pf], q[pt] = p[pf], p[pt]
            rows = rows_of(nse.api(path, q))
            if rows:
                break
        return rows
    out, page = [], 1
    while page <= 200:
        p.update(page=page, size=500)
        js = nse.api(path, p)
        rows = rows_of(js)
        out += rows
        total = js.get("totalCount") if isinstance(js, dict) else None
        if len(rows) < 500 or (total is not None and len(out) >= int(total)):
            break
        page += 1
    return out


def flush_events(root, name, buf):
    for yr, frames in list(buf.items()):
        df = pd.concat(frames, ignore_index=True)
        merge_write(df, os.path.join(root, "events", name, f"{yr}.parquet"), [c for c in df.columns if not c.startswith("_")])
    buf.clear()


def step_events(nse, root, cfg, st, dry):
    s, end = st.sec("events"), today()
    for name, ec in cfg["events"].items():
        if name not in EVENTS or not ec.get("enabled", True):
            continue
        start = pd.Timestamp(ec["from"])
        if s.get(name):
            start = max(start, pd.Timestamp(s[name]) - pd.Timedelta(days=cfg.get("overlap_days", 10)))
        windows, lo = [], start
        while lo <= end:
            hi = min(end, lo + pd.Timedelta(days=EVENTS[name][2] - 1))
            windows.append((lo, hi))
            lo = hi + pd.Timedelta(days=1)
        print(f"   events {name}: {start.date()} .. {end.date()}  ({len(windows)} requests)", flush=True)
        if dry:
            continue
        buf, total = {}, 0
        for i, (lo, hi) in enumerate(windows, 1):
            try:
                rows = fetch_window(nse, name, lo, hi)
            except (StopRun, Blocked, KeyboardInterrupt):
                flush_events(root, name, buf)
                raise
            except Exception as e:
                print(f"   [warn] {name} {lo.date()}..{hi.date()}: {e} - retried next run")
                break
            if rows:
                df = text_frame(rows)
                df["_window_from"], df["_fetched"] = str(lo.date()), str(end.date())
                buf.setdefault(lo.year, []).append(df)
                total += len(df)
            if len(buf) > 1 or i == len(windows) or sum(len(x) for v in buf.values() for x in v) > 50000:
                flush_events(root, name, buf)
            s[name] = str(hi.date())
            st.save()
            if i % 20 == 0 or i == len(windows):
                print(f"   events {name}: {i}/{len(windows)} windows, {total:,} rows", flush=True)
        flush_events(root, name, buf)
        st.save(force=True)


def due(rec, refresh_days, end):
    if not rec:
        return True
    if refresh_days is None:
        return False
    return (end - pd.Timestamp(rec)).days >= int(refresh_days)


def step_symbols(nse, root, cfg, st, syms, dry):
    end, todo = today(), []
    for name, pc in cfg["per_symbol"].items():
        if name not in PER_SYMBOL or not pc.get("enabled", True):
            continue
        s = st.sec("per_symbol", name)
        todo += [(sym, name) for sym in syms if due(s.get(sym), pc.get("refresh_days"), end)]
    order = {s: i for i, s in enumerate(syms)}
    todo.sort(key=lambda x: order[x[0]])
    print(f"   per-company: {len(todo):,} requests due (~{len(todo) / cfg['api_per_sec'] / 3600:.1f} h)", flush=True)
    if dry:
        return
    fails = {}
    for i, (sym, name) in enumerate(todo, 1):
        path, params = PER_SYMBOL[name]
        if fails.get(name, 0) >= 5:
            continue
        try:
            js = nse.api(path, params(sym))
            fails[name] = 0
        except (StopRun, Blocked, KeyboardInterrupt):
            raise
        except Exception as e:
            fails[name] = fails.get(name, 0) + 1
            if fails[name] <= 3:
                print(f"   [warn] {name} {sym}: {str(e)[:150]}")
            if fails[name] == 5:
                print(f"   [warn] {name}: failing repeatedly - skipped this run (derived/company_basic is built instead)")
            continue
        rows = [js] if name == "company_info" and isinstance(js, dict) else rows_of(js)
        if rows:
            df = text_frame(rows)
            df["_symbol"], df["_fetched"] = sym, str(end.date())
            keys = ["_symbol", "_fetched"] if name == "company_info" else [c for c in df.columns if not c.startswith("_")]
            merge_write(df, os.path.join(root, "lists", name, f"{safe(sym)}.parquet"), keys)
        st.sec("per_symbol", name)[sym] = str(end.date())
        st.save()
        if i % 100 == 0 or i == len(todo):
            print(f"   per-company: {i:,}/{len(todo):,} ({sym} {name})  NSE calls {nse.calls:,}", flush=True)
    st.save(force=True)


XI = "{http://www.xbrl.org/2003/instance}"
NIL = "{http://www.w3.org/2001/XMLSchema-instance}nil"


def parse_xbrl(b):
    try:                                           # v2.2: lxml fallback for inline-XBRL (XHTML) files
        root = ET.fromstring(b)
    except ET.ParseError:
        from lxml import etree as LET
        root = LET.fromstring(b, parser=LET.XMLParser(recover=True, huge_tree=True))
    ctx = {}
    for c in root.iter(XI + "context"):
        p = c.find(XI + "period")
        dims = [f"{m.get('dimension')}={''.join(m.itertext()).strip()}" for m in c.iter()
                if m.tag.rsplit("}", 1)[-1] in ("explicitMember", "typedMember")]
        ctx[c.get("id")] = (p.findtext(XI + "startDate") if p is not None else None,
                            p.findtext(XI + "endDate") if p is not None else None,
                            p.findtext(XI + "instant") if p is not None else None, ";".join(dims))
    out = []
    for el in root.iter():
        cref = el.get("contextRef")
        if cref is None:
            continue
        tag = el.tag
        if not isinstance(tag, str):
            continue
        ns, name = (tag[1:].split("}", 1) if tag.startswith("{") else ("", tag))
        txt = "" if el.get(NIL) == "true" else "".join(el.itertext()).strip()
        ix = name in ("nonFraction", "nonNumeric", "fraction") and el.get("name")   # inline XBRL fact
        if ix:
            ns, name = el.get("name").split(":", 1) if ":" in el.get("name") else ("", el.get("name"))
        try:
            num = float(txt.replace(",", "")) if txt and txt not in ("-", "--") else None
            if ix and num is not None:
                num = num * (10 ** int(el.get("scale") or 0)) * (-1 if el.get("sign") == "-" else 1)
        except ValueError:
            num = None
        s, e, i, d = ctx.get(cref, (None, None, None, ""))
        out.append({"tag": name, "ns": ns.rstrip("/").rsplit("/", 1)[-1], "context": cref, "start": s, "end": e,
                    "instant": i, "dims": d, "value": txt[:4000], "value_num": num,
                    "unit": el.get("unitRef"), "decimals": el.get("decimals")})
    return out


def filings_index(root, cfg):
    frames = []

    def add(df, source, kind):
        if df.empty or not ({"xbrl", "ixbrl"} & set(df.columns)):
            return
        x = df["xbrl"] if "xbrl" in df.columns else pd.Series([None] * len(df), index=df.index)
        if "ixbrl" in df.columns:                  # integrated filings: xbrl and/or ixbrl link
            good = x.astype(str).str.lower().str.contains(r"\.xml", regex=True, na=False)
            x = x.where(good, df["ixbrl"])
        df = df.assign(_xurl=x)
        frames.append(pd.DataFrame({
            "symbol": first_col(df, ["symbol", "_symbol"]).astype(str).str.upper(), "source": source, "kind": kind,
            "url": df["_xurl"], "period_from": first_col(df, ["fromDate", "qe_From", "from_Date"]),
            "period_end": first_col(df, ["toDate", "qe_Date", "date", "to_Date", "periodEnded"]),
            "consolidated": first_col(df, ["consolidated", "consolidatedType"]),
            "audited": first_col(df, ["audited"]), "cumulative": first_col(df, ["cumulative"]),
            "period_type": first_col(df, ["period", "relatingTo", "type_Sub"]),
            "broadcast": first_col(df, ["broadCastDate", "broadcast_Date", "creation_Date", "exchdisstime",
                                        "submissionDate", "filingDate"]),
            "revision": first_col(df, ["type_Sub", "revisedStatus"])}))

    lists = os.path.join(root, "lists")
    if cfg["xbrl"].get("results", True):
        for name in ("results_legacy_q", "results_legacy_a", "results_legacy_h"):
            d = os.path.join(lists, name)
            if os.path.isdir(d):
                for fn in os.listdir(d):
                    add(pd.read_parquet(os.path.join(d, fn)), "results", name)
        d = os.path.join(root, "events", "integrated_filings")
        if os.path.isdir(d):
            for fn in os.listdir(d):
                add(pd.read_parquet(os.path.join(d, fn)), "results", "integrated")
    d = os.path.join(lists, "shareholding")
    if os.path.isdir(d) and cfg["xbrl"].get("shareholding"):
        for fn in os.listdir(d):
            add(pd.read_parquet(os.path.join(d, fn)), "shareholding", "shareholding")
    if not frames:
        return pd.DataFrame(columns=["symbol", "source", "url", "filing_id"])
    f = pd.concat(frames, ignore_index=True)
    f = f[f.url.astype(str).str.lower().str.contains(r"\.(?:xml|xhtml|html?)", regex=True, na=False)].copy()
    f["filing_id"] = f.url.astype(str).str.rsplit("/", n=1).str[-1].str.replace(".xml", "", case=False, regex=False)
    return f.drop_duplicates(["source", "filing_id"]).reset_index(drop=True)


def step_xbrl(nse, root, cfg, st, syms, dry, clock):
    idx, done = filings_index(root, cfg), st.sec("xbrl_done")
    if not idx.empty:
        idx = idx[[fid not in done.get(src, {}) for src, fid in zip(idx.source, idx.filing_id)]]
    order = {s: i for i, s in enumerate(syms)}
    if len(syms) and not idx.empty:
        idx = idx[idx.symbol.isin(order)]
    print(f"   xbrl: {len(idx):,} filings to download (~{len(idx) / cfg['archive_per_sec'] / 3600:.1f} h)", flush=True)
    if dry or idx.empty:
        return
    idx = idx.assign(_o=idx.symbol.map(order)).sort_values(["_o", "source"])
    keep_raw, n_done, total = cfg["xbrl"].get("keep_raw", True), 0, len(idx)
    with ThreadPoolExecutor(max_workers=int(cfg.get("archive_workers", 3))) as ex:
        for (sym, src), g in idx.groupby(["symbol", "source"], sort=False):
            clock.check()
            recs = g.to_dict("records")
            blobs = list(ex.map(lambda r: nse.file(r["url"]), recs))
            facts, ok = [], []
            for r, b in zip(recs, blobs):
                if b is None:
                    continue
                try:
                    rows = parse_xbrl(b)
                except Exception:
                    rows = []
                meta = {k: as_text(r[k]) for k in ("filing_id", "kind", "period_from", "period_end", "consolidated",
                                                    "audited", "cumulative", "period_type", "broadcast", "revision")}
                for x in rows:
                    x.update(meta)
                    x["symbol"] = sym
                facts += rows
                ok.append((r, b))
            if facts:
                merge_write(pd.DataFrame(facts), os.path.join(root, "xbrl_facts", src, f"{safe(sym)}.parquet"),
                            ["filing_id", "tag", "context", "dims", "value"])
            for r, b in ok:
                if keep_raw:
                    p = os.path.join(root, "xbrl_raw", src, safe(sym), f"{safe(r['filing_id'])}.xml.gz")
                    os.makedirs(os.path.dirname(p), exist_ok=True)
                    with gzip.open(p, "wb") as fh:
                        fh.write(b)
                done.setdefault(src, {})[r["filing_id"]] = 1
            st.save()
            n_done += len(recs)
            print(f"   xbrl: {n_done:,}/{total:,}  {sym} {src}: {len(ok)}/{len(recs)} files, {len(facts):,} facts", flush=True)
    st.save(force=True)


def step_delivery(nse, root, cfg, st, dry, clock):
    dc = cfg.get("delivery", {})
    if not dc.get("enabled"):
        return
    miss = set(st.sec("delivery_missing").keys())
    end = today() - pd.Timedelta(days=0 if now_ist().hour >= 19 else 1)
    todo = [d for d in pd.bdate_range(dc["from"], end) if f"{d:%Y-%m-%d}" not in miss
            and not os.path.exists(os.path.join(root, "delivery", str(d.year), f"{d:%Y%m%d}.parquet"))]
    print(f"   delivery: {len(todo):,} days to download", flush=True)
    if dry:
        return
    got = 0
    for i, d in enumerate(todo, 1):
        clock.check()
        b = nse.file(f"/products/content/sec_bhavdata_full_{d:%d%m%Y}.csv")
        if b is None:
            if (today() - d).days > 7:
                st.sec("delivery_missing")[f"{d:%Y-%m-%d}"] = 1
        else:
            df = pd.read_csv(io.BytesIO(b), dtype=str)
            df.columns = [c.strip() for c in df.columns]
            df = df.apply(lambda s: s.str.strip())
            for c in df.columns:
                if c not in ("SYMBOL", "SERIES", "DATE1"):
                    df[c] = pd.to_numeric(df[c].replace("-", None), errors="coerce")
            df.insert(0, "date", d)
            atomic_parquet(df, os.path.join(root, "delivery", str(d.year), f"{d:%Y%m%d}.parquet"))
            got += 1
        st.save()
        if i % 100 == 0 or i == len(todo):
            print(f"   delivery: {i:,}/{len(todo):,} checked, {got:,} saved", flush=True)
    st.save(force=True)


def step_snapshots(nse, root, cfg, dry):
    for name in cfg.get("snapshots", []):
        if name not in SNAPSHOTS:
            continue
        print(f"   snapshot {name}", flush=True)
        if dry:
            continue
        try:
            rows = rows_of(nse.api(SNAPSHOTS[name]))
        except (StopRun, Blocked, KeyboardInterrupt):
            raise
        except Exception as e:
            print(f"   [warn] snapshot {name}: {e}")
            continue
        if rows:
            atomic_parquet(text_frame(rows), os.path.join(root, "snapshots", name, f"{today():%Y-%m-%d}.parquet"))


FLOW = {
    "revenue": ["RevenueFromOperations", "Revenue", "RevenueFromOperationsGross", "InterestEarned"],
    "other_income": ["OtherIncome"], "total_income": ["Income", "TotalIncome"],
    "total_expenses": ["Expenses", "TotalExpenses"], "finance_costs": ["FinanceCosts"],
    "depreciation": ["DepreciationDepletionAndAmortisationExpense", "DepreciationAndAmortisationExpense"],
    "pbt": ["ProfitBeforeTax", "ProfitLossBeforeTax", "ProfitLossFromOrdinaryActivitiesBeforeTax"],
    "tax": ["TaxExpense", "TaxExpenses"],
    "net_profit": ["ProfitLossForPeriod", "ProfitLossForThePeriod", "NetProfitLossForThePeriod"],
    "net_profit_owners": ["ProfitOrLossAttributableToOwnersOfParent", "ProfitLossAttributableToOwnersOfParent"],
    "eps_basic": ["BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations",
                  "BasicEarningsLossPerShareFromContinuingOperations",
                  "BasicEarningsPerShareAfterExtraordinaryItems", "BasicEarningsPerShareBeforeExtraordinaryItems"],
    "eps_diluted": ["DilutedEarningsLossPerShareFromContinuingAndDiscontinuedOperations",
                    "DilutedEarningsLossPerShareFromContinuingOperations",
                    "DilutedEarningsPerShareAfterExtraordinaryItems", "DilutedEarningsPerShareBeforeExtraordinaryItems"],
    "cfo": ["CashFlowsFromUsedInOperatingActivities", "NetCashFlowsFromUsedInOperatingActivities"],
    "cfi": ["CashFlowsFromUsedInInvestingActivities", "NetCashFlowsFromUsedInInvestingActivities"],
    "cff": ["CashFlowsFromUsedInFinancingActivities", "NetCashFlowsFromUsedInFinancingActivities"],
    "capex": ["PurchaseOfPropertyPlantAndEquipment", "PurchaseOfPropertyPlantAndEquipmentClassifiedAsInvestingActivities",
              "PaymentsForPropertyPlantAndEquipment"],
}
STOCK = {"total_assets": ["Assets"], "total_equity": ["Equity", "EquityAttributableToOwnersOfParent"],
         "borrowings_noncurrent": ["BorrowingsNoncurrent", "NoncurrentBorrowings"],
         "borrowings_current": ["BorrowingsCurrent", "CurrentBorrowings"],
         "cash": ["CashAndCashEquivalents"], "total_liabilities": ["Liabilities"]}
ANY = {"paid_up_capital": ["PaidUpValueOfEquityShareCapital", "EquityShareCapital"],
       "face_value": ["FaceValueOfEquityShareCapital"]}


def metrics_for_filing(g, period_end):
    g = g[(g.dims.fillna("") == "") & g.value_num.notna()]
    if g.empty:
        return {}
    end, start = pd.to_datetime(g["end"], errors="coerce"), pd.to_datetime(g["start"], errors="coerce")
    inst = pd.to_datetime(g["instant"], errors="coerce")
    pe = period_end if pd.notna(period_end) else (end.max() if end.notna().any() else inst.max())
    out = {"period_end_x": pe}
    near = lambda s: (s - pe).abs() <= pd.Timedelta(days=3)
    dur = (end - start).dt.days
    for m, tags in FLOW.items():
        for t in tags:
            x = g[(g.tag == t) & near(end)]
            if x.empty:
                continue
            d = dur[x.index]
            q = x[(d >= 80) & (d <= 100)]
            if not q.empty:
                out["q_" + m] = q.value_num.iloc[0]
            longest = d.idxmax()
            if d[longest] > 100:
                out["ytd_" + m] = x.value_num[longest]
                out["ytd_months"] = round(d[longest] / 30.4)
            break
    for m, tags in STOCK.items():
        for t in tags:
            x = g[(g.tag == t) & near(inst)]
            if not x.empty:
                out["bs_" + m] = x.value_num.iloc[0]
                break
    for m, tags in ANY.items():
        for t in tags:
            x = g[g.tag == t]
            if not x.empty:
                out[m] = x.value_num.iloc[0]
                break
    return out


def add_growth(q):
    q = q.sort_values(["symbol", "consolidated", "period_end", "broadcast_dt"])
    latest = q[q.q_revenue.notna() | q.q_net_profit.notna()]
    latest = latest.drop_duplicates(["symbol", "consolidated", "period_end"], keep="last")
    first_seen = q.groupby(["symbol", "consolidated", "period_end"]).broadcast_dt.min().rename("first_broadcast")
    latest = latest.join(first_seen, on=["symbol", "consolidated", "period_end"])
    out = []
    for _, g in latest.groupby(["symbol", "consolidated"]):
        g = g.sort_values("period_end").copy()
        pe = g.period_end
        for m in ("q_revenue", "q_net_profit", "q_net_profit_owners", "q_eps_basic"):
            if m not in g:
                continue
            v = g[m]
            for lag, nm, days in ((4, "yoy", 365), (1, "qoq", 91)):
                prev, prev_pe = v.shift(lag), pe.shift(lag)
                okp = ((pe - prev_pe).dt.days - days).abs() <= 20
                g[f"{m}_{nm}_pct"] = ((v - prev) / prev.abs() * 100).where(okp & (prev != 0)).round(2)
        if "q_eps_basic" in g:
            g["ttm_eps_basic"] = g.q_eps_basic.rolling(4).sum().where((pe - pe.shift(3)).dt.days.between(260, 290)).round(2)
        out.append(g)
    return pd.concat(out, ignore_index=True) if out else latest


def step_build(root):
    d, rows = os.path.join(root, "xbrl_facts", "results"), []
    if os.path.isdir(d):
        files = sorted(os.listdir(d))
        for i, fn in enumerate(files, 1):
            f = pd.read_parquet(os.path.join(d, fn))
            for fid, g in f.groupby("filing_id"):
                meta = g.iloc[0]
                pe = parse_date(meta.get("period_end"))
                r = {"symbol": meta["symbol"], "filing_id": fid, "kind": meta.get("kind"),
                     "consolidated": "C" if str(meta.get("consolidated", "")).strip().lower().startswith("cons") else "S",
                     "audited": meta.get("audited"), "cumulative": meta.get("cumulative"),
                     "period_type": meta.get("period_type"), "revision": meta.get("revision"),
                     "broadcast_dt": parse_date(meta.get("broadcast")), "period_end": pe}
                r.update(metrics_for_filing(g, pe))
                if pd.isna(r["period_end"]):
                    r["period_end"] = r.get("period_end_x")
                rows.append(r)
            if i % 200 == 0 or i == len(files):
                print(f"   build results: {i}/{len(files)} companies", flush=True)
    os.makedirs(os.path.join(root, "derived"), exist_ok=True)
    if rows:
        q = pd.DataFrame(rows).drop(columns=["period_end_x"], errors="ignore")
        q["period_end"] = pd.to_datetime(q.period_end, errors="coerce")
        for c in ("q_revenue", "q_net_profit"):
            if c not in q:
                q[c] = None
        atomic_parquet(q, os.path.join(root, "derived", "all_filings_metrics.parquet"))
        g = add_growth(q)
        atomic_parquet(g, os.path.join(root, "derived", "quarterly_results.parquet"))
        g.to_csv(os.path.join(root, "derived", "quarterly_results.csv"), index=False)
        print(f"   derived/quarterly_results: {len(g):,} company-quarters ({g.symbol.nunique() if len(g) else 0} companies)")
    d = os.path.join(root, "lists", "shareholding")
    if os.path.isdir(d) and os.listdir(d):
        sh = pd.concat([pd.read_parquet(os.path.join(d, f)) for f in os.listdir(d)], ignore_index=True)
        sh["as_of"] = first_col(sh, ["date", "asOnDate", "periodEnded"]).map(parse_date)
        sh["submitted"] = first_col(sh, ["submissionDate", "broadcastDate"]).map(parse_date)
        for c in ("pr_and_prgrp", "public_val", "employeeTrusts"):
            if c in sh:
                sh[c + "_pct"] = pd.to_numeric(sh[c], errors="coerce")
        atomic_parquet(sh, os.path.join(root, "derived", "shareholding.parquet"))
        print(f"   derived/shareholding: {len(sh):,} rows")
    d = os.path.join(root, "lists", "company_info")
    if os.path.isdir(d) and os.listdir(d):
        ci = pd.concat([pd.read_parquet(os.path.join(d, f)) for f in os.listdir(d)], ignore_index=True)
        ci = ci.sort_values("_fetched").drop_duplicates("_symbol", keep="last")
        atomic_parquet(ci, os.path.join(root, "derived", "company_master.parquet"))
        print(f"   derived/company_master: {len(ci):,} companies")
    try:                                           # v2.2: basics for ALL companies even if quote API is blocked
        base = pd.read_parquet(os.path.join(root, "universe", "equity_list.parquet"))
        base.columns = [str(c).strip() for c in base.columns]
        base = base.rename(columns={"SYMBOL": "symbol"})
        sd = os.path.join(root, "lists", "shareholding")
        if os.path.isdir(sd) and os.listdir(sd):
            sh = pd.concat([pd.read_parquet(os.path.join(sd, f)) for f in os.listdir(sd)], ignore_index=True)
            if "industry" in sh.columns:
                ind = sh.dropna(subset=["industry"]).drop_duplicates("_symbol", keep="last")[["_symbol", "industry"]]
                base = base.merge(ind.rename(columns={"_symbol": "symbol"}), on="symbol", how="left")
        atomic_parquet(base, os.path.join(root, "derived", "company_basic.parquet"))
        print(f"   derived/company_basic: {len(base):,} companies (equity list + industry)")
    except FileNotFoundError:
        pass


def probe(nse, sym):
    print(f"Probing NSE endpoints with {sym} (host {nse.host})\n")
    tests = [("equity list (archive)", lambda: nse.file("/content/equities/EQUITY_L.csv"))]
    for name, (path, params) in PER_SYMBOL.items():
        tests.append((name, lambda p=path, q=params(sym): nse.api(p, q)))
    d1, d0 = today(), today() - pd.Timedelta(days=30)
    for name in EVENTS:
        tests.append((name, lambda n=name: fetch_window(nse, n, d0, d1)))
    for name, path in SNAPSHOTS.items():
        tests.append((name, lambda p=path: nse.api(p)))
    ok, sample_x = 0, None
    for label, fn in tests:
        try:
            r = fn()
            if isinstance(r, bytes):
                print(f"  OK    {label:22s} {len(r):,} bytes")
                ok += 1
                continue
            rows = [r] if label == "company_info" and isinstance(r, dict) else rows_of(r)
            keys = list(rows[0].keys())[:12] if rows and isinstance(rows[0], dict) else []
            print(f"  {'OK   ' if rows else 'EMPTY'} {label:22s} {len(rows):,} rows  keys={keys}")
            ok += bool(rows)
            for x in rows:
                if isinstance(x, dict) and str(x.get("xbrl", "")).lower().endswith(".xml") and sample_x is None:
                    sample_x = x["xbrl"]
        except Exception as e:
            print(f"  FAIL  {label:22s} {str(e)[:150]}")
    try:
        a1, a2 = fetch_window(nse, "bulk_deals", d0, d1), fetch_window(nse, "block_deals", d0, d1)
        if a1 and a1 == a2:
            print("\n  [warn] bulk_deals and block_deals returned IDENTICAL rows - NSE may ignore the block parameter")
    except Exception:
        pass
    if sample_x:
        b = nse.file(sample_x)
        facts = parse_xbrl(b) if b else []
        found = sorted({f['tag'] for f in facts} & {t for v in FLOW.values() for t in v})
        print(f"\n  XBRL sample: {sample_x.rsplit('/', 1)[-1]} -> {len(facts)} facts; key tags: {found[:8]}")
    print(f"\n{ok}/{len(tests)} endpoints returned data.")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default=os.path.join(ROOT, "fundamentals_config.yaml"))
    ap.add_argument("--only", nargs="*", choices=["universe", "events", "symbols", "xbrl", "delivery", "snapshots", "build"])
    ap.add_argument("--symbols", nargs="*")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--max-hours", type=float)
    ap.add_argument("--build-only", action="store_true")
    ap.add_argument("--probe", nargs="?", const="RELIANCE")
    a = ap.parse_args()
    try:
        from dotenv import load_dotenv
        load_dotenv(os.path.join(ROOT, ".env"))
    except ImportError:
        pass
    cfg = yaml.safe_load(open(a.config))
    root = cfg["data_dir"] if os.path.isabs(cfg["data_dir"]) else os.path.join(ROOT, cfg["data_dir"])
    os.makedirs(root, exist_ok=True)
    parts = ["build"] if a.build_only else (a.only or ["universe", "events", "symbols", "xbrl", "delivery", "snapshots", "build"])
    st, clock = State(os.path.join(root, "state.json")), Clock(a.max_hours)
    t0 = time.time()
    print(f"sync_fundamentals  {now_ist():%Y-%m-%d %H:%M}  parts={parts}  data={root}{'  DRY-RUN' if a.dry_run else ''}")
    if parts == ["build"]:
        step_build(root)
        return
    nse = NSE(cfg, clock)
    if a.probe:
        probe(nse, a.probe.upper())
        return
    try:
        syms = step_universe(nse, root, cfg, a.symbols) if set(parts) & {"universe", "symbols", "xbrl"} else []
        if "events" in parts:
            print("\n[events] date-range datasets")
            step_events(nse, root, cfg, st, a.dry_run)
        if "symbols" in parts:
            print("\n[symbols] per-company lists")
            step_symbols(nse, root, cfg, st, syms, a.dry_run)
        if "xbrl" in parts:
            print("\n[xbrl] filing documents")
            step_xbrl(nse, root, cfg, st, syms, a.dry_run, clock)
        if "delivery" in parts:
            print("\n[delivery] daily delivery %")
            step_delivery(nse, root, cfg, st, a.dry_run, clock)
        if "snapshots" in parts:
            print("\n[snapshots]")
            step_snapshots(nse, root, cfg, a.dry_run)
        if "build" in parts and not a.dry_run:
            print("\n[build] analysis tables")
            step_build(root)
    except (StopRun, KeyboardInterrupt) as e:
        print(f"\nStopped ({e or 'Ctrl+C'}). Progress saved - run the same command again to continue.")
    except Blocked as e:
        print(f"\nBLOCKED: {e}\nProgress saved - run again later.")
    finally:
        st.save(force=True)
    print(f"\nDone in {(time.time() - t0) / 60:.1f} min, {nse.calls:,} NSE API calls")


if __name__ == "__main__":
    main()
