"""EVERYTHING ELSE - one command, first time (backfill) AND every evening.

    python sync_extra.py --probe              # test every source (2-3 min) - run this first
    python sync_extra.py --dry-run
    python sync_extra.py                      # all parts
    python sync_extra.py --only daily macro   # some parts
    python sync_extra.py --max-hours 6

Parts (--only):
  daily      NSE/BSE daily report files: participant-wise OI & volume, FII derivative stats, F&O ban list,
             MWPL, price bands, VaR margins, short selling, MTF, NSE currency EOD, BSE equity + F&O EOD
  snapshots  ASM/GSM surveillance, holidays, IPOs, symbol/name changes, lot sizes, index constituents
  macro      FRED (Fed rate, US yields/CPI, Brent, India CPI/yields) + Yahoo (gold, crude, USD/INR,
             world indices, VIX)
  events     GDELT conflict/news-volume timelines + headlines, IMF PortWatch chokepoint ship transits,
             RSS headlines (ET, Moneycontrol, PIB, RBI, SEBI, NSE)
  derive     symbol-change map, split/bonus adjustment factors, delisted list, market breadth,
             PCR / max pain, IPO lock-in dates, index additions/removals, events calendar

Settings + every URL: extra_config.yaml.   Output: data/extra/...
"""
import argparse, gzip, io, json, os, re, time, threading, zipfile, datetime as dt
import xml.etree.ElementTree as ET
from urllib.parse import quote
import pandas as pd
import requests
import yaml

ROOT = os.path.dirname(os.path.abspath(__file__))
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/141.0.0.0 Safari/537.36")
PARTS = ["daily", "snapshots", "macro", "events", "derive"]


class StopRun(Exception):
    pass


# =============================================================== helpers
def now_ist():
    return dt.datetime.now(IST).replace(tzinfo=None)


def today():
    return pd.Timestamp(now_ist().date())


def safe(x):
    return "".join(c if c.isalnum() or c in "-_&=" else "_" for c in str(x)).strip("_") or "_"


def atomic_parquet(df, path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = f"{path}.{threading.get_ident()}.tmp"
    df.to_parquet(tmp, index=False, compression="zstd")
    os.replace(tmp, path)


def as_text(v):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return None
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False)
    return str(v)


def textify(df):
    for c in df.columns:
        if df[c].dtype == object:
            df[c] = df[c].map(as_text).astype("object")
    return df


def merge_write(df, path, keys=None):
    if os.path.exists(path):
        df = pd.concat([pd.read_parquet(path), df], ignore_index=True)
    df = textify(df)
    df = df.drop_duplicates(subset=keys, keep="last").reset_index(drop=True)
    atomic_parquet(df, path)
    return df


def parse_date(s):
    if s is None or (isinstance(s, float) and pd.isna(s)):
        return pd.NaT
    s = str(s).strip()
    for f in ("%d-%b-%Y", "%d-%b-%Y %H:%M:%S", "%d-%m-%Y", "%Y-%m-%d", "%d/%m/%Y", "%d-%B-%Y", "%d %b %Y", "%b %d, %Y"):
        try:
            return pd.Timestamp(dt.datetime.strptime(s.title() if "%b" in f or "%B" in f else s, f))
        except ValueError:
            pass
    return pd.to_datetime(s, errors="coerce", dayfirst=True)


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
        if lists:                                  # e.g. ASM: {"longterm": {...}, "shortterm": ...}
            out = []
            for k, v in js.items():
                if isinstance(v, list):
                    out += [{"_list": k, **x} if isinstance(x, dict) else {"_list": k, "value": x} for x in v]
            return out
        nested = []
        for k, v in js.items():                    # {"longterm": {"data": [...]}}
            if isinstance(v, dict) and isinstance(v.get("data"), list):
                nested += [{"_list": k, **x} for x in v["data"] if isinstance(x, dict)]
        return nested or [js]
    return []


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


# =============================================================== HTTP (per-website sessions + limits)
class Web:
    HOME = {"nse": "https://www.nseindia.com", "bse": "https://www.bseindia.com",
            "niftyindices": "https://www.niftyindices.com"}

    def __init__(self, cfg, clock):
        self.rates, self.clock = cfg.get("rates", {}), clock
        self.sessions, self.next_t, self.lock = {}, {}, threading.Lock()
        self.calls = 0
        self.nse_cookie = os.getenv("NSE_COOKIE", "")

    @staticmethod
    def host_of(url):
        u = url.lower()
        for k in ("nseindia", "bseindia", "niftyindices", "gdeltproject", "yahoo", "stlouisfed", "arcgis"):
            if k in u:
                return {"nseindia": "nse", "bseindia": "bse", "gdeltproject": "gdelt"}.get(k, k)
        return "default"

    def _session(self, host):
        s = self.sessions.get(host)
        if s is None:
            s = requests.Session()
            s.headers.update({"User-Agent": UA, "Accept": "*/*", "Accept-Language": "en-US,en;q=0.9"})
            if host in self.HOME:
                s.headers["Referer"] = self.HOME[host] + "/"
                if host == "nse" and self.nse_cookie:
                    s.headers["Cookie"] = self.nse_cookie
                try:
                    s.get(self.HOME[host], timeout=20, headers={"Accept": "text/html,*/*"})
                except Exception:
                    pass
            self.sessions[host] = s
        return s

    def _wait(self, host):
        rate = float(self.rates.get(host, self.rates.get("default", 2)))
        with self.lock:
            t = max(time.monotonic(), self.next_t.get(host, 0))
            self.next_t[host] = t + 1.0 / max(rate, 0.01)
        d = t - time.monotonic()
        if d > 0:
            time.sleep(d)

    def get(self, url, params=None, kind="bytes", tries=4, host=None):
        """kind: bytes | json | text. Returns None on 404 / not found."""
        host = host or self.host_of(url)
        last = ""
        for attempt in range(tries):
            self.clock.check()
            self._wait(host)
            self.calls += 1
            s = self._session(host)
            try:
                r = s.get(url, params=params, timeout=60)
            except Exception as e:
                last = str(e)[:120]
                time.sleep(2 * (attempt + 1))
                continue
            if r.status_code == 200:
                if kind == "json":
                    try:
                        return r.json()
                    except ValueError:
                        last = "non-JSON answer"
                        self.sessions.pop(host, None)
                        time.sleep(2)
                        continue
                if len(r.content) < 20 or (kind == "bytes" and r.content.lstrip()[:15].lower().startswith(b"<!doctype html")):
                    return None                    # HTML error page instead of a file
                return r.text if kind == "text" else r.content
            if r.status_code == 404:
                return None
            last = f"HTTP {r.status_code}"
            if r.status_code in (401, 403, 429):
                self.sessions.pop(host, None)       # new session + cookies
                time.sleep(min(5 * 2 ** attempt, 60))
            else:
                time.sleep(2 * (attempt + 1))
        raise RuntimeError(f"{url}: {last}")


def read_table(b, spec):
    """bytes (csv / zip / excel) -> DataFrame (all text columns, stripped). v2.2: auto-skip title lines."""
    import warnings
    if b[:2] == b"PK":
        with zipfile.ZipFile(io.BytesIO(b)) as z:
            names = [n for n in z.namelist() if not n.endswith("/")]
            b = z.read(names[0])
    if spec.get("parse") == "excel" or b[:4] == b"\xd0\xcf\x11\xe0":
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            df = pd.read_excel(io.BytesIO(b), header=None, dtype=str)
    else:
        txt = b.decode("utf-8", errors="replace")
        skip = spec.get("skiprows", 0)
        hdr = None if spec.get("header") == "none" else "infer"
        if hdr and "skiprows" not in spec:              # title line(s) above the real header
            counts = [sum(1 for x in ln.split(",") if x.strip().strip('"')) for ln in txt.splitlines()[:40]]  # v2.3
            if counts and counts[0] < 2 and max(counts) >= 2:
                skip = next(i for i, c in enumerate(counts) if c >= 2)
        df = pd.read_csv(io.StringIO(txt), dtype=str, skiprows=skip, header=hdr, on_bad_lines="skip",
                         skipinitialspace=True)
    df.columns = [str(c).strip() for c in df.columns]
    df = df.loc[:, [c for c in df.columns if c and not c.startswith("Unnamed")]]
    for c in df.columns:
        df[c] = df[c].astype(str).str.strip().replace({"nan": None, "": None})
    return df.dropna(how="all")


def get_first(web, urls, **kw):
    """v2.2: try URL candidates in order; first file found wins."""
    last = None
    for u in urls:
        try:
            b = web.get(u, **kw)
        except (StopRun, KeyboardInterrupt):
            raise
        except Exception as e:
            last = e
            continue
        if b:
            return b
    if last is not None and len(urls) == 1:
        raise last
    return None


def fred_series(web, sid):
    """v2.2: FRED official API if FRED_API_KEY is set in .env, else the public CSV."""
    key = os.getenv("FRED_API_KEY", "").strip()
    if key:
        js = web.get("https://api.stlouisfed.org/fred/series/observations",
                     params={"series_id": sid, "api_key": key, "file_type": "json"}, kind="json", tries=3)
        df = pd.DataFrame([{"date": o.get("date"), "value": o.get("value")} for o in (js or {}).get("observations", [])])
    else:
        t = web.get("https://fred.stlouisfed.org/graph/fredgraph.csv", params={"id": sid}, kind="text", tries=2)
        if not t or "," not in t:
            return pd.DataFrame(columns=["date", "value"])
        df = pd.read_csv(io.StringIO(t))
        df.columns = ["date", "value"]
    if df.empty:
        return pd.DataFrame(columns=["date", "value"])
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    return df.dropna()


# =============================================================== 1) daily files
def step_daily(web, cfg, root, st, dry, only_names=None):
    nse = cfg["nse_archive"].rstrip("/")
    end = today() - pd.Timedelta(days=0 if now_ist().hour >= 19 else 1)
    limit = int(cfg.get("stop_after_missing", 25))
    for name, spec in cfg["daily_files"].items():
        if (only_names and name not in only_names) or not spec.get("enabled", True):
            continue
        s = st.sec("daily", name)
        floor = pd.Timestamp(spec["from"])
        if s.get("history_start"):
            floor = max(floor, pd.Timestamp(s["history_start"]))
        missing = set(s.get("missing", []))
        out_dir = os.path.join(root, "daily", name)
        last_day = min(end, pd.Timestamp(spec["to"])) if spec.get("to") else end
        days = [d for d in pd.bdate_range(floor, last_day)[::-1]    # newest first
                if f"{d:%Y-%m-%d}" not in missing
                and not os.path.exists(os.path.join(out_dir, str(d.year), f"{d:%Y%m%d}.parquet"))
                and not os.path.exists(os.path.join(out_dir, "raw", str(d.year), f"{d:%Y%m%d}.gz"))]
        print(f"   {name}: {len(days):,} days to check", flush=True)
        if dry or not days:
            continue
        got, miss_run, ever = 0, 0, bool(s.get("found"))
        for i, d in enumerate(days, 1):
            try:
                b = get_first(web, [u.format(nse=nse, d=d) for u in (spec.get("urls") or [spec["url"]])],
                              host=spec.get("host"))
            except (StopRun, KeyboardInterrupt):
                raise
            except Exception as e:
                print(f"   [warn] {name} {d.date()}: {e} - will retry next run")
                break
            if b is None:
                miss_run += 1
                if (today() - d).days > 7:
                    s.setdefault("missing", []).append(f"{d:%Y-%m-%d}")
                if miss_run >= limit:
                    if ever:
                        s["history_start"] = f"{d:%Y-%m-%d}"
                        print(f"   {name}: {limit} missing days in a row -> history starts ~{d.date()}")
                    else:
                        s["missing"] = [x for x in s.get("missing", []) if x < f"{days[0] - pd.Timedelta(days=60):%Y-%m-%d}"]
                        print(f"   [warn] {name}: nothing found in the last {limit} trading days - "
                              f"the URL pattern may have changed. Check: python sync_extra.py --probe")
                    break
                continue
            miss_run, ever = 0, True
            s["found"] = True
            try:
                df = read_table(b, spec)
                df.insert(0, "date", d)
                atomic_parquet(textify(df), os.path.join(out_dir, str(d.year), f"{d:%Y%m%d}.parquet"))
            except Exception:
                p = os.path.join(out_dir, "raw", str(d.year), f"{d:%Y%m%d}.gz")
                os.makedirs(os.path.dirname(p), exist_ok=True)
                with gzip.open(p, "wb") as fh:
                    fh.write(b)
            got += 1
            st.save()
            if i % 100 == 0:
                print(f"   {name}: {i:,}/{len(days):,} checked, {got:,} saved", flush=True)
        print(f"   {name}: {got:,} files saved", flush=True)
        st.save(force=True)


# =============================================================== 2) snapshots
def step_snapshots(web, cfg, root, dry):
    nse, day = cfg["nse_archive"].rstrip("/"), f"{today():%Y-%m-%d}"
    for name, spec in cfg.get("snapshots", {}).items():
        path = os.path.join(root, "snapshots", name, f"{day}.parquet")
        print(f"   snapshot {name}", flush=True)
        if dry:
            continue
        try:
            if "api" in spec:
                df = pd.json_normalize(rows_of(web.get("https://www.nseindia.com" + spec["api"],
                                                       params=spec.get("params"), kind="json", host="nse")))
            else:
                b = web.get(spec["url"].format(nse=nse))
                df = read_table(b, spec) if b else pd.DataFrame()
        except (StopRun, KeyboardInterrupt):
            raise
        except Exception as e:
            print(f"   [warn] {name}: {e}")
            continue
        if not df.empty:
            atomic_parquet(textify(df), path)
        else:
            print(f"   [warn] {name}: empty")
    ic = cfg.get("index_constituents")
    if ic:
        print(f"   index constituents: {len(ic['files'])} indices", flush=True)
        if dry:
            return
        frames = []
        for f in ic["files"]:
            try:
                b = web.get(ic["url"].format(file=f), host="niftyindices")
                if b is None:
                    b = web.get(f"{nse}/content/indices/{f}")
            except (StopRun, KeyboardInterrupt):
                raise
            except Exception as e:
                print(f"   [warn] {f}: {e}")
                continue
            if b:
                df = read_table(b, {})
                df.insert(0, "index_file", f)
                frames.append(df)
            else:
                print(f"   [warn] {f}: not found")
        if frames:
            atomic_parquet(textify(pd.concat(frames, ignore_index=True)),
                           os.path.join(root, "snapshots", "index_constituents", f"{day}.parquet"))


# =============================================================== 3) macro
def step_macro(web, cfg, root, st, dry):
    fr = cfg.get("fred", {})
    s = st.sec("macro")
    if fr:
        due = not s.get("fred") or (today() - pd.Timestamp(s["fred"])).days >= int(fr.get("refresh_days", 1))
        print(f"   FRED: {len(fr['series'])} series {'(due)' if due else '(fresh)'}", flush=True)
        if due and not dry:
            ok = fails = 0
            for sid, nm in fr["series"].items():
                try:
                    df = fred_series(web, sid)
                except (StopRun, KeyboardInterrupt):
                    raise
                except Exception as e:
                    fails += 1
                    print(f"   [warn] FRED {sid}: {str(e)[:150]}")
                    if fails >= 2 and ok == 0:
                        print("   [warn] FRED unreachable from this network - skipping the rest. Fix: free API key "
                              "(fred.stlouisfed.org > My Account > API Keys) -> add FRED_API_KEY=... to .env")
                        break
                    continue
                if df.empty:
                    print(f"   [warn] FRED {sid}: no data")
                    continue
                df.insert(1, "series", sid)
                df.insert(2, "name", nm)
                atomic_parquet(df, os.path.join(root, "macro", "fred", f"{safe(nm)}.parquet"))
                ok += 1
            print(f"   FRED: {ok}/{len(fr['series'])} saved")
            s["fred"] = f"{today():%Y-%m-%d}"
    yc = cfg.get("yahoo", {})
    if yc:
        ys = st.sec("macro", "yahoo")
        print(f"   Yahoo: {len(yc['symbols'])} symbols", flush=True)
        if not dry:
            ok = 0
            for sym, nm in yc["symbols"].items():
                start = pd.Timestamp(ys[sym]) - pd.Timedelta(days=10) if ys.get(sym) else pd.Timestamp(yc["from"])
                p1 = int(start.tz_localize("UTC").timestamp())
                p2 = int(time.time()) + 86400
                try:
                    js = web.get(f"https://query1.finance.yahoo.com/v8/finance/chart/{quote(sym)}",
                                 params={"period1": p1, "period2": p2, "interval": "1d", "events": "div,split"},
                                 kind="json")
                    res = (((js or {}).get("chart") or {}).get("result") or [None])[0]
                except (StopRun, KeyboardInterrupt):
                    raise
                except Exception as e:
                    print(f"   [warn] Yahoo {sym}: {e}")
                    continue
                if not res or not res.get("timestamp"):
                    print(f"   [warn] Yahoo {sym}: no data")
                    continue
                q = res["indicators"]["quote"][0]
                df = pd.DataFrame({"date": pd.to_datetime(res["timestamp"], unit="s", utc=True)
                                   .tz_convert(res.get("meta", {}).get("exchangeTimezoneName") or "UTC")
                                   .tz_localize(None).normalize(),
                                   "open": q.get("open"), "high": q.get("high"), "low": q.get("low"),
                                   "close": q.get("close"), "volume": q.get("volume")})
                adj = (res["indicators"].get("adjclose") or [{}])[0].get("adjclose")
                if adj:
                    df["adj_close"] = adj
                df = df.dropna(subset=["close"])
                df.insert(1, "symbol", sym)
                df.insert(2, "name", nm)
                path = os.path.join(root, "macro", "yahoo", f"{safe(nm)}.parquet")
                merge_write(df, path, ["date"])
                ys[sym] = f"{df.date.max():%Y-%m-%d}"
                ok += 1
                st.save()
            print(f"   Yahoo: {ok}/{len(yc['symbols'])} updated")
    st.save(force=True)


# =============================================================== 4) events / shocks / news
def gdelt_url(q, mode, extra):
    return "https://api.gdeltproject.org/api/v2/doc/doc", dict({"query": q, "mode": mode, "format": "json"}, **extra)


def step_events(web, cfg, root, st, dry):
    g = cfg.get("gdelt")
    s = st.sec("events")
    if g:
        print(f"   GDELT: {len(g['queries'])} topics (timeline + headlines)", flush=True)
        if not dry:
            gdelt_dead = False
            for name, q in g["queries"].items():
                if gdelt_dead:
                    print("   GDELT unreachable - remaining topics skipped (topic_news below still runs)")
                    break
                gs = st.sec("events", "gdelt", name)
                start = pd.Timestamp(gs["timeline"]) - pd.Timedelta(days=3) if gs.get("timeline") else pd.Timestamp(g["timeline_from"])
                rows, lo = [], start
                while lo <= today():
                    hi = min(today() + pd.Timedelta(days=1), lo + pd.DateOffset(years=1))
                    url, p = gdelt_url(q, "timelinevolraw", {"startdatetime": f"{lo:%Y%m%d}000000",
                                                             "enddatetime": f"{hi:%Y%m%d}000000", "timelinesmooth": 0})
                    try:
                        js = web.get(url, params=p, kind="json", tries=2)
                    except (StopRun, KeyboardInterrupt):
                        raise
                    except Exception as e:
                        print(f"   [warn] GDELT {name}: {str(e)[:150]}")
                        gdelt_dead = True
                        break
                    for series in (js or {}).get("timeline", []):
                        for x in series.get("data", []):
                            rows.append({"date": pd.to_datetime(str(x.get("date"))[:8], format="%Y%m%d", errors="coerce"),
                                         "topic": name, "series": series.get("series"),
                                         "value": x.get("value"), "norm": x.get("norm")})
                    lo = hi
                if rows:
                    df = pd.DataFrame(rows).dropna(subset=["date"])
                    df = df.pivot_table(index=["date", "topic"], columns="series", values="value", aggfunc="last").reset_index()
                    df.columns = [safe(c).lower() for c in df.columns]
                    merge_write(df, os.path.join(root, "events", "gdelt_timeline", f"{name}.parquet"), ["date", "topic"])
                    gs["timeline"] = f"{df.date.max():%Y-%m-%d}"
                url, p = gdelt_url(q, "artlist", {"timespan": "1d", "maxrecords": int(g.get("headlines_per_day", 75)),
                                                  "sort": "hybridrel"})
                try:
                    if gdelt_dead:
                        raise RuntimeError("GDELT unreachable")
                    js = web.get(url, params=p, kind="json", tries=2)
                    arts = (js or {}).get("articles", [])
                except (StopRun, KeyboardInterrupt):
                    raise
                except Exception as e:
                    print(f"   [warn] GDELT headlines {name}: {e}")
                    arts = []
                if arts:
                    df = pd.DataFrame([{k: a.get(k) for k in ("seendate", "title", "url", "domain", "language", "sourcecountry")}
                                       for a in arts])
                    df.insert(0, "topic", name)
                    merge_write(df, os.path.join(root, "events", "gdelt_headlines", f"{today():%Y-%m}.parquet"), ["topic", "url"])
                print(f"   GDELT {name}: timeline {'ok' if rows else 'empty'}, {len(arts)} headlines", flush=True)
                st.save()
    tn = cfg.get("topic_news") or {}          # v2.2: Google News RSS per topic (works when GDELT is blocked)
    if tn:
        print(f"   topic news: {len(tn)} topics", flush=True)
        if not dry:
            rows = []
            for name, q in tn.items():
                try:
                    b = web.get("https://news.google.com/rss/search",
                                params={"q": q, "hl": "en-IN", "gl": "IN", "ceid": "IN:en"}, tries=2)
                    items = parse_rss(b) if b else []
                except (StopRun, KeyboardInterrupt):
                    raise
                except Exception as e:
                    print(f"   [warn] topic news {name}: {str(e)[:100]}")
                    continue
                for it in items:
                    it["topic"] = name
                rows += items
                print(f"   topic news {name}: {len(items)} headlines", flush=True)
            if rows:
                df = pd.DataFrame(rows)
                df["fetched"] = now_ist().isoformat(timespec="minutes")
                tdir = os.path.join(root, "events", "topic_news")
                merge_write(df, os.path.join(tdir, f"{today():%Y-%m}.parquet"), ["topic", "link"])
                h = pd.concat([pd.read_parquet(os.path.join(tdir, f)) for f in os.listdir(tdir) if f.endswith(".parquet")],
                              ignore_index=True)
                h["date"] = pd.to_datetime(h["published"], errors="coerce", utc=True, format="mixed").dt.tz_convert(None).dt.normalize()
                tl = h.dropna(subset=["date"]).groupby(["date", "topic"]).size().rename("headlines").reset_index()
                atomic_parquet(tl, os.path.join(root, "events", "topic_news_timeline.parquet"))
    pw = cfg.get("portwatch")
    if pw:
        due = not s.get("portwatch") or (today() - pd.Timestamp(s["portwatch"])).days >= int(pw.get("refresh_days", 3))
        print(f"   PortWatch chokepoints {'(due)' if due else '(fresh)'}", flush=True)
        if due and not dry:
            rows, off = [], 0
            while off < 500000:
                try:
                    js = web.get(pw["url"], params={"where": "1=1", "outFields": "*", "f": "json",
                                                    "resultOffset": off, "resultRecordCount": 2000,
                                                    "orderByFields": "ObjectId"}, kind="json", tries=2)
                except (StopRun, KeyboardInterrupt):
                    raise
                except Exception as e:
                    print(f"   [warn] PortWatch: {e}")
                    break
                feats = (js or {}).get("features", [])
                rows += [f.get("attributes", {}) for f in feats]
                if not feats or not (js or {}).get("exceededTransferLimit", len(feats) >= 2000):
                    break
                off += len(feats)
            if not rows and pw.get("csv_url"):
                try:
                    b = web.get(pw["csv_url"], tries=2)
                    if b:
                        rows = pd.read_csv(io.BytesIO(b)).to_dict("records")
                        print("   PortWatch: used CSV download fallback")
                except (StopRun, KeyboardInterrupt):
                    raise
                except Exception as e:
                    print(f"   [warn] PortWatch CSV: {str(e)[:120]}")
            if rows:
                df = pd.DataFrame(rows)
                for c in df.columns:
                    if c.lower() == "date" and pd.api.types.is_numeric_dtype(df[c]):
                        df[c] = pd.to_datetime(df[c], unit="ms")
                atomic_parquet(textify(df), os.path.join(root, "events", "portwatch_chokepoints.parquet"))
                s["portwatch"] = f"{today():%Y-%m-%d}"
                print(f"   PortWatch: {len(df):,} rows")
    feeds = [f for f in cfg.get("rss", []) if f.get("enabled", True)]
    if feeds:
        print(f"   RSS: {len(feeds)} feeds", flush=True)
        if not dry:
            rows = []
            for f in feeds:
                try:
                    b = web.get(f["url"], tries=2)
                    items = parse_rss(b) if b else []
                except (StopRun, KeyboardInterrupt):
                    raise
                except Exception as e:
                    print(f"   [warn] RSS {f['name']}: {str(e)[:100]}")
                    continue
                for it in items:
                    it["feed"] = f["name"]
                rows += items
                print(f"   RSS {f['name']}: {len(items)} items", flush=True)
            if rows:
                df = pd.DataFrame(rows)
                df["fetched"] = now_ist().isoformat(timespec="minutes")
                merge_write(df, os.path.join(root, "events", "news_headlines", f"{today():%Y-%m}.parquet"), ["feed", "link", "title"])
    st.save(force=True)


def parse_rss(b):
    root = ET.fromstring(b)
    out = []
    for it in root.iter():
        tag = it.tag.rsplit("}", 1)[-1]
        if tag not in ("item", "entry"):
            continue
        get = lambda *names: next((("".join(c.itertext()).strip() or c.get("href")) for c in it
                                   if c.tag.rsplit("}", 1)[-1] in names), None)
        out.append({"title": get("title"), "link": get("link", "guid", "id"),
                    "published": get("pubDate", "published", "updated", "date")})
    return out


# =============================================================== 5) derived tables
def latest_snapshot(root, name):
    d = os.path.join(root, "snapshots", name)
    if not os.path.isdir(d) or not os.listdir(d):
        return None
    return pd.read_parquet(os.path.join(d, sorted(os.listdir(d))[-1]))


def find_col(df, *keys):
    for c in df.columns:
        cl = str(c).lower().replace(" ", "").replace("_", "")
        if any(k in cl for k in keys):
            return c
    return None


def derive_symbol_changes(root):
    df = latest_snapshot(root, "symbol_changes")
    if df is None or df.empty:
        return "no symbol_changes snapshot"
    cols = list(df.columns)
    if all(str(c).isdigit() for c in cols) or len(cols) < 3:
        return "unknown format"
    old = find_col(df, "old", "prev") or cols[1]
    new = find_col(df, "new") or cols[2]
    date = find_col(df, "date", "applicable", "effective") or cols[-1]
    out = pd.DataFrame({"old_symbol": df[old].str.upper().str.strip(), "new_symbol": df[new].str.upper().str.strip(),
                        "effective_date": df[date].map(parse_date)}).dropna(subset=["old_symbol", "new_symbol"])
    atomic_parquet(out, os.path.join(root, "derived", "symbol_changes.parquet"))
    return f"{len(out):,} symbol changes"


BONUS = re.compile(r"bonus[^0-9]*(\d+)\s*:\s*(\d+)", re.I)
SPLIT = re.compile(r"(?:split|sub-?division).*?(?:rs\.?|re\.?|inr)\s*([\d.]+).*?(?:rs\.?|re\.?|inr)\s*([\d.]+)", re.I)


def derive_adjustments(root, fund_dir):
    d = os.path.join(fund_dir, "events", "corporate_actions")
    if not os.path.isdir(d):
        return "no corporate actions yet (run sync_fundamentals.py)"
    ca = pd.concat([pd.read_parquet(os.path.join(d, f)) for f in os.listdir(d)], ignore_index=True)
    subj, exd, sym = find_col(ca, "subject", "purpose"), find_col(ca, "exdate"), find_col(ca, "symbol")
    if not (subj and exd and sym):
        return f"corporate actions columns not recognised: {list(ca.columns)[:10]}"
    rows = []
    for s, e, t in zip(ca[sym], ca[exd], ca[subj].astype(str)):
        b, sp = BONUS.search(t), SPLIT.search(t)
        if b:                                   # bonus a:b -> a new shares for every b held
            a_, b_ = float(b.group(1)), float(b.group(2))
            if a_ > 0 and b_ > 0:
                rows.append((s, e, "bonus", t, b_ / (a_ + b_)))
        elif sp:
            old, new = float(sp.group(1)), float(sp.group(2))
            if old > 0 and new > 0 and new != old:
                rows.append((s, e, "split", t, new / old))
    out = pd.DataFrame(rows, columns=["symbol", "ex_date", "kind", "subject", "price_multiplier"])
    out["ex_date"] = out.ex_date.map(parse_date)
    out = out.dropna(subset=["ex_date"]).drop_duplicates(["symbol", "ex_date", "kind"]).sort_values(["symbol", "ex_date"])
    atomic_parquet(out, os.path.join(root, "derived", "adjustment_factors.parquet"))
    return f"{len(out):,} split/bonus events"


def eod_files(prices_dir, kind, after=None):
    base = os.path.join(prices_dir, "eod", kind)
    if not os.path.isdir(base):
        return []
    out = []
    for y in sorted(os.listdir(base)):
        for f in sorted(os.listdir(os.path.join(base, y))):
            if f.endswith(".parquet") and (after is None or f[:8] > after):
                out.append(os.path.join(base, y, f))
    return out


def derive_symbol_history_breadth(root, prices_dir, st, do_hist, do_breadth):
    s = st.sec("derive")
    files = eod_files(prices_dir, "cm", s.get("cm_done"))
    panel_p = os.path.join(root, "derived", "close_panel.parquet")
    if files:
        new = []
        for i, f in enumerate(files, 1):
            df = pd.read_parquet(f, columns=None)
            if "series" in df:
                df = df[df.series.isin(["EQ", "BE", "BZ"])]
            keep = [c for c in ("date", "symbol", "series", "close", "prev_close", "high", "low", "value", "isin") if c in df]
            new.append(df[keep])
            if i % 500 == 0:
                print(f"   derive: read {i:,}/{len(files):,} EOD files", flush=True)
        new = pd.concat(new, ignore_index=True)
        merge_write(new, panel_p, ["date", "symbol"]) if os.path.exists(panel_p) else atomic_parquet(textify(new), panel_p)
        s["cm_done"] = os.path.basename(files[-1])[:8]
        st.save(force=True)
    if not os.path.exists(panel_p):
        return "no NSE EOD equity files yet (run sync_all.py --steps eod)"
    p = pd.read_parquet(panel_p)
    for c in ("close", "prev_close", "high", "low", "value"):
        if c in p:
            p[c] = pd.to_numeric(p[c], errors="coerce")
    p["date"] = pd.to_datetime(p["date"])
    msg = []
    if do_hist:
        h = p.groupby("symbol").date.agg(first_date="min", last_date="max", days="count").reset_index()
        last_day = p.date.max()
        cur = latest_snapshot(root, "nse_equity_list")
        listed = set(cur["SYMBOL"]) if cur is not None and "SYMBOL" in cur else set()
        h["status"] = "active"
        h.loc[h.last_date < last_day - pd.Timedelta(days=10), "status"] = "not trading (delisted / suspended / renamed)"
        if listed:
            h["in_current_list"] = h.symbol.isin(listed)
        atomic_parquet(h, os.path.join(root, "derived", "symbol_history.parquet"))
        msg.append(f"{(h.status != 'active').sum():,} delisted/suspended of {len(h):,}")
    if do_breadth:
        p = p.sort_values(["symbol", "date"])
        p["hi52"] = p.groupby("symbol").close.transform(lambda x: x.rolling(250, min_periods=200).max())
        p["lo52"] = p.groupby("symbol").close.transform(lambda x: x.rolling(250, min_periods=200).min())
        chg = p.close - p.prev_close
        b = pd.DataFrame({"date": p.date, "adv": chg > 0, "dec": chg < 0, "unch": chg == 0,
                          "new_52w_high": p.close >= p.hi52, "new_52w_low": p.close <= p.lo52,
                          "value": p.get("value")}).groupby("date").sum(numeric_only=True).reset_index()
        b["adv_dec_ratio"] = (b.adv.astype("float64") / b.dec.astype("float64").where(b.dec > 0)).round(3)
        atomic_parquet(b, os.path.join(root, "derived", "market_breadth.parquet"))
        msg.append(f"breadth {len(b):,} days")
    return ", ".join(msg)


def max_pain(g):
    strikes = sorted(g.strike.unique())
    ce, pe = g[g.opt_type == "CE"], g[g.opt_type == "PE"]
    best, best_v = None, None
    for k in strikes:
        v = ((k - ce.strike).clip(lower=0) * ce.oi).sum() + ((pe.strike - k).clip(lower=0) * pe.oi).sum()
        if best_v is None or v < best_v:
            best, best_v = k, v
    return best


def derive_fo_stats(root, prices_dir, st):
    s = st.sec("derive")
    files = eod_files(prices_dir, "fo", s.get("fo_done"))
    if not files:
        return "up to date" if s.get("fo_done") else "no NSE EOD F&O files yet"
    out = {}
    for i, f in enumerate(files, 1):
        df = pd.read_parquet(f)
        df["oi"] = pd.to_numeric(df["oi"], errors="coerce").fillna(0)
        df["strike"] = pd.to_numeric(df["strike"], errors="coerce")
        opt = df[df.instrument.astype(str).str.startswith("OPT")]
        fut = df[df.instrument.astype(str).str.startswith("FUT")]
        d = pd.Timestamp(df.date.iloc[0])
        rows = []
        for sym, g in opt.groupby("symbol"):
            near = g[g.expiry == g.expiry.min()]
            ce, pe = g[g.opt_type == "CE"].oi.sum(), g[g.opt_type == "PE"].oi.sum()
            nce, npe = near[near.opt_type == "CE"].oi.sum(), near[near.opt_type == "PE"].oi.sum()
            rows.append({"date": d, "symbol": sym, "ce_oi": ce, "pe_oi": pe,
                         "pcr_oi_all": round(pe / ce, 3) if ce else None,
                         "near_expiry": g.expiry.min(), "pcr_oi_near": round(npe / nce, 3) if nce else None,
                         "max_pain_near": max_pain(near) if len(near) else None})
        fo = pd.DataFrame(rows)
        if not fut.empty:
            fs = fut.groupby("symbol").oi.sum().rename("fut_oi")
            fo = fo.merge(fs, on="symbol", how="outer").assign(date=d)
        out.setdefault(d.year, []).append(fo)
        if i % 250 == 0:
            print(f"   derive fo: {i:,}/{len(files):,}", flush=True)
    for y, frames in out.items():
        merge_write(pd.concat(frames, ignore_index=True), os.path.join(root, "derived", "fo_daily_stats", f"{y}.parquet"),
                    ["date", "symbol"])
    s["fo_done"] = os.path.basename(files[-1])[:8]
    st.save(force=True)
    return f"{len(files):,} new days"


def derive_ipo_lockins(root):
    df = latest_snapshot(root, "ipo_past")
    if df is None or df.empty:
        return "no ipo_past snapshot"
    lst = find_col(df, "listingdate", "listing")
    sym = find_col(df, "symbol")
    if not lst:
        return f"listing date column not found: {list(df.columns)[:8]}"
    out = pd.DataFrame({"symbol": df[sym] if sym else None, "listing_date": df[lst].map(parse_date)}).dropna(subset=["listing_date"])
    out["anchor_lockin_50pct_end_approx"] = out.listing_date + pd.Timedelta(days=30)
    out["anchor_lockin_rest_end_approx"] = out.listing_date + pd.Timedelta(days=90)
    atomic_parquet(out, os.path.join(root, "derived", "ipo_lockins.parquet"))
    return f"{len(out):,} IPOs (anchor lock-in dates approximate: listing + 30 / 90 days)"


def derive_index_changes(root):
    d = os.path.join(root, "snapshots", "index_constituents")
    if not os.path.isdir(d) or len(os.listdir(d)) < 1:
        return "no index constituent snapshots"
    files = sorted(os.listdir(d))
    rows, prev = [], None
    for f in files:
        cur = pd.read_parquet(os.path.join(d, f))
        sc = find_col(cur, "symbol") or cur.columns[3]
        sets = cur.groupby("index_file")[sc].apply(set).to_dict()
        if prev is not None:
            for idx, members in sets.items():
                before = prev.get(idx)
                if before is None:
                    continue
                for x in members - before:
                    rows.append({"date": f[:10], "index_file": idx, "symbol": x, "change": "added"})
                for x in before - members:
                    rows.append({"date": f[:10], "index_file": idx, "symbol": x, "change": "removed"})
        prev = sets
    out = pd.DataFrame(rows, columns=["date", "index_file", "symbol", "change"])
    atomic_parquet(out, os.path.join(root, "derived", "index_changes.parquet"))
    return f"{len(files)} snapshots, {len(out)} changes detected"


def derive_events_calendar(root, fund_dir):
    frames = []
    manual = os.path.join(ROOT, "events_calendar.csv")
    if os.path.exists(manual):
        m = pd.read_csv(manual, comment="#", dtype=str).dropna(how="all")
        if not m.empty:
            m["source"] = m.get("source", "manual").fillna("manual")
            frames.append(m)
    for name in ("holidays_trading",):
        h = latest_snapshot(root, name)
        if h is not None and not h.empty:
            dc, desc = find_col(h, "tradingdate", "date"), find_col(h, "description")
            seg = "_list" if "_list" in h.columns else None
            if dc:
                frames.append(pd.DataFrame({"date": h[dc].map(parse_date).dt.strftime("%Y-%m-%d"), "country": "India",
                                            "type": "market_holiday", "event": h[desc] if desc else "holiday",
                                            "importance": "high", "source": "NSE",
                                            "notes": h[seg] if seg else None}))
    d = os.path.join(fund_dir, "snapshots", "event_calendar")
    if os.path.isdir(d) and os.listdir(d):
        e = pd.read_parquet(os.path.join(d, sorted(os.listdir(d))[-1]))
        dc, sym, pur = find_col(e, "date"), find_col(e, "symbol"), find_col(e, "purpose")
        if dc:
            frames.append(pd.DataFrame({"date": e[dc].map(parse_date).dt.strftime("%Y-%m-%d"), "country": "India",
                                        "type": "company_event", "event": (e[sym] + ": " + e[pur]) if sym and pur else None,
                                        "importance": "medium", "source": "NSE event calendar"}))
    if not frames:
        return "nothing yet"
    out = pd.concat(frames, ignore_index=True).dropna(subset=["date"]).drop_duplicates()
    out = out.sort_values("date")
    path = os.path.join(root, "derived", "events_calendar.parquet")
    if os.path.exists(path):                       # keep past entries (NSE lists only upcoming events)
        out = pd.concat([pd.read_parquet(path), textify(out)], ignore_index=True).drop_duplicates()
    atomic_parquet(textify(out), path)
    out.to_csv(os.path.join(root, "derived", "events_calendar.csv"), index=False)
    return f"{len(out):,} events"


def step_derive(cfg, root, st):
    dv = cfg.get("derive", {})
    prices = cfg["prices_dir"] if os.path.isabs(cfg["prices_dir"]) else os.path.join(ROOT, cfg["prices_dir"])
    fund = cfg["fundamentals_dir"] if os.path.isabs(cfg["fundamentals_dir"]) else os.path.join(ROOT, cfg["fundamentals_dir"])
    jobs = [("symbol_changes", lambda: derive_symbol_changes(root)),
            ("adjustment_factors", lambda: derive_adjustments(root, fund)),
            ("symbol_history+breadth", lambda: derive_symbol_history_breadth(
                root, prices, st, dv.get("symbol_history", True), dv.get("market_breadth", True))),
            ("fo_stats", lambda: derive_fo_stats(root, prices, st)),
            ("ipo_lockins", lambda: derive_ipo_lockins(root)),
            ("index_changes", lambda: derive_index_changes(root)),
            ("events_calendar", lambda: derive_events_calendar(root, fund))]
    for name, fn in jobs:
        key = name.split("+")[0]
        if key == "symbol_history" and not (dv.get("symbol_history", True) or dv.get("market_breadth", True)):
            continue
        if key != "symbol_history" and not dv.get(key, True):
            continue
        try:
            print(f"   {name}: {fn()}", flush=True)
        except (StopRun, KeyboardInterrupt):
            raise
        except Exception as e:
            print(f"   [warn] {name}: {type(e).__name__}: {e}")


# =============================================================== probe
def probe(web, cfg):
    nse = cfg["nse_archive"].rstrip("/")
    ok = total = 0

    def show(label, fn):
        nonlocal ok, total
        total += 1
        try:
            r = fn()
            good = bool(r and r[0])
            ok += good
            print(f"  {'OK  ' if good else 'FAIL'}  {label:26s} {r[1] if r else ''}")
        except Exception as e:
            print(f"  FAIL  {label:26s} {str(e)[:140]}")

    print("Daily files (latest of the last 6 trading days):")
    days = list(pd.bdate_range(today() - pd.Timedelta(days=10), today()))[::-1][:6]
    for name, spec in cfg["daily_files"].items():
        def f(spec=spec):
            dd = days if not spec.get("to") else list(pd.bdate_range(pd.Timestamp(spec["to"]) - pd.Timedelta(days=10),
                                                                     pd.Timestamp(spec["to"])))[::-1][:6]
            for d in dd:
                b = get_first(web, [u.format(nse=nse, d=d) for u in (spec.get("urls") or [spec["url"]])],
                              host=spec.get("host"), tries=2)
                if b:
                    try:
                        df = read_table(b, spec)
                        return True, f"{d.date()}  {len(df)} rows  cols={list(df.columns)[:6]}"
                    except Exception as e:
                        return True, f"{d.date()}  {len(b):,} bytes (kept raw: {str(e)[:40]})"
            return False, "not found for any recent day (URL may have changed)"
        show(name, f)
    print("\nSnapshots:")
    for name, spec in cfg.get("snapshots", {}).items():
        def f(spec=spec):
            if "api" in spec:
                rows = rows_of(web.get("https://www.nseindia.com" + spec["api"], params=spec.get("params"),
                                       kind="json", host="nse", tries=2))
                return bool(rows), f"{len(rows)} rows"
            b = web.get(spec["url"].format(nse=nse), tries=2)
            return bool(b), f"{len(read_table(b, spec)) if b else 0} rows"
        show(name, f)
    ic = cfg.get("index_constituents")
    if ic:
        show("index constituents (1st)", lambda: (lambda b: (bool(b), f"{len(read_table(b, {})) if b else 0} rows"))(
            web.get(ic["url"].format(file=ic["files"][0]), host="niftyindices", tries=2)))
    print("\nMacro / events:")
    sid = next(iter(cfg["fred"]["series"]))
    show(f"FRED {sid}" + (" (API key)" if os.getenv("FRED_API_KEY") else ""),
         lambda: (lambda df: (len(df) > 0, f"{len(df)} rows"))(fred_series(web, sid)))
    show("Yahoo GC=F (gold)", lambda: (lambda js: (bool(js and js["chart"]["result"]),
                                                    f"{len(js['chart']['result'][0]['timestamp'])} days" if js and js["chart"]["result"] else ""))(
        web.get("https://query1.finance.yahoo.com/v8/finance/chart/GC%3DF", params={"range": "1mo", "interval": "1d"},
                kind="json", tries=2)))
    q = next(iter(cfg["gdelt"]["queries"].values()))
    url, p = gdelt_url(q, "timelinevolraw", {"timespan": "1w"})
    show("GDELT timeline", lambda: (lambda js: (bool(js and js.get("timeline")), f"{sum(len(s.get('data', [])) for s in (js or {}).get('timeline', []))} points"))(
        web.get(url, params=p, kind="json", tries=2)))
    show("PortWatch", lambda: (lambda js: (bool(js and js.get("features")), f"fields={list((js or {}).get('features', [{}])[0].get('attributes', {}).keys())[:8]}"))(
        web.get(cfg["portwatch"]["url"], params={"where": "1=1", "outFields": "*", "f": "json", "resultRecordCount": 3},
                kind="json", tries=2)))
    tn = cfg.get("topic_news") or {}
    if tn:
        k0, q0 = next(iter(tn.items()))
        show(f"Google News topic {k0}", lambda: (lambda b: (bool(b) and len(parse_rss(b)) > 0, "%d items" % (len(parse_rss(b)) if b else 0)))(
            web.get("https://news.google.com/rss/search", params={"q": q0, "hl": "en-IN", "gl": "IN", "ceid": "IN:en"}, tries=2)))
    if cfg.get("portwatch", {}).get("csv_url"):
        show("PortWatch CSV fallback", lambda: (lambda b: (bool(b) and b.count(b"\n") > 5, "%d lines" % (b or b"").count(b"\n")))(
            web.get(cfg["portwatch"]["csv_url"], tries=1)))
    for f in [x for x in cfg.get("rss", []) if x.get("enabled", True)]:
        show(f"RSS {f['name']}", lambda f=f: (lambda b: (bool(b), f"{len(parse_rss(b)) if b else 0} items"))(web.get(f["url"], tries=2)))
    print(f"\n{ok}/{total} sources OK. For FAIL rows: fix the url in extra_config.yaml (or disable it).")


# =============================================================== main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default=os.path.join(ROOT, "extra_config.yaml"))
    ap.add_argument("--only", nargs="*", choices=PARTS)
    ap.add_argument("--datasets", nargs="*", help="only these daily_files names")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--max-hours", type=float)
    ap.add_argument("--probe", action="store_true")
    a = ap.parse_args()
    try:
        from dotenv import load_dotenv
        load_dotenv(os.path.join(ROOT, ".env"))
    except ImportError:
        pass
    cfg = yaml.safe_load(open(a.config))
    root = cfg["data_dir"] if os.path.isabs(cfg["data_dir"]) else os.path.join(ROOT, cfg["data_dir"])
    os.makedirs(root, exist_ok=True)
    clock = Clock(a.max_hours)
    web = Web(cfg, clock)
    if a.probe:
        probe(web, cfg)
        return
    parts = a.only or PARTS
    st = State(os.path.join(root, "state.json"))
    t0 = time.time()
    print(f"sync_extra  {now_ist():%Y-%m-%d %H:%M}  parts={parts}  data={root}{'  DRY-RUN' if a.dry_run else ''}")
    try:
        if "snapshots" in parts:
            print("\n[snapshots]")
            step_snapshots(web, cfg, root, a.dry_run)
        if "macro" in parts:
            print("\n[macro]")
            step_macro(web, cfg, root, st, a.dry_run)
        if "events" in parts:
            print("\n[events] global events / shocks / news")
            step_events(web, cfg, root, st, a.dry_run)
        if "daily" in parts:
            print("\n[daily] NSE/BSE daily report files")
            step_daily(web, cfg, root, st, a.dry_run, a.datasets)
        if "derive" in parts and not a.dry_run:
            print("\n[derive] analysis tables")
            step_derive(cfg, root, st)
    except (StopRun, KeyboardInterrupt) as e:
        print(f"\nStopped ({e or 'Ctrl+C'}). Progress saved - run the same command again to continue.")
    finally:
        st.save(force=True)
    print(f"\nDone in {(time.time() - t0) / 60:.1f} min, {web.calls:,} web requests")


if __name__ == "__main__":
    main()
