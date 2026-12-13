"""The previously PENDING datasets - one command, first time (backfill) AND every evening.

    python sync_more.py --probe               # test every source
    python sync_more.py --dry-run
    python sync_more.py                       # all parts
    python sync_more.py --only rates rainfall # some parts
    python sync_more.py --max-hours 4

Parts (--only):
  rates       RBI repo + Fed/ECB/BoE/BoJ/PBoC policy rates (BIS, daily history) + rate-change dates
  macro       India IIP, forex reserves, CPI, WPI, GDP, trade (FRED) + annual World Bank indicators
  mf          AMFI NAV for every mutual-fund scheme (daily + history) + monthly portfolios (Excel inbox)
  fpi         NSDL FPI daily flows + fortnightly sector-wise FPI holdings
  rainfall    NASA POWER daily rainfall at 15 farm regions + all-India monsoon % departure
  span        NSE SPAN margin file -> per-contract worst-case scan loss
  index_hist  index inclusions / exclusions from NSE Indices press-release PDFs (inbox)
  filings     earnings-call transcripts (text) + credit-rating actions from NSE announcements
  derive      annual ratios (ROE, ROCE, D/E, FCF), EPS surprise proxy, news / announcement sentiment
Settings: more_config.yaml.   Output: data/more/...
"""
import argparse, glob, gzip, io, json, math, os, re, time, zipfile, datetime as dt
import xml.etree.ElementTree as ET
import pandas as pd
import yaml

import sync_extra as X
from sync_extra import (Web, State, Clock, StopRun, atomic_parquet, merge_write, textify, parse_date, safe,
                        read_table, rows_of)

ROOT = os.path.dirname(os.path.abspath(__file__))
PARTS = ["rates", "macro", "mf", "fpi", "rainfall", "span", "index_hist", "filings", "derive"]


def today():
    return X.today()


def now_ist():
    return X.now_ist()


def absdir(cfg, key):
    p = cfg[key]
    return p if os.path.isabs(p) else os.path.join(ROOT, p)


def due(stamp, days):
    return not stamp or (today() - pd.Timestamp(stamp)).days >= int(days)


class MoreWeb(Web):
    HOME = dict(Web.HOME, nsdl="https://www.fpi.nsdl.co.in/web/Reports/ReportsListing.aspx")   # v2.2 cookies

    @staticmethod
    def host_of(url):
        u = url.lower()
        for k, h in (("amfiindia", "amfi"), ("nsdl", "nsdl"), ("larc.nasa", "nasa"), ("bis.org", "bis"),
                     ("worldbank", "worldbank")):
            if k in u:
                return h
        return Web.host_of(url)


# =============================================================== 1) policy rates (BIS)
def parse_sdmx(raw):
    """SDMX CSV or XML -> DataFrame(date, value)."""
    txt = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw
    if txt.lstrip().startswith("<"):
        root = ET.fromstring(txt.encode())
        rows = []
        for el in root.iter():
            if el.tag.rsplit("}", 1)[-1] == "Obs":
                t = el.get("TIME_PERIOD")
                v = el.get("OBS_VALUE")
                if t is None:                                   # generic format: children
                    for c in el:
                        n = c.tag.rsplit("}", 1)[-1]
                        if n == "ObsDimension":
                            t = c.get("value")
                        elif n == "ObsValue":
                            v = c.get("value")
                rows.append((t, v))
        df = pd.DataFrame(rows, columns=["date", "value"])
    else:
        df = pd.read_csv(io.StringIO(txt))
        tcol = next((c for c in df.columns if c.upper() in ("TIME_PERIOD", "TIME", "DATE")), None)
        vcol = next((c for c in df.columns if c.upper() in ("OBS_VALUE", "VALUE")), None)
        if not tcol or not vcol:
            raise ValueError(f"unknown SDMX csv columns {list(df.columns)[:8]}")
        df = df[[tcol, vcol]].rename(columns={tcol: "date", vcol: "value"})
    df["date"] = pd.to_datetime(df["date"], errors="coerce")
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    return df.dropna().sort_values("date").reset_index(drop=True)


def step_rates(web, cfg, root, st, dry):
    pc = cfg.get("policy_rates")
    s = st.sec("rates")
    if not pc:
        return
    print(f"   policy rates: {len(pc['countries'])} central banks {'(due)' if due(s.get('done'), pc.get('refresh_days', 1)) else '(fresh)'}")
    if dry or not due(s.get("done"), pc.get("refresh_days", 1)):
        return
    changes, ok = [], 0
    for cc, name in pc["countries"].items():
        try:
            raw = web.get(pc["url"].format(cc=cc), tries=3)
            df = parse_sdmx(raw) if raw else pd.DataFrame()
        except (StopRun, KeyboardInterrupt):
            raise
        except Exception as e:
            print(f"   [warn] {name}: {str(e)[:120]}")
            continue
        if df.empty:
            print(f"   [warn] {name}: no data")
            continue
        df.insert(1, "country", cc)
        df.insert(2, "name", name)
        atomic_parquet(df, os.path.join(root, "policy_rates", f"{name}.parquet"))
        ch = df[df.value.diff().fillna(0) != 0].copy()
        ch["previous"] = df.value.shift(1)[ch.index]
        ch["change_bp"] = ((ch.value - ch.previous) * 100).round(0)
        changes.append(ch)
        ok += 1
        print(f"   {name}: {len(df):,} days, latest {df.value.iloc[-1]} on {df.date.iloc[-1].date()}, {len(ch)} changes")
    if changes:
        atomic_parquet(pd.concat(changes, ignore_index=True), os.path.join(root, "policy_rates", "_rate_changes.parquet"))
    if ok:
        s["done"] = f"{today():%Y-%m-%d}"
    st.save(force=True)


# =============================================================== 2) India macro
def step_macro(web, cfg, root, st, dry):
    if cfg.get("india_fred"):
        X.step_macro(web, {"fred": cfg["india_fred"]}, root, st, dry)
    wb = cfg.get("world_bank")
    s = st.sec("worldbank")
    if wb:
        print(f"   World Bank: {len(wb['indicators'])} indicators {'(due)' if due(s.get('done'), wb['refresh_days']) else '(fresh)'}")
        if not dry and due(s.get("done"), wb["refresh_days"]):
            frames = []
            for ind, nm in wb["indicators"].items():
                try:
                    js = web.get(f"https://api.worldbank.org/v2/country/{wb['country']}/indicator/{ind}",
                                 params={"format": "json", "per_page": 20000}, kind="json", tries=3)
                except (StopRun, KeyboardInterrupt):
                    raise
                except Exception as e:
                    print(f"   [warn] WB {ind}: {e}")
                    continue
                data = js[1] if isinstance(js, list) and len(js) > 1 and js[1] else []
                frames.append(pd.DataFrame([{"year": int(x["date"]), "indicator": ind, "name": nm, "value": x["value"]}
                                            for x in data if x.get("value") is not None]))
            if frames:
                atomic_parquet(pd.concat(frames, ignore_index=True), os.path.join(root, "macro", "world_bank.parquet"))
                s["done"] = f"{today():%Y-%m-%d}"
                print(f"   World Bank: {sum(len(f) for f in frames)} rows")
    for t in cfg.get("url_tables") or []:
        ts = st.sec("url_tables")
        if dry or not due(ts.get(t["name"]), t.get("refresh_days", 30)):
            continue
        try:
            b = web.get(t["url"])
            if b is None:
                continue
            if b.lstrip()[:1] in (b"{", b"["):
                df = pd.json_normalize(rows_of(json.loads(b)))
            else:
                df = read_table(b, t)
            atomic_parquet(textify(df), os.path.join(root, "macro", "url_tables", f"{safe(t['name'])}.parquet"))
            ts[t["name"]] = f"{today():%Y-%m-%d}"
            print(f"   url table {t['name']}: {len(df)} rows")
        except (StopRun, KeyboardInterrupt):
            raise
        except Exception as e:
            print(f"   [warn] url table {t['name']}: {e}")
    st.save(force=True)


# =============================================================== 3) mutual funds
def parse_amfi(text):
    """AMFI ';' text (NAVAll.txt or history report) -> DataFrame with category + AMC columns."""
    rows, header, category, amc = [], None, None, None
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        if ";" not in line:
            if re.search(r"(open|close|interval)[ -]ended", line, re.I) or "scheme" in line.lower():
                category = line
            else:
                amc = line
            continue
        parts = [p.strip() for p in line.split(";")]
        if header is None or parts[0].lower().startswith("scheme code"):
            header = [re.sub(r"[^a-z0-9]+", "_", p.lower()).strip("_") for p in parts]
            continue
        if len(parts) != len(header):
            continue
        r = dict(zip(header, parts))
        r["category"], r["amc"] = category, amc
        rows.append(r)
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    nav = next((c for c in df.columns if c.startswith("net_asset_value")), None)
    dcol = next((c for c in df.columns if c == "date"), None)
    if nav:
        df["nav"] = pd.to_numeric(df[nav], errors="coerce")
    if dcol:
        df["nav_date"] = pd.to_datetime(df[dcol], format="%d-%b-%Y", errors="coerce")
    return df


def mf_excel_rows(path):
    """Any AMC monthly-portfolio Excel -> holdings rows (needs an ISIN column)."""
    out = []
    try:
        sheets = pd.read_excel(path, sheet_name=None, header=None, dtype=str)
    except Exception as e:
        print(f"   [warn] {os.path.basename(path)}: {e}")
        return out
    for sname, df in sheets.items():
        if df.empty:
            continue
        hdr = None
        for i in range(min(len(df), 40)):
            vals = [str(v).lower() for v in df.iloc[i].tolist()]
            if any("isin" in v for v in vals):
                hdr = i
                break
        if hdr is None:
            continue
        cols = [str(v).strip().lower() for v in df.iloc[hdr].tolist()]
        pick = lambda *keys: next((j for j, c in enumerate(cols) if any(k in c for k in keys)), None)
        ci, cn = pick("isin"), pick("name of the instrument", "name of instrument", "instrument", "security", "company", "issuer")
        cq, cv = pick("quantity", "qty", "no. of shares"), pick("market value", "market/fair value", "fair value", "value")
        cp, cind = pick("% to net", "% of net", "% to nav", "% of nav", "%"), pick("industry", "rating", "sector")
        title = " ".join(str(x) for x in df.iloc[:hdr].fillna("").values.ravel() if str(x).strip() and str(x) != "nan")[:200]
        for _, r in df.iloc[hdr + 1:].iterrows():
            isin = str(r.iloc[ci]).strip() if ci is not None else ""
            if not re.fullmatch(r"IN[A-Z0-9]{10}", isin):
                continue
            num = lambda j: pd.to_numeric(str(r.iloc[j]).replace(",", ""), errors="coerce") if j is not None else None
            out.append({"file": os.path.basename(path), "sheet": sname, "scheme_title": title or sname, "isin": isin,
                        "instrument": r.iloc[cn] if cn is not None else None,
                        "industry_or_rating": r.iloc[cind] if cind is not None else None,
                        "quantity": num(cq), "market_value": num(cv), "pct_nav": num(cp)})
    return out


def step_mf(web, cfg, root, st, dry):
    a = cfg.get("amfi_nav")
    s = st.sec("mf")
    if a:
        print("   AMFI NAV latest", flush=True)
        if not dry:
            try:
                t = web.get(a["latest_url"], kind="text", tries=3)
                df = parse_amfi(t or "")
                if not df.empty:
                    d = df.nav_date.max()
                    atomic_parquet(textify(df), os.path.join(root, "mf", "nav_daily", f"{d:%Y-%m-%d}.parquet"))
                    print(f"   AMFI NAV: {len(df):,} schemes, date {d.date()}")
            except (StopRun, KeyboardInterrupt):
                raise
            except Exception as e:
                print(f"   [warn] AMFI latest: {e}")
        months = pd.date_range(pd.Timestamp(a["history_from"]), today(), freq="MS")
        todo = [m for m in months if f"{m:%Y-%m}" not in s.get("hist_done", []) or m >= today() - pd.Timedelta(days=40)]
        print(f"   AMFI NAV history: {len(todo)} months to download", flush=True)
        if not dry:
            for m in todo:
                b_ = min(m + pd.offsets.MonthEnd(0), today())
                try:
                    t = web.get(a["history_url"].format(a=m, b=b_), kind="text", tries=3)
                except (StopRun, KeyboardInterrupt):
                    raise
                except Exception as e:
                    print(f"   [warn] AMFI {m:%Y-%m}: {e}")
                    break
                df = parse_amfi(t or "")
                if not df.empty:
                    atomic_parquet(textify(df), os.path.join(root, "mf", "nav_history", f"{m:%Y-%m}.parquet"))
                if m < today() - pd.Timedelta(days=40):
                    s.setdefault("hist_done", []).append(f"{m:%Y-%m}")
                st.save()
                print(f"   AMFI {m:%Y-%m}: {len(df):,} rows", flush=True)
    mp = cfg.get("mf_portfolios")
    if mp:
        inbox = os.path.join(absdir(cfg, "inbox_dir"), mp["inbox"])
        os.makedirs(inbox, exist_ok=True)
        for u in mp.get("urls") or []:                        # optional direct downloads
            for k in range(int(mp.get("months_back", 3))):
                d = (today() - pd.offsets.MonthEnd(k + 1)).normalize()
                dest = os.path.join(inbox, f"{d:%Y-%m}", f"{safe(u['amc'])}{os.path.splitext(u['url'])[1][:5] or '.xlsx'}")
                if os.path.exists(dest) or dry:
                    continue
                try:
                    b = web.get(u["url"].format(d=d), tries=2)
                except (StopRun, KeyboardInterrupt):
                    raise
                except Exception as e:
                    print(f"   [warn] {u['amc']} {d:%Y-%m}: {e}")
                    continue
                if b:
                    os.makedirs(os.path.dirname(dest), exist_ok=True)
                    open(dest, "wb").write(b)
        done = s.setdefault("portfolio_files", {})
        files = [f for f in glob.glob(os.path.join(inbox, "**", "*.xls*"), recursive=True)
                 if done.get(f) != os.path.getmtime(f)]
        print(f"   MF portfolios: {len(files)} new Excel files in {inbox}", flush=True)
        if not dry and files:
            for f in files:
                rows = mf_excel_rows(f)
                m = re.search(r"(20\d\d)[-_](\d\d)", os.path.relpath(f, inbox))
                month = f"{m.group(1)}-{m.group(2)}" if m else f"{today():%Y-%m}"
                if rows:
                    df = pd.DataFrame(rows)
                    df.insert(0, "month", month)
                    df.insert(1, "amc_file", os.path.relpath(f, inbox))
                    merge_write(df, os.path.join(root, "mf", "portfolios", f"{month}.parquet"),
                                ["amc_file", "sheet", "isin"])
                done[f] = os.path.getmtime(f)
                print(f"   {os.path.relpath(f, inbox)}: {len(rows):,} holdings", flush=True)
            build_mf_aggregate(root, cfg)
    st.save(force=True)


def build_mf_aggregate(root, cfg):
    d = os.path.join(root, "mf", "portfolios")
    if not os.path.isdir(d):
        return
    p = pd.concat([pd.read_parquet(os.path.join(d, f)) for f in os.listdir(d)], ignore_index=True)
    for c in ("quantity", "market_value"):
        p[c] = pd.to_numeric(p[c], errors="coerce")
    agg = p.groupby(["month", "isin"]).agg(mf_quantity=("quantity", "sum"), mf_market_value=("market_value", "sum"),
                                           schemes=("sheet", "count"), instrument=("instrument", "first")).reset_index()
    eq = os.path.join(absdir(cfg, "fundamentals_dir"), "universe", "equity_list.parquet")
    if os.path.exists(eq):
        e = pd.read_parquet(eq)
        ic = next((c for c in e.columns if "ISIN" in c.upper()), None)
        if ic:
            agg = agg.merge(e[["SYMBOL", ic]].rename(columns={ic: "isin", "SYMBOL": "symbol"}), on="isin", how="left")
    atomic_parquet(agg, os.path.join(root, "mf", "holdings_by_stock.parquet"))
    print(f"   MF holdings by stock: {len(agg):,} rows")


# =============================================================== 4) NSDL FPI
def html_tables(b):
    try:
        return pd.read_html(io.BytesIO(b))
    except Exception:
        return []


def fortnight_dates(start, end):
    out = []
    for m in pd.date_range(pd.Timestamp(start).replace(day=1), end, freq="MS"):
        for d in (m + pd.Timedelta(days=14), m + pd.offsets.MonthEnd(0)):
            if pd.Timestamp(start) <= d <= end:
                out.append(d)
    return out


_HTML_WARNED = False
NSDL_MON = {m: i for i, m in enumerate(["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"], 1)}


def html_tables(b):
    """v2.2: same as before, but says so when the HTML parser (lxml) is missing."""
    global _HTML_WARNED
    try:
        return pd.read_html(io.BytesIO(b))
    except ImportError as e:
        if not _HTML_WARNED:
            print(f"   [warn] HTML table parser missing ({e}) - run: pip install lxml")
            _HTML_WARNED = True
        return []
    except Exception:
        return []


def page_hint(b):
    if not b:
        return "empty response"
    t = b.decode("utf-8", errors="replace")
    m = re.search(r"<title[^>]*>(.*?)</title>", t, re.I | re.S)
    return (m.group(1).strip()[:60] if m else re.sub(r"\s+", " ", t[:80])) + f", {len(b):,} bytes"


def nsdl_report_links(web, cfg):
    """v2.2: list of fortnightly reports from NSDL's selection page (file names use mixed case)."""
    from urllib.parse import urljoin
    sel = cfg["nsdl"].get("selection_url")
    b = web.get(sel, tries=2) if sel else None
    if not b:
        return []
    html = b.decode("utf-8", errors="replace")
    out = {}
    for href in re.findall(r'(?:href|value)\s*=\s*["\']([^"\']*FIIInvestSector_[^"\']+)["\']', html, re.I):
        m = re.search(r"FIIInvestSector_([A-Za-z]+)[ _,-]*(\d{1,2})[ _,-]*(\d{4})", href)
        mon = NSDL_MON.get(m.group(1)[:3].lower()) if m else None
        if not mon:
            continue
        try:
            d = pd.Timestamp(int(m.group(3)), mon, int(m.group(2)))
        except ValueError:
            continue
        out[d] = urljoin(sel, href.strip())
    return sorted(out.items())


def save_fpi_table(root, d, b):
    tabs = [t for t in html_tables(b) if len(t) > 5] if b else []
    if not tabs:
        return 0
    t = max(tabs, key=len)
    t.columns = [" | ".join(map(str, c)) if isinstance(c, tuple) else str(c) for c in t.columns]
    t.insert(0, "fortnight_end", d)
    atomic_parquet(textify(t.astype(str)), os.path.join(root, "fpi", "fortnightly", f"{d:%Y-%m-%d}.parquet"))
    return len(t)


def step_fpi(web, cfg, root, st, dry):
    n = cfg.get("nsdl")
    if not n:
        return
    s = st.sec("fpi")
    print("   NSDL FPI daily", flush=True)
    if not dry:
        try:
            b = web.get(n["daily_url"], tries=3)
            tabs = [t for t in html_tables(b or b"") if len(t) > 2]
            if tabs:
                t = max(tabs, key=len)
                t.columns = [" | ".join(map(str, c)) if isinstance(c, tuple) else str(c) for c in t.columns]
                atomic_parquet(textify(t.astype(str)), os.path.join(root, "fpi", "daily", f"{today():%Y-%m-%d}.parquet"))
                print(f"   NSDL daily: {len(t)} rows")
            else:
                print(f"   [warn] NSDL daily: no table found ({page_hint(b)})")
        except (StopRun, KeyboardInterrupt):
            raise
        except Exception as e:
            print(f"   [warn] NSDL daily: {str(e)[:120]}")
    links = []
    try:
        links = nsdl_report_links(web, cfg)
    except (StopRun, KeyboardInterrupt):
        raise
    except Exception as e:
        print(f"   [warn] NSDL report list: {str(e)[:120]}")
    start = pd.Timestamp(n["fortnightly_from"])
    done = lambda d: os.path.exists(os.path.join(root, "fpi", "fortnightly", f"{d:%Y-%m-%d}.parquet"))
    if links:
        todo = [(d, [u]) for d, u in links if d >= start and not done(d)][::-1]
        print(f"   NSDL fortnightly sector: {len(links)} reports listed, {len(todo)} to download", flush=True)
    else:                                          # fallback: guess file names (mixed case)
        base = n["fortnightly_url"].split("FIIInvestSector_")[0]
        missing = set(s.get("missing", []))
        todo = []
        for d in fortnight_dates(start, today())[::-1]:
            if f"{d:%Y-%m-%d}" in missing or done(d):
                continue
            urls = []
            for c in ([d] if d.day == 15 else [d, d - pd.Timedelta(days=1), d - pd.Timedelta(days=2)]):
                for nm in (c.strftime("%b%d%Y"), c.strftime("%b%d%Y").upper(), c.strftime("%b%d%Y").lower(), c.strftime("%B%d%Y")):
                    urls.append(f"{base}FIIInvestSector_{nm}.html")
            todo.append((d, urls))
        print(f"   NSDL fortnightly sector: report list not readable - guessing {len(todo)} file names", flush=True)
    if dry:
        return
    miss_run = 0
    for d, urls in todo:
        b = None
        for u in urls:
            try:
                b = web.get(u, tries=1)
            except (StopRun, KeyboardInterrupt):
                raise
            except Exception:
                b = None
            if b and html_tables(b):
                break
        nrows = save_fpi_table(root, d, b)
        if not nrows:
            miss_run += 1
            if (today() - d).days > 30 and not links:
                s.setdefault("missing", []).append(f"{d:%Y-%m-%d}")
            if miss_run >= int(n.get("stop_after_missing", 6)):
                print(f"   NSDL fortnightly: {miss_run} failures in a row - stop")
                break
            continue
        miss_run = 0
        st.save()
        print(f"   NSDL fortnight {d.date()}: {nrows} sector rows", flush=True)
    st.save(force=True)


# =============================================================== 5) rainfall
def step_rainfall(web, cfg, root, st, dry):
    rc = cfg.get("rainfall")
    if not rc:
        return
    s = st.sec("rainfall")
    end = today() - pd.Timedelta(days=3)                  # NASA POWER lags a few days
    print(f"   rainfall: {len(rc['points'])} points", flush=True)
    if dry:
        return
    for name, (lat, lon) in rc["points"].items():
        start = pd.Timestamp(s[name]) - pd.Timedelta(days=10) if s.get(name) else pd.Timestamp(rc["from"])
        frames, a = [], start
        while a <= end:
            b_ = min(end, a + pd.DateOffset(years=10) - pd.Timedelta(days=1))
            try:
                js = web.get(rc["url"].format(lat=lat, lon=lon, a=a, b=b_), kind="json", tries=3)
            except (StopRun, KeyboardInterrupt):
                raise
            except Exception as e:
                print(f"   [warn] rainfall {name}: {e}")
                break
            vals = (((js or {}).get("properties") or {}).get("parameter") or {}).get("PRECTOTCORR") or {}
            if vals:
                frames.append(pd.DataFrame({"date": pd.to_datetime(list(vals.keys()), format="%Y%m%d"),
                                            "rain_mm": list(vals.values())}))
            a = b_ + pd.Timedelta(days=1)
        if frames:
            df = pd.concat(frames, ignore_index=True)
            df = df[df.rain_mm >= 0]
            df.insert(1, "point", name)
            df["lat"], df["lon"] = lat, lon
            merge_write(df, os.path.join(root, "rainfall", "points", f"{name}.parquet"), ["date"])
            s[name] = f"{df.date.max():%Y-%m-%d}"
            st.save()
            print(f"   rainfall {name}: {len(df):,} days", flush=True)
    build_monsoon(root, rc)
    st.save(force=True)


def build_monsoon(root, rc):
    d = os.path.join(root, "rainfall", "points")
    if not os.path.isdir(d) or not os.listdir(d):
        return
    p = pd.concat([pd.read_parquet(os.path.join(d, f)) for f in os.listdir(d)], ignore_index=True)
    p["date"] = pd.to_datetime(p["date"])
    india = p.groupby("date").rain_mm.mean().rename("india_avg_mm").reset_index()
    india["year"], india["doy"] = india.date.dt.year, india.date.dt.dayofyear
    season = india[(india.date.dt.month >= 6) & (india.date.dt.month <= 9)].copy()
    season["season_cum_mm"] = season.groupby("year").india_avg_mm.cumsum()
    y0, y1 = rc.get("normal_years", [1991, 2020])
    normal = season[(season.year >= y0) & (season.year <= y1)].groupby("doy").season_cum_mm.mean().rename("normal_cum_mm")
    season = season.join(normal, on="doy")
    season["departure_pct"] = ((season.season_cum_mm / season.normal_cum_mm - 1) * 100).round(1)
    atomic_parquet(india, os.path.join(root, "rainfall", "india_daily_avg.parquet"))
    atomic_parquet(season, os.path.join(root, "rainfall", "monsoon_season.parquet"))
    last = season.dropna(subset=["departure_pct"]).tail(1)
    if len(last):
        print(f"   monsoon: latest {last.date.iloc[0].date()} cumulative departure {last.departure_pct.iloc[0]}% vs {y0}-{y1}")


# =============================================================== 6) SPAN
def parse_span(xml_bytes):
    """SPAN XML -> per contract: product, type, expiry, strike, C/P, price, worst long/short scan loss."""
    rows, stack, pf, pe_series = [], [], {}, None
    for ev, el in ET.iterparse(io.BytesIO(xml_bytes), events=("start", "end")):
        tag = el.tag.rsplit("}", 1)[-1]
        if ev == "start":
            stack.append(tag)
            continue
        stack.pop()
        if tag == "pfCode" and stack and stack[-1].endswith("Pf"):
            pf[stack[-1]] = (el.text or "").strip()
        elif tag == "pe" and stack and stack[-1] == "series":
            pe_series = (el.text or "").strip()
        elif tag in ("fut", "opt", "phy"):
            kids = {c.tag.rsplit("}", 1)[-1]: (c.text or "").strip() for c in el if len(c) == 0}
            ra = el.find(".//{*}ra")
            if ra is None:
                ra = el.find(".//ra")
            a = [float(x.text) for x in (ra.iter() if ra is not None else []) if x.tag.rsplit("}", 1)[-1] == "a"
                 and x.text and re.fullmatch(r"-?[\d.]+(e-?\d+)?", x.text.strip(), re.I)]
            parent_pf = next((pf.get(t) for t in reversed(stack) if t.endswith("Pf")), None)
            rows.append({"product": parent_pf, "type": tag, "contract_id": kids.get("cId"),
                         "expiry": kids.get("pe") or (pe_series if tag == "opt" else None),
                         "strike": kids.get("k"), "cp": kids.get("o"), "price": kids.get("p"),
                         "delta": kids.get("d"), "vol": kids.get("v"),
                         "scan_loss_long": max(a) if a else None, "scan_loss_short": max(-x for x in a) if a else None,
                         "risk_points": len(a)})
            el.clear()
        elif tag == "series":
            pe_series = None
    df = pd.DataFrame(rows)
    for c in ("strike", "price", "delta", "vol"):
        if c in df:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def step_span(web, cfg, root, st, dry):
    sc = cfg.get("span")
    if not sc:
        return
    s = st.sec("span")
    nse = cfg["nse_archive"].rstrip("/")
    end = today() - pd.Timedelta(days=0 if now_ist().hour >= 20 else 1)
    floor = max(pd.Timestamp(sc["from"]), pd.Timestamp(s.get("history_start", sc["from"])))
    miss = set(s.get("missing", []))
    days = [d for d in pd.bdate_range(floor, end)[::-1] if f"{d:%Y-%m-%d}" not in miss
            and not os.path.exists(os.path.join(root, "span", str(d.year), f"{d:%Y%m%d}.parquet"))]
    print(f"   SPAN: {len(days):,} days to check", flush=True)
    if dry:
        return
    miss_run, got, ever = 0, 0, s.get("found", False)
    for d in days:
        try:
            b = web.get(sc["url"].format(nse=nse, d=d))
        except (StopRun, KeyboardInterrupt):
            raise
        except Exception as e:
            print(f"   [warn] SPAN {d.date()}: {e}")
            break
        if not b:
            miss_run += 1
            if (today() - d).days > 7:
                s.setdefault("missing", []).append(f"{d:%Y-%m-%d}")
            if miss_run >= int(sc.get("stop_after_missing", 25)):
                if ever:
                    s["history_start"] = f"{d:%Y-%m-%d}"
                else:
                    print("   [warn] SPAN: nothing found recently - URL may have changed (run --probe)")
                break
            continue
        miss_run, ever, s["found"] = 0, True, True
        try:
            if b[:2] == b"PK":
                with zipfile.ZipFile(io.BytesIO(b)) as z:
                    name = next(n for n in z.namelist() if not n.endswith("/"))
                    xml = z.read(name)
            else:
                xml = b
            df = parse_span(xml)
            df.insert(0, "date", d)
            atomic_parquet(textify(df), os.path.join(root, "span", str(d.year), f"{d:%Y%m%d}.parquet"))
            got += 1
        except Exception as e:
            print(f"   [warn] SPAN parse {d.date()}: {e}")
        if sc.get("keep_raw"):
            p = os.path.join(root, "span", "raw", f"{d:%Y%m%d}.zip")
            os.makedirs(os.path.dirname(p), exist_ok=True)
            open(p, "wb").write(b)
        st.save()
        if got % 50 == 0:
            print(f"   SPAN: {got} days saved", flush=True)
    print(f"   SPAN: {got} days saved")
    st.save(force=True)


# =============================================================== text helpers
def pdf_text(b, max_pages=60):
    try:
        from pypdf import PdfReader
        r = PdfReader(io.BytesIO(b))
        return "\n".join((p.extract_text() or "") for p in r.pages[:max_pages])
    except Exception:
        return ""


# =============================================================== 7) index history (press releases)
INDEX_NAMES = re.compile(r"\b(NIFTY\s?(?:50|NEXT 50|100|200|500|BANK|FINANCIAL SERVICES|IT|AUTO|PHARMA|FMCG|METAL|REALTY|"
                         r"ENERGY|PSU BANK|PRIVATE BANK|MIDCAP\s?\d*|SMALLCAP\s?\d*|MIDCAP SELECT|MEDIA|INFRA|"
                         r"COMMODITIES|CPSE|PSE|MNC|SERVICES SECTOR|CONSUMPTION|HEALTHCARE|OIL & GAS)?)\b", re.I)


def parse_press_release(text, symbols):
    """Heuristic: find index name, inclusion / exclusion sections and NSE symbols inside them."""
    eff = re.search(r"effective\s+(?:from\s+)?(?:\w+,?\s+)?([A-Z][a-z]+ \d{1,2},? \d{4}|\d{1,2}(?:st|nd|rd|th)? [A-Z][a-z]+,? \d{4})", text)
    eff_date = parse_date(re.sub(r"(st|nd|rd|th)", "", eff.group(1)).replace(",", "")) if eff else pd.NaT
    rows, index, mode = [], None, None
    for line in text.splitlines():
        u = line.upper()
        m = INDEX_NAMES.search(u)
        if m and len(u.strip()) < 80 and "NIFTY" in u:
            index = m.group(1).strip()
        if re.search(r"EXCLU|BEING EXCLUDED|TO BE EXCLUDED|REMOV", u):
            mode = "removed"
        elif re.search(r"INCLU|BEING INCLUDED|TO BE INCLUDED|ADDITION", u):
            mode = "added"
        if mode and index:
            for tok in re.findall(r"\b[A-Z][A-Z0-9&\-]{1,15}\b", u):
                if tok in symbols and tok not in ("NIFTY", "NSE", "LTD", "LIMITED"):
                    rows.append({"index": index, "change": mode, "symbol": tok, "effective_date": eff_date})
    return pd.DataFrame(rows).drop_duplicates() if rows else pd.DataFrame()


def step_index_hist(web, cfg, root, st, dry):
    ic = cfg.get("index_history")
    if not ic:
        return
    inbox = os.path.join(absdir(cfg, "inbox_dir"), ic["inbox"])
    os.makedirs(inbox, exist_ok=True)
    for u in ic.get("urls") or []:
        dest = os.path.join(inbox, safe(u.rsplit("/", 1)[-1]) or "pr.pdf")
        if not os.path.exists(dest) and not dry:
            try:
                b = web.get(u, tries=2)
                if b:
                    open(dest, "wb").write(b)
            except (StopRun, KeyboardInterrupt):
                raise
            except Exception as e:
                print(f"   [warn] {u}: {e}")
    s = st.sec("index_hist")
    files = [f for f in glob.glob(os.path.join(inbox, "**", "*.pdf"), recursive=True) if s.get(f) != os.path.getmtime(f)]
    print(f"   index press releases: {len(files)} new PDFs in {inbox}", flush=True)
    if dry or not files:
        return
    eq = os.path.join(absdir(cfg, "fundamentals_dir"), "universe", "equity_list.parquet")
    symbols = set(pd.read_parquet(eq)["SYMBOL"]) if os.path.exists(eq) else set()
    if not symbols:
        print("   [warn] no NSE equity list yet (run sync_fundamentals.py) - symbols cannot be matched")
        return
    out = []
    for f in files:
        df = parse_press_release(pdf_text(open(f, "rb").read()), symbols)
        if not df.empty:
            df["source_file"] = os.path.relpath(f, inbox)
            out.append(df)
        s[f] = os.path.getmtime(f)
        print(f"   {os.path.basename(f)}: {len(df)} changes", flush=True)
    if out:
        merge_write(pd.concat(out, ignore_index=True), os.path.join(root, "index_history", "index_changes_from_press_releases.parquet"),
                    ["index", "change", "symbol", "effective_date"])
    st.save(force=True)


# =============================================================== 8) transcripts + credit ratings
AGENCIES = ["CRISIL", "ICRA", "CARE", "INDIA RATINGS", "IND-RA", "BRICKWORK", "ACUITE", "INFOMERICS", "FITCH", "MOODY", "S&P"]
RATING_RE = re.compile(r"\b(?:CRISIL|ICRA|CARE|IND|BWR|ACUITE|IVR)?\s?\[?(AAA|AA\+|AA-|AA|A\+|A-|A1\+|A1|A2\+|A2|A3|A4|A|BBB\+|BBB-|BBB|BB\+|BB-|BB|B\+|B-|B|C|D)\]?\s?(?:\((?:CE|SO)\))?\s?(?:/\s?(?:Stable|Positive|Negative|Watch))?", re.I)
ACTION_RE = {"upgrade": r"upgrad", "downgrade": r"downgrad", "reaffirm": r"reaffirm|re-affirm", "assigned": r"assign",
             "withdrawn": r"withdraw", "watch": r"watch"}


def step_filings(web, cfg, root, st, dry, clock):
    fc = cfg.get("filings_text")
    if not fc:
        return
    d = os.path.join(absdir(cfg, "fundamentals_dir"), "events", "announcements")
    if not os.path.isdir(d):
        print("   filings: no announcements yet (run sync_fundamentals.py first)")
        return
    an = pd.concat([pd.read_parquet(os.path.join(d, f)) for f in sorted(os.listdir(d))], ignore_index=True)
    desc = an.get("desc", pd.Series("", index=an.index)).fillna("").astype(str)
    text = an.get("attchmntText", pd.Series("", index=an.index)).fillna("").astype(str)
    blob = desc + " | " + text
    dcol = next((c for c in ("an_dt", "sort_date", "exchdisstime", "dt") if c in an), None)
    an["_date"] = an[dcol].map(parse_date) if dcol else pd.NaT
    an = an[(an._date >= pd.Timestamp(fc["from"])) | an._date.isna()]
    blob = blob[an.index]
    kinds = {"transcript": fc["transcript_regex"], "rating": fc["rating_regex"], "investor_ppt": fc["investor_ppt_regex"]}
    s = st.sec("filings")
    done = s.setdefault("done", {})
    todo = []
    for kind, rx in kinds.items():
        hit = an[blob.str.contains(rx, case=False, regex=True)]
        for _, r in hit.iterrows():
            url = str(r.get("attchmntFile") or "")
            if url.lower().endswith(".pdf") and done.get(url) is None:
                todo.append((kind, r, url))
    print(f"   filings: {sum(1 for t in todo if t[0] == 'transcript')} transcripts, "
          f"{sum(1 for t in todo if t[0] == 'rating')} rating letters, "
          f"{sum(1 for t in todo if t[0] == 'investor_ppt')} presentations not yet processed", flush=True)
    # ratings: parse the short text even without PDF
    rat = an[blob.str.contains(fc["rating_regex"], case=False, regex=True)]
    if len(rat) and not dry:
        rows = [rating_row(r, str(r.get("attchmntText") or "") + " " + str(r.get("desc") or "")) for _, r in rat.iterrows()]
        merge_write(pd.DataFrame(rows), os.path.join(root, "filings", "credit_ratings.parquet"), ["symbol", "date", "url"])
    if dry:
        return
    allowed = set(fc.get("download", ["transcript", "rating"]))
    todo = [t for t in todo if t[0] in allowed][: int(fc.get("max_pdfs_per_run", 400))]
    idx_rows, rat_rows = [], []
    for i, (kind, r, url) in enumerate(todo, 1):
        clock.check()
        try:
            b = web.get(url, tries=2)
        except (StopRun, KeyboardInterrupt):
            raise
        except Exception as e:
            print(f"   [warn] {url[-60:]}: {e}")
            continue
        txt = pdf_text(b) if b else ""
        sym, day = str(r.get("symbol") or "_"), r["_date"]
        if txt:
            p = os.path.join(root, "filings", kind, safe(sym), f"{(day if pd.notna(day) else today()):%Y-%m-%d}_{safe(url.rsplit('/', 1)[-1])[:60]}.txt.gz")
            os.makedirs(os.path.dirname(p), exist_ok=True)
            with gzip.open(p, "wt", encoding="utf-8") as fh:
                fh.write(txt)
            idx_rows.append({"kind": kind, "symbol": sym, "date": day, "url": url, "chars": len(txt),
                             "text_file": os.path.relpath(p, root)})
            if kind == "rating":
                rat_rows.append(rating_row(r, txt[:6000]))
        done[url] = 1 if txt else 0
        if i % 25 == 0:
            st.save()
            print(f"   filings: {i}/{len(todo)} PDFs", flush=True)
    if idx_rows:
        merge_write(pd.DataFrame(idx_rows), os.path.join(root, "filings", "text_index.parquet"), ["url"])
    if rat_rows:
        merge_write(pd.DataFrame(rat_rows), os.path.join(root, "filings", "credit_ratings.parquet"), ["symbol", "date", "url"])
    print(f"   filings: {len(idx_rows)} texts saved")
    st.save(force=True)


def rating_row(r, txt):
    u = txt.upper()
    agency = next((a for a in AGENCIES if a in u), None)
    action = next((k for k, rx in ACTION_RE.items() if re.search(rx, txt, re.I)), None)
    ratings = sorted({m.group(0).strip() for m in RATING_RE.finditer(txt) if len(m.group(0).strip()) >= 2})[:6]
    return {"symbol": r.get("symbol"), "date": r.get("_date"), "url": r.get("attchmntFile"), "agency": agency,
            "action": action, "ratings_found": ", ".join(ratings), "subject": str(r.get("desc"))[:200],
            "snippet": txt[:400]}


# =============================================================== 9) derived
POS = set("""gain gains rise rises rising rose surge surges surged jump jumps jumped rally rallies rallied soar soars soared
climb climbs climbed record high highs boost boosts boosted strong stronger strength growth grow grows grew beat beats
outperform outperforms upgrade upgrades upgraded profit profits profitable recovery recover recovers rebound rebounds
positive optimism optimistic bullish buy buying inflow inflows expansion expand expands win wins won award approval
approved approves dividend bonus buyback order orders contract contracts robust improve improved improves improvement
higher best peak boom easing cut cuts ceasefire peace deal agreement stimulus upbeat resilient""".split())
NEG = set("""fall falls fell falling drop drops dropped decline declines declined slump slumps slumped crash crashes crashed
plunge plunges plunged tumble tumbles tumbled sink sinks sank slide slides slid loss losses weak weaker weakness downgrade
downgrades downgraded miss misses missed default defaults fraud scam raid raids penalty penalties fine fined ban banned
probe investigation lawsuit litigation war wars attack attacks attacked strike strikes missile missiles blockade sanction
sanctions tariff tariffs conflict tension tensions crisis recession inflation outflow outflows selloff sell-off bearish
fear fears concern concerns risk risks warning warns warned cut-off shutdown halt halted suspend suspended resign resigns
resigned pledge pledged insolvency bankruptcy debt slowdown lower lowest worst volatile volatility uncertainty hike hikes
terror flood floods drought cyclone earthquake pandemic""".split())


def score_text(t):
    w = re.findall(r"[a-z][a-z\-]+", str(t).lower())
    p, n = sum(x in POS for x in w), sum(x in NEG for x in w)
    return p, n, round((p - n) / (p + n + 1), 3)


def derive_sentiment(cfg, root):
    ex = absdir(cfg, "extra_dir")
    frames = []
    for sub, col, grp in (("news_headlines", "title", "feed"), ("gdelt_headlines", "title", "topic")):
        for f in glob.glob(os.path.join(ex, "events", sub, "*.parquet")):
            d = pd.read_parquet(f)
            if col not in d:
                continue
            dc = "published" if "published" in d else "seendate"
            d["date"] = pd.to_datetime(d[dc].astype(str).str[:25], errors="coerce", utc=True, format="mixed").dt.tz_convert(None).dt.normalize() \
                if dc in d else pd.NaT
            sc = d[col].map(score_text)
            frames.append(pd.DataFrame({"date": d.date, "source": sub, "group": d[grp], "pos": sc.str[0],
                                        "neg": sc.str[1], "score": sc.str[2]}))
    msg = []
    if frames:
        h = pd.concat(frames, ignore_index=True).dropna(subset=["date"])
        daily = h.groupby(["date", "source", "group"]).agg(headlines=("score", "size"), avg_score=("score", "mean"),
                                                           pos_words=("pos", "sum"), neg_words=("neg", "sum")).reset_index()
        atomic_parquet(daily, os.path.join(root, "derived", "news_sentiment_daily.parquet"))
        msg.append(f"news {len(daily)} day-groups")
    d = os.path.join(absdir(cfg, "fundamentals_dir"), "events", "announcements")
    if os.path.isdir(d):
        an = pd.concat([pd.read_parquet(os.path.join(d, f)) for f in os.listdir(d)], ignore_index=True)
        txt = an.get("desc", "").fillna("").astype(str) + " " + an.get("attchmntText", "").fillna("").astype(str)
        dcol = next((c for c in ("an_dt", "sort_date", "exchdisstime") if c in an), None)
        if dcol and "symbol" in an:
            sc = txt.map(score_text)
            a = pd.DataFrame({"date": an[dcol].map(parse_date).dt.normalize(), "symbol": an["symbol"], "score": sc.str[2]})
            a = a.dropna(subset=["date"]).groupby(["date", "symbol"]).agg(announcements=("score", "size"),
                                                                       avg_score=("score", "mean")).reset_index()
            atomic_parquet(a, os.path.join(root, "derived", "announcement_sentiment.parquet"))
            msg.append(f"announcements {len(a)} symbol-days")
    return ", ".join(msg) or "no headlines / announcements yet"


def derive_eps_surprise(cfg, root):
    p = os.path.join(absdir(cfg, "fundamentals_dir"), "derived", "quarterly_results.parquet")
    if not os.path.exists(p):
        return "no quarterly_results yet (run sync_fundamentals.py)"
    q = pd.read_parquet(p)
    if "q_eps_basic" not in q:
        return "no EPS column"
    out = []
    for (sym, cons), g in q.sort_values("period_end").groupby(["symbol", "consolidated"]):
        g = g.copy()
        eps = pd.to_numeric(g.q_eps_basic, errors="coerce")
        yoy = pd.to_numeric(g.get("q_eps_basic_yoy_pct"), errors="coerce")
        growth = (yoy.shift(1).rolling(4, min_periods=2).median() / 100).clip(-0.5, 0.5)
        g["eps_expected_naive"] = (eps.shift(4) * (1 + growth.fillna(0))).round(3)
        g["eps_surprise_pct"] = ((eps - g.eps_expected_naive) / g.eps_expected_naive.abs() * 100).round(2)
        sd = g.eps_surprise_pct.shift(1).rolling(8, min_periods=4).std()
        g["eps_surprise_z"] = (g.eps_surprise_pct / sd).round(2)
        out.append(g[["symbol", "consolidated", "period_end", "first_broadcast", "q_eps_basic", "eps_expected_naive",
                      "eps_surprise_pct", "eps_surprise_z"]] if "first_broadcast" in g else g)
    df = pd.concat(out, ignore_index=True)
    atomic_parquet(df, os.path.join(root, "derived", "eps_surprise_proxy.parquet"))
    return f"{df.eps_surprise_pct.notna().sum():,} company-quarters (proxy - NOT analyst consensus)"


def derive_annual_ratios(cfg, root):
    p = os.path.join(absdir(cfg, "fundamentals_dir"), "derived", "all_filings_metrics.parquet")
    if not os.path.exists(p):
        return "no filings metrics yet (run sync_fundamentals.py)"
    f = pd.read_parquet(p)
    f["period_end"] = pd.to_datetime(f.period_end, errors="coerce")
    num = lambda c: pd.to_numeric(f[c], errors="coerce") if c in f else pd.Series(float("nan"), index=f.index)
    fy = f[(num("ytd_months") == 12) & f.period_end.notna()].copy()
    if fy.empty:
        return "no full-year (12-month) filings yet"
    fy["fy_end"] = fy.period_end.dt.normalize()
    fy = fy.sort_values("broadcast_dt").drop_duplicates(["symbol", "consolidated", "fy_end"], keep="last")
    g = pd.DataFrame({"symbol": fy.symbol, "consolidated": fy.consolidated, "fy_end": fy.fy_end,
                      "revenue": num("ytd_revenue")[fy.index], "net_profit": num("ytd_net_profit")[fy.index],
                      "pbt": num("ytd_pbt")[fy.index], "finance_costs": num("ytd_finance_costs")[fy.index],
                      "depreciation": num("ytd_depreciation")[fy.index], "eps": num("ytd_eps_basic")[fy.index],
                      "cfo": num("ytd_cfo")[fy.index], "capex": num("ytd_capex")[fy.index],
                      "equity": num("bs_total_equity")[fy.index], "total_assets": num("bs_total_assets")[fy.index],
                      "cash": num("bs_cash")[fy.index],
                      "debt": num("bs_borrowings_noncurrent")[fy.index].fillna(0) + num("bs_borrowings_current")[fy.index].fillna(0)})
    out = []
    for _, h in g.sort_values("fy_end").groupby(["symbol", "consolidated"]):
        h = h.copy()
        avg = lambda c: (h[c] + h[c].shift(1)) / 2
        h["ebit"] = h.pbt + h.finance_costs.fillna(0)
        h["roe_pct"] = (h.net_profit / avg("equity").fillna(h.equity) * 100).round(2)
        h["roce_pct"] = (h.ebit / (avg("equity").fillna(h.equity) + avg("debt").fillna(h.debt)) * 100).round(2)
        h["debt_to_equity"] = (h.debt / h.equity).round(3)
        h["net_margin_pct"] = (h.net_profit / h.revenue * 100).round(2)
        h["ebitda"] = h.ebit + h.depreciation.fillna(0)
        h["fcf"] = h.cfo - h.capex.abs()
        h["cfo_to_np"] = (h.cfo / h.net_profit).round(2)
        h["asset_turnover"] = (h.revenue / avg("total_assets").fillna(h.total_assets)).round(3)
        h["revenue_growth_pct"] = (h.revenue.pct_change(fill_method=None) * 100).round(2)
        h["profit_growth_pct"] = (h.net_profit.pct_change(fill_method=None) * 100).round(2)
        out.append(h)
    df = pd.concat(out, ignore_index=True)
    atomic_parquet(df, os.path.join(root, "derived", "annual_ratios.parquet"))
    df.to_csv(os.path.join(root, "derived", "annual_ratios.csv"), index=False)
    return f"{len(df):,} company-years ({df.symbol.nunique()} companies)"


def step_derive(cfg, root):
    for name, key, fn in (("annual_ratios", "annual_ratios", derive_annual_ratios),
                          ("eps_surprise_proxy", "eps_surprise_proxy", derive_eps_surprise),
                          ("sentiment", "sentiment", derive_sentiment)):
        if not cfg.get(key, True):
            continue
        try:
            print(f"   {name}: {fn(cfg, root)}", flush=True)
        except (StopRun, KeyboardInterrupt):
            raise
        except Exception as e:
            print(f"   [warn] {name}: {type(e).__name__}: {e}")


# =============================================================== probe
def probe(web, cfg):
    ok = total = 0

    def show(label, fn):
        nonlocal ok, total
        total += 1
        try:
            good, info = fn()
        except Exception as e:
            good, info = False, str(e)[:140]
        ok += bool(good)
        print(f"  {'OK  ' if good else 'FAIL'}  {label:28s} {info}")

    pc = cfg["policy_rates"]
    for cc in list(pc["countries"])[:2]:
        show(f"BIS policy rate {cc}", lambda cc=cc: (lambda df: (len(df) > 0, f"{len(df)} days, last {df.value.iloc[-1] if len(df) else ''}"))(
            parse_sdmx(web.get(pc["url"].format(cc=cc), tries=2) or b"")))
    sid = next(iter(cfg["india_fred"]["series"]))
    show(f"FRED {sid}" + (" (API key)" if os.getenv("FRED_API_KEY") else ""),
         lambda: (lambda df: (len(df) > 0, f"{len(df)} rows"))(X.fred_series(web, sid)))
    show("World Bank", lambda: (lambda js: (isinstance(js, list) and len(js) > 1 and bool(js[1]), "ok"))(
        web.get(f"https://api.worldbank.org/v2/country/IND/indicator/NY.GDP.MKTP.KD.ZG", params={"format": "json"}, kind="json", tries=2)))
    show("AMFI NAV latest", lambda: (lambda df: (len(df) > 100, f"{len(df):,} schemes"))(
        parse_amfi(web.get(cfg["amfi_nav"]["latest_url"], kind="text", tries=2) or "")))
    m = (today() - pd.offsets.MonthBegin(2)).normalize()
    show("AMFI NAV history", lambda: (lambda df: (len(df) > 100, f"{len(df):,} rows for {m:%b-%Y}"))(
        parse_amfi(web.get(cfg["amfi_nav"]["history_url"].format(a=m, b=m + pd.Timedelta(days=4)), kind="text", tries=2) or "")))
    def nsdl_daily():
        b = web.get(cfg["nsdl"]["daily_url"], tries=2)
        t = html_tables(b or b"")
        return bool(t), f"{len(t)} tables ({page_hint(b)})"
    show("NSDL FPI daily", nsdl_daily)

    def fort():
        links = nsdl_report_links(web, cfg)
        if not links:
            return False, "report list not readable from selection page"
        d, u = links[-1]
        t = html_tables(web.get(u, tries=2) or b"")
        return bool(t), f"{len(links)} reports listed, latest {d.date()} -> {len(t)} tables"
    show("NSDL fortnightly sector", fort)


    lat, lon = next(iter(cfg["rainfall"]["points"].values()))
    show("NASA POWER rainfall", lambda: (lambda js: (bool(js and js.get("properties")), "ok"))(
        web.get(cfg["rainfall"]["url"].format(lat=lat, lon=lon, a=today() - pd.Timedelta(days=40), b=today() - pd.Timedelta(days=10)), kind="json", tries=2)))
    def span():
        for d in list(pd.bdate_range(today() - pd.Timedelta(days=10), today()))[::-1]:
            b = web.get(cfg["span"]["url"].format(nse=cfg["nse_archive"], d=d), tries=1)
            if b:
                with zipfile.ZipFile(io.BytesIO(b)) as z:
                    df = parse_span(z.read(z.namelist()[0]))
                pr = set(df["product"].dropna())
                return len(df) > 0, f"{d.date()} {len(df):,} contracts, {len(pr)} products, NIFTY {'found' if 'NIFTY' in pr else 'NOT found'}"
        return False, "not found for recent days"
    show("NSE SPAN file", span)
    try:
        import pypdf  # noqa
        show("pypdf (PDF text)", lambda: (True, "installed"))
    except ImportError:
        show("pypdf (PDF text)", lambda: (False, "pip install pypdf"))
    print(f"\n{ok}/{total} sources OK. Inbox folders (manual files): {os.path.join(absdir(cfg, 'inbox_dir'))}")


# =============================================================== main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default=os.path.join(ROOT, "more_config.yaml"))
    ap.add_argument("--only", nargs="*", choices=PARTS)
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
    root = absdir(cfg, "data_dir")
    os.makedirs(root, exist_ok=True)
    clock = Clock(a.max_hours)
    web = MoreWeb(cfg, clock)
    if a.probe:
        probe(web, cfg)
        return
    parts = a.only or PARTS
    st = State(os.path.join(root, "state.json"))
    t0 = time.time()
    print(f"sync_more  {now_ist():%Y-%m-%d %H:%M}  parts={parts}  data={root}{'  DRY-RUN' if a.dry_run else ''}")
    steps = {"rates": lambda: step_rates(web, cfg, root, st, a.dry_run),
             "macro": lambda: step_macro(web, cfg, root, st, a.dry_run),
             "mf": lambda: step_mf(web, cfg, root, st, a.dry_run),
             "fpi": lambda: step_fpi(web, cfg, root, st, a.dry_run),
             "rainfall": lambda: step_rainfall(web, cfg, root, st, a.dry_run),
             "span": lambda: step_span(web, cfg, root, st, a.dry_run),
             "index_hist": lambda: step_index_hist(web, cfg, root, st, a.dry_run),
             "filings": lambda: step_filings(web, cfg, root, st, a.dry_run, clock),
             "derive": lambda: None if a.dry_run else step_derive(cfg, root)}
    try:
        for p in PARTS:
            if p in parts:
                print(f"\n[{p}]")
                try:
                    steps[p]()
                except (StopRun, KeyboardInterrupt):
                    raise
                except Exception as e:                       # one broken source must not stop the rest
                    print(f"   [error] {p}: {type(e).__name__}: {e}")
    except (StopRun, KeyboardInterrupt) as e:
        print(f"\nStopped ({e or 'Ctrl+C'}). Progress saved - run the same command again to continue.")
    finally:
        st.save(force=True)
    print(f"\nDone in {(time.time() - t0) / 60:.1f} min, {web.calls:,} web requests")


if __name__ == "__main__":
    main()
