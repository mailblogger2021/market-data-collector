"""v2.2 fixes for the probe failures. Run ONCE inside the market_data_collector folder:

    python apply_fixes.py

* Edits only the affected lines; originals are kept as *.bak_v21
* A file is only changed if ALL its fixes match AND the result compiles - otherwise it is left untouched
* Safe to run twice (already-fixed files are skipped)
"""
import os, re, shutil, sys, py_compile

ROOT = os.path.dirname(os.path.abspath(__file__))
TAG = "v2.2"


def flex(s):
    """regex that matches the code text with any whitespace between tokens"""
    toks = s.strip().split()
    return r"\s*".join(re.escape(t) for t in toks)


def line_start(text, pos):
    return text.rfind("\n", 0, pos) + 1


def apply_ops(text, ops):
    for op in ops:
        kind = op[0]
        if kind == "rep":
            _, old, new = op
            m = list(re.finditer(flex(old), text))
            if len(m) != 1:
                return None, f"expected 1 match, found {len(m)}: {old.strip()[:70]!r}"
            a, b = m[0].span()
            new_s = new.strip("\n").lstrip(" ")
            text = text[:a] + new_s + text[b:]
        elif kind == "slice":                      # replace whole lines [start_marker, end_marker)
            _, start, end, new = op
            ms = list(re.finditer(flex(start), text))
            if len(ms) != 1:
                return None, f"start marker found {len(ms)}x: {start.strip()[:70]!r}"
            a = line_start(text, ms[0].start())
            me = re.search(flex(end), text[ms[0].end():])
            if not me:
                return None, f"end marker not found: {end.strip()[:70]!r}"
            b = line_start(text, ms[0].end() + me.start())
            text = text[:a] + new.strip("\n") + "\n\n\n" + text[b:]
        elif kind == "append":
            _, new = op
            text = text.rstrip("\n") + "\n" + new
    return text, None


def patch(fname, ops, is_py=True):
    p = os.path.join(ROOT, fname)
    if not os.path.exists(p):
        return f"SKIP  {fname}: file not found"
    text = open(p, encoding="utf-8").read()
    if TAG in text:
        return f"OK    {fname}: already fixed"
    new, err = apply_ops(text, ops)
    if err:
        return f"FAIL  {fname}: {err}  (file NOT changed)"
    tmp = p + ".tmp_fix"
    open(tmp, "w", encoding="utf-8").write(new)
    if is_py:
        try:
            py_compile.compile(tmp, doraise=True)
        except py_compile.PyCompileError as e:
            os.remove(tmp)
            return f"FAIL  {fname}: result does not compile ({str(e)[:120]}) (file NOT changed)"
    shutil.copy2(p, p + ".bak_v21")
    os.replace(tmp, p)
    return f"FIXED {fname}: {len(ops)} changes"


# =====================================================================================================
# sync_extra.py
# =====================================================================================================
EXTRA = [
    ("slice", "def read_table(b, spec):", "# =============================================================== 1) daily files", r'''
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
            counts = [ln.count(",") for ln in txt.splitlines()[:40]]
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
'''),
    ("rep", '''
            url = spec["url"].format(nse=nse, d=d)
            try:
                b = web.get(url, host=spec.get("host"))
''', '''
            try:
                b = get_first(web, [u.format(nse=nse, d=d) for u in (spec.get("urls") or [spec["url"]])],
                              host=spec.get("host"))
'''),
    ("rep", '''
                b = web.get(spec["url"].format(nse=nse, d=d), host=spec.get("host"), tries=2)
''', '''
                b = get_first(web, [u.format(nse=nse, d=d) for u in (spec.get("urls") or [spec["url"]])],
                              host=spec.get("host"), tries=2)
'''),
    ("rep", '''
            ok = 0
            for sid, nm in fr["series"].items():
                try:
                    t = web.get("https://fred.stlouisfed.org/graph/fredgraph.csv", params={"id": sid}, kind="text")
                except (StopRun, KeyboardInterrupt):
                    raise
                except Exception as e:
                    print(f"   [warn] FRED {sid}: {e}")
                    continue
                if not t or "," not in t:
                    print(f"   [warn] FRED {sid}: no data")
                    continue
                df = pd.read_csv(io.StringIO(t))
                df.columns = ["date", "value"]
                df["date"] = pd.to_datetime(df["date"], errors="coerce")
                df["value"] = pd.to_numeric(df["value"], errors="coerce")
                df = df.dropna()
''', '''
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
'''),
    ("rep", '''
            for name, q in g["queries"].items():
                gs = st.sec("events", "gdelt", name)
''', '''
            gdelt_dead = False
            for name, q in g["queries"].items():
                if gdelt_dead:
                    print("   GDELT unreachable - remaining topics skipped (topic_news below still runs)")
                    break
                gs = st.sec("events", "gdelt", name)
'''),
    ("rep", '''
                    try:
                        js = web.get(url, params=p, kind="json")
                    except (StopRun, KeyboardInterrupt):
                        raise
                    except Exception as e:
                        print(f"   [warn] GDELT {name}: {e}")
                        break
''', '''
                    try:
                        js = web.get(url, params=p, kind="json", tries=2)
                    except (StopRun, KeyboardInterrupt):
                        raise
                    except Exception as e:
                        print(f"   [warn] GDELT {name}: {str(e)[:150]}")
                        gdelt_dead = True
                        break
'''),
    ("rep", '''
                try:
                    js = web.get(url, params=p, kind="json")
                    arts = (js or {}).get("articles", [])
''', '''
                try:
                    if gdelt_dead:
                        raise RuntimeError("GDELT unreachable")
                    js = web.get(url, params=p, kind="json", tries=2)
                    arts = (js or {}).get("articles", [])
'''),
    ("rep", '''
    pw = cfg.get("portwatch")
    if pw:
        due =
''', '''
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
        due =
'''),
    ("rep", '''
"orderByFields": "ObjectId"}, kind="json")
''', '''
"orderByFields": "ObjectId"}, kind="json", tries=2)
'''),
    ("rep", '''
            if rows:
                df = pd.DataFrame(rows)
                for c in df.columns:
                    if c.lower() == "date"
''', '''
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
                    if c.lower() == "date"
'''),
    ("rep", '''
    feeds = cfg.get("rss", [])
''', '''
    feeds = [f for f in cfg.get("rss", []) if f.get("enabled", True)]
'''),
    ("rep", '''
                    b = web.get(f["url"])
                    items = parse_rss(b) if b else []
''', '''
                    b = web.get(f["url"], tries=2)
                    items = parse_rss(b) if b else []
'''),
    ("rep", '''
    sid = next(iter(cfg["fred"]["series"]))
    show(f"FRED {sid}", lambda: (lambda t: (bool(t and "," in t), f"{len((t or '').splitlines())} lines"))(
        web.get("https://fred.stlouisfed.org/graph/fredgraph.csv", params={"id": sid}, kind="text", tries=2)))
''', '''
    sid = next(iter(cfg["fred"]["series"]))
    show(f"FRED {sid}" + (" (API key)" if os.getenv("FRED_API_KEY") else ""),
         lambda: (lambda df: (len(df) > 0, f"{len(df)} rows"))(fred_series(web, sid)))
'''),
    ("rep", '''
    for f in cfg.get("rss", []):
        show(f"RSS
''', '''
    tn = cfg.get("topic_news") or {}
    if tn:
        k0, q0 = next(iter(tn.items()))
        show(f"Google News topic {k0}", lambda: (lambda b: (bool(b) and len(parse_rss(b)) > 0, "%d items" % (len(parse_rss(b)) if b else 0)))(
            web.get("https://news.google.com/rss/search", params={"q": q0, "hl": "en-IN", "gl": "IN", "ceid": "IN:en"}, tries=2)))
    if cfg.get("portwatch", {}).get("csv_url"):
        show("PortWatch CSV fallback", lambda: (lambda b: (bool(b) and b.count(b"\\n") > 5, "%d lines" % (b or b"").count(b"\\n")))(
            web.get(cfg["portwatch"]["csv_url"], tries=1)))
    for f in [x for x in cfg.get("rss", []) if x.get("enabled", True)]:
        show(f"RSS
'''),
]

EXTRA_CFG = [
    ("rep", '''
  nse_currency_eod:   {url: "{nse}/content/cd/BhavCopy_NSE_CD_0_0_0_{d:%Y%m%d}_F_0000.csv.zip", from: 2024-07-08}
''', '''
nse_currency_eod:   {url: "{nse}/archives/cd/bhav/BhavCopy_NSE_CD_0_0_0_{d:%Y%m%d}_F_0000.csv.zip", from: 2024-07-08,   # v2.2: several candidates
                       urls: ["{nse}/archives/cd/bhav/BhavCopy_NSE_CD_0_0_0_{d:%Y%m%d}_F_0000.csv.zip",
                              "{nse}/content/cd/BhavCopy_NSE_CD_0_0_0_{d:%Y%m%d}_F_0000.csv.zip",
                              "{nse}/archives/cd/bhav/BhavCopy_NSE_CD_0_0_0_{d:%Y%m%d}_F_0000.csv"]}
'''),
    ("rep", '''
  - {name: moneycontrol_latest, url: "https://www.moneycontrol.com/rss/latestnews.xml"}
  - {name: moneycontrol_markets, url: "https://www.moneycontrol.com/rss/marketreports.xml"}
  - {name: pib_releases, url: "https://pib.gov.in/RssMain.aspx?ModId=6&Lang=1&Regid=3"}
''', '''
- {name: moneycontrol_latest, url: "https://www.moneycontrol.com/rss/latestnews.xml", enabled: false}    # 403 bot block
  - {name: moneycontrol_markets, url: "https://www.moneycontrol.com/rss/marketreports.xml", enabled: false}
  - {name: pib_releases, url: "https://pib.gov.in/RssMain.aspx?ModId=6&Lang=1&Regid=3", enabled: false}  # returned 0 items
  - {name: pib_via_google_news, url: "https://news.google.com/rss/search?q=site:pib.gov.in&hl=en-IN&gl=IN&ceid=IN:en"}
  - {name: livemint_markets, url: "https://www.livemint.com/rss/markets"}
  - {name: business_standard_markets, url: "https://www.business-standard.com/rss/markets-106.rss"}
  - {name: india_markets_google_news, url: "https://news.google.com/rss/search?q=Sensex+OR+Nifty&hl=en-IN&gl=IN&ceid=IN:en"}
'''),
    ("rep", '''
  url: https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/Daily_Chokepoints_Data/FeatureServer/0/query
''', '''
url: https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services/Daily_Chokepoints_Data/FeatureServer/0/query
  csv_url: "https://hub.arcgis.com/api/v3/datasets/3da2b9ca97684916b75c4013f95d18ab_0/downloads/data?format=csv&spatialRefId=4326"   # v2.2 fallback
'''),
    ("append", '''
# v2.2 --------------------------------------------- topic headlines via Google News RSS (works when GDELT is blocked)
topic_news:
  oil_shipping_shock: 'Hormuz OR "Red Sea" OR Suez tanker attack OR blockade'
  middle_east_war: 'Iran OR Israel OR Houthi war OR missile OR strike'
  russia_ukraine: 'Russia Ukraine war OR sanctions'
  india_pakistan_china: 'India Pakistan OR China border clash OR military'
  oil_sanctions_opec: 'OPEC OR "oil sanctions" OR "production cut"'
  fed_rbi_rates: '"Federal Reserve" OR "RBI" "repo rate" OR "rate cut" OR "rate hike"'
  india_policy: 'India budget OR GST OR "PLI scheme" OR SEBI'
'''),
]

# =====================================================================================================
# sync_fundamentals.py
# =====================================================================================================
FUND = [
    ("rep", '''
            last = f"HTTP {r.status_code}"
            if r.status_code in (401, 403, 429):
''', '''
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
'''),
    ("rep", '''
def fetch_window(nse, name, lo, hi):
''', '''
ALT_PARAMS = {"insider_trading": [{}, {"index": "equities", "period": "Custom"}]}   # v2.2: tried when a window is empty


def fetch_window(nse, name, lo, hi):
'''),
    ("rep", '''
    if not paged:
        return rows_of(nse.api(path, p))
''', '''
    if not paged:
        rows = rows_of(nse.api(path, p))
        for alt in (ALT_PARAMS.get(name, []) if not rows else []):
            q = dict(alt)
            q[pf], q[pt] = p[pf], p[pt]
            rows = rows_of(nse.api(path, q))
            if rows:
                break
        return rows
'''),
    ("rep", '''
    for i, (sym, name) in enumerate(todo, 1):
        path, params = PER_SYMBOL[name]
        try:
            js = nse.api(path, params(sym))
        except (StopRun, Blocked, KeyboardInterrupt):
            raise
        except Exception as e:
            print(f"   [warn] {name} {sym}: {e}")
            continue
''', '''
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
'''),
    ("rep", '''
def parse_xbrl(b):
    root = ET.fromstring(b)
''', '''
def parse_xbrl(b):
    try:                                           # v2.2: lxml fallback for inline-XBRL (XHTML) files
        root = ET.fromstring(b)
    except ET.ParseError:
        from lxml import etree as LET
        root = LET.fromstring(b, parser=LET.XMLParser(recover=True, huge_tree=True))
'''),
    ("rep", '''
        tag = el.tag
        ns, name = (tag[1:].split("}", 1) if tag.startswith("{") else ("", tag))
        txt = "" if el.get(NIL) == "true" else "".join(el.itertext()).strip()
        try:
            num = float(txt.replace(",", "")) if txt else None
        except ValueError:
            num = None
''', '''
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
'''),
    ("rep", '''
        if df.empty or "xbrl" not in df.columns:
            return
''', '''
        if df.empty or not ({"xbrl", "ixbrl"} & set(df.columns)):
            return
        x = df["xbrl"] if "xbrl" in df.columns else pd.Series([None] * len(df), index=df.index)
        if "ixbrl" in df.columns:                  # integrated filings: xbrl and/or ixbrl link
            good = x.astype(str).str.lower().str.contains(r"\\.xml", regex=True, na=False)
            x = x.where(good, df["ixbrl"])
        df = df.assign(_xurl=x)
'''),
    ("rep", '''
"url": df["xbrl"],
''', '''
"url": df["_xurl"],
'''),
    ("rep", '''
    f = f[f.url.astype(str).str.lower().str.contains(r"\\.xml", regex=True, na=False)].copy()
''', '''
    f = f[f.url.astype(str).str.lower().str.contains(r"\\.(?:xml|xhtml|html?)", regex=True, na=False)].copy()
'''),
    ("rep", '''
                try:
                    rows = parse_xbrl(b)
                except ET.ParseError:
                    rows = []
''', '''
                try:
                    rows = parse_xbrl(b)
                except Exception:
                    rows = []
'''),
    ("rep", '''
        print(f"   derived/company_master: {len(ci):,} companies")
''', '''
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
'''),
    ("rep", '''
    if sample_x:
        b = nse.file(sample_x)
''', '''
    try:
        a1, a2 = fetch_window(nse, "bulk_deals", d0, d1), fetch_window(nse, "block_deals", d0, d1)
        if a1 and a1 == a2:
            print("\\n  [warn] bulk_deals and block_deals returned IDENTICAL rows - NSE may ignore the block parameter")
    except Exception:
        pass
    if sample_x:
        b = nse.file(sample_x)
'''),
]

# =====================================================================================================
# sync_more.py
# =====================================================================================================
MORE = [
    ("rep", '''
class MoreWeb(Web):
    @staticmethod
''', '''
class MoreWeb(Web):
    HOME = dict(Web.HOME, nsdl="https://www.fpi.nsdl.co.in/web/Reports/ReportsListing.aspx")   # v2.2 cookies

    @staticmethod
'''),
    ("slice", "def step_fpi(web, cfg, root, st, dry):", "# =============================================================== 5) rainfall", r'''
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
'''),
    ("slice", 'show("NSDL FPI daily"', 'lat, lon = next(iter(cfg["rainfall"]["points"].values()))', r'''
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
'''),
    ("rep", '''
    sid = next(iter(cfg["india_fred"]["series"]))
    show(f"FRED {sid}", lambda: (lambda t: (bool(t and "," in t), f"{len((t or '').splitlines())} lines"))(
        web.get("https://fred.stlouisfed.org/graph/fredgraph.csv", params={"id": sid}, kind="text", tries=2)))
''', '''
    sid = next(iter(cfg["india_fred"]["series"]))
    show(f"FRED {sid}" + (" (API key)" if os.getenv("FRED_API_KEY") else ""),
         lambda: (lambda df: (len(df) > 0, f"{len(df)} rows"))(X.fred_series(web, sid)))
'''),
    ("rep", '''
return len(df) > 0, f"{d.date()} {len(df):,} contracts, products e.g. {list(df['product'].dropna().unique()[:3])}"
''', '''
pr = set(df["product"].dropna())
                return len(df) > 0, f"{d.date()} {len(df):,} contracts, {len(pr)} products, NIFTY {'found' if 'NIFTY' in pr else 'NOT found'}"
'''),
]

MORE_CFG = [
    ("rep", '''
  daily_url: https://www.fpi.nsdl.co.in/web/Reports/Latest.aspx
''', '''
daily_url: https://www.fpi.nsdl.co.in/web/Reports/Latest.aspx
  selection_url: https://www.fpi.nsdl.co.in/web/Reports/FPI_Fortnightly_Selection.aspx   # v2.2: list of reports
'''),
]

COVERAGE = [
    ("rep", '''
("10 Events & shocks", "GDELT daily headlines", "sync_extra events", f"{X}/events/gdelt_headlines/*.parquet", DAILY, ""),
''', '''
("10 Events & shocks", "GDELT daily headlines", "sync_extra events", f"{X}/events/gdelt_headlines/*.parquet", DAILY, ""),
    ("10 Events & shocks", "Topic headlines + daily counts (Google News, v2.2)", "sync_extra events", f"{X}/events/topic_news_timeline.parquet", DAILY, ""),
'''),
    ("rep", '''
("5 Fundamentals", "Annual report links",
''', '''
("5 Fundamentals", "Company basics: ISIN, listing, industry (all companies)", "sync_fundamentals", f"{F}/derived/company_basic.parquet", WEEKLY, ""),
    ("5 Fundamentals", "Annual report links",
'''),
]


def main():
    print(f"Applying {TAG} fixes in {ROOT}\n")
    results = [patch("sync_extra.py", EXTRA), patch("extra_config.yaml", EXTRA_CFG, is_py=False),
               patch("sync_fundamentals.py", FUND), patch("sync_more.py", MORE),
               patch("more_config.yaml", MORE_CFG, is_py=False), patch("check_coverage.py", COVERAGE)]
    env = os.path.join(ROOT, ".env.example")
    if os.path.exists(env) and "FRED_API_KEY" not in open(env).read():
        open(env, "a").write("\n# Optional (v2.2): free key from fred.stlouisfed.org > My Account > API Keys\nFRED_API_KEY=\n")
        results.append("FIXED .env.example: FRED_API_KEY line added")
    for r in results:
        print(" ", r)
    bad = [r for r in results if r.startswith("FAIL")]
    print("\nAll fixes applied." if not bad else "\nSome files were NOT changed - send this output.")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
