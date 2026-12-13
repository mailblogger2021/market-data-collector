"""COVERAGE CHECK - is every dataset we planned actually collected and up to date?

    python check_coverage.py            # check your data folder -> table + data/coverage_report.csv
    python check_coverage.py --matrix   # only show the plan: item -> script -> output (no data needed)

Status:  OK = present and fresh | STALE = present but older than expected | NOT YET = nothing downloaded
         MANUAL = needs files in inbox/ | OPTIONAL / PAID = only if you enable it
"""
import argparse, glob, os, re, time, datetime as dt

ROOT = os.path.dirname(os.path.abspath(__file__))
D, F, X, M = "data", "data/fundamentals", "data/extra", "data/more"
DAILY, WEEKLY, MONTHLY, QUARTER = 5, 10, 40, 100

# group, item, script, path glob, max age (days, None = no check), kind ("" | manual | optional | paid)
REG = [
    ("1 Reference", "Instrument master (tokens, lots, expiries)", "common / every Angel script", f"{D}/instrument_master.parquet", DAILY, ""),
    ("1 Reference", "NSE equity list (ISIN, listing date)", "sync_fundamentals", f"{F}/universe/equity_list.parquet", DAILY, ""),
    ("1 Reference", "Symbol changes", "sync_extra", f"{X}/derived/symbol_changes.parquet", WEEKLY, ""),
    ("1 Reference", "Company name changes", "sync_extra", f"{X}/snapshots/name_changes/*.parquet", WEEKLY, ""),
    ("1 Reference", "Delisted / suspended stocks", "sync_extra", f"{X}/derived/symbol_history.parquet", WEEKLY, ""),
    ("1 Reference", "Index constituents (19 indices)", "sync_extra", f"{X}/snapshots/index_constituents/*.parquet", DAILY, ""),
    ("1 Reference", "Index changes (from today)", "sync_extra", f"{X}/derived/index_changes.parquet", WEEKLY, ""),
    ("1 Reference", "Index changes history (press-release PDFs)", "sync_more index_hist", f"{M}/index_history/*.parquet", None, "manual"),
    ("1 Reference", "Market holidays", "sync_extra", f"{X}/snapshots/holidays_trading/*.parquet", WEEKLY, ""),
    ("1 Reference", "F&O lot sizes", "sync_extra", f"{X}/snapshots/fo_lot_sizes/*.parquet", WEEKLY, ""),

    ("2 Prices", "NSE stocks daily OHLC (2000+, incl. delisted)", "sync_all eod", f"{D}/eod/cm/*/*.parquet", DAILY, ""),
    ("2 Prices", "NSE indices daily + P/E, P/B, div yield", "sync_all eod", f"{D}/eod/index/*/*.parquet", DAILY, ""),
    ("2 Prices", "1-min stocks (2016+)", "sync_all intraday", f"{D}/1m/equity/*/*.parquet", DAILY, ""),
    ("2 Prices", "1-min indices + India VIX", "sync_all intraday", f"{D}/1m/index/*/*.parquet", DAILY, ""),
    ("2 Prices", "Split / bonus adjustment factors", "sync_extra derive", f"{X}/derived/adjustment_factors.parquet", WEEKLY, ""),
    ("2 Prices", "Delivery %", "sync_fundamentals", f"{F}/delivery/*/*.parquet", DAILY, ""),
    ("2 Prices", "BSE stocks daily (Jul-2024+)", "sync_extra", f"{X}/daily/bse_equity_eod/*/*.parquet", DAILY, ""),
    ("2 Prices", "BSE stocks daily (before Jul-2024)", "sync_extra", f"{X}/daily/bse_equity_eod_old/*/*.parquet", None, ""),

    ("3 F&O", "NSE F&O daily OHLC + OI, ALL contracts incl. expired", "sync_all eod", f"{D}/eod/fo/*/*.parquet", DAILY, ""),
    ("3 F&O", "1-min NSE F&O live contracts", "sync_all fno", f"{D}/1m/fno/*/*.parquet", DAILY, ""),
    ("3 F&O", "1-min BSE SENSEX / BANKEX options", "sync_all fno", f"{D}/1m/fno_bfo/*/*.parquet", DAILY, ""),
    ("3 F&O", "1-min MCX commodity futures", "sync_all fno", f"{D}/1m/fno_mcx/*/*.parquet", DAILY, ""),
    ("3 F&O", "1-min currency futures", "sync_all fno", f"{D}/1m/fno_cds/*/*.parquet", DAILY, ""),
    ("3 F&O", "BSE F&O daily (Jul-2024+)", "sync_extra", f"{X}/daily/bse_fo_eod/*/*.parquet", DAILY, ""),
    ("3 F&O", "BSE F&O daily (before Jul-2024)", "sync_extra", f"{X}/daily/bse_fo_eod_old/*/*.parquet", None, ""),
    ("3 F&O", "NSE currency daily (Jul-2024+)", "sync_extra", f"{X}/daily/nse_currency_eod/*/*.parquet", DAILY, ""),
    ("3 F&O", "NSE currency daily (before Jul-2024)", "sync_extra", f"{X}/daily/nse_currency_eod_old/*/*.parquet", None, ""),
    ("3 F&O", "Participant-wise OI (FII/DII/Pro/Client)", "sync_extra", f"{X}/daily/participant_oi/*/*.parquet", DAILY, ""),
    ("3 F&O", "Participant-wise volume", "sync_extra", f"{X}/daily/participant_vol/*/*.parquet", DAILY, ""),
    ("3 F&O", "FII derivative statistics", "sync_extra", f"{X}/daily/fii_derivatives/*/*", DAILY, ""),
    ("3 F&O", "F&O ban list", "sync_extra", f"{X}/daily/fo_ban_list/*/*.parquet", DAILY, ""),
    ("3 F&O", "MWPL / combined OI", "sync_extra", f"{X}/daily/mwpl_combined_oi/*/*.parquet", DAILY, ""),
    ("3 F&O", "PCR, max pain, futures OI per underlying", "sync_extra derive", f"{X}/derived/fo_daily_stats/*.parquet", DAILY, ""),
    ("3 F&O", "SPAN margins (scan loss per contract)", "sync_more span", f"{M}/span/*/*.parquet", DAILY, ""),
    ("3 F&O", "1-min EXPIRED contracts (Upstox Plus)", "upstox_expired.py", f"{D}/1m/expired/*/*.parquet", None, "paid"),

    ("4 Live (market hours)", "1-min bars: intraday OI, depth, buy/sell qty", "market_recorder", f"{D}/live/*/bars_1m.parquet", DAILY, ""),
    ("4 Live (market hours)", "Option chain + IV + Greeks every 5 min", "market_recorder", f"{D}/live/*/chain/*.parquet", DAILY, ""),
    ("4 Live (market hours)", "Raw ticks (save_ticks: true)", "market_recorder", f"{D}/live/*/ticks/*.parquet", None, "optional"),

    ("5 Fundamentals", "Quarterly results + YoY/QoQ growth, TTM EPS", "sync_fundamentals", f"{F}/derived/quarterly_results.parquet", WEEKLY, ""),
    ("5 Fundamentals", "All XBRL numbers (P&L, BS, CF)", "sync_fundamentals", f"{F}/xbrl_facts/results/*.parquet", WEEKLY, ""),
    ("5 Fundamentals", "Annual ratios: ROE, ROCE, D/E, margins, FCF", "sync_more derive", f"{M}/derived/annual_ratios.parquet", WEEKLY, ""),
    ("5 Fundamentals", "Company info: sector, industry, shares, P/E", "sync_fundamentals", f"{F}/derived/company_master.parquet", WEEKLY, ""),
    ("5 Fundamentals", "Company basics: ISIN, listing, industry (all companies)", "sync_fundamentals", f"{F}/derived/company_basic.parquet", WEEKLY, ""),
    ("5 Fundamentals", "Annual report links", "sync_fundamentals", f"{F}/lists/annual_reports/*.parquet", QUARTER, ""),
    ("5 Fundamentals", "EPS surprise (proxy, not analyst consensus)", "sync_more derive", f"{M}/derived/eps_surprise_proxy.parquet", WEEKLY, ""),
    ("5 Fundamentals", "Earnings-call transcripts (text)", "sync_more filings", f"{M}/filings/transcript/*/*.gz", MONTHLY, ""),
    ("5 Fundamentals", "Credit-rating actions", "sync_more filings", f"{M}/filings/credit_ratings.parquet", MONTHLY, ""),
    ("5 Fundamentals", "Analyst consensus estimates", "-", "", None, "paid"),

    ("6 Ownership & flows", "Shareholding pattern (promoter/public)", "sync_fundamentals", f"{F}/derived/shareholding.parquet", MONTHLY, ""),
    ("6 Ownership & flows", "Shareholding categories: MF/FII/insurance (XBRL)", "sync_fundamentals", f"{F}/xbrl_facts/shareholding/*.parquet", QUARTER, ""),
    ("6 Ownership & flows", "Insider trades / pledges", "sync_fundamentals", f"{F}/events/insider_trading/*.parquet", DAILY, ""),
    ("6 Ownership & flows", "Bulk deals", "sync_fundamentals", f"{F}/events/bulk_deals/*.parquet", WEEKLY, ""),
    ("6 Ownership & flows", "Block deals", "sync_fundamentals", f"{F}/events/block_deals/*.parquet", MONTHLY, ""),
    ("6 Ownership & flows", "FII/DII cash flows", "sync_fundamentals", f"{F}/snapshots/fii_dii/*.parquet", DAILY, ""),
    ("6 Ownership & flows", "Short selling", "sync_extra", f"{X}/daily/short_selling/*/*.parquet", DAILY, ""),
    ("6 Ownership & flows", "MTF (margin trading) positions", "sync_extra", f"{X}/daily/mtf_positions/*/*", DAILY, ""),
    ("6 Ownership & flows", "FPI daily flows (NSDL)", "sync_more fpi", f"{M}/fpi/daily/*.parquet", DAILY, ""),
    ("6 Ownership & flows", "FPI sector-wise holdings (fortnightly)", "sync_more fpi", f"{M}/fpi/fortnightly/*.parquet", 25, ""),
    ("6 Ownership & flows", "Mutual fund NAV (all schemes)", "sync_more mf", f"{M}/mf/nav_daily/*.parquet", DAILY, ""),
    ("6 Ownership & flows", "Mutual fund NAV history", "sync_more mf", f"{M}/mf/nav_history/*.parquet", MONTHLY, ""),
    ("6 Ownership & flows", "Mutual fund monthly portfolios", "sync_more mf (inbox Excel)", f"{M}/mf/portfolios/*.parquet", 45, "manual"),

    ("7 Corporate events", "Corporate actions (div, split, bonus, buyback)", "sync_fundamentals", f"{F}/events/corporate_actions/*.parquet", WEEKLY, ""),
    ("7 Corporate events", "Board meetings / results dates", "sync_fundamentals", f"{F}/events/board_meetings/*.parquet", WEEKLY, ""),
    ("7 Corporate events", "All corporate announcements", "sync_fundamentals", f"{F}/events/announcements/*.parquet", DAILY, ""),
    ("7 Corporate events", "Results filings (Mar-2025+)", "sync_fundamentals", f"{F}/events/integrated_filings/*.parquet", WEEKLY, ""),
    ("7 Corporate events", "IPO lists", "sync_extra", f"{X}/snapshots/ipo_past/*.parquet", WEEKLY, ""),
    ("7 Corporate events", "IPO lock-in expiry dates", "sync_extra derive", f"{X}/derived/ipo_lockins.parquet", WEEKLY, ""),

    ("8 Rules & risk", "Price bands / circuit limits", "sync_extra", f"{X}/daily/price_bands/*/*.parquet", DAILY, ""),
    ("8 Rules & risk", "VaR margins", "sync_extra", f"{X}/daily/var_margins/*/*", DAILY, ""),
    ("8 Rules & risk", "ASM surveillance list", "sync_extra", f"{X}/snapshots/asm_list/*.parquet", DAILY, ""),
    ("8 Rules & risk", "GSM surveillance list", "sync_extra", f"{X}/snapshots/gsm_list/*.parquet", DAILY, ""),

    ("9 Macro", "RBI repo + Fed/ECB/BoE/BoJ/PBoC rates + change dates", "sync_more rates", f"{M}/policy_rates/*.parquet", WEEKLY, ""),
    ("9 Macro", "US: Fed funds, yields, CPI, unemployment (FRED)", "sync_extra macro", f"{X}/macro/fred/*.parquet", WEEKLY, ""),
    ("9 Macro", "Gold, crude, silver, gas, USD/INR, world indices, VIX", "sync_extra macro", f"{X}/macro/yahoo/*.parquet", DAILY, ""),
    ("9 Macro", "India IIP, forex reserves, CPI, WPI, trade (FRED)", "sync_more macro", f"{M}/macro/fred/*.parquet", MONTHLY, ""),
    ("9 Macro", "India annual GDP, inflation, CAD, debt (World Bank)", "sync_more macro", f"{M}/macro/world_bank.parquet", 60, ""),
    ("9 Macro", "Monsoon rainfall + % departure", "sync_more rainfall", f"{M}/rainfall/monsoon_season.parquet", WEEKLY, ""),

    ("10 Events & shocks", "Events calendar (manual + holidays + company events)", "sync_extra derive", f"{X}/derived/events_calendar.parquet", WEEKLY, ""),
    ("10 Events & shocks", "GDELT conflict / news-volume timelines (7 topics)", "sync_extra events", f"{X}/events/gdelt_timeline/*.parquet", DAILY, ""),
    ("10 Events & shocks", "GDELT daily headlines", "sync_extra events", f"{X}/events/gdelt_headlines/*.parquet", DAILY, ""),
    ("10 Events & shocks", "Topic headlines + daily counts (Google News, v2.2)", "sync_extra events", f"{X}/events/topic_news_timeline.parquet", DAILY, ""),
    ("10 Events & shocks", "Shipping chokepoints: Hormuz, Suez, Red Sea (PortWatch)", "sync_extra events", f"{X}/events/portwatch_chokepoints.parquet", WEEKLY, ""),
    ("10 Events & shocks", "News headlines (ET, Moneycontrol, PIB, RBI, SEBI, NSE)", "sync_extra events", f"{X}/events/news_headlines/*.parquet", DAILY, ""),
    ("10 Events & shocks", "News sentiment (word-list score)", "sync_more derive", f"{M}/derived/news_sentiment_daily.parquet", DAILY, ""),
    ("10 Events & shocks", "Announcement sentiment per stock", "sync_more derive", f"{M}/derived/announcement_sentiment.parquet", DAILY, ""),
    ("10 Events & shocks", "Professional news-sentiment feed", "-", "", None, "paid"),

    ("11 Market stats", "Advance/decline, 52-week highs/lows", "sync_extra derive", f"{X}/derived/market_breadth.parquet", DAILY, ""),

    ("12 Own trading", "Orders sent (incl. dry-run / blocked)", "place_order", f"{D}/trading_log/orders_sent.csv", None, "optional"),
    ("12 Own trading", "Strategy signals (incl. not traded)", "trade_log.log_signal", f"{D}/trading_log/signals.csv", None, "optional"),
    ("12 Own trading", "Daily order book / trades / positions / funds", "orders.py save", f"{D}/trading_log/*/orderbook.csv", None, "optional"),
]


def newest_date(files):
    best = None
    for f in files[-200:] + files[:5]:
        m = re.search(r"(20\d\d)[-_]?(\d\d)[-_]?(\d\d)", f.replace(os.sep, "/").rsplit("/", 2)[-2] + "/" + os.path.basename(f))
        if m:
            try:
                d = dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
                best = max(best, d) if best else d
            except ValueError:
                pass
    return best


def check():
    rows, now = [], time.time()
    for grp, item, script, pat, max_age, kind in REG:
        if not pat:
            rows.append((grp, item, script, "PAID", "-", "-", "no free source"))
            continue
        files = sorted(glob.glob(os.path.join(ROOT, pat)))
        if not files:
            status = {"manual": "MANUAL", "optional": "OPTIONAL", "paid": "PAID"}.get(kind, "NOT YET")
            hint = {"MANUAL": "put files in inbox/", "OPTIONAL": "only when used", "PAID": "needs paid plan"}.get(status, f"run {script}")
            rows.append((grp, item, script, status, "0", "-", hint))
            continue
        age = (now - max(os.path.getmtime(f) for f in files[-50:] + files[:5])) / 86400
        nd = newest_date(files)
        status = "OK" if max_age is None or age <= max_age else "STALE"
        rows.append((grp, item, script, status, f"{len(files):,}", str(nd) if nd else f"{age:.0f}d ago",
                     "" if status == "OK" else f"updated {age:.0f} days ago (expected < {max_age})"))
    return rows


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--matrix", action="store_true")
    a = ap.parse_args()
    if a.matrix:
        cur = None
        for grp, item, script, pat, _, kind in REG:
            if grp != cur:
                print(f"\n{grp}")
                cur = grp
            print(f"  {item:58s} {script:28s} {kind.upper() if kind else ''}")
        print(f"\n{len(REG)} datasets planned.")
        return
    rows = check()
    cur = None
    for grp, item, script, status, n, newest, hint in rows:
        if grp != cur:
            print(f"\n{grp}")
            cur = grp
        print(f"  {status:8s} {item:58s} files {n:>8s}  newest {newest:12s} {hint}")
    from collections import Counter
    c = Counter(r[3] for r in rows)
    print("\nSummary: " + ", ".join(f"{k} {v}" for k, v in c.most_common()))
    os.makedirs(os.path.join(ROOT, "data"), exist_ok=True)
    out = os.path.join(ROOT, "data", "coverage_report.csv")
    with open(out, "w", encoding="utf-8") as fh:
        fh.write("group,item,script,status,files,newest,note\n")
        for r in rows:
            fh.write(",".join('"' + str(x).replace('"', "'") + '"' for x in r) + "\n")
    print(f"Saved {out}")


if __name__ == "__main__":
    main()
