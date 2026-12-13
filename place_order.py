"""Place an order on Angel One. DEFAULT = DRY-RUN (prints only). Add --live and type YES to send.
Every attempt is logged to data/trading_log/orders_sent.csv.

  python place_order.py --stock SBIN --side BUY --qty 1 --price 750 --product DELIVERY
  python place_order.py --fut NIFTY --side BUY --lots 1 --price 24500 --product INTRADAY
  python place_order.py --opt NIFTY --strike 24500 --cetype CE --side BUY --lots 1 --price 120
  python place_order.py --opt NIFTY --strike 24500 --cetype CE --side SELL --lots 1 --price 114 --trigger 115
"""
import argparse, os, sys
import pandas as pd
from dotenv import load_dotenv
from common import login, load_master, ROOT
from trade_log import log_order

load_dotenv(os.path.join(ROOT, ".env"))
MAX_VALUE = float(os.getenv("MAX_ORDER_VALUE", "20000"))
MAX_LOTS = int(os.getenv("MAX_LOTS", "1"))

ap = argparse.ArgumentParser()
g = ap.add_mutually_exclusive_group(required=True)
g.add_argument("--stock")
g.add_argument("--fut")
g.add_argument("--opt")
ap.add_argument("--strike", type=float)
ap.add_argument("--cetype", choices=["CE", "PE"])
ap.add_argument("--expiry", help="DDMONYYYY e.g. 30DEC2026 (default nearest)")
ap.add_argument("--side", required=True, choices=["BUY", "SELL"])
ap.add_argument("--qty", type=int)
ap.add_argument("--lots", type=int)
ap.add_argument("--price", type=float, required=True)
ap.add_argument("--trigger", type=float)
ap.add_argument("--product", default="INTRADAY", choices=["INTRADAY", "DELIVERY", "CARRYFORWARD"])
ap.add_argument("--live", action="store_true")
a = ap.parse_args()

m = load_master()
today = pd.Timestamp.now().normalize()
if a.stock:
    row, exch, lot = m[(m.exch_seg == "NSE") & (m.symbol == f"{a.stock.upper()}-EQ")], "NSE", 1
    if a.qty is None: sys.exit("--qty required for stocks")
    if a.product == "CARRYFORWARD": sys.exit("Use DELIVERY or INTRADAY for stocks")
    qty = a.qty
else:
    u, exch = (a.fut or a.opt).upper(), "NFO"
    if a.fut:
        row = m[(m.exch_seg == "NFO") & (m.name == u) & m.instrumenttype.isin(["FUTIDX", "FUTSTK"])
                & (m.expiry_dt >= today)].sort_values("expiry_dt").head(1)
    else:
        if a.strike is None or a.cetype is None: sys.exit("--strike and --cetype required for options")
        o = m[(m.exch_seg == "NFO") & (m.name == u) & m.instrumenttype.isin(["OPTIDX", "OPTSTK"])
              & (m.expiry_dt >= today) & (m.strike == a.strike) & m.symbol.str.endswith(a.cetype)]
        if a.expiry:
            o = o[o.expiry_dt == pd.to_datetime(a.expiry, format="%d%b%Y")]
        row = o.sort_values("expiry_dt").head(1)
    if a.lots is None: sys.exit("--lots required for F&O")
    if a.lots > MAX_LOTS: sys.exit(f"BLOCKED: {a.lots} lots > MAX_LOTS={MAX_LOTS}")
    if a.product == "DELIVERY": sys.exit("Use INTRADAY or CARRYFORWARD for F&O")
    if row.empty: sys.exit("Instrument not found")
    lot = int(row.iloc[0].lotsize)
    qty = a.lots * lot
if row.empty: sys.exit("Instrument not found")
r = row.iloc[0]
value = a.price * qty
if a.price <= 0: sys.exit("price must be > 0")
if a.trigger is not None:
    if a.side == "SELL" and a.trigger < a.price: sys.exit("SELL SL: trigger must be >= price")
    if a.side == "BUY" and a.trigger > a.price: sys.exit("BUY SL: trigger must be <= price")
order = {"variety": "STOPLOSS" if a.trigger else "NORMAL", "tradingsymbol": r.symbol,
         "symboltoken": str(r.token), "transactiontype": a.side, "exchange": exch,
         "ordertype": "STOPLOSS_LIMIT" if a.trigger else "LIMIT", "producttype": a.product,
         "duration": "DAY", "price": str(a.price), "triggerprice": str(a.trigger or 0),
         "squareoff": "0", "stoploss": "0", "quantity": str(qty)}
if value > MAX_VALUE:
    log_order(order, "BLOCKED")
    sys.exit(f"BLOCKED: value Rs {value:,.0f} > MAX_ORDER_VALUE Rs {MAX_VALUE:,.0f}")
print("\n------ ORDER ------")
for k, v in order.items(): print(f"{k:16}: {v}")
print(f"{'lot size':16}: {lot}\n{'approx value':16}: Rs {value:,.2f}\n-------------------")
if not a.live:
    log_order(order, "DRY_RUN")
    sys.exit("DRY-RUN only. Nothing sent. Add --live to send.")
if input("Type YES to send this LIVE order: ").strip() != "YES":
    log_order(order, "CANCELLED")
    sys.exit("Cancelled.")
api, _ = login()
resp = api.placeOrderFullResponse(order)
log_order(order, "LIVE", resp)
print("Response:", resp)
