"""Orders / positions.
  python orders.py book | trades | positions | holdings
  python orders.py cancel <orderid> [NORMAL|STOPLOSS]
  python orders.py save        # save today's order book, trades, positions, holdings, funds
"""
import datetime as dt, os, sys
import pandas as pd
from common import login, DATA_DIR

pd.set_option("display.width", 200); pd.set_option("display.max_columns", 20)
if len(sys.argv) < 2: sys.exit(__doc__)
cmd = sys.argv[1]
api, _ = login()


def frame(resp):
    data = (resp or {}).get("data")
    if not data: return pd.DataFrame()
    if isinstance(data, dict): data = data.get("holdings", [data])
    return pd.DataFrame(data)


def show(resp, cols):
    df = frame(resp)
    if df.empty: print("Nothing found."); return
    print(df[[c for c in cols if c in df.columns]].to_string(index=False))


if cmd == "book":
    show(api.orderBook(), ["orderid", "tradingsymbol", "transactiontype", "ordertype", "producttype",
                           "quantity", "price", "triggerprice", "averageprice", "status", "text"])
elif cmd == "trades":
    show(api.tradeBook(), ["orderid", "tradingsymbol", "transactiontype", "fillsize", "fillprice", "filltime"])
elif cmd == "positions":
    show(api.position(), ["tradingsymbol", "producttype", "netqty", "buyavgprice", "sellavgprice", "ltp", "pnl"])
elif cmd == "holdings":
    show(api.holding(), ["tradingsymbol", "quantity", "averageprice", "ltp", "profitandloss"])
elif cmd == "cancel" and len(sys.argv) >= 3:
    print(api.cancelOrder(sys.argv[2], sys.argv[3] if len(sys.argv) > 3 else "NORMAL"))
elif cmd == "save":
    d = os.path.join(DATA_DIR, "trading_log", f"{dt.date.today():%Y-%m-%d}")
    os.makedirs(d, exist_ok=True)
    for name, fn in [("orderbook", api.orderBook), ("tradebook", api.tradeBook), ("positions", api.position),
                     ("holdings", api.holding), ("funds", api.rmsLimit)]:
        try:
            df = frame(fn())
        except Exception as e:
            print(f"{name}: {e}"); continue
        if not df.empty:
            df.astype(str).to_csv(os.path.join(d, f"{name}.csv"), index=False)
        print(f"{name}: {len(df)} rows")
    print("saved to", d)
else:
    sys.exit(__doc__)
