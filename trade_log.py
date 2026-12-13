"""Your own trading data: every order sent, every strategy signal (also those NOT traded),
and end-of-day order book / trades / positions.

  from trade_log import log_signal
  log_signal("triangle_breakout", "RELIANCE", "BUY", price=1305.5, traded=False, note="volume too low")

  python orders.py save      # end of day snapshot (scheduled 15:45 by setup_tasks.ps1)
"""
import csv, datetime as dt, json, os
from common import DATA_DIR

LOG_DIR = os.path.join(DATA_DIR, "trading_log")


def _append(name, row):
    os.makedirs(LOG_DIR, exist_ok=True)
    path = os.path.join(LOG_DIR, name)
    new = not os.path.exists(path)
    row = {"logged_at": dt.datetime.now().isoformat(timespec="seconds"), **row}
    with open(path, "a", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(row.keys()))
        if new:
            w.writeheader()
        w.writerow(row)


def log_order(order, mode, response=None):
    """mode: DRY_RUN | LIVE | CANCELLED | BLOCKED"""
    _append("orders_sent.csv", {"mode": mode, **{k: order.get(k) for k in (
        "tradingsymbol", "exchange", "transactiontype", "ordertype", "producttype", "quantity",
        "price", "triggerprice", "variety")}, "response": json.dumps(response, default=str)[:500] if response else ""})


def log_signal(strategy, symbol, side, price=None, traded=False, note="", **extra):
    _append("signals.csv", {"strategy": strategy, "symbol": symbol, "side": side, "price": price,
                            "traded": traded, "note": note, "extra": json.dumps(extra, default=str)})
