"""One live option-chain snapshot (LTP, OI, volume). The recorder does this automatically.
   python option_chain_snapshot.py NIFTY --strikes 10
"""
import argparse, os, time
import pandas as pd
from common import login, load_master, DATA_DIR

ap = argparse.ArgumentParser()
ap.add_argument("underlying")
ap.add_argument("--strikes", type=int, default=10)
a = ap.parse_args()
u = a.underlying.upper()
m = load_master()
today = pd.Timestamp.now().normalize()
opt = m[(m.exch_seg == "NFO") & (m.name == u) & m.instrumenttype.isin(["OPTIDX", "OPTSTK"]) & (m.expiry_dt >= today)]
if opt.empty:
    raise SystemExit(f"No options for {u}")
exp = opt.expiry_dt.min()
opt = opt[opt.expiry_dt == exp]
api, _ = login()
fut = m[(m.exch_seg == "NFO") & (m.name == u) & m.instrumenttype.isin(["FUTIDX", "FUTSTK"])
        & (m.expiry_dt >= today)].sort_values("expiry_dt").iloc[0]
ref = api.getMarketData("LTP", {"NFO": [str(fut.token)]})["data"]["fetched"][0]["ltp"]
strikes = sorted(opt.strike.unique())
atm = min(strikes, key=lambda s: abs(s - ref))
i = strikes.index(atm)
opt = opt[opt.strike.isin(strikes[max(0, i - a.strikes): i + a.strikes + 1])]
rows, tokens = [], list(opt.token.astype(str))
for k in range(0, len(tokens), 50):
    r = api.getMarketData("FULL", {"NFO": tokens[k:k + 50]})
    rows += (r or {}).get("data", {}).get("fetched", [])
    time.sleep(1)
q = pd.DataFrame(rows)[["symbolToken", "ltp", "opnInterest", "tradeVolume"]]
q = q.rename(columns={"symbolToken": "token", "opnInterest": "oi", "tradeVolume": "volume"})
df = opt[["token", "symbol", "strike", "lotsize"]].assign(type=opt.symbol.str[-2:]).merge(q, on="token")
print(f"{u} expiry {exp.date()}  fut ~ {ref}  ATM {atm}")
print(df.pivot_table(index="strike", columns="type", values=["ltp", "oi", "volume"]).sort_index().to_string())
out = os.path.join(DATA_DIR, "adhoc", f"{u}_chain_{pd.Timestamp.now():%Y%m%d_%H%M}.csv")
os.makedirs(os.path.dirname(out), exist_ok=True)
df.to_csv(out, index=False)
print("saved", out)
