"""v2.4 fix: Angel live-price method name (marketData -> getMarketData).
Affects: BSE SENSEX/BANKEX strike selection (sync_all), market_recorder ATM selection, option_chain_snapshot.
Run once:  python apply_fixes_v2_4.py      (safe while sync_all.py is running - applies to the next run)"""
import os, re, shutil, py_compile, sys

ROOT = os.path.dirname(os.path.abspath(__file__))
FILES = ["sync_all.py", "market_recorder.py", "option_chain_snapshot.py"]
PAT = re.compile(r"\.marketData\(")

try:
    from SmartApi import SmartConnect
    has = hasattr(SmartConnect, "getMarketData")
    print(f"Installed SmartApi has getMarketData: {has}")
    if not has:
        sys.exit("FAIL: your SmartApi library has no getMarketData - run: pip install -U smartapi-python  (nothing changed)")
except ImportError:
    print("[warn] could not import SmartApi to verify - activate .venv first for a full check")

for f in FILES:
    p = os.path.join(ROOT, f)
    if not os.path.exists(p):
        print(f"SKIP  {f}: not found")
        continue
    t = open(p, encoding="utf-8").read()
    n = len(PAT.findall(t))
    if n == 0:
        print(f"OK    {f}: already fixed")
        continue
    new = PAT.sub(".getMarketData(", t)
    tmp = p + ".tmp_fix"
    open(tmp, "w", encoding="utf-8").write(new)
    try:
        py_compile.compile(tmp, doraise=True)
    except py_compile.PyCompileError as e:
        os.remove(tmp)
        print(f"FAIL  {f}: {e} (file NOT changed)")
        continue
    shutil.copy2(p, p + ".bak_v23")
    os.replace(tmp, p)
    print(f"FIXED {f}: {n} call(s) renamed")
