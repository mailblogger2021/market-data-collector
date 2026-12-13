"""Build ONE zip with all code for GitHub (no data, no .env) from THIS folder.

    python gh/make_repo.py            # checks everything, writes repo_upload.zip

Checks: all scripts present, fixes v2.2 - v2.6 applied (runs fix_v2_6.py if needed), no secrets inside files.
"""
import os, re, subprocess, sys, zipfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "repo_upload.zip")

REQUIRED = ["common.py", "sync_all.py", "sync_open.py", "sync_1h.py", "sync_fundamentals.py", "sync_extra.py",
            "sync_more.py", "market_recorder.py", "build_fo_underlying.py", "check_coverage.py", "read_data.py",
            "requirements.txt", "sync_config.yaml", "open_config.yaml", "h1_config.yaml", "fundamentals_config.yaml",
            "extra_config.yaml", "more_config.yaml", "recorder_config.yaml", "gh/gh_run.py", "gh/gh_pull.py",
            "gh/jobs.yaml", ".github/workflows/prices.yml", ".github/workflows/fundamentals.yml",
            ".github/workflows/recorder.yml", ".github/workflows/backfill.yml", ".github/workflows/unpack.yml"]
MARKERS = [("sync_extra.py", "v2.2", "apply_fixes.py (v2.2)"), ("sync_extra.py", "# v2.3", "apply_fixes_v2_3.py"),
           ("sync_fundamentals.py", "v2.2", "apply_fixes.py (v2.2)"), ("sync_more.py", "v2.2", "apply_fixes.py (v2.2)"),
           ("sync_all.py", ".getMarketData(", "fix_v2_4_marketdata.py"), ("market_recorder.py", ".getMarketData(", "fix_v2_4_marketdata.py"),
           ("sync_all.py", "v2.5", "fix_v2_5_throttle.py"), ("sync_all.py", "v2.6", "fix_v2_6.py")]
SKIP_DIRS = {".git", ".gh", ".venv", "venv", "env", "__pycache__", "logs", ".idea", ".vscode"}
SKIP_FILES = re.compile(r"(\.bak_|\.tmp|\.pyc$|^\.env$|^repo_upload\.zip$|\.log$|\.conflict$)")


def data_dir_name():
    try:
        import yaml
        d = yaml.safe_load(open(os.path.join(ROOT, "sync_config.yaml"))).get("data_dir", "data")
    except Exception:
        d = "data"
    return None if os.path.isabs(d) else d.replace("\\", "/").split("/")[0]


def main():
    ok = True
    if os.path.exists(OUT):
        os.remove(OUT)
    print(f"Folder: {ROOT}\n")
    missing = [f for f in REQUIRED if not os.path.exists(os.path.join(ROOT, f))]
    for f in missing:
        print(f"  MISSING  {f}")
    if missing:
        print("\nCopy the missing files into this folder (sync_open.py / open_config.yaml / fix_v2_6.py come from "
              "open_source_first_v2_6.zip, build_fo_underlying.py from its own download), then run again.")
        sys.exit(1)
    if "v2.6" not in open(os.path.join(ROOT, "sync_all.py"), encoding="utf-8").read():
        if os.path.exists(os.path.join(ROOT, "fix_v2_6.py")):
            print("  sync_all.py has no v2.6 fix -> running fix_v2_6.py")
            subprocess.run([sys.executable, "fix_v2_6.py"], cwd=ROOT)
    for f, mark, fix in MARKERS:
        if mark not in open(os.path.join(ROOT, f), encoding="utf-8").read():
            print(f"  NOT FIXED  {f}: run {fix}")
            ok = False
    mr = open(os.path.join(ROOT, "market_recorder.py"), encoding="utf-8").read()
    if re.search(r"\.marketData\(", mr):
        print("  NOT FIXED  market_recorder.py still calls marketData: run fix_v2_4_marketdata.py")
        ok = False
    if not ok:
        sys.exit("\nApply the fixes above, then run this again.")

    secrets = []
    envp = os.path.join(ROOT, ".env")
    if os.path.exists(envp):
        for line in open(envp, encoding="utf-8", errors="ignore"):
            if "=" in line and not line.strip().startswith("#"):
                v = line.split("=", 1)[1].strip().strip('"').strip("'")
                if len(v) >= 6:
                    secrets.append(v)

    gi = os.path.join(ROOT, ".gitignore")
    want = [".env", "data/", "logs/", ".gh/", ".venv/", "__pycache__/", "*.bak_*", "*.tmp*", "repo_upload.zip", "*.conflict"]
    have = open(gi).read().split() if os.path.exists(gi) else []
    add = [w for w in want if w not in have]
    if add:
        open(gi, "a").write("\n" + "\n".join(add) + "\n")
        print(f"  .gitignore: added {', '.join(add)}")

    ddir = data_dir_name()
    files = []
    for r, ds, fs in os.walk(ROOT):
        relr = os.path.relpath(r, ROOT).replace("\\", "/")
        top = relr.split("/")[0]
        ds[:] = [d for d in ds if d not in SKIP_DIRS and not (relr == "." and d == ddir)]
        if top == "inbox":
            fs = [f for f in fs if f == "README.txt"]
        for f in fs:
            if SKIP_FILES.search(f):
                continue
            files.append(os.path.join(r, f))
    leaks = []
    for p in files:
        if os.path.getsize(p) > 5_000_000:
            print(f"  [warn] large file skipped: {os.path.relpath(p, ROOT)}")
            continue
        try:
            t = open(p, encoding="utf-8", errors="ignore").read()
        except OSError:
            continue
        if any(s in t for s in secrets):
            leaks.append(os.path.relpath(p, ROOT))
    if leaks:
        print("\nSTOP: these files contain a value from your .env (key / PIN / TOTP):")
        for l in leaks:
            print("   ", l)
        sys.exit("Remove the secret from them, then run again. Nothing was written.")

    with zipfile.ZipFile(OUT, "w", zipfile.ZIP_DEFLATED) as z:
        for p in files:
            if os.path.getsize(p) <= 5_000_000:
                z.write(p, os.path.relpath(p, ROOT).replace("\\", "/"))
    mb = os.path.getsize(OUT) / 1e6
    print(f"\nOK: {OUT}  ({len(files)} files, {mb:.2f} MB, no data, no .env)")
    if mb > 24:
        print("  [warn] larger than the 25 MB browser-upload limit")


if __name__ == "__main__":
    main()
