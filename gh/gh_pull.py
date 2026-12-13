"""Bring the data collected by GitHub Actions onto your PC and merge it into data/.

    python gh/gh_pull.py                    # download new release archives + merge
    python gh/gh_pull.py --build            # ... then build the derived tables (underlying/lot, results,
                                            #     breadth, PCR, ratios, monsoon, sentiment ...)
    python gh/gh_pull.py --list             # show what is on GitHub / already pulled
    python gh/gh_pull.py --from-dir D:\\dl  # merge archives you downloaded in the browser (Releases page)

.env needs:  GH_TOKEN=<fine-grained token, this repo, "Contents: read">   GH_REPO=<owner>/<repo>
Merging is safe to repeat: rows are de-duplicated (newest wins). Pulled archives: data/gh_pulled.json
Do NOT run the Angel collectors on this PC while GitHub Actions also uses the same Angel account.
"""
import argparse, glob, json, os, shutil, subprocess, sys, tarfile, tempfile, time
import pandas as pd
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def data_root():
    c = yaml.safe_load(open(os.path.join(ROOT, "sync_config.yaml")))
    d = c.get("data_dir", "data")
    return d if os.path.isabs(d) else os.path.join(ROOT, d)


def env():
    try:
        from dotenv import load_dotenv
        load_dotenv(os.path.join(ROOT, ".env"))
    except ImportError:
        pass
    return os.getenv("GH_TOKEN", "").strip(), os.getenv("GH_REPO", "").strip()


# =============================================================== merging
def keys_for(cols):
    c = set(cols)
    if {"token", "ts"} <= c:
        return ["token", "ts"] + (["etype"] if "etype" in c else [])
    if "ts" in c:
        return ["ts"]
    if {"date", "symbol", "expiry", "strike", "opt_type"} <= c:
        return ["date", "symbol", "expiry", "strike", "opt_type"] + (["instrument"] if "instrument" in c else [])
    if {"date", "symbol", "expiry"} <= c:
        return ["date", "symbol", "expiry"]
    for k in (["date", "symbol"], ["date", "topic"], ["feed", "link", "title"], ["topic", "link"], ["topic", "url"],
              ["filing_id", "tag", "context", "dims", "value"], ["year", "indicator"], ["snap_ts", "token"]):
        if set(k) <= c:
            return k
    k = [x for x in cols if not str(x).startswith("_") and x not in ("fetched", "src")]
    return k or None


def merge_parquet(src, dst):
    new = pd.read_parquet(src)
    if not os.path.exists(dst) or os.path.getsize(dst) == 0:
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        shutil.copy2(src, dst)
        return len(new)
    old = pd.read_parquet(dst)
    df = pd.concat([old, new], ignore_index=True)
    k = keys_for(df.columns)
    try:
        df = df.drop_duplicates(subset=k, keep="last")
        if k and all(df[x].notna().all() for x in k[:2]):
            df = df.sort_values(k[:2], kind="mergesort")
    except TypeError:
        df = df.astype(str).drop_duplicates(subset=k, keep="last")
    tmp = dst + ".tmp"
    try:
        df.reset_index(drop=True).to_parquet(tmp, index=False, compression="zstd")
    except Exception:
        for col in df.columns:
            if df[col].dtype == object:
                df[col] = df[col].astype(str)
        df.reset_index(drop=True).to_parquet(tmp, index=False, compression="zstd")
    os.replace(tmp, dst)
    return len(df) - len(old)


def merge_tree(src_root, data):
    n_files = n_rows = 0
    for r, _, fs in os.walk(src_root):
        for f in fs:
            s = os.path.join(r, f)
            relp = os.path.relpath(s, src_root)
            d = os.path.join(data, relp)
            if f.endswith(".parquet"):
                try:
                    n_rows += max(0, merge_parquet(s, d))
                except Exception as e:
                    print(f"   [warn] {relp}: {str(e)[:120]} - kept the newer file as {relp}.conflict")
                    shutil.copy2(s, d + ".conflict")
            else:
                if not os.path.exists(d) or os.path.getsize(d) == 0 or os.path.getmtime(s) >= os.path.getmtime(d):
                    os.makedirs(os.path.dirname(d), exist_ok=True)
                    shutil.copy2(s, d)
            n_files += 1
    return n_files, n_rows


def apply_archive(path, data):
    with tempfile.TemporaryDirectory(dir=data) as tmp:
        with tarfile.open(path, "r:gz") as t:
            for m in t.getmembers():
                if m.name.startswith(("/", "\\")) or ".." in m.name.replace("\\", "/").split("/"):
                    raise RuntimeError(f"unsafe path in archive: {m.name}")
            try:
                t.extractall(tmp, filter="data")
            except TypeError:
                t.extractall(tmp)
        return merge_tree(tmp, data)


# =============================================================== GitHub
class GH:
    def __init__(self, token, repo):
        import requests
        if not token or not repo:
            sys.exit("Add GH_TOKEN and GH_REPO (owner/name) to .env  - or use --from-dir")
        self.s = requests.Session()
        self.s.headers.update({"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json",
                               "X-GitHub-Api-Version": "2022-11-28"})
        self.repo = repo

    def assets(self):
        out, page = [], 1
        while True:
            r = self.s.get(f"https://api.github.com/repos/{self.repo}/releases", params={"per_page": 100, "page": page}, timeout=60)
            r.raise_for_status()
            rel = r.json()
            if not rel:
                break
            for x in rel:
                if x["tag_name"].startswith("data-"):
                    out += [{"id": a["id"], "name": a["name"], "size": a["size"], "created": a["created_at"],
                             "tag": x["tag_name"]} for a in x.get("assets", [])]
            page += 1
        return sorted(out, key=lambda a: (a["created"], a["name"]))

    def download(self, a, dst):
        r = self.s.get(f"https://api.github.com/repos/{self.repo}/releases/assets/{a['id']}",
                       headers={"Accept": "application/octet-stream"}, stream=True, timeout=600)
        r.raise_for_status()
        with open(dst, "wb") as fh:
            for chunk in r.iter_content(1 << 20):
                fh.write(chunk)


def build():
    py = sys.executable
    steps = [["build_fo_underlying.py"], ["sync_fundamentals.py", "--build-only"], ["sync_extra.py", "--only", "derive"],
             ["sync_more.py", "--only", "derive"]]
    for s in steps:
        if not os.path.exists(os.path.join(ROOT, s[0])):
            continue
        print(f"\n$ python {' '.join(s)}", flush=True)
        subprocess.run([py, *s], cwd=ROOT)
    try:
        sys.path.insert(0, ROOT)
        import sync_more as M
        mc = yaml.safe_load(open(os.path.join(ROOT, "more_config.yaml")))
        root = mc["data_dir"] if os.path.isabs(mc["data_dir"]) else os.path.join(ROOT, mc["data_dir"])
        M.build_monsoon(root, mc["rainfall"])
    except Exception as e:
        print(f"   [warn] monsoon table: {e}")
    if os.path.exists(os.path.join(ROOT, "check_coverage.py")):
        subprocess.run([py, "check_coverage.py"], cwd=ROOT)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--build", action="store_true")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--from-dir")
    a = ap.parse_args()
    data = data_root()
    os.makedirs(data, exist_ok=True)
    log_p = os.path.join(data, "gh_pulled.json")
    pulled = json.load(open(log_p)) if os.path.exists(log_p) else {}
    t0 = time.time()
    if a.from_dir:
        files = sorted(glob.glob(os.path.join(a.from_dir, "*.tar.gz")))
        todo = [f for f in files if os.path.basename(f) not in pulled]
        print(f"{len(files)} archives in {a.from_dir}, {len(todo)} new")
        for f in todo:
            nf, nr = apply_archive(f, data)
            pulled[os.path.basename(f)] = os.path.getsize(f)
            json.dump(pulled, open(log_p, "w"), indent=0)
            print(f"   {os.path.basename(f)}: {nf:,} files, {nr:,} new rows", flush=True)
    else:
        gh = GH(*env())
        assets = gh.assets()
        todo = [x for x in assets if x["name"] not in pulled]
        print(f"GitHub: {len(assets)} archives ({sum(x['size'] for x in assets) / 1e9:.2f} GB), "
              f"{len(todo)} not pulled yet ({sum(x['size'] for x in todo) / 1e9:.2f} GB)")
        if a.list:
            for x in todo[-30:]:
                print(f"   {x['tag']}/{x['name']}  {x['size'] / 1e6:,.1f} MB")
            return
        for i, x in enumerate(todo, 1):
            with tempfile.TemporaryDirectory(dir=data) as tmp:
                p = os.path.join(tmp, x["name"])
                gh.download(x, p)
                nf, nr = apply_archive(p, data)
            pulled[x["name"]] = x["size"]
            json.dump(pulled, open(log_p, "w"), indent=0)
            print(f"   {i}/{len(todo)} {x['name']}: {nf:,} files, {nr:,} new rows", flush=True)
    print(f"merge done in {(time.time() - t0) / 60:.1f} min")
    if a.build:
        build()


if __name__ == "__main__":
    main()
