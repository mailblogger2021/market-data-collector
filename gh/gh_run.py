"""GitHub Actions runner for the market data collector.

    python gh/gh_run.py prepare   # restore progress (branch ci-state), placeholders, .env from secrets
    python gh/gh_run.py run       # run the job's commands inside the time budget
    python gh/gh_run.py finish    # pack NEW/CHANGED data files -> GitHub Release assets, save progress

Job name from env GH_JOB (prices | fundamentals | recorder | backfill_*), budget from env JOB_MINUTES.
Data never goes into git history: files -> release "data-YYYY-MM" (assets < 2 GiB), progress -> branch ci-state
(one force-pushed commit, so it does not grow). Your PC merges everything with:  python gh/gh_pull.py
Local test without GitHub:  set GH_LOCAL=1  (archives go to .gh/out, no push)
"""
import fnmatch, gzip, hashlib, json, os, re, shutil, subprocess, sys, tarfile, time, datetime as dt
import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
GH = os.path.join(ROOT, ".gh")
STATE_DIR = os.path.join(GH, "ci_state")
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))
SECRETS = ["ANGEL_API_KEY", "ANGEL_CLIENT_CODE", "ANGEL_PIN", "ANGEL_TOTP_SECRET", "FRED_API_KEY", "NSE_COOKIE",
           "MAX_ORDER_VALUE", "MAX_LOTS"]
PENDING_DIRS = {"lists/results_legacy_q": "results", "lists/results_legacy_a": "results",
                "lists/results_legacy_h": "results", "events/integrated_filings": "results", "lists/shareholding": "shareholding"}


def now_ist():
    return dt.datetime.now(IST).replace(tzinfo=None)


def log(msg):
    print(f"[gh] {msg}", flush=True)


def cfg():
    return yaml.safe_load(open(os.path.join(ROOT, "gh", "jobs.yaml")))


def data_root():
    c = yaml.safe_load(open(os.path.join(ROOT, "sync_config.yaml")))
    d = c.get("data_dir", "data")
    return d if os.path.isabs(d) else os.path.join(ROOT, d)


def job_name():
    j = os.getenv("GH_JOB", "").strip()
    if not j:
        sys.exit("set GH_JOB")
    return j


def rel(p, base):
    return os.path.relpath(p, base).replace("\\", "/")


def git(*args, cwd=ROOT, env=None, check=True):
    r = subprocess.run(["git", *args], cwd=cwd, env={**os.environ, **(env or {})}, capture_output=True, text=True)
    if check and r.returncode:
        raise RuntimeError(f"git {' '.join(args)}: {r.stderr.strip()[:300]}")
    return r.stdout.strip()


# =============================================================== state branch
def pull_state():
    shutil.rmtree(STATE_DIR, ignore_errors=True)
    os.makedirs(STATE_DIR, exist_ok=True)
    if os.getenv("GH_LOCAL"):
        src = os.path.join(GH, "local_state")
        if os.path.isdir(src):
            shutil.rmtree(STATE_DIR)
            shutil.copytree(src, STATE_DIR)
        return
    r = subprocess.run(["git", "fetch", "--depth", "1", "origin", "+refs/heads/ci-state:refs/remotes/origin/ci-state"],
                       cwd=ROOT, capture_output=True, text=True)
    if r.returncode:
        log("no ci-state branch yet (first run)")
        return
    env = {"GIT_INDEX_FILE": os.path.join(GH, "ci_index")}
    gd = os.path.join(ROOT, ".git")
    git(f"--git-dir={gd}", f"--work-tree={STATE_DIR}", "read-tree", "origin/ci-state", cwd=STATE_DIR, env=env)
    git(f"--git-dir={gd}", f"--work-tree={STATE_DIR}", "checkout-index", "-a", "-f", cwd=STATE_DIR, env=env)
    log(f"progress restored from branch ci-state")


def push_state(msg):
    if os.getenv("GH_LOCAL"):
        dst = os.path.join(GH, "local_state")
        shutil.rmtree(dst, ignore_errors=True)
        shutil.copytree(STATE_DIR, dst)
        return
    env = {"GIT_INDEX_FILE": os.path.join(GH, "ci_index_w"),
           "GIT_AUTHOR_NAME": "github-actions[bot]", "GIT_COMMITTER_NAME": "github-actions[bot]",
           "GIT_AUTHOR_EMAIL": "41898282+github-actions[bot]@users.noreply.github.com",
           "GIT_COMMITTER_EMAIL": "41898282+github-actions[bot]@users.noreply.github.com"}
    try:
        os.remove(env["GIT_INDEX_FILE"])
    except FileNotFoundError:
        pass
    gd = os.path.join(ROOT, ".git")
    git(f"--git-dir={gd}", f"--work-tree={STATE_DIR}", "add", "-A", "-f", ".", cwd=STATE_DIR, env=env)
    tree = git(f"--git-dir={gd}", "write-tree", cwd=STATE_DIR, env=env)
    commit = git(f"--git-dir={gd}", "commit-tree", tree, "-m", msg, cwd=STATE_DIR, env=env)
    for attempt in range(3):
        r = subprocess.run(["git", "push", "-f", "origin", f"{commit}:refs/heads/ci-state"], cwd=ROOT,
                           capture_output=True, text=True)
        if r.returncode == 0:
            log("progress saved to branch ci-state")
            return
        time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"push ci-state failed: {r.stderr[:300]}")


def load_manifest():
    p = os.path.join(STATE_DIR, "manifest.json.gz")
    return json.load(gzip.open(p, "rt")) if os.path.exists(p) else {}


def save_manifest(m):
    with gzip.open(os.path.join(STATE_DIR, "manifest.json.gz"), "wt") as fh:
        json.dump(m, fh, separators=(",", ":"))


# =============================================================== prepare
DATE_RE = re.compile(r"(20\d\d)[-_]?(\d\d)[-_]?(\d\d)")


def file_date(path):
    m = DATE_RE.search(os.path.basename(path))
    if not m:
        return None
    try:
        return dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except ValueError:
        return None


def scan(base):
    out = {}
    for r, _, fs in os.walk(base):
        for f in fs:
            p = os.path.join(r, f)
            try:
                s = os.stat(p)
            except OSError:
                continue
            out[rel(p, base)] = [s.st_size, s.st_mtime_ns]
    return out


def write_env():
    env_p = os.path.join(ROOT, ".env")
    vals = {k: os.getenv(k) for k in SECRETS if os.getenv(k)}
    if os.path.exists(env_p) and not os.getenv("GITHUB_ACTIONS"):
        return                                     # local / self-hosted with its own .env
    if vals:
        with open(env_p, "w") as fh:
            fh.writelines(f"{k}={v}\n" for k, v in vals.items())
        log(f".env written from secrets ({', '.join(vals)})")
    elif os.getenv("GITHUB_ACTIONS"):
        log("WARNING: no ANGEL_* secrets set - Angel steps will fail (Settings > Secrets and variables > Actions)")


def prepare():
    c, job, data = cfg(), job_name(), data_root()
    os.makedirs(GH, exist_ok=True)
    os.makedirs(data, exist_ok=True)
    write_env()
    pull_state()
    n_state = 0
    for f in c["state_files"]:
        src = os.path.join(STATE_DIR, "state", f)
        if os.path.exists(src):
            os.makedirs(os.path.dirname(os.path.join(data, f)), exist_ok=True)
            shutil.copy2(src, os.path.join(data, f))
            n_state += 1
    man = load_manifest()
    cutoff = dt.date.today() - dt.timedelta(days=int(c.get("recent_days_real", 25)))
    ph = 0
    for p in man:
        if any(p.startswith(x) for x in c["placeholder_prefixes"]):
            d = file_date(p)
            if d and d >= cutoff:
                continue
            full = os.path.join(data, p)
            if not os.path.exists(full):
                os.makedirs(os.path.dirname(full), exist_ok=True)
                open(full, "wb").close()
                ph += 1
    pend = 0
    for d_rel in PENDING_DIRS:
        src = os.path.join(STATE_DIR, "pending", d_rel.replace("/", "__") + ".parquet")
        if os.path.exists(src):
            dst = os.path.join(data, "fundamentals", d_rel, "_PENDING.parquet")
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            shutil.copy2(src, dst)
            pend += 1
    json.dump(scan(data), open(os.path.join(GH, "before.json"), "w"))
    json.dump({"job": job, "start": time.time()}, open(os.path.join(GH, "job.json"), "w"))
    log(f"prepare {job}: {n_state} progress files, {len(man):,} files in manifest, {ph:,} placeholders, "
        f"{pend} pending XBRL lists")


# =============================================================== run
def config_copy(spec):
    src = os.path.join(ROOT, spec["file"])
    c = yaml.safe_load(open(src))
    for k, v in (spec.get("set") or {}).items():
        d = c
        parts = k.split(".")
        for p in parts[:-1]:
            d = d.setdefault(p, {})
        d[parts[-1]] = v
    out = os.path.join(GH, "ci_" + os.path.basename(spec["file"]))
    yaml.safe_dump(c, open(out, "w"), sort_keys=False)
    return out


def is_holiday(c):
    today = now_ist().date()
    return today.weekday() >= 5 or str(today) in {str(x) for x in (c.get("holidays") or [])}


def run_cmd(args, timeout_s):
    log("$ python " + " ".join(args))
    t0 = time.time()
    try:
        r = subprocess.run([sys.executable, *args], cwd=ROOT, timeout=max(60, timeout_s))
        code = r.returncode
    except subprocess.TimeoutExpired:
        code = "timeout"
    log(f"exit {code} after {(time.time() - t0) / 60:.1f} min")
    return code


def run():
    c, job = cfg(), job_name()
    jd = c["jobs"].get(job.split(":")[0])
    if jd is None:
        sys.exit(f"unknown job {job} - see gh/jobs.yaml")
    meta = json.load(open(os.path.join(GH, "job.json")))
    minutes = float(os.getenv("JOB_MINUTES") or jd.get("minutes", 60))
    deadline = meta["start"] + minutes * 60
    results = []
    if "recorder" in jd:
        if is_holiday(c):
            log("weekend / holiday in gh/jobs.yaml - recorder not started")
            results.append({"cmd": "market_recorder.py", "exit": "skipped (holiday)"})
        else:
            half = os.getenv("REC_HALF") or ("am" if now_ist().hour < 12 else "pm")
            h = jd["recorder"][half]
            cf = config_copy({"file": "recorder_config.yaml", "set": {"start_time": h["start"], "stop_time": h["until"]}})
            code = run_cmd(["market_recorder.py", "--config", cf, "--until", h["until"]], deadline - time.time())
            results.append({"cmd": f"market_recorder.py ({half})", "exit": code})
    else:
        cmds = jd["commands"]
        for i, cm in enumerate(cmds):
            left = deadline - time.time() - 4 * 60          # keep ~4 min for packing / upload
            shares = sum(x.get("share", 1) for x in cmds[i:])
            hours = left * cm.get("share", 1) / shares / 3600
            if hours < 0.03:
                results.append({"cmd": cm["cmd"], "exit": "skipped (no time left)"})
                continue
            args = cm["cmd"].split()
            if cm.get("config"):
                args += ["--config", config_copy(cm["config"])]
            args += ["--max-hours", f"{hours:.3f}"]
            code = run_cmd(args, hours * 3600 + 8 * 60)
            results.append({"cmd": cm["cmd"], "exit": code, "hours": round(hours, 2)})
    json.dump(results, open(os.path.join(GH, "results.json"), "w"))


# =============================================================== finish
def excluded(p, pats):
    b = os.path.basename(p)
    return any(fnmatch.fnmatch(p, x) or fnmatch.fnmatch(b, x) for x in pats)


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()[:32]


def pending_lists(data):
    """XBRL filings listed on this runner but not downloaded yet -> kept for the next run."""
    try:
        import pandas as pd
    except ImportError:
        return 0
    sp = os.path.join(data, "fundamentals", "state.json")
    done = json.load(open(sp)).get("xbrl_done", {}) if os.path.exists(sp) else {}
    n = 0
    os.makedirs(os.path.join(STATE_DIR, "pending"), exist_ok=True)
    for d_rel, src in PENDING_DIRS.items():
        d = os.path.join(data, "fundamentals", d_rel)
        out = os.path.join(STATE_DIR, "pending", d_rel.replace("/", "__") + ".parquet")
        frames = []
        if os.path.isdir(d):
            for f in os.listdir(d):
                if f.endswith(".parquet") and os.path.getsize(os.path.join(d, f)):
                    try:
                        frames.append(pd.read_parquet(os.path.join(d, f)))
                    except Exception:
                        pass
        if not frames:
            if os.path.exists(out):
                os.remove(out)
            continue
        df = pd.concat(frames, ignore_index=True)
        url = df["xbrl"] if "xbrl" in df else pd.Series([None] * len(df))
        if "ixbrl" in df:
            url = url.where(url.astype(str).str.lower().str.contains(r"\.xml", na=False), df["ixbrl"])
        fid = url.astype(str).str.rsplit("/", n=1).str[-1].str.replace(".xml", "", case=False, regex=False)
        keep = url.notna() & url.astype(str).str.contains(r"\.(?:xml|xhtml|html?)", case=False, na=False) & \
            ~fid.isin(set(done.get(src, {})))
        df = df[keep]
        if len(df):
            df = df.drop_duplicates().astype(str)
            df.to_parquet(out, index=False)
            n += len(df)
        elif os.path.exists(out):
            os.remove(out)
    return n


class Releases:
    def __init__(self):
        import requests
        self.r = requests.Session()
        self.repo = os.environ["GITHUB_REPOSITORY"]
        tok = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
        if not tok:
            raise RuntimeError("GITHUB_TOKEN missing in the workflow env")
        self.r.headers.update({"Authorization": f"Bearer {tok}", "Accept": "application/vnd.github+json",
                               "X-GitHub-Api-Version": "2022-11-28"})
        self.api = os.getenv("GITHUB_API_URL", "https://api.github.com")

    def release(self, tag):
        g = self.r.get(f"{self.api}/repos/{self.repo}/releases/tags/{tag}", timeout=60)
        if g.status_code == 200:
            return g.json()
        p = self.r.post(f"{self.api}/repos/{self.repo}/releases", timeout=60, json={
            "tag_name": tag, "name": tag, "body": "Market data archives (gh/gh_run.py). Merge with gh/gh_pull.py.",
            "draft": False, "prerelease": False, "make_latest": "false"})
        if p.status_code not in (200, 201):
            raise RuntimeError(f"create release {tag}: {p.status_code} {p.text[:200]}")
        return p.json()

    def upload(self, path, month):
        name = os.path.basename(path)
        for suffix in ["", "-b", "-c", "-d", "-e"]:
            rel_ = self.release(f"data-{month}{suffix}")
            if len(rel_.get("assets", [])) >= 990:          # 1000 assets per release
                continue
            url = rel_["upload_url"].split("{")[0]
            for attempt in range(3):
                with open(path, "rb") as fh:
                    u = self.r.post(url, params={"name": name}, data=fh, timeout=3600,
                                    headers={"Content-Type": "application/gzip"})
                if u.status_code in (200, 201):
                    return f"data-{month}{suffix}/{name}"
                time.sleep(10 * (attempt + 1))
            raise RuntimeError(f"upload {name}: {u.status_code} {u.text[:200]}")
        raise RuntimeError("all monthly releases full")


def pack(files, data, job, max_mb):
    out_dir = os.path.join(GH, "out")
    shutil.rmtree(out_dir, ignore_errors=True)
    os.makedirs(out_dir)
    stamp = dt.datetime.utcnow().strftime("%Y%m%d-%H%M%S")
    archives, cur, size, n = [], None, 0, 0
    for p in sorted(files):
        fs = os.path.getsize(os.path.join(data, p))
        if cur is None or size + fs > max_mb * 1024 * 1024:
            if cur:
                cur.close()
            n += 1
            path = os.path.join(out_dir, f"{job.replace(':', '-')}_{stamp}_{n:02d}.tar.gz")
            cur, size = tarfile.open(path, "w:gz", compresslevel=1), 0
            archives.append(path)
        cur.add(os.path.join(data, p), arcname=p)
        size += fs
    if cur:
        cur.close()
    return archives


def summary(lines):
    p = os.getenv("GITHUB_STEP_SUMMARY")
    text = "\n".join(lines) + "\n"
    print(text)
    if p:
        open(p, "a", encoding="utf-8").write(text)


def finish():
    c, job, data = cfg(), job_name(), data_root()
    before = json.load(open(os.path.join(GH, "before.json"))) if os.path.exists(os.path.join(GH, "before.json")) else {}
    results = json.load(open(os.path.join(GH, "results.json"))) if os.path.exists(os.path.join(GH, "results.json")) else []
    man = load_manifest()
    after = scan(data)
    changed = [p for p, (size, mt) in after.items()
               if size > 0 and before.get(p) != [size, mt] and not excluded(p, c["exclude"])]
    hashes, files = {}, []
    for p in changed:
        h = sha(os.path.join(data, p))
        if man.get(p, [None, None])[1] == h:
            continue                                 # identical to what was uploaded before
        hashes[p] = [after[p][0], h]
        files.append(p)
    total_mb = sum(after[p][0] for p in files) / 1e6
    is_recorder = "recorder" in c["jobs"].get(job.split(":")[0], {})
    lines = [f"### {job}  ({now_ist():%Y-%m-%d %H:%M} IST)", "", "| command | exit | budget h |", "|---|---|---|"]
    lines += [f"| `{r['cmd']}` | {r['exit']} | {r.get('hours', '')} |" for r in results]
    lines += ["", f"New / changed data files: **{len(files):,}** ({total_mb:,.1f} MB)"]
    uploaded = []
    if files:
        archives = pack(files, data, job, int(c.get("max_archive_mb", 1500)))
        if os.getenv("GH_LOCAL"):
            uploaded = [os.path.basename(a) for a in archives]
        else:
            rel_ = Releases()
            month = now_ist().strftime("%Y-%m")
            for a in archives:
                uploaded.append(rel_.upload(a, month))
                log(f"uploaded {uploaded[-1]} ({os.path.getsize(a) / 1e6:,.1f} MB)")
        lines.append("Archives: " + ", ".join(f"`{u}`" for u in uploaded))
    if not is_recorder:
        man.update(hashes)
        os.makedirs(os.path.join(STATE_DIR, "state"), exist_ok=True)
        for f in c["state_files"]:
            src = os.path.join(data, f)
            if os.path.exists(src) and os.path.getsize(src):
                dst = os.path.join(STATE_DIR, "state", f)
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                shutil.copy2(src, dst)
        npend = pending_lists(data)
        save_manifest(man)
        push_state(f"{job} {now_ist():%Y-%m-%d %H:%M} IST: {len(files)} files")
        lines.append(f"Progress saved (manifest {len(man):,} files, {npend:,} XBRL filings pending)")
    summary(lines)
    bad = [r for r in results if str(r["exit"]) not in ("0", "skipped (no time left)", "skipped (holiday)")]
    if bad:
        log("some commands did not exit 0 - data/progress was still saved; see the log above")


def main():
    if len(sys.argv) < 2 or sys.argv[1] not in ("prepare", "run", "finish"):
        sys.exit(__doc__)
    {"prepare": prepare, "run": run, "finish": finish}[sys.argv[1]]()


if __name__ == "__main__":
    main()
