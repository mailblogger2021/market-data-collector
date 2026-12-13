"""v2.5 fix: Angel throttling (AB1021) handling + smaller first F&O pass.  Run once:  python fix_v2_5_throttle.py

sync_all.py
  * network errors ("Max retries exceeded", timeouts) are no longer mistaken for rate limits
  * one pause per throttling episode (60 -> 120 -> 240 -> 480 s), then 30 min slow mode (1 request / 3 s)
  * stops by itself after ~15 min of continuous throttling or 15 min without network (instead of waiting all night)
  * shows Angel's real error message
  * new segment option "exclude:"; first download of a contract stops after 1 empty month (fewer requests)
sync_config.yaml
  * 2 workers, 1/sec, 50/min, 2,500/hour
  * NFO split: index options ATM +/-40, 4 expiries | stock F&O ATM +/-5, nearest expiry (widen later)
Files are only changed if every edit matches and the result compiles. Backups: *.bak_v24
"""
import os, re, shutil, py_compile, sys

ROOT = os.path.dirname(os.path.abspath(__file__))
TAG = "v2.5"


def flex(s):
    return r"\s*".join(re.escape(t) for t in s.strip().split())


def apply(text, ops):
    for old, new in ops:
        m = list(re.finditer(flex(old), text))
        if len(m) != 1:
            return None, f"expected 1 match, found {len(m)}: {old.strip()[:70]!r}"
        a, b = m[0].span()
        text = text[:a] + new.strip("\n").lstrip(" ") + text[b:]
    return text, None


def patch(fname, ops, is_py=True):
    p = os.path.join(ROOT, fname)
    if not os.path.exists(p):
        return f"SKIP  {fname}: not found"
    t = open(p, encoding="utf-8").read()
    if TAG in t:
        return f"OK    {fname}: already fixed"
    new, err = apply(t, ops)
    if err:
        return f"FAIL  {fname}: {err} (file NOT changed)"
    tmp = p + ".tmp_fix"
    open(tmp, "w", encoding="utf-8").write(new)
    if is_py:
        try:
            py_compile.compile(tmp, doraise=True)
        except py_compile.PyCompileError as e:
            os.remove(tmp)
            return f"FAIL  {fname}: does not compile ({str(e)[:100]}) (file NOT changed)"
    else:
        import yaml
        try:
            yaml.safe_load(new)
        except Exception as e:
            os.remove(tmp)
            return f"FAIL  {fname}: yaml error ({str(e)[:100]}) (file NOT changed)"
    shutil.copy2(p, p + ".bak_v24")
    os.replace(tmp, p)
    return f"FIXED {fname}: {len(ops)} changes"


SYNC = [
    ("""
        self.t_start = time.monotonic()
""", """
        self.t_start = time.monotonic()
        self.ok_streak, self.slow_until, self.net_fail_since, self.stop_reason = 0, 0.0, None, ""   # v2.5
"""),
    ("""
            slot = max(now, self.pause_until, self.sent[-1] if self.sent else 0.0)
""", """
            slot = max(now, self.pause_until, self.sent[-1] if self.sent else 0.0)
            if now < self.slow_until and self.sent:      # v2.5 slow mode after throttling
                slot = max(slot, self.sent[-1] + 3.0)
"""),
    ("""
    def _rate_hit(self):
        with self.lock:
            self.rate_hits += 1
            self.rate_strikes += 1
            backoff = min(15 * 2 ** (self.rate_strikes - 1), 300)
            self.pause_until = max(self.pause_until, time.monotonic() + backoff)
            if self.rate_strikes in (1, 3, 5) or self.rate_strikes % 10 == 0:
                print(f"   [rate-limit] Angel throttled us - all workers pause {backoff}s", flush=True)
""", """
    def _rate_hit(self, msg=""):
        \"\"\"v2.5: one escalation per throttling episode, slow mode afterwards, stop after ~15 min.\"\"\"
        with self.lock:
            now = time.monotonic()
            self.rate_hits += 1
            self.ok_streak = 0
            if now < self.pause_until - 1:                # another worker already started this pause
                return
            self.rate_strikes += 1
            if self.rate_strikes >= 5:
                self.stop_reason = ("Angel kept throttling for ~15 minutes. Run again in 1-2 hours with workers: 1. "
                                    "If it continues, contact Angel SmartAPI support with your client code and these "
                                    "times. Angel said: " + msg[:120])
                self.stop.set()
                raise StopRun(self.stop_reason)
            backoff = 60 * 2 ** (self.rate_strikes - 1)   # 60, 120, 240, 480 s
            self.pause_until = now + backoff
            self.slow_until = now + backoff + 1800        # then 1 request / 3 s for 30 min
            print(f"   [rate-limit] Angel said: {msg[:90]!r} - pause {backoff}s, then slow mode", flush=True)

    def _net_fail(self, msg=""):
        with self.lock:
            now = time.monotonic()
            if self.net_fail_since is None:
                self.net_fail_since = now
                print(f"   [network] {msg[:100]} - waiting for the connection...", flush=True)
            elif now - self.net_fail_since > 900:
                self.stop_reason = "network / Angel unreachable for 15 minutes (internet, VPN or laptop sleep?)"
                self.stop.set()
                raise StopRun(self.stop_reason)
        self._sleep_until(time.monotonic() + 30)
"""),
    ("""
        while tries < self.retries and rate_tries < 8:
""", """
        while tries < self.retries and rate_tries < 4:
"""),
    ("""
                if self.rate_strikes:
                    with self.lock:
                        self.rate_strikes = 0
""", """
                with self.lock:
                    self.ok_streak += 1
                    self.net_fail_since = None
                    if self.ok_streak >= 50:
                        self.rate_strikes = 0
"""),
    ("""
            if "exceed" in msg or "too many" in msg or "rate" in msg or code == "AB1021":
                rate_tries += 1
                self._rate_hit()
                continue
""", """
            if code == "AB1021" or "access rate" in msg or "too many request" in msg:
                rate_tries += 1
                self._rate_hit(msg)
                continue
            if any(k in msg for k in ("max retries exceeded", "connection", "timed out", "timeout",
                                      "name resolution", "remote end closed", "ssl")):
                self._net_fail(msg)
                continue
"""),
    ("""
    if seg.get("underlyings", "all") != "all":
        df = df[df.name.isin([u.upper() for u in seg["underlyings"]])]
""", """
    if seg.get("underlyings", "all") != "all":
        df = df[df.name.isin([u.upper() for u in seg["underlyings"]])]
    if seg.get("exclude"):
        df = df[~df.name.isin([u.upper() for u in seg["exclude"]])]
"""),
    ("""
df, failed = fetch_range(api, exch, tok, lo, end, r.symbol, backward_stop=2)
""", """
df, failed = fetch_range(api, exch, tok, lo, end, r.symbol, backward_stop=1)
"""),
    ("""
print(f"\\nStopped ({ex or 'Ctrl+C'}). Progress saved - run the same command again to continue.")
""", """
print(f"\\nStopped ({getattr(api, 'stop_reason', '') or ex or 'Ctrl+C'}). Progress saved - run the same command again to continue.")
"""),
]

CFG = [
    ("rate_limit_per_sec: 2", "rate_limit_per_sec: 1          # v2.5 (was 2)"),
    ("max_per_minute: 110", "max_per_minute: 50"),
    ("max_per_hour: 4800", "max_per_hour: 2500"),
    ("workers: 3", "workers: 2"),
    ("""
    - exchange: NFO              # NSE F&O
      underlyings: all
      strikes_each_side: all     # all | number (ATM +/- N)
      expiries: all
""", """
- exchange: NFO              # NSE index F&O (v2.5)
      underlyings: [NIFTY, BANKNIFTY, FINNIFTY, MIDCPNIFTY, NIFTYNXT50]
      strikes_each_side: 40
      expiries: 4
    - exchange: NFO              # NSE stock F&O - first pass small; widen later (only new contracts are fetched)
      underlyings: all
      exclude: [NIFTY, BANKNIFTY, FINNIFTY, MIDCPNIFTY, NIFTYNXT50]
      strikes_each_side: 5
      expiries: 1
"""),
]

if __name__ == "__main__":
    for r in (patch("sync_all.py", SYNC), patch("sync_config.yaml", CFG, is_py=False)):
        print(" ", r)
