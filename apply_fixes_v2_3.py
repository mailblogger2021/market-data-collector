"""v2.3 fix: MTF (and similar) files whose title line has trailing commas. Run once:  python apply_fixes_v2_3.py"""
import os, re, shutil, py_compile, sys

ROOT = os.path.dirname(os.path.abspath(__file__))
P = os.path.join(ROOT, "sync_extra.py")
OLD = re.compile(r'counts = \[ln\.count\(","\) for ln in txt\.splitlines\(\)\[:40\]\]\s*\n'
                 r'(\s*)if counts and counts\[0\] < 2 and max\(counts\) >= 2:\s*\n'
                 r'\s*skip = next\(i for i, c in enumerate\(counts\) if c >= 2\)')
NEW = ('counts = [sum(1 for x in ln.split(",") if x.strip().strip(\'"\')) for ln in txt.splitlines()[:40]]  # v2.3\n'
       '{ind}if counts and counts[0] < 2 and max(counts) >= 2:\n'
       '{ind}    skip = next(i for i, c in enumerate(counts) if c >= 2)')

text = open(P, encoding="utf-8").read()
if "# v2.3" in text:
    sys.exit("OK  sync_extra.py: already fixed")
if "v2.2" not in text:
    sys.exit("FAIL: run apply_fixes.py (v2.2) first")
m = OLD.search(text)
if not m:
    sys.exit("FAIL: expected code not found - file NOT changed (send this message)")
text = text[:m.start()] + NEW.format(ind=m.group(1)) + text[m.end():]
tmp = P + ".tmp_fix"
open(tmp, "w", encoding="utf-8").write(text)
py_compile.compile(tmp, doraise=True)
shutil.copy2(P, P + ".bak_v22")
os.replace(tmp, P)
print("FIXED sync_extra.py: title lines with trailing commas are now skipped (MTF file)")
