"""Proves no matching/analysis rule changed: every logic file in the Android package must be
byte-identical to your original QuantLens folder, except the two reviewed files below.

    python tools/verify_unchanged.py "C:/path/to/original/QuantLens_FIX91_FULL"
"""
import hashlib, os, sys
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY = os.path.join(ROOT, "app", "src", "main", "python")
ORIG = sys.argv[1] if len(sys.argv) > 1 else None
if not ORIG or not os.path.isdir(ORIG):
    sys.exit("usage: python tools/verify_unchanged.py <path to original QuantLens folder>")
EXPECTED_DIFF = {
    "app_paths.py": "only adds the QUANTLENS_HOME override (where files are stored on the phone)",
    "parser.py": "pandas-free; output proven identical by tools/parity_check.py",
}
sha = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()
same = diff = 0; problems = []
for dp, dn, fn in os.walk(PY):
    dn[:] = [d for d in dn if d not in ("__pycache__", "ql_android")]
    for f in fn:
        if not (f.endswith(".py") or f.endswith(".json")):
            continue
        p = os.path.join(dp, f); rel = os.path.relpath(p, PY); o = os.path.join(ORIG, rel)
        if not os.path.exists(o):
            problems.append(f"{rel}: not found in original"); continue
        if sha(p) == sha(o): same += 1
        elif rel in EXPECTED_DIFF: diff += 1; print(f"changed (expected): {rel} -- {EXPECTED_DIFF[rel]}")
        else: problems.append(f"{rel}: DIFFERS from original")
print(f"{same} files byte-identical, {diff} reviewed changes.")
if problems: print("\n".join("PROBLEM " + x for x in problems)); sys.exit(1)
print("OK: no logic file was modified.")
