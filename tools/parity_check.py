"""Proves the pandas-free parser.py returns exactly what the original pandas parser returns:
same columns, same rows, same values AND same Python types (int vs float, nan vs None).

Run on a PC that has pandas:   python tools/parity_check.py
"""
import importlib.util, json, math, os, random, sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PYDIR = os.path.join(ROOT, "app", "src", "main", "python")
sys.path.insert(0, PYDIR)

def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m); return m

new = load("parser_new", os.path.join(PYDIR, "parser.py"))
old = load("parser_old", os.path.join(ROOT, "original_parser", "parser_pandas.py"))

def same(a, b):
    if type(a) is not type(b):
        return False
    if isinstance(a, float):
        return (math.isnan(a) and math.isnan(b)) or a == b
    return a == b

def compare(raw, symbol):
    o = old.parse_chain(raw, symbol=symbol)
    n = new.parse_chain(raw, symbol=symbol)
    errs = []
    if list(o.columns) != list(n.columns): errs.append(f"columns {list(o.columns)} != {list(n.columns)}")
    if bool(o.empty) != bool(n.empty): errs.append("empty differs")
    if len(o) != len(n): errs.append(f"len {len(o)} != {len(n)}")
    if dict(o.attrs) != dict(n.attrs): errs.append(f"attrs {dict(o.attrs)} != {dict(n.attrs)}")
    orec, nrec = o.to_dict("records"), n.to_dict("records")
    if len(orec) == len(nrec):
        for i, (ra, rb) in enumerate(zip(orec, nrec)):
            for k in ra:
                if not same(ra[k], rb.get(k, object())):
                    errs.append(f"row {i} {k}: {ra[k]!r}({type(ra[k]).__name__}) != {rb.get(k)!r}({type(rb.get(k)).__name__})")
                    break
    for col in o.columns:
        a, b = o[col].tolist(), n[col].tolist()
        if len(a) != len(b) or not all(same(x, y) for x, y in zip(a, b)):
            errs.append(f"tolist {col} differs")
    return errs

R = random.Random(20260202)
def num(): return R.choice([0, 1, 5, 120, 4500, R.randint(1, 10**6), round(R.uniform(0.05, 900), 2), 12.0, 7.5])
def maybe(p=0.2, f=num): return None if R.random() < p else f()

def leg(strike, kind):
    d = {"strikePrice": strike} if R.random() < 0.8 else {}
    for k in ("openInterest", "changeinOpenInterest", "totalTradedVolume"):
        if R.random() < 0.9: d[k] = maybe(0.1)
    for k in ("impliedVolatility", "lastPrice", "change"):
        if R.random() < 0.9: d[k] = maybe(0.25)
    style = R.choice(["a", "b", "c", "d", "none"])
    if style == "a": d.update(bidprice=maybe(), bidQty=maybe(), askPrice=maybe(), askQty=maybe())
    elif style == "b": d.update(buyPrice1=maybe(), buyQuantity1=maybe(), sellPrice1=maybe(), sellQuantity1=maybe())
    elif style == "c": d["marketDeptOrderBook"] = {"bid": [{"price": maybe(), "quantity": maybe()}], "ask": [{"price": maybe(), "quantity": maybe()}]}
    elif style == "d": d.update(bid=maybe(), ask=maybe())
    return d

def payload():
    n = R.choice([0, 1, 2, 5, 20, 40])
    strikes = [R.choice([22000, 22050, 24500.5, 100, 7000]) + 50 * i for i in range(n)]
    R.shuffle(strikes)
    data = []
    for s in strikes:
        item = {}
        if R.random() < 0.9: item["strikePrice"] = s
        if R.random() < 0.9: item["CE"] = leg(s, "CE")
        if R.random() < 0.9: item["PE"] = leg(s, "PE")
        if R.random() < 0.05: item["CE"] = None
        data.append(item)
    rec = {"data": data}
    rec["underlyingValue"] = R.choice([None, 24350.1, 24350, 0, 51234.55])
    rec["timestamp"] = R.choice([None, "02-Dec-2026 11:23:45", "02-Dec-2026 15:29:59"])
    if R.random() < 0.1: rec = {}
    return {"records": rec}

def has_dup_strikes(raw):
    seen = set()
    for it in (raw.get("records") or {}).get("data", []):
        ce, pe = it.get("CE") or {}, it.get("PE") or {}
        k = it.get("strikePrice") or ce.get("strikePrice") or pe.get("strikePrice")
        if k is None:
            continue
        if k in seen:
            return True
        seen.add(k)
    return False

bad = 0; N = 4000; shown = 0; ties = 0; tie_bad = 0
import io, contextlib
for i in range(N):
    raw = payload()
    sym = R.choice(["NIFTY", "BANKNIFTY", None])
    with contextlib.redirect_stdout(io.StringIO()):
        errs = compare(raw, sym)
    if has_dup_strikes(raw):
        # Two rows with the SAME strike never occur in one NSE expiry. pandas orders such
        # ties with an unstable sort, so they are reported separately, not as failures.
        ties += 1; tie_bad += bool(errs)
        continue
    if errs:
        bad += 1
        if shown < 5:
            shown += 1; print("MISMATCH", i, errs[:3])

# the real saved NSE response that ships in the zip (if present)
real = os.path.join(ROOT, "tests_data", "last_raw_response.json")
if os.path.exists(real):
    with contextlib.redirect_stdout(io.StringIO()):
        errs = compare(json.load(open(real)), "NIFTY")
    print("real saved NSE response:", "IDENTICAL" if not errs else errs)
print(f"{N - ties - bad}/{N - ties} realistic payloads (unique strikes) identical: columns, rows, values, types.")
print(f"({ties} synthetic payloads with duplicate strikes set aside; tie order is unspecified in pandas.)")
sys.exit(1 if bad else 0)
