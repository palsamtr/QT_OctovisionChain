"""End-to-end check on a PC: the real engine + the Android session/server, with a FAKE NSE feed.
It proves the plumbing (import -> train -> live ticks -> alerts -> API) runs headless with no
pandas/Qt. It does NOT judge match quality on real markets: the engine files are byte-identical to the original (tools/verify_unchanged.py).
"""
import json, os, shutil, sys, tempfile, urllib.request
from datetime import datetime, timedelta
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "app", "src", "main", "python"))
from ql_android.session import Session
from ql_android import server

EXPIRY = (datetime.now() + timedelta(days=7)).strftime("%d-%b-%Y")
# Dated "today" (relative to the wall clock) because evaluate_realtime selects expiries by the real date.
_now = datetime.now().replace(second=0, microsecond=0)
T0 = max(_now - timedelta(minutes=70), _now.replace(hour=0, minute=0))

def payload(minute, spot):
    data = []
    base = round(spot / 50) * 50
    for k in range(-10, 11):
        s = base + 50 * k
        drift = minute * (1 if k > 0 else -1)
        def leg(kind):
            itm = (spot - s) if kind == "CE" else (s - spot)
            return {"strikePrice": s, "expiryDate": EXPIRY, "openInterest": 50000 + 1000 * abs(k) + 300 * minute * (1 if kind == "PE" else 2),
                    "changeinOpenInterest": 100 * minute * (1 if kind == "CE" else -1) + k, "totalTradedVolume": 2000 + 150 * minute + 10 * abs(k),
                    "impliedVolatility": 12 + 0.2 * abs(k) + 0.05 * minute, "lastPrice": max(1.0, round(itm + 80 - 3 * abs(k), 2)),
                    "change": round(0.5 * minute - k, 2), "bidprice": max(0.5, round(itm + 79 - 3 * abs(k), 2)), "bidQty": 75 * (1 + abs(k)),
                    "askPrice": max(0.5, round(itm + 81 - 3 * abs(k), 2)), "askQty": 75 * (2 + abs(k))}
        data.append({"strikePrice": s, "expiryDates": EXPIRY, "CE": leg("CE"), "PE": leg("PE")})
    ts = (T0 + timedelta(minutes=minute)).strftime("%d-%b-%Y %H:%M:%S")
    return {"records": {"data": data, "timestamp": ts, "underlyingValue": spot, "expiryDates": [EXPIRY]}}

class FakeNse:
    def __init__(self): self.minute = 60
    def fetch_chain(self, symbol, expiry, equity):
        self.minute += 1
        return payload(self.minute, 24000 + 4 * self.minute)
    def fetch_expiries(self, symbol): return [EXPIRY]

def feed_history(s, minutes):
    from parser import parse_chain
    from models.raw_snapshot import RawSnapshot
    for m in minutes:
        raw = payload(m, 24000 + 4 * m)
        snap = RawSnapshot.from_fetch("NIFTY", EXPIRY, "INDEX", raw, parse_chain(raw, symbol="NIFTY"))
        st = s.raw.store_snapshot(snap)
        assert st["status"] == "stored", st
        s.engine.forensic_relationship.process_snapshot(int(st["snapshot_id"]))

ok = lambda m: print("PASS", m)
home1 = tempfile.mkdtemp(prefix="ql1_")
s1 = Session(home1, nse_client_factory=FakeNse)
assert "pandas" not in sys.modules and "PySide6" not in sys.modules; ok("engine + session run with no pandas / Qt loaded")

feed_history(s1, range(0, 60)); ok("60 synthetic snapshots stored + decoded into forensic tables")
ev = s1.record_event("NIFTY", (T0 + timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:%S"),
                     end=(T0 + timedelta(minutes=50)).strftime("%Y-%m-%d %H:%M:%S"), expiry=EXPIRY, lookback_minutes=25)
print("   event:", {k: ev.get(k) for k in ("event_id", "status")}); assert ev and ev.get("event_id"); ok("record_event (training) returned an event row")
assert len(s1.list_events()) == 1; ok("list_events")
print("   learning:", str(s1.learning_summary())[:160])

s1._live.update(symbol="NIFTY", expiry=EXPIRY, running=True)
for _ in range(4):
    res = s1.tick_once()
ok(f"4 live ticks through fetch->parse->store->evaluate_realtime (ticks={s1._live['ticks']}, result keys={sorted((res or {}).keys())[:6]})")
print("   alerts so far:", len(s1.alerts(50)))
eod = s1.eod(); ok("eod_review ran")
s1.start_live("NIFTY", EXPIRY, 1.0)
import time; time.sleep(4); s1.stop_live(); assert s1._live["ticks"] >= 3, s1._live; ok(f"background live loop ran (ticks={s1._live['ticks']}, err={s1._live['last_error']})")
s1.dbm.close_all()

# --- import round trip: fresh app, import the first app's databases, twice
home2 = tempfile.mkdtemp(prefix="ql2_"); s2 = Session(home2, nse_client_factory=FakeNse)
srcs = [os.path.join(home1, "Database", n) for n in ("market_raw.db", "event_raw.db", "forensic_relationship.db") if os.path.exists(os.path.join(home1, "Database", n))]
tmp = tempfile.mkdtemp(); cp = []
for p in srcs: d = os.path.join(tmp, os.path.basename(p)); shutil.copy(p, d); cp.append(d)
r1 = s2.import_databases(cp); n1 = len(s2.list_events())
r2 = s2.import_databases(cp); n2 = len(s2.list_events())
print("   import #1 events:", n1, "| import #2 events:", n2, "| market_raw:", [(x.get('imported'), x.get('skipped')) for x in r1['market_raw']])
assert n1 == 1 and n2 == 1; ok("database import merged events; importing twice added nothing")
assert s2.raw is not None and any(x.get("imported", 0) > 0 for x in r1["market_raw"]); ok("market snapshots imported")
ev2 = s2.list_events()[0]; print("   imported event status:", ev2.get("status"))

# --- HTTP API like the WebView uses it
port, tok = server.start(tempfile.mkdtemp(prefix="ql3_"), session=s2)
def call(name, **kw):
    req = urllib.request.Request(f"http://127.0.0.1:{port}/api/{name}", data=json.dumps(kw).encode(), headers={"X-QL-Token": tok, "Content-Type": "application/json"})
    return json.loads(urllib.request.urlopen(req).read())
assert call("status")["events"] == 1; ok("API /status")
assert isinstance(call("alerts", limit=5), list); ok("API /alerts")
try:
    urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port}/api/status", data=b"{}", headers={"X-QL-Token": "wrong"})); bad = False
except urllib.error.HTTPError as e: bad = e.code == 403
assert bad; ok("API rejects a wrong token")
html = urllib.request.urlopen(f"http://127.0.0.1:{port}/?t={tok}").read(); assert b"QuantLens" in html; ok("UI page served")
s2.shutdown(); print("ALL SMOKE CHECKS PASSED")
