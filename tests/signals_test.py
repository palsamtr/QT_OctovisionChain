"""Signals page backend: lists every stored alert (date, time, details), filters, exports CSV/JSON; never alters data."""
import csv, json, sys, tempfile
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app/src/main/python"))
from ql_android.session import Session
from quantlense_engine import EVENT_DB, ALERTS_TABLE

s = Session(tempfile.mkdtemp())
assert s.signals()["total"] == 0
for i in range(3):
    s.dbm.insert_record(EVENT_DB, ALERTS_TABLE, {"created_at": f"2026-12-0{i+1} 10:0{i}:00", "instrument": "NIFTY", "match_count": 1,
        "best_similarity": 0.8 + i / 20, "recommended_side": "CE" if i % 2 == 0 else "PE", "recommended_strike": 24000 + 50 * i,
        "reason": "r, with comma", "alert_type": "EARLY"})
before = len(s.engine.list_alerts(limit=None))
r = s.signals()
assert r["total"] == 3 and r["rows"][0]["date"] == "2026-12-03" and r["rows"][0]["time"] == "10:02:00"
assert s.signals(side="PE")["total"] == 1 and s.signals(date_from="2026-12-02")["total"] == 2 and s.signals(q="comma")["total"] == 3
e = s.export_signals()
rows = list(csv.reader(open(e["path"], encoding="utf-8-sig")))
assert len(rows) == 4 and rows[0][:3] == ["Alert ID", "Date", "Time"] and rows[1][rows[0].index("Reason")] == "r, with comma"
assert s.export_signals(fmt="json", side="CE")["count"] == 2
assert len(s.engine.list_alerts(limit=None)) == before
print("PASS signals list, filters, CSV/JSON export, data untouched")
