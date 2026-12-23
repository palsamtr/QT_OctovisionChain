"""Comments + attachments: stored outside the engine, shown on matched alerts / events, copied on record-as-event."""
import sys, tempfile, zipfile
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app/src/main/python"))
from ql_android.session import Session
from quantlense_engine import EVENT_DB, ALERTS_TABLE, EVENTS_TABLE

s = Session(tempfile.mkdtemp())
n = s.notes
# event 7 has a comment + an attachment
n.set_text("event", 7, "Gap-up trap: wait for the second push")
t = Path(tempfile.mkdtemp()) / "chart.png"; t.write_bytes(b"\x89PNG" + b"x" * 500)
n.add_file("event", 7, "chart.png", "image/png", t)
s.dbm.insert_record(EVENT_DB, ALERTS_TABLE, {"created_at": "2026-12-03 10:02:00", "instrument": "NIFTY", "match_count": 1,
    "best_similarity": 0.9, "recommended_side": "CE", "recommended_strike": 24100, "reason": "r", "alert_type": "EARLY",
    "matched_event_ids": "[7, 9]"})
aid = s.signals()["rows"][0]["alert_id"]
m = s.alerts()[0]["ql_notes"]["matched"]
assert m and m[0]["event_id"] == 7 and m[0]["text"].startswith("Gap-up") and m[0]["atts"][0]["name"] == "chart.png"
assert s._first_comment(s.alerts()[0]).startswith("Gap-up")                      # shown in the phone notification
assert s.signals()["rows"][0]["ql_notes"]["matched"][0]["event_id"] == 7        # shown on the Signals tab
# own comment on the signal + attachment, dedupe, remove
n.set_text("alert", aid, "my signal note")
t2 = Path(tempfile.mkdtemp()) / "a.pdf"; t2.write_bytes(b"%PDF" + b"y" * 300)
a1 = n.add_file("alert", aid, "a.pdf", "application/pdf", t2)
t3 = Path(tempfile.mkdtemp()) / "a.pdf"; t3.write_bytes(b"%PDF" + b"y" * 300)
assert n.add_file("alert", aid, "a.pdf", "application/pdf", t3) == a1             # same file twice -> one attachment
# copy to an event (what record-as-event does) shares the stored file
n.copy("alert", aid, "event", 55, with_text=True)
g = n.get("event", 55); assert g["text"] == "my signal note" and [a["name"] for a in g["atts"]] == ["a.pdf"]
n.delete_att(g["atts"][0]["att_id"]); assert n.att_info(a1)["name"] == "a.pdf"     # file kept, still used by the signal
# CSV export carries the comments
import csv
rows = list(csv.reader(open(s.export_signals()["path"], encoding="utf-8-sig")))
h = rows[0]; r = rows[1]
assert r[h.index("Your comment")] == "my signal note" and "Gap-up" in r[h.index("Matched event comments")] and "a.pdf" in r[h.index("Attachments")]
# bundle round trip into a fresh install
z = n.export_bundle(Path(tempfile.mkdtemp()) / "quantlens_notes.zip")
s2 = Session(tempfile.mkdtemp()); res = s2.notes.import_bundle(z)
assert res["notes"] == 3 and res["attachments"] == 2 and s2.notes.get("event", 7)["text"].startswith("Gap-up")
assert s2.notes.att_info(s2.notes.get("event", 7)["atts"][0]["att_id"])["size"] > 0
# several matched events are listed best match first, with their match % and stage
for e in (1, 9, 21, 3):
    n.set_text("event", e, f"note {e}")
import json
s.dbm.insert_record(EVENT_DB, ALERTS_TABLE, {"created_at": "2026-12-04 10:00:00", "instrument": "NIFTY", "match_count": 5, "best_similarity": 0.9,
    "recommended_side": "PE", "recommended_strike": 24000, "reason": "r", "alert_type": "EARLY", "matched_event_ids": "1,3,7,9,21",
    "matched_event_summaries_json": json.dumps([{"event_id": i, "similarity": 0.9 - k / 100, "stage": 1} for k, i in enumerate([3, 21, 1, 9, 7])])})
mm = s.signals(q="")["rows"][0]["ql_notes"]["matched"]
assert [m["event_id"] for m in mm] == [3, 21, 1, 9, 7] and abs(mm[1]["similarity"] - 0.89) < 1e-9   # best match first
print("PASS notes: matched comments on alerts/signals/notification, attachments, dedupe, copy, CSV, backup bundle")
