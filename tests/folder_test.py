"""Visible phone folder: Import/ (drop PC files) and Export/ (copy out) -- real engine, fake NSE."""
import json, os, shutil, sqlite3, sys, tempfile, time, urllib.request
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "app", "src", "main", "python")); sys.path.insert(0, os.path.join(ROOT, "tests"))
exec(compile(open(os.path.join(ROOT, "tests", "smoke_test.py")).read().split("ok = lambda")[0], "harness", "exec"))
ok = lambda m: print("PASS", m)

# a trained "PC" installation
pc_home = tempfile.mkdtemp(prefix="qlpc_"); pc = Session(pc_home, nse_client_factory=FakeNse)
feed_history(pc, range(0, 60))
pc.record_event("NIFTY", (T0 + timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:%S"),
                end=(T0 + timedelta(minutes=50)).strftime("%Y-%m-%d %H:%M:%S"), expiry=EXPIRY, lookback_minutes=25)
assert len(pc.list_events()) == 1
pc_files = pc.export_databases(); names = {f["name"] for f in pc_files["files"]}
assert {"market_raw.db", "event_raw.db"} <= names and not pc_files.get("errors"); ok(f"export wrote {sorted(names)}")
for f in pc_files["files"]:                                     # exported file is one self-contained, openable database
    p = os.path.join(pc_files["folder"], f["name"]); assert not os.path.exists(p + "-wal") and not os.path.exists(p + ".part")
    c = sqlite3.connect(p); c.execute("select count(*) from sqlite_master").fetchone(); c.close()
ok("exported files are standalone (no -wal / -shm / .part leftovers)")
pc.dbm.close_all()

# the phone: fresh app with its visible folder set the way Android does
share = tempfile.mkdtemp(prefix="Android_QuantLens_"); os.environ["QUANTLENS_SHARED"] = share
ph = Session(tempfile.mkdtemp(prefix="qlph_"), nse_client_factory=FakeNse)
assert os.path.isdir(os.path.join(share, "Import")) and os.path.isdir(os.path.join(share, "Export")) and os.path.exists(os.path.join(share, "README.txt"))
ok("folder with Import/ Export/ README.txt exists right after startup")
info = ph.shared_info(); assert info["path"] == share and info["import"] == []; ok("shared_info on an empty folder")
try: ph.import_from_folder(); raise SystemExit("should refuse an empty folder")
except ValueError as e: assert "Import" in str(e); ok("empty Import folder -> clear message")

# user copies PC files over USB into Import/
for f in pc_files["files"]: shutil.copy(os.path.join(pc_files["folder"], f["name"]), os.path.join(share, "Import", f["name"]))
open(os.path.join(share, "Import", "notes.txt"), "w").write("not a database")
before = {n: os.path.getsize(os.path.join(share, "Import", n)) for n in os.listdir(os.path.join(share, "Import")) if n.endswith(".db")}
kinds = {f["name"]: f["kind"] for f in ph.shared_info()["import"]}; assert kinds.get("event_raw.db") == "event_raw" and kinds.get("market_raw.db") == "market_raw"; ok(f"files recognised by content: {kinds}")
r = ph.import_from_folder(); assert len(ph.list_events()) == 1; ok("Import from folder merged the event")
after = {n: os.path.getsize(os.path.join(share, "Import", n)) for n in before}
assert before == after and all(not os.path.exists(os.path.join(share, "Import", n + "-wal")) for n in before) and os.path.exists(os.path.join(share, "Import", "notes.txt"))
ok("originals in Import/ untouched (same size, no -wal/-shm created, other files left alone)")
ph.import_from_folder(); assert len(ph.list_events()) == 1; ok("importing the folder twice adds nothing")
assert not [d for d in os.listdir(ph.home) if d.startswith("imp_")]; ok("temporary copies cleaned up")

# export while live is running, then round-trip into yet another fresh app
ph._live.update(symbol="NIFTY", expiry=EXPIRY); ph.start_live("NIFTY", EXPIRY, 1.0); time.sleep(1.5)
ex = ph.export_databases(); ph.stop_live(); assert not ex.get("errors") and ex["files"]; ok("export works while live matching is running")
ph.dbm.close_all()
os.environ["QUANTLENS_SHARED"] = tempfile.mkdtemp(prefix="Android_QuantLens2_")
p2 = Session(tempfile.mkdtemp(prefix="qlp2_"), nse_client_factory=FakeNse)
for f in ex["files"]: shutil.copy(os.path.join(ex["folder"], f["name"]), os.path.join(os.environ["QUANTLENS_SHARED"], "Import", f["name"]))
p2.import_from_folder(); assert len(p2.list_events()) == 1; ok("phone export -> import into another app keeps the event")

# HTTP API
from ql_android import server
port, tok = server.start(tempfile.mkdtemp(prefix="qlh_"), session=p2)
def call(n, **kw):
    return json.loads(urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{port}/api/{n}", data=json.dumps(kw).encode(), headers={"X-QL-Token": tok})).read())
assert call("shared_info")["path"] == os.environ["QUANTLENS_SHARED"] and call("export_db")["files"]; ok("API /shared_info and /export_db")
p2.shutdown(); print("ALL FOLDER CHECKS PASSED")
