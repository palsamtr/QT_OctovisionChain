"""Settings page checks: persisted, validated, and delivery-only (never alters engine results)."""
import json, os, sys, tempfile, urllib.request, urllib.error
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "app", "src", "main", "python")); sys.path.insert(0, os.path.join(ROOT, "tests"))
src = open(os.path.join(ROOT, "tests", "smoke_test.py")).read().split("ok = lambda")[0]
exec(compile(src, "smoke_harness", "exec"))          # reuses payload(), FakeNse, feed_history(), T0, EXPIRY
from ql_android.session import Session, SETTING_DEFAULTS
from ql_android import server
ok = lambda m: print("PASS", m)

home = tempfile.mkdtemp(prefix="qls_")
s = Session(home, nse_client_factory=FakeNse)
assert s.get_settings() == SETTING_DEFAULTS; ok("defaults")

feed_history(s, range(0, 60))
s.record_event("NIFTY", (T0 + timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:%S"),
               end=(T0 + timedelta(minutes=50)).strftime("%Y-%m-%d %H:%M:%S"), expiry=EXPIRY, lookback_minutes=25)
s._live.update(symbol="NIFTY", expiry=EXPIRY, running=True)
s._scan_new_alerts(baseline=True)
engine_results = []
for _ in range(3):
    engine_results.append(s.tick_once())
alerts = s.alerts(10); assert alerts, "need an alert to test filtering"
sim = float(alerts[0]["best_similarity"]) * 100; print(f"   alert best match = {sim:.1f}%")
def notes_for(settings):
    s.set_settings(settings); s._seen_alert_ids.clear(); s.pop_notifications(); s._scan_new_alerts(); return s.pop_notifications()

n = notes_for({"notify_min_match_pct": 0, "notify_enabled": True, "notify_sound": True, "notify_vibrate": True})
assert len(n) == 1 and n[0]["sound"] is True and n[0]["vibrate"] is True; ok("alert notifies by default with sound + vibrate")
assert notes_for({"notify_min_match_pct": 99.5}) == []; ok("min match 99.5% suppresses the 89.9% alert")
assert len(notes_for({"notify_min_match_pct": 80})) == 1; ok("min match 80% lets it through")
assert notes_for({"notify_enabled": False, "notify_min_match_pct": 0}) == []; ok("notifications off -> none")
n = notes_for({"notify_enabled": True, "notify_sound": False, "notify_vibrate": True}); assert n[0]["sound"] is False and n[0]["vibrate"] is True; ok("sound off / vibrate on flags")
n = notes_for({"notify_sound": False, "notify_vibrate": False}); assert n[0]["sound"] is False and n[0]["vibrate"] is False; ok("silent flags")
t = s.test_notification(); n = s.pop_notifications(); assert t["queued"] and n[0]["alert_id"] == 0 and n[0]["sound"] is False; ok("test notification uses the saved sound/vibrate settings")
s.set_settings({"notify_enabled": False}); t = s.test_notification(); assert not t["queued"] and s.pop_notifications() == []; ok("test notification refuses when switched off")

# delivery settings must not change what the engine produces
before = json.dumps(s.alerts(10), default=str, sort_keys=True)
s.set_settings({"notify_min_match_pct": 99, "notify_enabled": False}); s._scan_new_alerts()
assert json.dumps(s.alerts(10), default=str, sort_keys=True) == before; ok("settings do not alter stored alerts")

# validation is all-or-nothing
for bad in ({"default_interval": 0.1}, {"default_interval": 120}, {"notify_min_match_pct": 101}, {"default_symbol": "AAPL"}):
    snap = s.get_settings()
    try: s.set_settings({"notify_sound": False, **bad}); raise SystemExit(f"accepted bad value {bad}")
    except ValueError: assert s.get_settings() == snap
ok("bad values rejected, nothing half-saved")
try: s.start_live("NIFTY", EXPIRY, 0.1); raise SystemExit("accepted 0.1s")
except ValueError: pass
s.start_live("NIFTY", EXPIRY, 0.5); s.stop_live(); ok("live interval limited to 0.5 - 60 s (Windows range)")

# persistence across an app restart
s.set_settings({"notify_enabled": True, "notify_min_match_pct": 70, "default_interval": 5, "default_symbol": "BANKNIFTY", "fingerprint_alerts": True})
s.dbm.close_all(); s2 = Session(home, nse_client_factory=FakeNse)
g = s2.get_settings(); assert g["notify_min_match_pct"] == 70 and g["default_interval"] == 5 and g["default_symbol"] == "BANKNIFTY" and g["fingerprint_alerts"] is True and s2._fp_enabled
ok("settings survive an app restart")
open(os.path.join(home, "settings.json"), "w").write("{broken"); s3 = Session(home, nse_client_factory=FakeNse); assert s3.get_settings() == SETTING_DEFAULTS; ok("corrupt settings file -> defaults, no crash")

# HTTP API as the WebView uses it
port, tok = server.start(tempfile.mkdtemp(prefix="qls2_"), session=s3)
def call(name, **kw):
    r = urllib.request.Request(f"http://127.0.0.1:{port}/api/{name}", data=json.dumps(kw).encode(), headers={"X-QL-Token": tok, "Content-Type": "application/json"})
    return json.loads(urllib.request.urlopen(r).read())
assert call("settings")["default_symbol"] == "NIFTY"; ok("API /settings")
assert call("save_settings", values={"notify_min_match_pct": 55})["notify_min_match_pct"] == 55; ok("API /save_settings")
try: call("save_settings", values={"default_interval": 999}); bad = False
except urllib.error.HTTPError as e: bad = e.code == 500 and b"Interval" in e.read()
assert bad; ok("API reports a clear error for a bad value")
assert call("test_notification")["queued"] is True; ok("API /test_notification")
# screen theme: auto / dark / light, saved, and injected into the page by the server (no flash of the wrong theme)
assert s3.get_settings()["theme"] == "auto"
try: s3.set_settings({"theme": "night"}); raise SystemExit("accepted bad theme")
except ValueError: pass
for th in ("dark", "light", "auto"):
    call("save_settings", values={"theme": th})
    page = urllib.request.urlopen(f"http://127.0.0.1:{port}/?t={tok}").read().decode()
    assert f'<html lang="en" data-theme="{th}">' in page, th
ok("screen theme saved, validated, and served to the page as data-theme")
s3.shutdown(); print("ALL SETTINGS CHECKS PASSED")
