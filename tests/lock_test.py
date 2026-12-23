"""Alert tone + locked-phone behaviour (the Python half): tone/wake flags on notifications and
live-matching resume after Android restarts the app."""
import json, os, sys, tempfile, time
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "app", "src", "main", "python")); sys.path.insert(0, os.path.join(ROOT, "tests"))
exec(compile(open(os.path.join(ROOT, "tests", "smoke_test.py")).read().split("ok = lambda")[0], "harness", "exec"))
from ql_android.session import Session, SETTING_DEFAULTS
ok = lambda m: print("PASS", m)

home = tempfile.mkdtemp(prefix="qlk_")
s = Session(home, nse_client_factory=FakeNse)
d = s.get_settings()
assert d["tone_name"] == "" and d["tone_stream"] == "notification" and d["tone_max_seconds"] == 10 and d["wake_screen"] and d["auto_resume_live"]; ok("defaults: no custom tone, wake screen on, auto-resume on")

# --- tone flags on notifications
s.set_settings({"tone_name": "my_alert.mp3", "tone_stream": "alarm", "tone_max_seconds": 6})
s.test_notification(); n = s.pop_notifications()[0]
assert n["tone"] is True and n["tone_stream"] == "alarm" and n["tone_max_seconds"] == 6 and n["wake"] is True; ok("custom tone + alarm volume + length reach the notification")
s.set_settings({"notify_sound": False}); s.test_notification(); n = s.pop_notifications()[0]
assert n["tone"] is False; ok("sound switched off -> custom tone not played either")
s.set_settings({"notify_sound": True, "tone_name": ""}); s.test_notification(); assert s.pop_notifications()[0]["tone"] is False; ok("no tone chosen -> phone default sound")
s.set_settings({"wake_screen": False}); s.test_notification(); assert s.pop_notifications()[0]["wake"] is False; ok("wake-screen switch")
for bad in ({"tone_stream": "ringer"}, {"tone_max_seconds": 0}, {"tone_max_seconds": 99}):
    try: s.set_settings(bad); raise SystemExit(f"accepted {bad}")
    except ValueError: pass
ok("bad tone settings rejected")
s.set_settings({"tone_name": "x\x00y\n.mp3"}); assert s.get_settings()["tone_name"] == "xy.mp3"; ok("tone name stripped of control characters")

# --- resume after the app is killed
feed_history(s, range(0, 60))
s.set_settings({"auto_resume_live": True})
s.start_live("NIFTY", EXPIRY, 1.0); time.sleep(2.5)
st = json.load(open(os.path.join(home, "live_state.json"))); assert st["running"] and st["symbol"] == "NIFTY" and st["expiry"] == EXPIRY; ok("live state saved while running")
s._live_stop.set(); time.sleep(1.5); s.dbm.close_all()          # simulate the process dying: no stop_live(), state stays 'running'
s2 = Session(home, nse_client_factory=FakeNse)
r = s2.resume_live(); time.sleep(2.5)
assert r and s2._live["running"] and s2._live["ticks"] >= 1; ok(f"live matching resumed by itself after a kill (ticks={s2._live['ticks']})")
s2.stop_live(); assert json.load(open(os.path.join(home, "live_state.json")))["running"] is False
s2.dbm.close_all(); s3 = Session(home, nse_client_factory=FakeNse); assert s3.resume_live() is None; ok("user pressed STOP -> never resumes")

def write_state(**kw):
    base = {"running": True, "symbol": "NIFTY", "expiry": EXPIRY, "interval": 1.0, "saved_at": time.time()}; base.update(kw)
    json.dump(base, open(os.path.join(home, "live_state.json"), "w"))
write_state(saved_at=time.time() - 9 * 3600); assert s3.resume_live() is None; ok("older than 8 hours -> not resumed")
write_state(expiry="01-Jan-2020"); assert s3.resume_live() is None; ok("expired contract -> not resumed")
s3.set_settings({"auto_resume_live": False}); write_state(); assert s3.resume_live() is None; ok("auto-resume switched off -> not resumed")
s3.shutdown(); print("ALL LOCK/TONE CHECKS PASSED")
