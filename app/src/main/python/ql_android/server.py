"""Tiny local HTTP server (127.0.0.1 only, per-run token) that the Android WebView talks to.
Same code runs on a PC for testing: python -m ql_android.server <home>"""
from __future__ import annotations

import json
import os
import secrets
import sys
import threading
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse, parse_qs

from .session import Session

WEB = Path(__file__).parent / "web"
_STATE = {"session": None, "token": None, "server": None, "uploads": None}

# JSON API: name -> (callable on Session, allowed argument names)
API = {
    "status": ("status", []), "log": ("log_tail", ["n"]),
    "events": ("list_events", []), "event": ("get_event", ["event_id"]),
    "delete_event": ("delete_event", ["event_id"]),
    "record_event": ("record_event", ["symbol", "start", "end", "expiry", "lookback_minutes",
                                      "event_source", "option_type", "option_strike", "comment", "from_alert"]),
    "note_get": ("note_get", ["kind", "ref_id"]), "note_save": ("note_save", ["kind", "ref_id", "text"]),
    "att_delete": ("att_delete", ["att_id"]), "att_path": ("att_path", ["att_id"]),
    "learning": ("learning_summary", []), "expiries": ("expiries", ["symbol"]),
    "alerts": ("alerts", ["limit"]),
    "tv": ("tv", ["instrument", "strike", "side", "expiry"]),
    "send_buy": ("send_buy", ["instrument", "strike", "side", "expiry", "price", "sl", "lots", "pin", "market"]),
    "send_pc": ("send_pc", ["instrument", "strike", "side", "expiry", "date", "alert_id"]),
    "signals": ("signals", ["date_from", "date_to", "side", "alert_type", "q", "limit", "offset"]),
    "export_signals": ("export_signals", ["fmt", "date_from", "date_to", "side", "alert_type", "q"]), "eod": ("eod", ["trading_date", "scope"]),
    "feedback": ("feedback", ["alert_id", "verdict", "note"]), "auto_score": ("auto_score", ["days"]),
    "start_live": ("start_live", ["symbol", "expiry", "interval"]), "stop_live": ("stop_live", []),
    "fingerprint": ("set_fingerprint_alerts", ["on"]),
    "shared_info": ("shared_info", []), "export_db": ("export_databases", ["folder"]),
    "pick_folder": ("pick_folder", []),
    "pc_tone": ("pc_tone", ["action"]),
    "import_folder": ("import_from_folder", ["folder"]),
    "settings": ("get_settings", []), "save_settings": ("set_settings", ["values"]),
    "test_notification": ("test_notification", []),
}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype="application/json"):
        data = body if isinstance(body, bytes) else body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype + ("; charset=utf-8" if ctype.startswith("text") or ctype == "application/json" else ""))
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def _auth(self):
        q = parse_qs(urlparse(self.path).query)
        tok = self.headers.get("X-QL-Token") or (q.get("t") or [""])[0]
        return secrets.compare_digest(str(tok), str(_STATE["token"]))

    def do_GET(self):
        path = urlparse(self.path).path
        if path in ("/", "/index.html"):
            if not self._auth():
                return self._send(403, "forbidden", "text/plain")
            page = (WEB / "index.html").read_text(encoding="utf-8")
            try:
                theme = _STATE["session"].get_settings().get("theme", "auto")
            except Exception:
                theme = "auto"
            return self._send(200, page.replace('<html lang="en">', f'<html lang="en" data-theme="{theme}">', 1), "text/html")
        if path == "/api/file":                                  # an attachment (images are shown inline in the page)
            if not self._auth():
                return self._send(403, "forbidden", "text/plain")
            try:
                info = _STATE["session"].notes.att_info(int((parse_qs(urlparse(self.path).query).get("id") or ["0"])[0]))
                data = Path(info["path"]).read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", info["mime"])
                self.send_header("Content-Length", str(len(data)))
                self.send_header("X-Content-Type-Options", "nosniff")
                self.send_header("Content-Security-Policy", "sandbox")
                self.end_headers()
                self.wfile.write(data)
                return
            except Exception as exc:
                return self._send(404, str(exc), "text/plain")
        return self._send(404, "not found", "text/plain")

    def do_POST(self):
        if not self._auth():
            return self._send(403, '{"error":"forbidden"}')
        u = urlparse(self.path)
        try:
            if u.path == "/api/upload":                      # raw file body -> uploads folder
                name = os.path.basename((parse_qs(u.query).get("name") or ["upload.db"])[0]) or "upload.db"
                dest = _STATE["uploads"] / name
                left = int(self.headers.get("Content-Length", "0"))
                with open(dest, "wb") as fh:
                    while left > 0:
                        chunk = self.rfile.read(min(1 << 20, left))
                        if not chunk:
                            break
                        fh.write(chunk)
                        left -= len(chunk)
                return self._send(200, json.dumps({"saved": str(dest), "bytes": dest.stat().st_size}))
            if u.path == "/api/attach":                      # raw file body -> comment attachment of an alert / event
                q = parse_qs(u.query)
                left = int(self.headers.get("Content-Length", "0"))
                if left > 25 * 1024 * 1024:
                    return self._send(413, '{"error":"file is over 25 MB"}')
                tmp = _STATE["uploads"] / ("att_" + secrets.token_hex(6))
                with open(tmp, "wb") as fh:
                    while left > 0:
                        chunk = self.rfile.read(min(1 << 20, left))
                        if not chunk:
                            break
                        fh.write(chunk)
                        left -= len(chunk)
                try:
                    att = _STATE["session"].notes.add_file((q.get("kind") or [""])[0], int((q.get("ref") or ["0"])[0]),
                                                           (q.get("name") or ["file"])[0], (q.get("mime") or [""])[0], tmp)
                finally:
                    try:
                        os.remove(tmp)
                    except OSError:
                        pass
                return self._send(200, json.dumps({"att_id": att}))
            n = int(self.headers.get("Content-Length", "0") or 0)
            args = json.loads(self.rfile.read(n) or b"{}") if n else {}
            s = _STATE["session"]
            if u.path == "/api/import":                      # import everything in uploads/ then clear it
                files = sorted(str(p) for p in _STATE["uploads"].glob("*") if p.is_file())
                try:
                    res = s.import_databases(files)
                finally:
                    for f in files:
                        try:
                            os.remove(f)
                        except OSError:
                            pass
                return self._send(200, json.dumps(res, default=str))
            name = u.path.removeprefix("/api/")
            if name not in API:
                return self._send(404, '{"error":"unknown call"}')
            meth, allowed = API[name]
            kw = {k: v for k, v in args.items() if k in allowed}
            return self._send(200, json.dumps(getattr(s, meth)(**kw), default=str))
        except Exception as exc:
            traceback.print_exc()
            return self._send(500, json.dumps({"error": f"{type(exc).__name__}: {exc}"}))


def start(home, port=0, session=None):
    """Start backend + server. Returns (port, token). Safe to call once per process."""
    if _STATE["server"] is not None:
        return _STATE["server"].server_address[1], _STATE["token"]
    fresh = session is None
    s = session or Session(home)
    _STATE.update(session=s, token=secrets.token_urlsafe(24), uploads=Path(home) / "imports")
    _STATE["uploads"].mkdir(parents=True, exist_ok=True)
    srv = ThreadingHTTPServer(("127.0.0.1", int(port)), Handler)
    _STATE["server"] = srv
    threading.Thread(target=srv.serve_forever, name="ql-http", daemon=True).start()
    if fresh:                                   # new process: pick up live matching if Android had restarted us
        try:
            s.resume_live()
        except Exception as exc:
            s.log("WARN", f"resume failed: {exc}")
    return srv.server_address[1], _STATE["token"]


def start_android(home, shared=None):
    """Entry point used by the Android shell: `shared` is the visible Android/data/<pkg>/files/QuantLens folder."""
    if shared:
        os.environ["QUANTLENS_SHARED"] = str(shared)
    return start(home)


def pop_notifications():
    s = _STATE["session"]
    return json.dumps(s.pop_notifications() if s else [])


def live_running():
    s = _STATE["session"]
    return bool(s and s._live.get("running"))


def stop():
    s = _STATE["session"]
    if s:
        s.shutdown()


if __name__ == "__main__":
    home = sys.argv[1] if len(sys.argv) > 1 else str(Path.home() / "QuantLensHome")
    p, t = start(home, int(sys.argv[2]) if len(sys.argv) > 2 else 8765)
    print(f"Open: http://127.0.0.1:{p}/?t={t}")
    threading.Event().wait()
