"""QuantLens for Windows: same engine and screens as the phone app, plus popup and TradingView switching."""
import json, os, shutil, subprocess, sys, threading, time, webbrowser
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "app" / "src" / "main" / "python"))
from ql_android import server  # noqa: E402

LATEST = {}  # newest chart request, read by the browser add-on


def chart_symbols(n):
    """(signal symbol, opposite symbol) for TradingView, e.g. NSE:NIFTY261229C25550. None if data is missing."""
    side = str(n.get("side") or "").upper()
    inst = str(n.get("instrument") or "").upper().replace(" ", "")
    exp = None
    for fmt in ("%Y-%m-%d", "%d-%b-%Y", "%d-%m-%Y", "%d %b %Y"):
        try:
            exp = datetime.strptime(str(n.get("expiry")).strip()[:11].strip(), fmt)
            break
        except ValueError:
            pass
    try:
        strike = f"{float(n.get('strike')):g}"
    except (TypeError, ValueError):
        return None
    if side not in ("CE", "PE") or not inst or not exp:
        return None
    base = f"{'BSE' if inst in ('SENSEX', 'BANKEX') else 'NSE'}:{inst}{exp:%y%m%d}"
    cp = ("C", "P") if side == "CE" else ("P", "C")
    return base + cp[0] + strike, base + cp[1] + strike


class Bridge(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        body = json.dumps(LATEST).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)


def open_window(url):
    """Own app window (no tabs or address bar) using Edge or Chrome; otherwise the default browser."""
    for base in (os.environ.get("ProgramFiles(x86)"), os.environ.get("ProgramFiles"), os.environ.get("LOCALAPPDATA")):
        for rel in (r"Microsoft\Edge\Application\msedge.exe", r"Google\Chrome\Application\chrome.exe"):
            if base and os.path.exists(os.path.join(base, rel)):
                return subprocess.Popen([os.path.join(base, rel), "--app=" + url])
    if not shutil.which("msedge"):
        webbrowser.open(url)


def main():
    import tkinter as tk
    home = Path(os.environ.get("LOCALAPPDATA", Path.home())) / "QuantLens"
    port, token = server.start(home)
    url = f"http://127.0.0.1:{port}/?t={token}"
    bridge = ThreadingHTTPServer(("127.0.0.1", 8765), Bridge)
    threading.Thread(target=bridge.serve_forever, daemon=True).start()

    root = tk.Tk()
    root.title("QuantLens running")
    tk.Label(root, text="Keep this window open (minimise it) to receive signals.", padx=20, pady=10).pack()
    tk.Button(root, text="Open QuantLens", command=lambda: open_window(url)).pack(pady=(0, 10))

    def popup(n):
        w = tk.Toplevel(root)
        w.title("QuantLens signal")
        w.attributes("-topmost", True)
        side = str(n.get("side") or "").upper()
        color = {"CE": "#1b823c", "PE": "#c62828"}.get(side, "#424242")
        tk.Label(w, text=n.get("title", ""), bg=color, fg="white", font=("Segoe UI", 16, "bold"),
                 wraplength=460, padx=10, pady=10).pack(fill="x")
        box = tk.Text(w, width=52, height=22, wrap="word", font=("Segoe UI", 10))
        box.insert("1.0", n.get("detail") or n.get("body", ""))
        box.config(state="disabled")
        box.pack(fill="both", expand=True)
        tk.Button(w, text="Close", command=w.destroy).pack(pady=6)
        w.bell()

    def handle(n):
        pair = chart_symbols(n)
        if pair:
            LATEST.update(id=time.time(), left=pair[0], right=pair[1])
        popup(n)

    def poll():
        try:
            for n in server._STATE["session"].pop_notifications():
                handle(n)
        finally:
            root.after(1000, poll)

    if "--test" in sys.argv:  # demo signal, to check the popup and the chart switching
        root.after(8000, lambda: handle({"title": "TEST: NIFTY 25550 CE", "detail": "Demo data only.",
                                         "instrument": "NIFTY", "side": "CE", "strike": 25550,
                                         "expiry": "2026-12-29"}))
    open_window(url)
    poll()
    root.mainloop()


if __name__ == "__main__":
    main()
