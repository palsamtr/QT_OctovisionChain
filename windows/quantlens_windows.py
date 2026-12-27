"""QuantLens for Windows: same engine and screens as the phone app, plus popup and TradingView switching."""
import ctypes, json, os, queue, shutil, subprocess, sys, threading, time, webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "app" / "src" / "main" / "python"))
from ql_android import phone_link, server  # noqa: E402
from ql_android.tv import chart_symbols  # noqa: E402

LATEST = {}  # newest chart request, read by the browser add-on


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
    from tkinter import filedialog
    from app_paths import ensure_std_streams
    ensure_std_streams()  # a windowed exe has no console to print to
    home = Path(os.environ.get("LOCALAPPDATA", Path.home())) / "QuantLens"
    port, token = server.start(home)
    url = f"http://127.0.0.1:{port}/?t={token}"
    bridge = ThreadingHTTPServer(("127.0.0.1", 8765), Bridge)
    threading.Thread(target=bridge.serve_forever, daemon=True).start()

    root = tk.Tk()
    root.title("QuantLens running")
    from_phone = queue.Queue()
    link = phone_link.receive(home, from_phone.put)
    tk.Label(root, text="Phone code (send to your phone, keep it private):").pack(padx=20, pady=(10, 0))
    box = tk.Entry(root, width=60, justify="center")
    box.insert(0, link)
    box.config(state="readonly")
    box.pack()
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
        if server._STATE["session"].get_settings().get("notify_sound", True) and not play_tone():
            w.bell()

    def send_chart(n):
        pair = chart_symbols(n)
        if pair:
            LATEST.update(id=time.time(), left=pair[0], right=pair[1])
        return pair

    def tv_button(**signal):                       # the TV button switches both panes
        return {"sent": bool(send_chart(signal))}

    server._STATE["session"].tv = tv_button

    asks = queue.Queue()                           # dialogs must run on the window's own thread

    def on_ui(fn):
        done, out = threading.Event(), {}
        asks.put((fn, done, out))
        done.wait()
        return out.get("value")

    def ask(dialog, **options):
        root.attributes("-topmost", True)
        try:
            return dialog(parent=root, **options) or None
        finally:
            root.attributes("-topmost", False)

    def pick_folder():
        folder = on_ui(lambda: ask(filedialog.askdirectory, title="QuantLens: choose folder"))
        return {"available": True, "folder": folder}

    def serve_dialogs():
        try:
            if not asks.empty():
                fn, done, out = asks.get()
                try:
                    out["value"] = fn()
                finally:
                    done.set()
        finally:
            root.after(200, serve_dialogs)

    def tone_file():
        return next(iter(home.glob("pc_tone.*")), None)

    def mci(command):                               # Windows' built-in player: WAV and MP3
        return ctypes.windll.winmm.mciSendStringW(command, None, 0, None)

    def play_tone():
        f = tone_file()
        if not f:
            return False
        mci("close qltone")
        if mci(f'open "{f}" type mpegvideo alias qltone') or mci("play qltone"):
            return False
        seconds = float(server._STATE["session"].get_settings().get("tone_max_seconds", 10))
        root.after(int(seconds * 1000), lambda: mci("close qltone"))
        return True

    def pc_tone(action=None):
        if action == "play":
            return {"message": "" if on_ui(play_tone) else "No tone chosen, or the file cannot be played."}
        path = None
        if action == "pick":
            path = on_ui(lambda: ask(filedialog.askopenfilename, title="QuantLens: choose tone",
                                     filetypes=[("Sound files", "*.wav *.mp3")]))
            if not path:
                return {"message": "Cancelled."}
        on_ui(lambda: mci("close qltone"))
        for old in home.glob("pc_tone.*"):
            old.unlink()
        name = ""
        if path:
            name = Path(path).name
            shutil.copyfile(path, home / ("pc_tone" + Path(path).suffix.lower()))
        server._STATE["session"].set_settings({"tone_name": name})
        return {"name": name, "message": "Tone saved: " + name if name else "Tone removed."}

    server._STATE["session"].pc_tone = pc_tone
    server._STATE["session"].pick_folder = pick_folder

    def handle(n):
        send_chart(n)
        popup(n)

    def poll():
        try:
            while not from_phone.empty():
                handle(from_phone.get())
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
    serve_dialogs()
    root.mainloop()


if __name__ == "__main__":
    main()
