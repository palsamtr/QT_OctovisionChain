"""QuantLens for Windows: same engine and screens as the phone app, plus popup and TradingView switching."""
import ctypes, json, os, queue, shutil, subprocess, sys, threading, time, webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "app" / "src" / "main" / "python"))
from ql_android import phone_link, server  # noqa: E402
from ql_android.tv import chart_symbols  # noqa: E402
from orders import Orders, PracticeBroker, number  # noqa: E402
from trade import Trade  # noqa: E402
from pin import Pin  # noqa: E402
import health  # noqa: E402
import export_data  # noqa: E402
import tg  # noqa: E402
import watchlist  # noqa: E402
from dhan import DhanBroker, max_quantity  # noqa: E402

LATEST = {}  # newest chart request, read by the browser add-on
STATUS = {}  # what the Live Desk status bar shows
FETCHED = {"at": 0}  # when a chart last asked for the signal
COMMANDS = queue.Queue()  # actions from the desk's Controls tab
PANEL_TOKEN = {"t": None}
NOTICES, PENDING = [], {}  # latest signals and the BUY waiting for you
ACCOUNT = {}  # funds, positions and orders from Dhan
MOBILE = []  # signals received from the phone, newest first
WATCH = []  # unique scripts per date, from PC and phone signals
TOGGLES = queue.Queue()  # chart lock switch pressed in the Live Desk
READINGS = queue.Queue()  # BUY values sent back by the browser add-on


class Bridge(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_POST(self):
        if self.path == "/cmd":                     # only the desk knows the token
            if self.headers.get("X-QL-Token") != PANEL_TOKEN["t"]:
                return self.send_error(403)
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)))
            done, out = threading.Event(), {}
            COMMANDS.put((body.get("name"), body.get("args") or {}, done, out))
            done.wait(30)
            data = json.dumps(out or {"error": "QuantLens did not answer."}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            return self.wfile.write(data)
        # only the browser add-on may report BUY; web pages cannot fake this Origin
        origin = self.headers.get("Origin", "")
        size = int(self.headers.get("Content-Length") or 0)
        if self.path in ("/lock", "/show") and origin.startswith(("chrome-extension://", "moz-extension://")):
            TOGGLES.put(self.path)
            self.send_response(204)
            return self.end_headers()
        if self.path != "/buy" or not origin.startswith(("chrome-extension://", "moz-extension://")) or size > 4096:
            return self.send_error(403)
        try:
            READINGS.put([{"symbol": str(r["symbol"]), "buy": float(r["buy"]), "price": float(r["price"]),
                           "sl": float(r["sl"]), "sell": float(r.get("sell") or 0), "test": float(r.get("test") or 0), "clock": float(r.get("clock") or 0),
                           "last": float(r.get("last") or 0)} for r in json.loads(self.rfile.read(size))])
        except (ValueError, TypeError, KeyError):
            return self.send_error(400)
        self.send_response(204)
        self.end_headers()

    def do_GET(self):
        if self.path == "/panel":
            page = (Path(getattr(sys, "_MEIPASS", Path(__file__).parent)) / "panel.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            return self.wfile.write(page)
        if self.path == "/signal":
            FETCHED["at"] = time.time()
        body = json.dumps(STATUS if self.path == "/status" else MOBILE if self.path == "/mobile" else WATCH if self.path == "/watch" else ACCOUNT if self.path == "/account" else LATEST).encode()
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
    if "--desk" in sys.argv:                       # the Live Desk runs as its own process
        from live_desk import run
        return run()
    home = Path(os.environ.get("LOCALAPPDATA", Path.home())) / "QuantLens"
    port, token = server.start(home)
    url = f"http://127.0.0.1:{port}/?t={token}"
    bridge = ThreadingHTTPServer(("127.0.0.1", 8765), Bridge)
    threading.Thread(target=bridge.serve_forever, daemon=True).start()

    PANEL_TOKEN["t"] = str(token)
    root = tk.Tk()
    root.title("QuantLens running")
    from_phone = queue.Queue()
    link = phone_link.receive(home, from_phone.put)
    tk.Label(root, text="Phone code (send to your phone, keep it private):").pack(padx=20, pady=(10, 0))
    box = tk.Entry(root, width=60, justify="center")
    box.insert(0, link)
    box.config(state="readonly")
    box.pack()
    tk.Label(root, text="Keep this window open (minimise it) to receive signals.", padx=20, pady=2).pack()
    tk.Button(root, text="Open QuantLens", command=lambda: open_window(url)).pack(pady=(0, 10))

    signal_window = {}

    def popup(n):
        """One window for all signals: newest on top, earlier ones stay below it."""
        NOTICES.insert(0, {"time": time.strftime("%H:%M"), "title": str(n.get("title", "")),
                           "detail": str(n.get("detail") or n.get("body", ""))})
        del NOTICES[5:]
        if desk_running():                          # shown in the desk instead
            if server._STATE["session"].get_settings().get("notify_sound", True) and not play_tone():
                root.bell()
            return
        w = signal_window.get("w")
        if not (w and w.winfo_exists()):
            w = tk.Toplevel(root)
            w.attributes("-topmost", True)
            head = tk.Label(w, fg="white", font=("Segoe UI", 16, "bold"), wraplength=460, padx=10, pady=10)
            head.pack(fill="x")
            box = tk.Text(w, width=52, height=22, wrap="word", font=("Segoe UI", 10))
            box.pack(fill="both", expand=True)
            tk.Button(w, text="Close", command=w.destroy).pack(pady=6)
            signal_window.update(w=w, head=head, box=box, count=0)
        head, box = signal_window["head"], signal_window["box"]
        signal_window["count"] += 1
        side = str(n.get("side") or "").upper()
        head.config(text=n.get("title", ""), bg={"CE": "#1b823c", "PE": "#c62828"}.get(side, "#424242"))
        box.config(state="normal")
        box.insert("1.0", f"{time.strftime('%H:%M:%S')}  {n.get('title', '')}\n{n.get('detail') or n.get('body', '')}\n\n"
                          + "-" * 40 + "\n")
        box.delete("600.0", "end")
        box.see("1.0")
        box.config(state="disabled")
        w.title(f"QuantLens signals ({signal_window['count']})")
        w.deiconify()
        w.lift()
        if server._STATE["session"].get_settings().get("notify_sound", True) and not play_tone():
            w.bell()

    def send_chart(n):
        pair = chart_symbols(n)
        if pair:
            LATEST.update(id=time.time(), left=pair[0], right=pair[1])
            threading.Thread(target=warm_lots, args=(pair,), daemon=True).start()
        return pair

    def warm_lots(pair):
        for symbol in pair:
            try:
                DhanBroker("", "", home).contract(symbol)
            except Exception:
                pass                                # shown later, if this strike is bought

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
        root.deiconify()                            # a picker owned by a minimised window stays hidden
        root.attributes("-topmost", True)
        try:
            return dialog(parent=root, **options) or None
        finally:
            root.attributes("-topmost", False)
            if desk_running():
                root.withdraw()                     # back to one window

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
        rotation["at"] = time.time()            # a new signal gets its full turn
        # A tap on the phone's PC button always switches. Only automatic alerts are held, and only for real money.
        tapped = str(n.get("title") or "").startswith("Sent from phone")
        if not tapped:
            messenger.signal(n)
        if not tapped and locked():
            alarm("Chart locked: your broker shows an open trade.")
        elif not send_chart(n):
            alarm("Chart not switched: this signal has no strike, side or expiry.")
        elif time.time() - FETCHED["at"] > 5:
            alarm("No chart is connected. Open Live Desk, or refresh the TradingView tab in Chrome.")
        popup(n)

    orders, windows = Orders(home), {}
    messenger = tg.Telegram(home, lambda text: server._STATE["session"].log("WARN", text))
    watching = tk.BooleanVar(value=True)
    tk.Checkbutton(root, text="Watch for BUY", variable=watching).pack()
    status = tk.Label(root, text="BUY watcher: waiting for TradingView", padx=20)
    status.pack()

    phone_signals = {}                          # symbol -> day it arrived from the phone
    seen_file = home / "phone_signals.json"
    try:
        phone_signals.update(json.loads(seen_file.read_text()))
    except (OSError, ValueError):
        pass

    def listed(symbol):
        """Is this strike in today's signals (Signals tab on this PC, or alerts sent by the phone)?"""
        today = time.strftime("%Y-%m-%d")
        if phone_signals.get(symbol) == today:
            return True
        try:
            rows = server._STATE["session"].signals(date_from=today, date_to=today, limit=500)["rows"]
        except Exception as exc:
            print("Signal list not readable:", exc)
            return False
        return any((chart_symbols(r) or [None])[0] == symbol for r in rows)

    mode = tk.Label(root, text="Orders: PRACTICE")
    mode.pack()

    def apply_dhan(client, token, live):
        if live and client and token:
            orders.broker = DhanBroker(client, token, home)        # kept in memory only
            threading.Thread(target=orders.broker.master, daemon=True).start()
            mode.config(text="Orders: REAL, through Dhan", fg="red")
        else:
            orders.broker = PracticeBroker()
            mode.config(text="Orders: PRACTICE", fg="black")
        checks["viewer"] = DhanBroker(client, token, home) if client and token else None
        auto_off("order mode changed")              # never carry Auto into another mode
        PENDING.clear()
        for symbol in list(windows):                # old popups show the old mode
            close_offer(symbol)

    def dhan_setup():
        w = tk.Toplevel(root)
        w.title("Dhan")
        fields = []
        for label, hide in (("Dhan client ID", ""), ("Access token (new every day)", "*")):
            tk.Label(w, text=label).pack(padx=20)
            e = tk.Entry(w, width=40, show=hide)
            e.pack(padx=20)
            fields.append(e)
        live = tk.BooleanVar(value=False)
        tk.Checkbutton(w, text="Send REAL orders to Dhan", variable=live).pack(pady=6)

        def save():
            apply_dhan(fields[0].get().strip(), fields[1].get().strip(), live.get())
            w.destroy()

        tk.Button(w, text="Apply", command=save).pack(pady=8)

    tk.Button(root, text="Dhan setup", command=dhan_setup).pack(pady=(0, 8))

    def alarm(text):
        print(text)
        alarm_label.config(text=time.strftime("%H:%M ") + text)
        if not desk_running():
            root.deiconify()
            root.lift()
        root.bell()

    trade_label = tk.Label(root, padx=20)
    trade_label.pack()
    alarm_label = tk.Label(root, fg="red", wraplength=380)
    alarm_label.pack()
    trade = Trade(home, orders, alarm)
    lock_button = tk.Button(root, width=30)
    lock_button.pack(pady=4)

    def show_lock():
        on = orders.cfg.get("chart_lock", True)
        lock_button.config(text=f"Chart lock on open trades: {'ON' if on else 'OFF'}", fg="red" if on else "black")

    def toggle_lock():
        orders.cfg["chart_lock"] = not orders.cfg.get("chart_lock", True)
        orders.save()
        show_lock()

    lock_button.config(command=toggle_lock)
    show_lock()

    def locked():
        """Lock on, and the broker confirms an open trade (its positions, or our filled order)."""
        if not (orders.cfg.get("chart_lock", True) and orders.broker.live):
            return False
        ours = bool(trade.t and trade.t["live"] and trade.t["state"] in ("OPEN", "EXITING"))
        return ours or bool(checks.get("positions"))
    tk.Button(root, text="EXIT trade now", command=lambda: trade.exit("button")).pack()

    def clear_trade():
        if trade.t and trade.t["state"] == "MANUAL":
            trade.clear()
            alarm_label.config(text="")

    tk.Button(root, text="Clear (after checking Dhan)", command=clear_trade).pack()
    seen = {"reading": 0, "step": 0}

    def tick_trade(readings=()):
        try:
            if readings or time.time() - seen["step"] >= 2:
                seen["step"] = time.time()
                trade.step(readings)
        except Exception as exc:                # network trouble: keep state and try again
            alarm_label.config(text=f"Cannot check the order: {exc}")
        stale = trade.t and time.time() - seen["reading"] > 15
        waiting = trade.t and trade.t["live"] != orders.broker.live
        trade_label.config(text=trade.text() + ("\nChart not being read: script exits will be missed" if stale else "")
                           + ("\nApply Dhan setup to manage this REAL trade" if waiting and trade.t["live"] else ""))

    contracts = DhanBroker("", "", home)        # public instrument list, for lot sizes; no login needed

    def fetch_list():
        try:
            contracts.master()
        except Exception as exc:
            print("Lot sizes not available yet:", exc)

    threading.Thread(target=fetch_list, daemon=True).start()
    tk.Label(root, text="Trade capital (rupees):").pack()
    capital = tk.Entry(root, width=14, justify="center")
    capital.insert(0, f"{orders.cfg['trade_capital']:.0f}")
    capital.pack()

    tk.Label(root, text="Max loss per trade (0 = no limit):").pack()
    max_loss = tk.Entry(root, width=14, justify="center")
    max_loss.insert(0, f"{orders.cfg['max_loss_per_trade']:.0f}")
    max_loss.pack()
    tk.Label(root, text="Rotate chart through today's signals, seconds (0 = off):").pack()
    every = tk.Entry(root, width=14, justify="center")
    every.insert(0, f"{orders.cfg.get('rotate_seconds', 0):.0f}")
    every.pack()
    row = tk.Frame(root)
    row.pack()
    tk.Label(row, text="Daily loss limit (0 = none)").grid(row=0, column=0, padx=4)
    tk.Label(row, text="Orders per day (0 = none)").grid(row=0, column=1, padx=4)
    daily_box = tk.Entry(row, width=14, justify="center")
    daily_box.insert(0, f"{orders.cfg['max_daily_loss']:.0f}")
    daily_box.grid(row=1, column=0)
    count_box = tk.Entry(row, width=14, justify="center")
    count_box.insert(0, f"{orders.cfg['max_orders_per_day']}")
    count_box.grid(row=1, column=1)

    def save_capital():
        try:
            money = [max(0.0, number(e.get() or 0, "the limit")) for e in (capital, max_loss, every, daily_box, count_box)]
            orders.cfg["trade_capital"], orders.cfg["max_loss_per_trade"], orders.cfg["rotate_seconds"], orders.cfg["max_daily_loss"], orders.cfg["max_orders_per_day"] = money
            orders.cfg["max_orders_per_day"] = int(orders.cfg["max_orders_per_day"])
            orders.save()
            saved.config(text="Save (saved)")
        except ValueError:
            saved.config(text="Save (enter numbers only)")

    saved = tk.Button(root, text="Save", command=save_capital)
    saved.pack()

    pins = Pin(home)

    def form(title, rows, button, action):
        w = tk.Toplevel(root)
        w.title(title)
        w.attributes("-topmost", True)
        fields = {}
        for key, label, value in rows:
            tk.Label(w, text=label).pack(padx=30)
            e = tk.Entry(w, justify="center", width=36, show="*" if "pin" in key or key == "old" else "")
            e.insert(0, value)
            e.pack(padx=30)
            fields[key] = e
        market = tk.BooleanVar(value=False)
        if any(row[0] == "price" for row in rows):
            tk.Checkbutton(w, text="Market order (price is then only approximate)", variable=market).pack()
        msg = tk.Label(w, wraplength=320)
        msg.pack(pady=4)

        def go():
            try:
                msg.config(text=action(dict({k: e.get().strip() for k, e in fields.items()}, market=market.get())))
            except Exception as exc:
                msg.config(text=str(exc))
            for k, e in fields.items():
                if "pin" in k or k == "old":
                    e.delete(0, "end")          # the PIN is asked again every time

        tk.Button(w, text=button, command=go, width=20).pack(pady=(0, 10))

    def manual_buy(v, source):
        """A test or manual BUY. Same limits and log as a script BUY; the PIN is already checked."""
        pair = chart_symbols(v)
        price, sl = number(v.get("price"), "the limit price"), number(v.get("sl"), "the stop loss")
        lots = int(number(v.get("lots"), "the number of lots"))
        if not pair or not 0 < sl < price or lots < 1:
            raise ValueError("Check strike, expiry, price, stop loss and lots.")
        symbol = pair[0]
        qty = lots * contracts.contract(symbol)[2]
        orders.open[symbol] = {"symbol": symbol, "price": price, "sl": sl, "buy": -time.time()}
        try:
            result = orders.place(symbol, qty, price, bool(v.get("market")))
        finally:
            orders.open.pop(symbol, None)
        alarm(f"{source} BUY {symbol} x {qty}: {result}")
        return result

    def phone_buy(note):
        try:
            manual_buy(pins.open_phone_order(note["order"], note.get("mac")), "Phone")
        except Exception as exc:
            alarm(f"Phone BUY refused: {exc}")
            with open(home / "refused_orders.log", "a") as f:
                f.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')} phone: {exc}\n")

    def test_buy():
        def go(v):
            pins.check(v["pin"])
            return manual_buy(v, "PC")

        form("Test BUY", [("instrument", "Instrument", "NIFTY"), ("strike", "Strike", ""), ("side", "CE or PE", "CE"),
                          ("expiry", "Expiry YYYY-MM-DD", ""), ("price", "Limit price", ""), ("sl", "Stop loss", ""),
                          ("lots", "Lots", "1"), ("pin", "4-digit PIN", "")], "Execute BUY", go)

    def set_pin():
        def go(v):
            if v["pin"] != v["pin2"]:
                raise ValueError("The two new PINs differ.")
            pins.set(v["pin"], v.get("old", ""))
            return "PIN saved."

        rows = [("old", "Current PIN", "")] if pins.is_set() else []
        form("Set PIN", rows + [("pin", "New 4-digit PIN", ""), ("pin2", "Repeat it", "")], "Save", go)

    desk = {}

    def open_desk():
        if desk.get("process") and desk["process"].poll() is None:
            return alarm("Live Desk is already open.")
        import importlib.util
        if not getattr(sys, "frozen", False) and not importlib.util.find_spec("PyQt6.QtWebEngineWidgets"):
            return alarm("Live Desk needs PyQt6-WebEngine. Start QuantLens with start.bat to install it.")
        command = [sys.executable, "--desk"] if getattr(sys, "frozen", False) else [sys.executable, __file__, "--desk"]
        desk["process"] = subprocess.Popen(command, env=dict(os.environ, QL_PORT=str(port), QL_TOKEN=str(token),
                                                              PYINSTALLER_RESET_ENVIRONMENT="1"))

    tk.Button(root, text="Open Live Desk", command=open_desk, width=20).pack(pady=4)
    tools = tk.Frame(root)                          # side by side, so the window fits a laptop screen
    tools.pack(pady=2)
    tk.Button(tools, text="Test BUY", command=test_buy).pack(side="left", padx=4)
    tk.Button(tools, text="Set PIN", command=set_pin).pack(side="left", padx=4)
    tk.Label(root, text="Order key (type into the phone, keep private):").pack()
    key_box = tk.Entry(root, width=36, justify="center")
    key_box.insert(0, pins.order_key)
    key_box.config(state="readonly")
    key_box.pack()

    auto = {"on": False}                            # never saved: off after every restart
    auto_button = tk.Button(root, text="AUTO: OFF", width=20)
    auto_button.pack(pady=4)

    def auto_off(why=""):
        if auto["on"]:
            auto["on"] = False
            auto_button.config(text="AUTO: OFF", fg="black")
            alarm("Auto switched off: " + why)

    def auto_start():
        if not orders.cfg["trade_capital"]:
            raise ValueError("Save a trade capital first.")
        auto["on"] = True
        auto_button.config(text=f"AUTO: ON ({'REAL' if orders.broker.live else 'practice'})", fg="red")

    def auto_toggle():
        if auto["on"]:
            return auto_off("button")
        if no_pin.get():                            # ticked: orders go straight out, no PIN
            try:
                auto_start()
            except ValueError as exc:
                alarm(str(exc))
            return

        def go(v):
            pins.check(v["pin"])
            auto_start()
            return "Auto is on. You can close this window."

        form("Switch Auto on", [("pin", "4-digit PIN", "")], "Switch on", go)

    def remember_no_pin():
        orders.cfg["auto_no_pin"] = no_pin.get()
        orders.save()

    no_pin = tk.BooleanVar(value=bool(orders.cfg.get("auto_no_pin")))
    tk.Checkbutton(root, text="Confirmed: Auto places orders directly, no PIN", variable=no_pin,
                   command=remember_no_pin).pack()

    def telegram_setup():
        w = tk.Toplevel(root)
        w.title("Telegram")
        boxes = {}
        for key, title in (("token", "Bot token (from @BotFather)"), ("chat", "Chat ID or @channel"),
                           ("signal", "Watchlist message"), ("buy", "BUY call message")):
            tk.Label(w, text=title).pack(padx=20)
            if key in ("token", "chat"):
                e = tk.Entry(w, width=52, show="*" if key == "token" else "")
                e.insert(0, messenger.cfg[key])
            else:
                e = tk.Text(w, width=52, height=4)
                e.insert("1.0", messenger.cfg[key])
            e.pack(padx=20)
            boxes[key] = e
        tk.Label(w, text="You can use: " + tg.FIELDS, wraplength=400).pack()
        on = tk.BooleanVar(value=messenger.cfg["on"])
        tk.Checkbutton(w, text="Send messages", variable=on).pack()
        msg = tk.Label(w, wraplength=400)

        def save():
            values = {k: (e.get("1.0", "end-1c") if isinstance(e, tk.Text) else e.get()).strip() for k, e in boxes.items()}
            messenger.cfg.update(values, on=on.get())
            messenger.save()
            msg.config(text="Saved.")

        def test():
            save()
            try:
                messenger.post("QuantLens test message")
                msg.config(text="Sent. Check Telegram.")
            except RuntimeError as exc:
                msg.config(text=str(exc))

        tk.Button(w, text="Save", command=save, width=20).pack(pady=4)
        tk.Button(w, text="Send test", command=test).pack()
        msg.pack(pady=6)

    tk.Button(tools, text="Telegram", command=telegram_setup).pack(side="left", padx=4)

    auto_button.config(command=auto_toggle)

    def auto_buy(r):
        """A script BUY in Auto: limit order at the script's entry, sized by capital and max loss."""
        symbol, price = r["symbol"], r["price"]
        try:
            last, when = trade.last.get(symbol, (0, 0))
            if time.time() - when <= 10 and last <= r["sl"]:
                raise ValueError("Price is already at or below the stop loss.")
            lots, qty = max_quantity(orders.cfg["trade_capital"], price,
                                     contracts.lot(symbol) if r.get("test") else contracts.contract(symbol)[2],
                                     orders.cfg["max_loss_per_trade"], r["sl"])
            if not lots:
                raise ValueError("One lot is above your capital or max loss per trade.")
            alarm(f"AUTO BUY {symbol} x {qty} at {price:g}: {orders.place(symbol, qty, price)}")
        except Exception as exc:
            alarm(f"AUTO skipped {symbol}: {exc}")

    def auto_check():
        if not auto["on"]:
            return
        if trade.t and trade.t["state"] == "MANUAL":
            auto_off("an order needs checking in Dhan")
        elif orders.cfg["max_orders_per_day"] and orders.count_today() >= orders.cfg["max_orders_per_day"] and not trade.t:
            auto_off("daily order limit reached")
        elif orders.cfg["max_daily_loss"] and trade.today_pnl() <= -orders.cfg["max_daily_loss"]:
            auto_off("daily loss limit reached")
        elif orders.broker.live and time.strftime("%H:%M") >= orders.cfg["square_off"]:
            auto_off("square-off time")

    def close_offer(symbol):
        if PENDING.get("symbol") == symbol:
            PENDING.clear()
        if symbol in windows:
            windows.pop(symbol).destroy()

    def offer(r):
        symbol = r["symbol"]
        PENDING.clear()
        PENDING.update(r)
        if desk_running():
            if not play_tone():
                root.bell()
            return
        for old in list(windows):                   # only the newest BUY window
            close_offer(old)
        w = windows[symbol] = tk.Toplevel(root)
        w.title("QuantLens BUY")
        w.attributes("-topmost", True)
        tk.Label(w, text=f"BUY {symbol}\nStop loss {r['sl']:g} (not placed)", font=("Segoe UI", 14, "bold"),
                 padx=15, pady=10).pack()
        fields = []
        for label, value in (("Quantity (units, not lots)", ""), ("Limit price", f"{r['price']:g}")):
            tk.Label(w, text=label).pack()
            e = tk.Entry(w, justify="center")
            e.insert(0, value)
            e.pack()
            fields.append(e)
        market = tk.BooleanVar(value=False)

        def toggle():
            if market.get():                    # size and check against the newest chart price
                last, when = trade.last.get(symbol, (0, 0))
                if time.time() - when <= 10:
                    fields[1].delete(0, "end")
                    fields[1].insert(0, f"{last:g}")
                    calculate()

        tk.Checkbutton(w, text="Market order", variable=market, command=toggle).pack()
        msg = tk.Label(w, text=orders.broker.name, wraplength=320)
        msg.pack(pady=6)
        size = tk.Label(w, wraplength=320)
        size.pack()
        try:
            lot = contracts.contract(symbol)[2]
        except Exception as exc:
            lot = 0
            size.config(text=f"Lot size not found, enter quantity yourself: {exc}")

        def describe(event=None):
            try:
                qty, price = int(fields[0].get()), float(fields[1].get())
            except ValueError:
                return size.config(text="Enter quantity and price.")
            size.config(text=f"{qty // lot} lots x {lot} = {qty}\nCost {qty * price:,.0f}\n"
                             f"Loss at stop {qty * max(price - r['sl'], 0):,.0f} + slippage and charges")

        def calculate(event=None):
            if not lot:
                return
            try:
                price = float(fields[1].get())
            except ValueError:
                return
            lots, qty = max_quantity(orders.cfg["trade_capital"], price, lot,
                                     orders.cfg["max_loss_per_trade"], r["sl"])
            fields[0].delete(0, "end")
            fields[0].insert(0, str(qty))
            if lots:
                describe()
            else:
                size.config(text="Set a trade capital." if not orders.cfg["trade_capital"]
                            else f"One lot is above your capital or your max loss per trade.")

        fields[1].bind("<KeyRelease>", calculate)
        if lot:
            fields[0].bind("<KeyRelease>", describe)
        calculate()

        tk.Label(w, text="4-digit PIN").pack()
        pin_entry = tk.Entry(w, show="*", justify="center", width=8)
        pin_entry.pack()

        def buy():
            try:
                code = pin_entry.get()
                pin_entry.delete(0, "end")
                pins.check(code)
                msg.config(text=orders.place(symbol, fields[0].get(), fields[1].get(), market.get()))
                button.config(state="disabled")
            except Exception as exc:
                msg.config(text=str(exc))

        button = tk.Button(w, text="Buy", command=buy, width=20)
        button.pack()
        tk.Button(w, text="Close", command=w.destroy).pack(pady=6)
        if not play_tone():
            w.bell()

    def watch():
        while not READINGS.empty():
            readings = READINGS.get()
            if readings:
                seen["reading"] = time.time()
                seen["symbols"] = [r["symbol"].split(":")[-1] for r in readings]
            tick_trade(readings)
            status.config(text="BUY watcher: reading " + ", ".join(r["symbol"].split(":")[-1] for r in readings)
                          if readings else "BUY watcher: cannot read the BUY values")
            for event, data in orders.feed(readings, listed):
                if event == "offer" and not data.get("test"):     # replay tests never send calls
                    messenger.call(data)
                if event == "blocked":
                    alarm("Replay BUY not sent: REAL orders are on. Switch to practice to simulate.")
                elif event == "cancel":
                    close_offer(data)
                elif event == "conflict":
                    status.config(text="BUY on both panes: no order offered")
                    root.bell()
                elif watching.get():
                    auto_check()
                    auto_buy(data) if auto["on"] else offer(data)

    checks = {}
    health.start(home, orders, checks)
    health.watch_positions(orders, checks)
    health.watch_account(orders, checks)

    def update_status():
        age = time.time() - seen["reading"]
        STATUS.update(
            reading=seen.get("symbols", []) if age < 10 else [],
            pending=PENDING.get("buy"),
            lock=orders.cfg.get("chart_lock", True), locked=locked(), positions=checks.get("positions", []),
            watching=watching.get(), auto=auto["on"], real=orders.broker.live, pin=pins.is_set(),
            trade=trade.text() if trade.t else "", manual=bool(trade.t and trade.t["state"] == "MANUAL"),
            pnl=trade.today_pnl(), orders=orders.count_today(), max_orders=orders.cfg["max_orders_per_day"],
            capital=orders.cfg["trade_capital"], max_loss=orders.cfg["max_loss_per_trade"],
            daily=orders.cfg["max_daily_loss"], square_off=orders.cfg["square_off"],
            phone=seen.get("phone", ""), db=checks.get("db"), dhan=checks.get("dhan", ""),
            internet_link=time.time() - phone_link.STATE["internet"] < 100, wifi_link=phone_link.STATE["wifi"],
            alarm=alarm_label.cget("text"))

    mobile_file = home / "mobile_signals.json"
    try:
        MOBILE[:] = json.loads(mobile_file.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        pass

    def record_mobile(n):
        if not n.get("instrument"):                 # test messages carry no signal
            return
        body = str(n.get("body") or "")
        MOBILE.insert(0, {
            "at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "instrument": n.get("instrument"), "strike": n.get("strike"), "side": n.get("side"), "expiry": n.get("expiry"),
            "note": n.get("note") or (body.split("\n")[0][6:] if body.startswith("Note: ") else ""),
            "match": n.get("match") or "", "date": n.get("date") or time.strftime("%Y-%m-%d")})
        del MOBILE[5000:]                           # the watchlist shows all dates
        mobile_file.write_text(json.dumps(MOBILE), encoding="utf-8")

    rotation = {"at": time.time(), "last": None}

    def keep_watchlist():                           # off the window's thread: it reads every stored signal
        while True:
            try:
                WATCH[:] = watchlist.build(server._STATE["session"]._all_signals(), list(MOBILE))
            except Exception as exc:
                print("Watchlist:", exc)
            time.sleep(5)

    threading.Thread(target=keep_watchlist, daemon=True).start()

    def rotate():
        seconds = orders.cfg.get("rotate_seconds", 0)
        if (not seconds or time.time() - rotation["at"] < max(seconds, 5) or trade.t or locked()
                or PENDING or any(w.winfo_exists() for w in windows.values())):
            return
        rotation["at"] = time.time()
        row = watchlist.next_today(list(WATCH), rotation["last"])
        if row:
            rotation["last"] = row["symbol"]
            send_chart(row)

    def desk_running():
        return bool(desk.get("process")) and desk["process"].poll() is None

    limit_keys = ("trade_capital", "max_loss_per_trade", "max_daily_loss", "max_orders_per_day", "rotate_seconds")

    exporting = {"text": "", "busy": False}

    def run_export(broker, a):                      # off the window's thread: it downloads
        try:
            exporting["text"] = export_data.export(
                broker, a.get("instrument", ""), a.get("strike", ""), a.get("expiry", ""), a.get("start", ""),
                a.get("end", ""), a.get("interval", "1"), Path.home() / "Documents" / "QuantLens exports")
        except Exception as exc:
            exporting["text"] = f"Export failed: {exc}"
        exporting["busy"] = False

    def command(name, a):
        """One action from the Controls tab. Same checks as the buttons here."""
        if name == "state":
            pending = dict(PENDING) or None
            if pending:
                try:
                    pending["qty"] = max_quantity(orders.cfg["trade_capital"], pending["price"],
                                                  (contracts.lot if pending.get("test") else lambda s: contracts.contract(s)[2])(pending["symbol"]),
                                                  orders.cfg["max_loss_per_trade"], pending["sl"])[1]
                except Exception:
                    pending["qty"] = 0              # lot size unknown: type it
            return {"cfg": {k: orders.cfg.get(k, 0) for k in limit_keys + ("auto_no_pin", "one_tap")}, "auto": auto["on"],
                    "lock": orders.cfg.get("chart_lock", True), "watch": watching.get(), "real": orders.broker.live,
                    "trade": trade.text() if trade.t else "", "pending": pending, "notices": NOTICES,
                    "alarm": alarm_label.cget("text"), "export": exporting["text"], "code": link, "key": pins.order_key,
                    "telegram": {k: messenger.cfg[k] for k in ("chat", "signal", "buy", "on")}}
        if name == "limits":
            orders.cfg.update({k: max(0.0, number(a.get(k) or 0, k.replace("_", " "))) for k in limit_keys})
            orders.cfg["max_orders_per_day"] = int(orders.cfg["max_orders_per_day"])
            orders.save()
            return "Saved."
        if name == "auto":
            if auto["on"]:
                auto_off("button")
                return "Auto off."
            if not orders.cfg.get("auto_no_pin"):
                pins.check(a.get("pin", ""))
            auto_start()
            return "Auto on."
        if name == "nopin":
            orders.cfg["auto_no_pin"] = bool(a.get("on"))
            orders.save()
            return "Saved."
        if name == "export":
            broker = checks.get("viewer") or (orders.broker if orders.broker.live else None)
            if not broker:
                raise ValueError("Enter your Client ID and token in Dhan setup first.")
            if exporting["busy"]:
                raise ValueError("An export is already running.")
            exporting.update(busy=True, text="Downloading from Dhan...")
            threading.Thread(target=run_export, args=(broker, dict(a)), daemon=True).start()
            return "Export started."
        if name == "onetap":                        # switching it on needs the PIN once
            if a.get("on"):
                pins.check(a.get("pin", ""))
            orders.cfg["one_tap"] = bool(a.get("on"))
            orders.save()
            return "One-tap BUY is on." if a.get("on") else "One-tap BUY is off."
        if name == "lock":
            toggle_lock()
        elif name == "watch":
            watching.set(not watching.get())
        elif name == "exit":
            trade.exit("button")
            return "Exit requested. Check the trade line."
        elif name == "clear":
            clear_trade()
        elif name == "dhan":
            apply_dhan(str(a.get("client", "")).strip(), str(a.get("token", "")).strip(), bool(a.get("live")))
            return "REAL orders on." if orders.broker.live else "Practice mode."
        elif name == "pin":
            pins.set(a.get("new", ""), a.get("old", ""))
            return "PIN saved."
        elif name == "testbuy":
            pins.check(a.get("pin", ""))
            return manual_buy(a, "PC")
        elif name == "telegram":
            messenger.cfg.update({k: str(a.get(k, "")).strip() for k in ("chat", "signal", "buy")}, on=bool(a.get("on")))
            if str(a.get("token", "")).strip():
                messenger.cfg["token"] = a["token"].strip()
            messenger.save()
            if a.get("test"):
                messenger.post("QuantLens test message")
                return "Sent. Check Telegram."
            return "Saved."
        elif name == "buy":
            if not PENDING:
                raise ValueError("No BUY is waiting.")
            if "symbol" in a and (a["symbol"], a.get("id")) != (PENDING["symbol"], PENDING["buy"]):
                raise ValueError("The BUY changed before your tap. Nothing was sent.")
            if not orders.cfg.get("one_tap"):
                pins.check(a.get("pin", ""))
            result = orders.place(PENDING["symbol"], a.get("qty") or 0, a.get("price") or 0, bool(a.get("market")))
            PENDING.clear()
            return result
        elif name == "dismiss":
            PENDING.clear()
        else:
            raise ValueError("Unknown action.")
        return "Done."

    def serve_commands():
        while not COMMANDS.empty():
            name, args, done, out = COMMANDS.get()
            try:
                out["ok"] = command(name, args)
            except Exception as exc:
                out["error"] = str(exc)
            done.set()
        root.after(150, serve_commands)

    serve_commands()

    def poll():
        if desk.get("process") and desk["process"].poll() is not None:
            desk.pop("process")
            root.deiconify()                        # desk closed: QuantLens and Auto are still running
        while not TOGGLES.empty():
            if TOGGLES.get() == "/show":
                root.deiconify()
                root.lift()
            else:
                toggle_lock()
        try:
            watch()
            tick_trade()
            auto_check()
            rotate()
            ACCOUNT.clear()
            ACCOUNT.update(checks.get("account") or {})
            update_status()
            while not from_phone.empty():
                note = from_phone.get()
                seen["phone"] = time.strftime("%H:%M")
                if "order" in note:
                    phone_buy(note)
                    continue
                pair = chart_symbols(note)
                record_mobile(note)
                # a PC-button tap on an older signal must not count as one of today's
                if pair and note.get("date", time.strftime("%Y-%m-%d")) == time.strftime("%Y-%m-%d"):
                    phone_signals[pair[0]] = time.strftime("%Y-%m-%d")
                    seen_file.write_text(json.dumps(phone_signals))
                handle(note)
            for n in server._STATE["session"].pop_notifications():
                handle(n)
        finally:
            root.after(1000, poll)

    if "--test" in sys.argv:  # demo signal, to check the popup and the chart switching
        root.after(8000, lambda: handle({"title": "TEST: NIFTY 25550 CE", "detail": "Demo data only.",
                                         "instrument": "NIFTY", "side": "CE", "strike": 25550,
                                         "expiry": "2026-12-29"}))
    import importlib.util
    if getattr(sys, "frozen", False) or importlib.util.find_spec("PyQt6.QtWebEngineWidgets"):
        root.after(800, open_desk)              # one window: the desk. Controls stay minimised.
        root.after(900, root.withdraw)             # no second window
    else:
        open_window(url)
    poll()
    serve_dialogs()
    root.mainloop()


if __name__ == "__main__":
    main()
