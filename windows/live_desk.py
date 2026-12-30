"""Live Desk: TradingView inside QuantLens. Top: live info. Right: signals and logs.
Runs the extension's own chart.js, and talks to the same local bridge, so order rules are unchanged."""
import html, json, os, queue, sys, threading, time, urllib.request
from pathlib import Path

os.environ.setdefault("QTWEBENGINE_CHROMIUM_FLAGS",       # keep reading while minimised or covered
                      "--disable-background-timer-throttling --disable-renderer-backgrounding "
                      "--disable-backgrounding-occluded-windows "
                      "--enable-gpu-rasterization --enable-zero-copy --ignore-gpu-blocklist")

from PyQt6.QtCore import Qt, QTimer, QUrl
from PyQt6.QtGui import QColor, QKeySequence, QShortcut
from PyQt6.QtWidgets import (QApplication, QFrame, QGridLayout, QHBoxLayout, QHeaderView, QLabel, QPlainTextEdit, QPushButton, QSplitter, QTabWidget,
                             QTableWidget, QTableWidgetItem, QVBoxLayout, QWidget)
from PyQt6.QtWebEngineCore import QWebEnginePage, QWebEngineProfile, QWebEngineScript
from PyQt6.QtWebEngineWidgets import QWebEngineView

from ql_android.tv import chart_symbols
from watchlist import signal_date, today

BRIDGE = "http://127.0.0.1:8765"
CATCH = """window.addEventListener('message', e => {
  if (e.data && e.data.quantlensReadings) { window.__ql = e.data.quantlensReadings; window.__qlAt = Date.now(); } });"""


def http(url, data=None, headers=None):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(urllib.request.Request(url, data=data, headers=headers or {}), timeout=2) as r:
        body = r.read()
    return json.loads(body) if body else None


# Slate-blue terminal. The rail across the top is the risk signal: teal practice, amber auto, red real money.
TONE = {"ok": "#2BB6A3", "warn": "#E8A33D", "bad": "#E5677A", "off": "#8CA0B8"}
STYLE = """
QWidget { background:#121C2B; color:#E6EDF5; font-family:'Segoe UI Variable Text','Segoe UI'; font-size:13px; }
QLabel { background:transparent; }
QFrame#bar, QFrame#panel { background:#1A2738; border:none; border-radius:8px; }
QFrame#bar QWidget, QFrame#panel > QLabel { background:transparent; }
QLabel#brand { font-family:'Bahnschrift','Segoe UI'; font-size:20px; font-weight:600; }
QLabel#key { color:#8CA0B8; font-size:11px; }
QLabel#value { font-family:'Bahnschrift','Segoe UI'; font-size:17px; }
QLabel#title { font-size:14px; font-weight:600; }
QLabel#banner { background:#3A2430; color:#FFD5DB; border-left:4px solid #E5677A; padding:7px 12px; }
QPushButton { background:#24344A; border:1px solid #2C3E55; border-radius:6px; padding:6px 14px; }
QPushButton:hover { background:#2F4360; }
QPushButton:focus { border-color:#2BB6A3; }
QTableWidget, QPlainTextEdit { background:#1A2738; border:none; alternate-background-color:#1F2E42; }
QTableWidget::item { padding:4px 8px; } QTableWidget::item:selected { background:#2F4360; }
QHeaderView::section { background:#1A2738; color:#8CA0B8; border:none; border-bottom:1px solid #2C3E55; padding:5px 8px; }
QPlainTextEdit { font-size:12px; color:#B9C8DA; }
QSplitter::handle { background:#121C2B; width:6px; height:6px; }
QScrollBar:vertical { background:transparent; width:8px; } QScrollBar::handle { background:#2C3E55; border-radius:4px; }
QScrollBar::add-line, QScrollBar::sub-line { height:0; }
QTabWidget::pane { border:none; } QTabBar::tab { padding:6px 18px; color:#8CA0B8; border:none; }
QTabBar::tab:selected { color:#E6EDF5; border-bottom:2px solid #2BB6A3; }
"""


def dot(text, tone):
    return f"<span style='color:{TONE[tone]}'>\u25cf</span>&nbsp;{html.escape(str(text))}"


def box(name, layout_type=QVBoxLayout):
    frame = QFrame()
    frame.setObjectName(name)
    layout = layout_type(frame)
    layout.setContentsMargins(12, 8, 12, 8)
    return frame, layout


def label(text="", name="", wrap=False):
    w = QLabel(text)
    w.setObjectName(name)
    w.setWordWrap(wrap)
    return w


def account_text(a):
    if not a:
        return ("Open Controls, then Dhan setup, and enter your client ID and token to see your account.\n"
                "Leave 'Send REAL orders' unticked to view it without trading.")
    if a.get("error"):
        return "Dhan: " + a["error"]
    funds, positions, orders = a.get("funds") or {}, a.get("positions") or [], a.get("orders") or []
    booked = sum(float(p.get("realizedProfit") or 0) for p in positions)
    running = sum(float(p.get("unrealizedProfit") or 0) for p in positions)
    lines = [f"Capital available {funds.get('availabelBalance', '-')}    used {funds.get('utilizedAmount', '-')}",
             f"P&L today: booked {booked:,.2f}    open {running:,.2f}", "", "POSITIONS (symbol, net qty, buy avg, open P&L)"]
    lines += [f"{str(p.get('tradingSymbol')):<34}{p.get('netQty', 0):>7}{p.get('buyAvg', 0):>11}{p.get('unrealizedProfit', 0):>12}"
              for p in positions] or ["none"]
    lines += ["", "ORDERS (time, side, symbol, qty, price, status)"]
    lines += [f"{str(o.get('createTime'))[11:19]:<10}{str(o.get('transactionType')):<6}{str(o.get('tradingSymbol')):<34}"
              f"{o.get('quantity', 0):>7}{o.get('price', 0):>11}  {o.get('orderStatus')}" for o in orders] or ["none"]
    return "\n".join(lines)


def dhan_summary(a):
    """(tone, text) for the Dhan box on the chart screen."""
    if not a:
        return "off", "Dhan: not set up. Open Controls, then Dhan setup."
    if a.get("error"):
        return "bad", f"Dhan: not connected (checked {a.get('at', '-')})\n{a['error'][:120]}"
    funds, positions, orders = a.get("funds") or {}, a.get("positions") or [], a.get("orders") or []
    held = [p for p in positions if p.get("netQty")]
    lines = [f"Dhan: connected (checked {a.get('at', '-')})",
             f"Balance {funds.get('availabelBalance', '-')}, used {funds.get('utilizedAmount', '-')}",
             f"Open positions {len(held)}, orders today {len(orders)}"]
    lines += [f"{p.get('tradingSymbol')}  qty {p.get('netQty')}  P&L {float(p.get('unrealizedProfit') or 0):,.0f}"
              for p in held[:3]]
    lines += [f"{str(o.get('createTime'))[11:16]} {o.get('transactionType')} {o.get('tradingSymbol')}: {o.get('orderStatus')}"
              for o in sorted(orders, key=lambda o: str(o.get("createTime")), reverse=True)[:2]]
    return "ok", "\n".join(lines)


class Desk(QWidget):
    def __init__(self, port, token):
        super().__init__()
        self.api_url, self.token = f"http://127.0.0.1:{port}/api/", token
        self.last_id, self.rows, self.live = 0, [], {}
        self.setWindowTitle("QuantLens Live Desk")

        profile = QWebEngineProfile("quantlens-desk", QApplication.instance())     # remembers the TradingView login
        base = Path(getattr(sys, "_MEIPASS", Path(__file__).parent))
        script = QWebEngineScript()
        script.setSourceCode("if (location.hostname.endsWith('tradingview.com') || location.hostname === '127.0.0.1') {\n"
                             + CATCH + (base / "extension" / "chart.js").read_text(encoding="utf-8") + "\n}")
        script.setInjectionPoint(QWebEngineScript.InjectionPoint.DocumentReady)
        script.setWorldId(QWebEngineScript.ScriptWorldId.MainWorld)
        profile.scripts().insert(script)
        self.view = QWebEngineView()
        self.page = QWebEnginePage(profile, self.view)
        self.view.setPage(self.page)
        self.chart_loaded = None
        self.view.loadFinished.connect(lambda ok: setattr(self, "chart_loaded", ok))
        self.view.setUrl(QUrl(os.environ.get("QL_CHART_URL", "https://www.tradingview.com/chart/")))

        self.setStyleSheet(STYLE)
        self.rail = QFrame()
        self.rail.setFixedHeight(4)

        head, row = box("bar", QHBoxLayout)
        row.addWidget(label("QuantLens Desk", "brand"))
        row.addSpacing(24)
        self.values = {}
        for name in ("Live", "Symbol", "Expiry", "Underlying", "Match", "Side", "State", "Last update"):
            cell = QVBoxLayout()
            cell.setSpacing(0)
            cell.addWidget(label(name, "key"))
            self.values[name] = label("-", "value")
            cell.addWidget(self.values[name])
            row.addLayout(cell)
            row.addSpacing(18)
        row.addStretch(1)
        self.mode = label("Waiting", "title")
        row.addWidget(self.mode)
        controls = QPushButton("Controls")
        controls.clicked.connect(lambda: self.column.setCurrentIndex(1))
        row.addWidget(controls)
        self.lock_button = QPushButton("Chart lock")
        self.lock_button.setToolTip("Keep the chart still while your broker shows an open trade")
        self.lock_button.clicked.connect(self.toggle_lock)
        row.addWidget(self.lock_button)
        reload_button = QPushButton("Reload chart (F5)")
        reload_button.clicked.connect(self.view.reload)
        row.addWidget(reload_button)
        QShortcut(QKeySequence("F5"), self, self.view.reload)
        QShortcut(QKeySequence("F11"), self, lambda: self.showNormal() if self.isFullScreen() else self.showFullScreen())

        self.banner = label("", "banner", True)
        self.banner.hide()

        trade, inner = box("panel")
        self.dhan = label(dhan_summary(None)[1], wrap=True)
        inner.addWidget(self.dhan)
        self.buy_button = QPushButton("No BUY waiting")
        self.buy_button.setMinimumHeight(40)
        self.buy_button.setEnabled(False)
        self.buy_button.clicked.connect(self.tap_buy)
        inner.addWidget(self.buy_button)
        self.tapped = None                          # the BUY already sent from this button
        inner.addWidget(label("Trade", "title"))
        self.open_trade = label("No open trade", "value", True)
        inner.addWidget(self.open_trade)
        grid = QGridLayout()
        self.stats = {}
        for n, name in enumerate(("Today's P/L", "Orders", "Capital", "Max loss per trade", "Daily stop", "Square-off")):
            grid.addWidget(label(name, "key"), n // 3 * 2, n % 3)
            self.stats[name] = label("-", "value")
            grid.addWidget(self.stats[name], n // 3 * 2 + 1, n % 3)
        inner.addLayout(grid)

        self.table = QTableWidget(0, 4)
        self.table.setHorizontalHeaderLabels(["Time", "Signal", "Side", "Match"])
        for column in range(4):                     # the strike must stay readable
            self.table.horizontalHeader().setSectionResizeMode(
                column, QHeaderView.ResizeMode.Stretch if column == 1 else QHeaderView.ResizeMode.ResizeToContents)
        self.table.verticalHeader().hide()
        self.table.setShowGrid(False)
        self.table.setAlternatingRowColors(True)
        self.table.setSelectionBehavior(QTableWidget.SelectionBehavior.SelectRows)
        self.table.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        self.table.cellDoubleClicked.connect(lambda r, _: self.show_chart(self.rows[r]))
        self.mobile_rows = []
        self.mobile = QTableWidget(0, 4)
        self.mobile.setHorizontalHeaderLabels(["Time", "Signals", "Note", "Match"])
        for column, mode in enumerate(("ResizeToContents", "ResizeToContents", "Stretch", "ResizeToContents")):
            self.mobile.horizontalHeader().setSectionResizeMode(column, getattr(QHeaderView.ResizeMode, mode))
        self.mobile.verticalHeader().hide()
        self.mobile.setShowGrid(False)
        self.mobile.setAlternatingRowColors(True)
        self.mobile.setSelectionBehavior(QTableWidget.SelectionBehavior.SelectRows)
        self.mobile.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        self.mobile.cellDoubleClicked.connect(lambda r, _: self.show_chart(
            dict(self.mobile_rows[r], recommended_strike=self.mobile_rows[r].get("strike"),
                 recommended_side=self.mobile_rows[r].get("side"))))
        self.watch_rows, self.notice = [], ("", 0)
        self.watch = QTableWidget(0, 5)
        self.watch.setHorizontalHeaderLabels(["Date", "Time", "Script", "From", "Match"])
        for column in range(5):
            self.watch.horizontalHeader().setSectionResizeMode(
                column, QHeaderView.ResizeMode.Stretch if column == 2 else QHeaderView.ResizeMode.ResizeToContents)
        self.watch.verticalHeader().hide()
        self.watch.setShowGrid(False)
        self.watch.setAlternatingRowColors(True)
        self.watch.setSelectionBehavior(QTableWidget.SelectionBehavior.SelectRows)
        self.watch.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        self.watch.cellDoubleClicked.connect(lambda r, _: self.show_chart(
            dict(self.watch_rows[r], recommended_strike=self.watch_rows[r].get("strike"),
                 recommended_side=self.watch_rows[r].get("side"))))
        self.log = QPlainTextEdit()
        self.log.setReadOnly(True)
        side = QSplitter(Qt.Orientation.Vertical)
        side.addWidget(trade)
        for title, widget in (("Signals (double-click to chart)", self.table), ("Mobile Signals", self.mobile),
                              ("Watchlist (today's rows switch the chart)", self.watch)):
            panel, inner = box("panel")
            inner.addWidget(label(title, "title"))
            inner.addWidget(widget)
            side.addWidget(panel)
        side.setSizes([250, 180, 180, 240])

        split = QSplitter()
        split.addWidget(self.view)
        panel = QWebEngineView()                    # Controls, inside this window; the chart stays visible
        panel.setUrl(QUrl(f"{BRIDGE}/panel#{token}"))
        self.column, self.pending = QTabWidget(), None
        self.column.addTab(side, "Live")
        self.column.addTab(panel, "Controls")
        self.column.addTab(self.log, "Live log")
        split.addWidget(self.column)
        split.setStretchFactor(0, 1)
        split.setSizes([1220, 440])

        foot, inner = box("bar")
        self.status, self.links = label("Waiting for QuantLens...", wrap=True), label(wrap=True)
        inner.addWidget(self.status)
        inner.addWidget(self.links)

        root = QVBoxLayout(self)
        root.setContentsMargins(8, 0, 8, 8)
        root.addWidget(self.rail)
        root.addWidget(head)
        root.addWidget(self.banner)
        web = QWebEngineView()                      # the full QuantLens app, inside this window
        web.page().profile().downloadRequested.connect(lambda item: item.accept())
        web.setUrl(QUrl(f"http://127.0.0.1:{port}/?t={token}"))
        self.account = QPlainTextEdit(account_text(None))
        self.account.setReadOnly(True)
        self.account.setStyleSheet("font-family:Consolas,monospace")
        tabs = QTabWidget()
        for widget, title in ((split, "Chart"), (web, "QuantLens"), (self.account, "Dhan account")):
            tabs.addTab(widget, title)
        root.addWidget(tabs, 1)
        root.addWidget(foot)

        self.cache, self.outbox, self.ticks = {}, queue.Queue(), 0
        for job in (self.fetch_fast, self.fetch_lists):   # network work never runs on the drawing thread
            threading.Thread(target=job, daemon=True).start()
        for every, job in ((250, self.bridge), (1000, self.refresh)):
            timer = QTimer(self)
            timer.timeout.connect(job)
            timer.start(every)
        self.refresh()

    def api(self, name, **args):
        return http(self.api_url + name, json.dumps(args).encode(),
                    {"X-QL-Token": self.token, "Content-Type": "application/json"})

    def show_chart(self, row):
        if signal_date(row) != today():
            self.notice = (f"Chart not switched: this signal is from {signal_date(row)}, not today.", time.time())
            return
        pair = chart_symbols({"instrument": row.get("instrument"), "strike": row.get("recommended_strike"),
                              "side": row.get("recommended_side"), "expiry": row.get("expiry")})
        if pair:
            self.switch({"left": pair[0], "right": pair[1]})

    def switch(self, signal):
        self.page.runJavaScript(f"window.postMessage({{quantlens:{json.dumps(signal)}}}, location.origin)")

    def refresh_mobile(self):
        rows = (self.cache.get("mobile") or [])[:100]
        if rows == self.mobile_rows:
            return
        self.mobile_rows = rows
        self.mobile.setRowCount(len(rows))
        for i, a in enumerate(rows):
            try:
                strike = f"{float(a.get('strike')):g}"
            except (TypeError, ValueError):
                strike = ""
            side = str(a.get("side") or "")
            cells = (a["at"][5:16], f"{a.get('instrument')} {strike} {side}", a.get("note") or "",
                     f"{float(a['match']):.0f}%" if a.get("match") else "")
            for j, value in enumerate(cells):
                item = QTableWidgetItem(value)
                item.setToolTip(value)
                if j == 1 and side in ("CE", "PE"):
                    item.setForeground(QColor(TONE["ok" if side == "CE" else "bad"]))
                self.mobile.setItem(i, j, item)

    def show_buy(self):
        state = (self.cache.get("state") or {}).get("ok") or {}
        p = state.get("pending")
        self.offer = p, state.get("cfg", {}).get("one_tap")
        if not p or (p["symbol"], p["buy"]) == self.tapped:
            text, ready = "Sending..." if p else "No BUY waiting", False
        else:
            name = p["symbol"].split(":")[-1]
            ready = True
            if not self.offer[1]:
                text = f"BUY {name}: enter PIN in Controls"
            elif p.get("qty"):
                text = f"BUY {p['qty']} {name} @ {p['price']:g}, SL {p['sl']:g}"
            else:
                text = f"BUY {name}: fill quantity in Controls"
        self.buy_button.setText(text)
        self.buy_button.setEnabled(ready)
        self.buy_button.setStyleSheet("background:#147d6f;font-weight:600" if ready else "")

    def tap_buy(self):
        p, one_tap = self.offer
        if not p:
            return
        if not one_tap or not p.get("qty"):
            return self.column.setCurrentIndex(1)
        self.tapped = p["symbol"], p["buy"]
        self.buy_button.setEnabled(False)
        args = {"symbol": p["symbol"], "id": p["buy"], "qty": p["qty"], "price": p["price"]}

        def send():                                 # an order can take longer than the desk's short timeout
            try:
                out = self.command("buy", 35, **args)
                text = out.get("error") or out.get("ok")
            except Exception as exc:
                text = f"No reply ({exc}). CHECK THE DHAN APP before doing anything else."
            self.notice = (text, time.time())

        threading.Thread(target=send, daemon=True).start()

    def command(self, name, wait=2, **args):
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        request = urllib.request.Request(BRIDGE + "/cmd", json.dumps({"name": name, "args": args}).encode(),
                                         {"X-QL-Token": self.token})
        with opener.open(request, timeout=wait) as r:
            return json.loads(r.read())

    def refresh_watch(self):
        rows = self.cache.get("watch") or []
        state = (today(), rows)                     # redraw at midnight too
        if state == getattr(self, "watch_drawn", None):
            return
        self.watch_drawn, self.watch_rows = state, rows
        self.watch.setRowCount(len(rows))
        for i, a in enumerate(rows):
            try:
                strike = f"{float(a.get('strike')):g}"
            except (TypeError, ValueError):
                strike = ""
            side = str(a.get("side") or "").upper()
            cells = (a["date"][5:], a["time"][:5], f"{a.get('instrument')} {strike} {side}", a["source"],
                     f"{float(a['match']):.0f}%" if a.get("match") else "")
            for j, value in enumerate(cells):
                item = QTableWidgetItem(value)
                item.setToolTip(f"{value}  (expiry {a.get('expiry')})")
                if a["date"] != today():
                    item.setForeground(QColor(TONE["off"]))
                elif j == 2 and side in ("CE", "PE"):
                    item.setForeground(QColor(TONE["ok" if side == "CE" else "bad"]))
                self.watch.setItem(i, j, item)

    def fetch_fast(self):
        while True:
            for name in ("signal", "status"):
                try:
                    self.cache[name] = http(BRIDGE + "/" + name)
                except Exception:
                    self.cache[name] = None
            while not self.outbox.empty():
                try:
                    http(BRIDGE + "/buy", self.outbox.get().encode(), {"Origin": "chrome-extension://quantlens-desk"})
                except Exception:
                    pass
            time.sleep(0.25)

    def fetch_lists(self):
        while True:
            for name, job in (("live", lambda: self.api("status")), ("alerts", lambda: self.api("alerts", limit=50)),
                              ("log", lambda: self.api("log", n=60)), ("mobile", lambda: http(BRIDGE + "/mobile")),
                              ("watch", lambda: http(BRIDGE + "/watch")),
                              ("state", lambda: self.command("state")),
                              ("account", lambda: http(BRIDGE + "/account"))):
                try:
                    self.cache[name] = job()
                except Exception as exc:
                    print("Desk:", name, exc)
            time.sleep(1)

    def bridge(self):
        """What the Chrome extension did: new signal to the chart, BUY readings back to the app."""
        s = self.cache.get("signal")
        if s and s.get("id") != self.last_id and time.time() - s["id"] < 60:
            self.last_id = s["id"]
            self.switch(s)
        self.ticks += 1
        if self.ticks % 4:                          # status and BUY readings once a second
            return
        self.show_status()
        self.page.runJavaScript("Date.now() - window.__qlAt < 3000 ? JSON.stringify(window.__ql) : null", self.send)

    def toggle_lock(self):
        try:
            http(BRIDGE + "/lock", b"", {"Origin": "chrome-extension://quantlens-desk"})
        except Exception as exc:
            self.banner.setText(f"Chart lock not changed: {exc}")
            self.banner.show()

    def show_status(self):
        try:
            s = self.cache.get("status")
            read, db = s["reading"], s.get("db")
        except Exception:
            self.rail.setStyleSheet(f"background:{TONE['bad']}")
            self.banner.setText("QuantLens app not reachable: orders and exits are not being handled.")
            return self.banner.show()
        tone = "bad" if s["real"] else "warn" if s["auto"] else "ok"
        self.rail.setStyleSheet(f"background:{TONE[tone]}")
        self.mode.setText(("Real money" if s["real"] else "Practice") + (", Auto on" if s["auto"] else ", Auto off"))
        self.mode.setStyleSheet(f"color:{TONE[tone]}")
        self.open_trade.setText(s["trade"] or "No open trade")
        self.open_trade.setStyleSheet(f"color:{TONE['bad' if s['manual'] else 'warn' if s['trade'] else 'off']}")
        for name, value in (("Today's P/L", f"{s['pnl']:,.0f}"), ("Orders", f"{s['orders']} of {s['max_orders'] or 'no limit'}"),
                            ("Capital", f"{s['capital']:,.0f}"), ("Daily stop", f"{s['daily']:,.0f}" if s["daily"] else "No limit"),
                            ("Max loss per trade", f"{s['max_loss']:,.0f}" if s["max_loss"] else "No limit"),
                            ("Square-off", s["square_off"])):
            self.stats[name].setText(value)
        self.stats["Today's P/L"].setStyleSheet(f"color:{TONE['bad' if s['pnl'] < 0 else 'ok' if s['pnl'] > 0 else 'off']}")
        self.lock_button.setText("Chart lock: " + ("On" if s.get("lock") else "Off"))
        if s.get("pending") and s["pending"] != self.pending:
            self.column.setCurrentIndex(0)          # a BUY is waiting: show its button
        self.pending = s.get("pending")
        chart = self.chart_loaded
        items = [dot("Reading " + ", ".join(read), "ok") if read else dot("Not reading BUY", "bad"),
                 dot("BUY watch on", "ok") if s["watching"] else dot("BUY watch off", "warn"),
                 dot("PIN set", "ok") if s["pin"] else dot("PIN not set", "warn"),
                 dot("Last phone message " + (s["phone"] or "none"), "off"), dot(time.strftime("%H:%M:%S"), "off")]
        links = [dot("TradingView loaded", "ok") if chart else
                 dot("TradingView loading", "warn") if chart is None else dot("TradingView failed", "bad"),
                 dot("Phone link, internet", "ok") if s.get("internet_link") else dot("Phone link, internet down", "bad"),
                 dot("Phone link, Wi-Fi", "ok") if s.get("wifi_link") else dot("Wi-Fi link off", "warn"),
                 dot("Dhan not set up", "off") if not self.cache.get("account") else
                 dot("Dhan not connected", "bad") if self.cache["account"].get("error") else dot("Dhan connected", "ok"),
                 dot("PC live data off", "off") if not self.live.get("running") else
                 dot("NSE data error", "bad") if self.live.get("last_error") else dot("NSE data", "ok"),
                 dot("Database: checking", "warn") if not db else
                 dot("Database damaged: " + ", ".join(db["bad"]), "bad") if db["bad"] else
                 dot("No database found", "warn") if not db["count"] else
                 dot(f"Databases healthy ({db['count']}, {db['mb']} MB)", "ok")]
        if s.get("locked"):
            items.insert(0, dot("Chart locked: open trade " + ", ".join(s.get("positions") or []), "warn"))
        gap = "&nbsp;" * 6
        self.status.setText(gap.join(items))
        self.links.setText(gap.join(links))
        alert = (self.notice[0] if time.time() - self.notice[1] < 6 else "") or s["alarm"] or self.live.get("last_error") or ""
        self.banner.setText(alert)
        self.banner.setVisible(bool(alert))

    def send(self, readings):
        if readings:
            self.outbox.put(readings)

    def refresh(self):
        try:
            self.refresh_mobile()
            self.refresh_watch()
            self.show_buy()
            tone, summary = dhan_summary(self.cache.get("account"))
            self.dhan.setText(summary)
            self.dhan.setStyleSheet(f"color:{TONE[tone]}")
            text = account_text(self.cache.get("account"))
            if text != self.account.toPlainText():
                self.account.setPlainText(text)
            s = self.cache.get("live")
            if s is None:
                return
            live = s.get("live") or {}
            self.live = live
            result = live.get("last_result") or {}
            match = result.get("best_similarity")
            shown = {"Live": "On" if live.get("running") else "Off", "Symbol": live.get("symbol"),
                     "Expiry": live.get("expiry"), "Underlying": live.get("underlying"),
                     "Match": f"{100 * match:.1f}%" if match is not None else None,
                     "Side": result.get("recommended_side") or result.get("directional_side"),
                     "State": result.get("state") or result.get("regime"),
                     "Last update": str(live.get("last_ok") or "")[-8:]}
            for name, value in shown.items():
                self.values[name].setText(str(value if value not in (None, "") else "-"))
            self.rows = sorted(self.cache.get("alerts") or [], key=lambda a: str(a.get("created_at") or ""),
                               reverse=True)[:30]
            changed = self.rows != getattr(self, "drawn", None)      # repaint only on change
            self.drawn = self.rows
            if changed:
                self.table.setRowCount(len(self.rows))
            for i, a in enumerate(self.rows if changed else []):
                sim = a.get("best_similarity")
                cells = (str(a.get("created_at") or "")[5:16].replace("T", " "),
                         f"{a.get('instrument')} {a.get('recommended_strike') or ''}", a.get("recommended_side") or "",
                         f"{100 * float(sim):.0f}%" if sim is not None else "")
                for j, value in enumerate(cells):
                    item = QTableWidgetItem(str(value))
                    if j == 2 and value in ("CE", "PE"):
                        item.setForeground(QColor(TONE["ok" if value == "CE" else "bad"]))
                    self.table.setItem(i, j, item)
            lines = [x if isinstance(x, str) else " ".join(map(str, x.values() if isinstance(x, dict) else x))
                     for x in (self.cache.get("log") or [])]
            text = "\n".join(reversed(lines))           # newest first
            if text != self.log.toPlainText():
                self.log.setPlainText(text)
        except Exception as exc:
            self.status.setText(dot(f"Cannot reach QuantLens: {exc}", "bad"))


def run():
    app = QApplication(sys.argv[:1])
    desk = Desk(os.environ["QL_PORT"], os.environ["QL_TOKEN"])
    desk.showMaximized()
    app.exec()
