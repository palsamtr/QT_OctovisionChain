"""Telegram messages: a watchlist note when a signal comes, a call when QT_AUTO shows BUY. Off until you tick it."""
import json, re, threading, time
from pathlib import Path

import requests

from ql_android.tv import chart_symbols

DEFAULTS = {"token": "", "chat": "", "on": False,
            "signal": "{date} {time}\nWATCHLIST: {instrument} {strike} {side}",
            "buy": "{date}, BUY {instrument} {strike} {side} @ {price}"}
FIELDS = "{date} {time} {instrument} {strike} {side} {expiry} {price} {sl} {match} {note}"


def fill(template, values):
    for key in re.findall(r"\{(\w+)\}", FIELDS):     # plain replace: a stray brace cannot break a message
        value = values.get(key)
        template = template.replace("{" + key + "}", "" if value is None else str(value))
    return template


def number(value):
    try:
        return f"{float(value):g}"
    except (TypeError, ValueError):
        return ""


class Telegram:
    def __init__(self, home, log):
        self.path, self.sent_path, self.log = Path(home) / "telegram.json", Path(home) / "telegram_sent.json", log
        self.cfg = dict(DEFAULTS, **self._load(self.path, {}))
        self.sent = set(self._load(self.sent_path, []))

    @staticmethod
    def _load(path, default):
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return default

    def save(self):
        self.path.write_text(json.dumps(self.cfg), encoding="utf-8")

    def post(self, text):
        token = self.cfg["token"]
        try:
            r = requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                              json={"chat_id": self.cfg["chat"], "text": text}, timeout=10)
            if not r.ok:
                raise RuntimeError(f"{r.status_code} {r.json().get('description', '')}")
        except Exception as exc:                      # the address holds the token: keep it out of logs
            raise RuntimeError("Telegram: " + str(exc).replace(token or "\0", "***")) from None

    def _once(self, kind, key, values):
        day = time.strftime("%Y-%m-%d")
        key = f"{day} {kind} {key}"
        if not (self.cfg["on"] and self.cfg["token"] and self.cfg["chat"]) or key in self.sent:
            return
        self.sent = {k for k in self.sent if k.startswith(day)} | {key}
        self.sent_path.write_text(json.dumps(sorted(self.sent)), encoding="utf-8")
        text = fill(self.cfg[kind], dict(values, date=time.strftime("%d-%m-%Y"), time=time.strftime("%H:%M")))

        def run():
            try:
                self.post(text)
            except RuntimeError as exc:
                self.log(str(exc))
        threading.Thread(target=run, daemon=True).start()

    def signal(self, n):
        """A new signal goes to the watchlist, once per strike per day."""
        pair = chart_symbols(n)
        if pair:
            self._once("signal", pair[0], {
                "instrument": str(n.get("instrument")).upper(), "strike": number(n.get("strike")),
                "side": str(n.get("side")).upper(), "expiry": n.get("expiry"), "match": n.get("match"),
                "note": n.get("note")})

    def call(self, r):
        """QT_AUTO shows BUY: once per entry."""
        m = re.search(r":([A-Z&_\-]+?)(\d{6})([CP])([\d.]+)$", r["symbol"])
        if m:
            name, day, cp, strike = m.groups()
            self._once("buy", f"{r['symbol']} {r['buy']}", {
                "instrument": name, "strike": strike, "side": "CE" if cp == "C" else "PE",
                "expiry": time.strftime("%d-%b-%Y", time.strptime(day, "%y%m%d")),
                "price": number(r.get("price")), "sl": number(r.get("sl"))})
