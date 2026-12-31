"""One trade from buy to flat. It keeps at most ONE sell order, so it cannot sell twice.
Whenever the broker's state is uncertain it stops acting and asks you to check."""
import datetime, json, time
from pathlib import Path

DONE = ("REJECTED", "CANCELLED", "EXPIRED")


class Trade:
    def __init__(self, home, orders, alarm):
        self.path, self.pnl_path = Path(home) / "trade.json", Path(home) / "pnl.json"
        self.orders, self.alarm = orders, alarm
        self.t = self._load(self.path, None)
        self.last = {}                          # symbol -> (chart price, when)
        orders.guard, orders.on_sent = self.guard, self.start
        if self.t and not self.t.get("live"):
            self.clear()                        # practice trades end when the app closes

    @staticmethod
    def _load(path, default):
        try:
            return json.loads(path.read_text())
        except (OSError, ValueError):
            return default

    def _save(self):
        self.path.write_text(json.dumps(self.t))

    def _day(self):                             # practice and real P/L are kept apart
        return str(datetime.date.today()) + ("" if self.orders.broker.live else " practice")

    def today_pnl(self):
        return self._load(self.pnl_path, {}).get(self._day(), 0)

    def _drop_practice(self):                   # a practice trade must never block a real one
        if self.t and not self.t["live"] and self.orders.broker.live:
            self.clear()

    def _cutoff(self):
        return int(self.orders.cfg["square_off"].replace(":", ""))

    def guard(self, price, offer):
        """Reason a new buy must not be sent, or None."""
        cfg = self.orders.cfg
        self._drop_practice()
        if offer.get("test") and offer.get("clock", 0) >= self._cutoff():
            return "It is past the square-off time on the Replay clock."
        if self.t:
            return "A trade is already open."
        if price > offer["price"] * (1 + cfg["max_price_gap_pct"] / 100):
            return f"Limit is more than {cfg['max_price_gap_pct']}% above the script's entry."
        if cfg["max_daily_loss"] and self.today_pnl() <= -cfg["max_daily_loss"]:
            return "Daily loss limit reached."
        if self.orders.broker.live and not offer.get("test") and time.strftime("%H:%M") >= cfg["square_off"]:
            return "It is past the square-off time."

    def start(self, offer, qty, order_id, message, order):
        if order_id is None:                    # refused: nothing to manage
            return
        self.t = {"state": "BUYING", "id": offer["buy"], "symbol": offer["symbol"], "sl": offer["sl"],
                  "qty": qty, "order_id": order_id, "order": order, "since": time.time(),
                  "live": self.orders.broker.live, "sim": bool(offer.get("test"))}
        if order_id == "?":
            self._manual("The buy may or may not have reached Dhan.")
        self._save()

    def _manual(self, why):
        self.t["state"] = "MANUAL"
        self._save()
        self.alarm(why + " The app will NOT sell. Check Dhan and handle it yourself, then press Clear.")

    def clear(self):
        self.t = None
        self.path.unlink(missing_ok=True)

    def text(self):
        t = self.t
        if not t:
            return f"No open trade. Today's P/L from app trades: {self.today_pnl():g}"
        return f"{t['state']} {t['symbol'].split(':')[-1]} x {t['qty']}, stop {t['sl']:g}"

    def step(self, readings=()):
        """Call every couple of seconds, and with each chart reading."""
        sell = False
        for r in readings:
            if r.get("last", 0) > 0:
                self.last[r["symbol"]] = (r["last"], time.time())
            late = self.t and self.t.get("sim") and r.get("clock", 0) >= self._cutoff()      # replay clock
            if self.t and r["symbol"] == self.t["symbol"] and (r.get("sell") == abs(self.t["id"]) or late):
                sell = True
        self._drop_practice()
        t, broker = self.t, self.orders.broker
        if t and t["state"] != "MANUAL" and datetime.date.fromtimestamp(t.get("since", time.time())) < datetime.date.today():
            return self._manual("A trade from an earlier day was still recorded as open.")
        if not t or t["state"] == "MANUAL" or t["live"] != broker.live:
            return
        if t["state"] == "BUYING":
            status, filled, avg = broker.status(t["order_id"])
            if status == "TRADED" or (status in DONE and filled):
                self._protect(filled, avg)
            elif status in DONE:
                self.alarm(f"Buy {status.lower()}. No position.")
                self.clear()
            elif time.time() - t["since"] > 60:
                broker.cancel(t["order_id"])    # unfilled: stop chasing it
            return
        price, seen = self.last.get(t["symbol"], (0, 0))
        if not t["live"] and t["state"] == "OPEN" and time.time() - seen <= 10 and price <= t["sl"]:
            broker.book[t["sl_id"]] = ("TRADED", t["qty"], t["sl"])      # practice stop loss
        status, filled, avg = broker.status(t["sl_id"])
        if status == "TRADED":
            pnl = round((avg - t["entry"]) * t["qty"], 2)
            days = self._load(self.pnl_path, {})
            days[self._day()] = round(self.today_pnl() + pnl, 2)
            self.pnl_path.write_text(json.dumps(days))
            self.alarm(f"Position closed. P/L {pnl:g} before charges.")
            return self.clear()
        if status in DONE:
            return self._manual(f"The sell order is {status.lower()}.")
        if sell:
            t["want_exit"] = "script exit"
        if t["live"] and self.orders.cfg["square_off"] <= time.strftime("%H:%M") < "15:30":
            t["want_exit"] = "square-off time"
        if t.get("want_exit") and time.time() - t.get("exit_at", 0) > 15:
            if t["state"] == "EXITING":
                self.alarm("Exit not filled yet: the position is NOT protected. Check Dhan.")
            self.exit(t["want_exit"])
        self._save()

    def _protect(self, qty, entry):
        t = self.t
        t.update(qty=qty, entry=entry)
        try:
            t["sl_id"] = self.orders.broker.stop(t["order"], qty, t["sl"])
        except Exception as exc:
            return self._manual(f"BOUGHT, but the stop loss was not confirmed ({exc}).")
        t["state"] = "OPEN"
        self._save()

    def exit(self, why):
        """Turn the one pending sell order into a limit sell just under the latest chart price."""
        t = self.t
        if not t or t["state"] not in ("OPEN", "EXITING") or t["live"] != self.orders.broker.live:
            return
        t["want_exit"], t["exit_at"] = why, time.time()
        price, seen = self.last.get(t["symbol"], (0, 0))
        market = bool(t["live"] and t.get("sim"))       # a replay price means nothing to the real market
        if market:
            seen = time.time()
        if not t["live"] and time.time() - seen > 10:
            price, seen = t["entry"], time.time()       # practice trades can always be closed
        if time.time() - seen > 10:             # an old price could leave the position unprotected
            return self.alarm(f"Exit ({why}) NOT sent: no fresh chart price. Stop loss unchanged. Exit in Dhan.")
        try:
            self.orders.broker.exit(t["sl_id"], t["order"], t["qty"], price * 0.97, **({"market": True} if market else {}))
            t["state"] = "EXITING"
        except Exception as exc:
            self.alarm(f"Exit ({why}) failed: {exc}. Check Dhan.")
        self._save()
