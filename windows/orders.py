"""BUY watching and order rules. Adds to QuantLens; changes no engine rule or calculation."""
import csv, datetime, json, time
from pathlib import Path

ARM, CANCEL = 3, 3          # readings in a row without BUY before arming / cancelling


def number(value, name):
    """A typed number: commas and the rupee sign are fine; a blank or a word gets a clear message."""
    text = str("" if value is None else value).replace(",", "").replace("\u20b9", "").strip()
    try:
        return float(text)
    except ValueError:
        raise ValueError(f"Enter {name} as a number." if text else f"Enter {name}.") from None


class PracticeBroker:
    """Records what would be sent. Replace with a real broker adapter once the broker is chosen."""
    name = "PRACTICE (no real order)"
    live = False

    def __init__(self):
        self.book = {}                          # id -> (status, filled, price)

    def prepare(self, symbol, qty, price, market=False):
        self.qty, self.price = qty, price
        return None

    def send(self, order, sl):
        return "Recorded only. Nothing was sent to a broker.", f"P{len(self.book)}"

    def status(self, oid):                      # practice buys fill at once
        return self.book.get(oid, ("TRADED", self.qty, self.price))

    def cancel(self, oid):
        self.book[oid] = ("CANCELLED", 0, 0)

    def stop(self, order, qty, sl):
        self.book["S"] = ("PENDING", 0, 0)
        return "S"

    def exit(self, oid, order, qty, price):
        self.book[oid] = ("TRADED", qty, round(price / 0.97, 2))


class Orders:
    def __init__(self, home, broker=None):
        self.home = Path(home)
        self.broker = broker or PracticeBroker()
        self.zeros, self.used, self.open = {}, set(), {}
        self.tested = {}                        # replay testing: symbol -> last entry id seen
        self.simulation = False                 # act on Replay BUYs; off at every start
        self.seen = {}                          # symbol -> when the chart last showed BUY
        self.guard = lambda price, offer: None
        self.on_sent = lambda *a: None
        self.cfg = {"quantity": 0, "max_orders_per_day": 3, "max_price_gap_pct": 3,
                    "max_daily_loss": 3000, "square_off": "15:10",
                    "trade_capital": 0, "max_loss_per_trade": 0}
        try:
            self.cfg.update(json.loads((self.home / "orders.json").read_text()))
        except (OSError, ValueError):
            pass

    def feed(self, readings, listed=lambda symbol: False):
        """readings: [{symbol, buy, price, sl}]. Returns [(event, data)]: offer / cancel / conflict."""
        out, now = [], {r["symbol"]: r for r in readings}
        self.zeros = {s: n for s, n in self.zeros.items() if s in now}   # chart moved: start again
        fresh = []
        for s, r in now.items():
            if r.get("test"):
                before, self.tested[s] = self.tested.get(s), r["buy"]
                if before is not None and r["buy"] not in (0, before) and not self.simulation:
                    out.append(("blocked", s))
                elif before is not None and r["buy"] not in (0, before):
                    self.open[s] = dict(r, buy=-r["buy"])
                    out.append(("offer", self.open[s]))
                continue
            if r["buy"]:
                self.seen[s] = time.time()
            n = self.zeros.get(s, 0)
            if r["buy"] == 0:
                self.zeros[s] = n + 1
                if s in self.open and n + 1 >= CANCEL:
                    del self.open[s]
                    out.append(("cancel", s))
            else:
                # a BUY already showing counts only if that strike is in today's signal list
                if (n >= ARM or listed(s)) and (s, r["buy"]) not in self.used and not self._ordered(s, r["buy"]):
                    fresh.append(r)
                self.zeros[s] = 0
        if fresh and sum(r["buy"] > 0 for r in now.values()) > 1:
            self.used.update((r["symbol"], r["buy"]) for r in fresh)
            return out + [("conflict", None)]
        for r in fresh:
            self.used.add((r["symbol"], r["buy"]))
            self.open[r["symbol"]] = r
            out.append(("offer", r))
        return out

    def save(self):
        (self.home / "orders.json").write_text(json.dumps(self.cfg))

    def _today(self):
        try:
            with open(self.home / "orders_log.csv", newline="") as f:
                return [row for row in csv.reader(f) if row and row[0].startswith(str(datetime.date.today()))]
        except OSError:
            return []

    def count_today(self):
        """Orders in the current mode only: practice never uses up the real limit."""
        return sum(row[1] == self.broker.name for row in self._today())

    def _ordered(self, symbol, buy):
        """True if this same entry already has an order, even after a restart."""
        return any(row[2] == symbol and row[-1] == str(buy) for row in self._today())

    def place(self, symbol, qty, price, market=False):
        """One order per offer. Raises ValueError with the reason if it must not be sent."""
        offer = self.open.get(symbol)
        if not offer:
            raise ValueError("This BUY is no longer active.")
        if offer["buy"] > 0 and time.time() - self.seen.get(symbol, 0) > 10:     # manual buys are negative
            raise ValueError("The chart no longer shows this BUY, so it cannot be checked. Nothing was sent.")
        qty, price = int(number(qty, "the quantity")), number(price, "the limit price")
        if qty <= 0 or not 0 < price < 1e7:
            raise ValueError("Enter a quantity and a limit price.")
        if not (offer.get("test") and not self.broker.live) and self.cfg["max_orders_per_day"] and self.count_today() >= self.cfg["max_orders_per_day"]:
            raise ValueError("Daily order limit reached.")
        if self.cfg["trade_capital"] and qty * price > self.cfg["trade_capital"] + 0.01:
            raise ValueError(f"Cost {qty * price:,.0f} is more than your trade capital.")
        limit = self.cfg["max_loss_per_trade"]
        if limit and qty * (price - offer["sl"]) > limit + 0.01:
            raise ValueError(f"Loss at stop would be above your {limit:,.0f} per-trade limit.")
        if self.guard(price, offer):
            raise ValueError(self.guard(price, offer))
        order = self.broker.prepare(symbol, qty, price, market)     # may refuse; the offer stays open
        del self.open[symbol]                   # before sending, so a double tap cannot repeat it
        result, order_id = self.broker.send(order, offer["sl"])
        self.on_sent(offer, qty, order_id, result, order)
        with open(self.home / "orders_log.csv", "a", newline="") as f:
            csv.writer(f).writerow([datetime.datetime.now().isoformat(timespec="seconds"),
                                    self.broker.name, symbol, qty, f"MARKET~{price}" if market else price, offer["sl"], result, offer["buy"]])
        self.cfg["quantity"] = qty
        self.save()
        return result
