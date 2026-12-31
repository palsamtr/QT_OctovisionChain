"""Dhan adapter: intraday LIMIT option buys through DhanHQ API v2. Never retries an order."""
import csv, datetime, re, secrets, threading
from pathlib import Path

import requests

API = "https://api.dhan.co/v2"
MASTER = "https://images.dhan.co/api-data/api-scrip-master-detailed.csv"
_download = threading.Lock()
_found = {}                                 # (list file, symbol) -> contract


def max_quantity(capital, price, lot, max_loss=0, sl=0):
    """Largest whole-lot quantity the capital can buy. Returns (lots, quantity)."""
    lots = int((capital + 1e-6) // (price * lot)) if price > 0 and lot > 0 else 0
    if max_loss and price > sl > 0:             # max_loss 0 = no limit, capital only
        lots = min(lots, int((max_loss + 1e-6) // ((price - sl) * lot)))
    return lots, lots * lot


class DhanBroker:
    name = "DHAN - REAL ORDER"
    live = True

    def __init__(self, client_id, token, home):
        self.client_id, self.home = client_id.strip(), Path(home)
        self.headers = {"access-token": token.strip(), "Content-Type": "application/json"}

    def master(self):
        """Dhan's instrument list, downloaded once a day."""
        path = self.home / f"dhan_instruments_{datetime.date.today():%Y%m%d}.csv"
        with _download:
            if not path.exists():
                part = path.with_suffix(".part")
                with requests.get(MASTER, stream=True, timeout=60) as r, open(part, "wb") as f:
                    r.raise_for_status()
                    for chunk in r.iter_content(1 << 20):
                        f.write(chunk)
                part.replace(path)
        return path

    def contract(self, symbol):
        """(exchange, Dhan instrument row, lot size) for a TradingView option symbol."""
        m = re.fullmatch(r"(NSE|BSE):([A-Z&_\-]+?)(\d{6})([CP])(\d+(\.\d+)?)", symbol)
        if not m:
            raise ValueError("Cannot understand symbol " + symbol)
        exch, name, yymmdd, cp, strike = m.group(1, 2, 3, 4, 5)
        expiry = datetime.datetime.strptime(yymmdd, "%y%m%d").date().isoformat()
        path = self.master()
        if (str(path), symbol) in _found:
            return _found[str(path), symbol]
        found = []
        with open(path, newline="", encoding="utf-8-sig") as f:
            header = next(csv.reader([f.readline()]))
            for line in f:
                if expiry not in line or name not in line:     # cheap text test before the full parse
                    continue
                row = dict(zip(header, next(csv.reader([line]))))
                if (row.get("UNDERLYING_SYMBOL") == name and row.get("EXCH_ID") == exch
                        and row.get("SM_EXPIRY_DATE", "")[:10] == expiry
                        and row.get("OPTION_TYPE") == ("CE" if cp == "C" else "PE")
                        and float(row.get("STRIKE_PRICE") or 0) == float(strike)):
                    found.append(row)
        if len(found) != 1:
            raise ValueError(f"{len(found)} Dhan contracts match {symbol}. Nothing was sent.")
        _found[str(path), symbol] = exch, found[0], int(float(found[0]["LOT_SIZE"]))
        return _found[str(path), symbol]

    def lot(self, symbol):
        """Lot size. An expired strike (Replay) uses the lot size of the same underlying."""
        try:
            return self.contract(symbol)[2]
        except ValueError:
            m = re.search(r":([A-Z&_\-]+?)\d{6}[CP]", symbol)
            with open(self.master(), newline="", encoding="utf-8-sig") as f:
                for row in csv.DictReader(f):
                    if m and row.get("UNDERLYING_SYMBOL") == m.group(1) and row.get("OPTION_TYPE") in ("CE", "PE"):
                        return int(float(row["LOT_SIZE"]))
            raise

    def prepare(self, symbol, qty, price, market=False):
        """Everything that can fail safely, before anything is sent."""
        exch, row, lot = self.contract(symbol)
        if qty % lot:
            raise ValueError(f"Quantity must be a multiple of the lot size, {lot}.")
        return {"dhanClientId": self.client_id, "correlationId": "ql" + secrets.token_hex(8),
                "transactionType": "BUY", "exchangeSegment": exch + "_FNO", "productType": "INTRADAY",
                "orderType": "MARKET" if market else "LIMIT", "validity": "DAY", "securityId": str(row["SECURITY_ID"]),
                "quantity": qty, "price": 0 if market else tick(price)}

    def send(self, order, sl):
        """Returns (message, order id). id None = refused, "?" = unknown."""
        check = "CHECK THE DHAN APP before doing anything else."
        try:
            r = requests.post(API + "/orders", json=order, headers=self.headers, timeout=10)
        except requests.RequestException as exc:
            return f"UNKNOWN: no reply from Dhan ({type(exc).__name__}). {check}", "?"
        try:
            body = r.json()
            order_id = body["orderId"] if r.ok else None
        except (ValueError, KeyError, TypeError):
            return f"UNKNOWN: unexpected reply (HTTP {r.status_code}). {check}", "?"
        if not order_id:
            return f"REFUSED by Dhan: {body.get('errorMessage') or r.text[:200]}", None
        return f"Order {order_id} sent. The stop loss is placed once it fills.", order_id

    def _call(self, method, path, **kw):
        r = requests.request(method, API + path, headers=self.headers, timeout=8, **kw)
        if not r.ok:
            raise RuntimeError(f"Dhan {r.status_code}: {r.text[:150]}")
        return r.json()

    def status(self, order_id):
        o = self._call("GET", f"/orders/{order_id}")
        o = o[0] if isinstance(o, list) else o
        return o["orderStatus"], int(o.get("filledQty") or 0), float(o.get("averageTradedPrice") or 0)

    def cancel(self, order_id):
        self._call("DELETE", f"/orders/{order_id}")

    def stop(self, order, qty, sl):
        body = dict(order, correlationId="ql" + secrets.token_hex(8), transactionType="SELL",
                    orderType="STOP_LOSS", quantity=qty, triggerPrice=tick(sl), price=tick(sl * 0.95))
        reply = self._call("POST", "/orders", json=body)
        if reply.get("orderStatus") == "REJECTED":
            raise RuntimeError("rejected")
        return reply["orderId"]

    def exit(self, order_id, order, qty, price, market=False):
        self._call("PUT", f"/orders/{order_id}", json={
            "dhanClientId": self.client_id, "orderId": order_id, "orderType": "MARKET" if market else "LIMIT",
            "quantity": qty, "price": 0 if market else tick(price), "triggerPrice": 0, "validity": "DAY"})


def tick(price):
    return round(round(price * 20) / 20, 2)
