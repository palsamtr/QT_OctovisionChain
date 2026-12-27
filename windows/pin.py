"""4-digit PIN for every order. A phone order is signed with a key made from the PIN and a secret order key,
so neither is ever sent. Three wrong tries lock ordering for 15 minutes."""
import hashlib, hmac, json, re, secrets, time
from pathlib import Path

from ql_android.phone_link import pin_key, sign


class Pin:
    def __init__(self, home):
        self.path = Path(home) / "pin.json"
        key_file = Path(home) / "order_key.txt"
        if not key_file.exists():
            key_file.write_text(secrets.token_hex(16))
        self.order_key = key_file.read_text().strip()
        try:
            self.d = json.loads(self.path.read_text())
        except (OSError, ValueError):
            self.d = {}

    def _save(self):
        self.path.write_text(json.dumps(self.d))

    def is_set(self):
        return "key" in self.d

    def _judge(self, ok):
        if time.time() < self.d.get("locked", 0):
            raise ValueError("Locked after wrong PINs. Try again in 15 minutes.")
        self.d["fails"] = 0 if ok else self.d.get("fails", 0) + 1
        if self.d["fails"] >= 3:
            self.d.update(fails=0, locked=time.time() + 900)
        self._save()
        if not ok:
            raise ValueError("Wrong PIN or order key.")

    def check(self, pin):
        if not self.is_set():
            raise ValueError("Set a PIN first (PC app, Set PIN).")
        self._judge(hmac.compare_digest(pin_key(pin, self.order_key), self.d["key"]))

    def set(self, new, old=""):
        if self.is_set():
            self.check(old)
        if not re.fullmatch(r"\d{4}", new):
            raise ValueError("The PIN must be 4 digits.")
        self.d["key"] = pin_key(new, self.order_key)
        self._save()

    def open_phone_order(self, order, mac):
        """Verify a phone order. Each one works once and only for 60 seconds."""
        if not self.is_set():
            raise ValueError("Set a PIN on the PC first.")
        self._judge(hmac.compare_digest(sign(self.d["key"], order), str(mac)))
        o = json.loads(order)
        used = {n: t for n, t in self.d.get("used", {}).items() if time.time() - t < 120}
        if abs(time.time() - o["ts"]) > 60 or o["nonce"] in used:
            raise ValueError("Old or repeated phone order.")
        used[o["nonce"]] = time.time()
        self.d["used"] = used
        self._save()
        return o
