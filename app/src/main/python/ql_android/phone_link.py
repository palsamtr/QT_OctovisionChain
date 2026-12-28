"""Phone -> PC link. Each alert goes two ways at once: straight to the PC (same Wi-Fi) and through a secret
ntfy.sh topic (any network). The PC acts on whichever arrives first. The code is the only key."""
import hashlib, hmac, json, secrets, socket, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import requests

SERVER = "https://ntfy.sh"
PORT = 8766
LIMITS = {"title": 150, "body": 300, "detail": 1000, "instrument": 30, "side": 4, "strike": 20, "expiry": 20, "date": 20, "match": 8, "note": 200, "order": 400, "mac": 64}
STATE = {"internet": 0, "wifi": False}     # for the status bar
MAX_AGE_S = 120                     # an older signal must not move the chart


def pin_key(pin, order_key):
    return hashlib.pbkdf2_hmac("sha256", pin.encode(), order_key.encode(), 200000).hex()


def sign(key, text):
    return hmac.new(key.encode(), text.encode(), hashlib.sha256).hexdigest()


def send(link, note, log):
    """Publish one alert both ways in the background. link is "ql-<hex>" or "ql-<hex>@ip:port"."""
    code, _, lan = link.partition("@")
    body = {k: str(note[k])[:n] for k, n in LIMITS.items() if note.get(k) is not None}
    body["uid"] = secrets.token_hex(8)          # lets the PC drop the second copy
    data = json.dumps(body, ensure_ascii=False).encode()

    def post(url, name, level):
        try:
            with requests.Session() as s:
                s.trust_env = name != "Wi-Fi"   # never send a home-network request to a proxy
                s.post(url, data=data, timeout=3 if name == "Wi-Fi" else 10).raise_for_status()
        except Exception as exc:
            log(level, f"PC link ({name}) failed: {exc}")

    paths = [(f"{SERVER}/{code}", "internet", "WARN")]
    if lan:
        paths.append((f"http://{lan}/{code}", "Wi-Fi", "INFO"))     # expected to fail when away from home
    for args in paths:
        threading.Thread(target=post, args=args, daemon=True).start()


def lan_ip():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        try:
            s.connect(("10.255.255.255", 1))    # picks the network adapter; nothing is sent
            return s.getsockname()[0]
        except OSError:
            return None


def receive(home, on_note, port=PORT):
    """Listen on both paths. Returns the code to type into the phone."""
    code_file = Path(home) / "phone_code.txt"
    if not code_file.exists():
        code_file.write_text("ql-" + secrets.token_hex(16))
    code = code_file.read_text().strip()
    seen, lock = set(), threading.Lock()

    def deliver(raw, via):
        note = json.loads(raw)
        with lock:
            if note.get("uid") in seen:
                return
            seen.add(note.get("uid"))
        print("Phone alert arrived first by", via)
        on_note({k: note[k] for k in LIMITS if k in note})

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_POST(self):
            size = int(self.headers.get("Content-Length") or 0)
            if self.path != "/" + code or not 0 < size <= 65536:
                return self.send_error(403)
            try:
                deliver(self.rfile.read(size), "Wi-Fi")
            except (ValueError, TypeError, AttributeError):
                return self.send_error(400)
            self.send_response(204)
            self.end_headers()

    link = code
    STATE["wifi"] = False
    try:
        srv = ThreadingHTTPServer(("0.0.0.0", port), Handler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        ip = lan_ip()
        if ip:
            link = f"{code}@{ip}:{srv.server_address[1]}"
            STATE["wifi"] = True
    except OSError as exc:
        print("Wi-Fi path unavailable, using internet only:", exc)

    def listen():
        last = str(int(time.time()))            # after a dropped connection, fetch what was missed
        while True:
            try:
                with requests.get(f"{SERVER}/{code}/json", params={"since": last},
                                  stream=True, timeout=(10, 90)) as r:
                    r.raise_for_status()
                    for line in r.iter_lines(chunk_size=1):
                        STATE["internet"] = time.time()      # keepalives arrive too
                        msg = json.loads(line or b"{}")
                        if msg.get("event") != "message":
                            continue
                        last = msg["id"]
                        if time.time() - msg["time"] > MAX_AGE_S:
                            continue
                        try:
                            deliver(msg["message"], "internet")
                        except (ValueError, TypeError, KeyError, AttributeError):
                            pass
            except Exception as exc:
                print("Phone link:", exc)
            time.sleep(5)

    threading.Thread(target=listen, daemon=True).start()
    return link
