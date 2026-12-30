"""Connection and database checks for the status bar. Read-only; runs in the background."""
import sqlite3, threading, time
from pathlib import Path


def check_databases(home):
    files = [f for f in Path(home).rglob("*.db") if f.is_file()]
    bad, size = [], 0
    for f in files:
        size += f.stat().st_size
        try:
            con = sqlite3.connect(f.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)
            try:
                if con.execute("PRAGMA quick_check(1)").fetchone()[0] != "ok":
                    bad.append(f.name)
            finally:
                con.close()
        except sqlite3.OperationalError as exc:
            if "locked" not in str(exc):            # busy being written is not damage
                bad.append(f.name)
        except sqlite3.DatabaseError:
            bad.append(f.name)
    return {"count": len(files), "mb": round(size / 1e6, 1), "bad": bad}


def start(home, orders, result):
    """Fill result["db"] every 5 minutes and result["dhan"] every minute."""
    def run():
        next_db = 0
        while True:
            try:
                if time.time() >= next_db:
                    result["db"], next_db = check_databases(home), time.time() + 300
                broker = orders.broker
                if broker.live:
                    try:
                        broker._call("GET", "/orders")       # read only: proves token and connection
                        result["dhan"] = "OK"
                    except Exception as exc:
                        result["dhan"] = str(exc)[:80]
                else:
                    result["dhan"] = ""
            except Exception as exc:
                print("Health check:", exc)
            for _ in range(60):
                time.sleep(1)
                if orders.broker.live != bool(result.get("dhan")):
                    break                                    # mode changed: check again now

    threading.Thread(target=run, daemon=True).start()


def watch_positions(orders, result):
    """result["positions"] = option/futures symbols Dhan shows as open. Kept unchanged if a check fails."""
    def run():
        while True:
            broker = orders.broker
            if not broker.live:
                result["positions"] = []
            else:
                try:
                    result["positions"] = [str(p.get("tradingSymbol")) for p in broker._call("GET", "/positions")
                                           if str(p.get("exchangeSegment", "")).endswith("FNO") and int(p.get("netQty") or 0)]
                except Exception as exc:
                    print("Position check:", exc)
            time.sleep(5)

    threading.Thread(target=run, daemon=True).start()


def watch_account(orders, result):
    """Read-only funds, positions and orders for the desk, every 10 seconds."""
    def run():
        while True:
            broker = result.get("viewer") or (orders.broker if orders.broker.live else None)
            if not broker:
                result.pop("account", None)
            else:
                try:
                    result["account"] = {name: broker._call("GET", path) for name, path in
                                         (("funds", "/fundlimit"), ("positions", "/positions"), ("orders", "/orders"))}
                    result["account"]["at"] = time.strftime("%H:%M:%S")
                except Exception as exc:
                    result["account"] = {"error": str(exc)[:200], "at": time.strftime("%H:%M:%S")}
            time.sleep(10)

    threading.Thread(target=run, daemon=True).start()
