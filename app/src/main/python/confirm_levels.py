"""Three-stage confirmation:  CANDIDATE (event matched)  ->  L1 (option green arrow)  ->  L2 (spot confirms).

  L1  the bought option's chart has a green arrow (arrow_breakout.engulf_signals, the Pine
      "EMA Engulf Arrow") within the last ``l1_candles`` closed candles.
  L2  spot confirms within the last ``l2_candles`` closed candles: green arrow for a CE, red arrow for a PE.
  A stage is only looked at after the one before it is true. Reached stages are LATCHED (a signal
  that scrolls out of the window later does not undo them). If the wanted stage is not reached
  ``wait_minutes`` after the candidate appeared, the candidate EXPIRES and is logged as stuck.

Pure logic: no Qt, no I/O. Candle = [t, o, h, l, c], oldest first, CLOSED candles only.
"""
from __future__ import annotations

import json
import threading
from datetime import datetime, timedelta

import arrow_breakout as ab

CFG = {
    "l1_candles": 5,        # option arrow must be within the last N closed candles
    "l2_candles": 5,        # spot arrow must be within the last N closed candles
    "wait_minutes": 15,     # give up this long after the candidate appeared
    "trade_at": "L2",       # "L1" or "L2": the stage that counts as TRADE READY
    "mode": "engulf",       # arrow_breakout arrow mode
}

STAGES = ("CANDIDATE", "L1", "L2")


def _side(side):
    s = str(side or "").upper()
    return "CE" if s.startswith(("CE", "CALL")) else "PE" if s.startswith(("PE", "PUT")) else ""


def recent_arrow(candles, direction, n, mode="engulf", warmup=None):
    """Latest arrow of ``direction`` (+1 green / -1 red) within the last ``n`` candles.

    state: WARMUP | NO_ARROW | ARROW. ``age`` = candles between the arrow and the newest candle (0 = newest).
    """
    warmup = ab.CFG["warmup"] if warmup is None else warmup
    total = len(candles)
    res = {"state": "WARMUP", "arrow_time": None, "age": None, "candles": total}
    if total < warmup:
        return res
    sig = ab.engulf_signals(candles, warmup, mode)
    first = max(0, total - max(1, int(n)))
    hits = [i for i in range(first, total) if sig[i] == direction]
    if not hits:
        res["state"] = "NO_ARROW"
        return res
    i = hits[-1]
    res.update(state="ARROW", arrow_time=candles[i][0], age=total - 1 - i)
    return res


def check_l1(book, side, strike, now, cfg=None):
    c = dict(CFG, **(cfg or {}))
    k = ab._num(strike)
    r = recent_arrow(book.closed((k, _side(side)), now), 1, c["l1_candles"], c["mode"])
    r["ok"] = r["state"] == "ARROW"
    r["detail"] = (f"option {int(k)} {_side(side)}: green arrow {r['arrow_time']:%H:%M} ({r['age']} candles ago)" if r["ok"]
                   else f"option {int(k)} {_side(side)}: warming up ({r['candles']}/{ab.CFG['warmup']} candles)" if r["state"] == "WARMUP"
                   else f"option {int(k)} {_side(side)}: no green arrow in the last {c['l1_candles']} candles")
    return r


def check_l2(book, side, now, cfg=None):
    c = dict(CFG, **(cfg or {}))
    d = 1 if _side(side) == "CE" else -1
    r = recent_arrow(book.closed(ab.SPOT, now), d, c["l2_candles"], c["mode"])
    word = "green" if d > 0 else "red"
    r["ok"] = r["state"] == "ARROW"
    r["detail"] = (f"spot: {word} arrow {r['arrow_time']:%H:%M} ({r['age']} candles ago)" if r["ok"]
                   else f"spot: warming up ({r['candles']}/{ab.CFG['warmup']} candles)" if r["state"] == "WARMUP"
                   else f"spot: no {word} arrow in the last {c['l2_candles']} candles")
    return r


class LevelTracker:
    """Keeps the stage of every candidate. ``update`` returns the NEW events of that call:
    [("L1", time, detail), ("L2", time, detail), ("EXPIRED", time, "stuck at L1: ...")]."""

    def __init__(self, cfg=None):
        self.cfg = dict(CFG, **(cfg or {}))
        self.items = {}                       # alert id -> dict
        self._lock = threading.RLock()

    def get(self, aid):
        return self.items.get(str(aid))

    def _target_ok(self, it):
        return (it["l2_time"] is not None) if self.cfg["trade_at"] == "L2" else (it["l1_time"] is not None)

    def trade_ready(self, aid):
        it = self.get(aid)
        return bool(it) and not it["expired"] and self._target_ok(it)

    def update(self, aid, side, strike, candidate_time, book, now):
        with self._lock:
            key = str(aid)
            it = self.items.get(key)
            if it is None:
                it = self.items[key] = {"alert_id": key, "side": _side(side), "strike": ab._num(strike),
                                        "candidate_time": candidate_time, "l1_time": None, "l2_time": None,
                                        "l1_arrow": None, "l2_arrow": None, "expired": False,
                                        "reason": "waiting for the option arrow (L1)", "stage": "CANDIDATE"}
            events = []
            if it["expired"] or self._target_ok(it):
                return events
            if not it["side"] or it["strike"] is None:
                it["reason"] = "alert has no strike/side yet"
                return events
            if it["l1_time"] is None:
                r1 = check_l1(book, it["side"], it["strike"], now, self.cfg)
                it["reason"] = r1["detail"]
                if r1["ok"]:
                    it.update(l1_time=now, l1_arrow=r1["arrow_time"], stage="L1")
                    events.append(("L1", now, r1["detail"]))
            if it["l1_time"] is not None and it["l2_time"] is None and self.cfg["trade_at"] == "L2":
                r2 = check_l2(book, it["side"], now, self.cfg)
                it["reason"] = r2["detail"]
                if r2["ok"]:
                    it.update(l2_time=now, l2_arrow=r2["arrow_time"], stage="L2", reason="all levels confirmed")
                    events.append(("L2", now, r2["detail"]))
            if not self._target_ok(it) and candidate_time is not None \
                    and (now - candidate_time) > timedelta(minutes=float(self.cfg["wait_minutes"])):
                it["expired"] = True
                events.append(("EXPIRED", now, f"stuck at {it['stage']}: {it['reason']}"))
            return events

    # ------------------------------------------------------------ persistence (restart-safe)
    def to_json(self):
        def enc(v):
            return v.strftime("%Y-%m-%d %H:%M:%S") if isinstance(v, datetime) else v
        return json.dumps({k: {f: enc(v) for f, v in it.items()} for k, it in self.items.items()})

    def load_json(self, text):
        try:
            data = json.loads(text)
        except (TypeError, ValueError):
            return
        for k, it in (data or {}).items():
            for f in ("candidate_time", "l1_time", "l2_time", "l1_arrow", "l2_arrow"):
                it[f] = ab.parse_time(it.get(f)) if it.get(f) else None
            self.items[str(k)] = it
