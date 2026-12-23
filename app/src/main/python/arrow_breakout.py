"""Thrust + breakout entry check (pure quant; the EMA-ribbon "arrow" is OFF unless CFG["legacy_arrow"]).

NOTE: the original arrow description below is kept for the legacy mode only. In the default quant mode a
"thrust" is a candle whose return is >= quant_z standard deviations of the recent returns AND whose range
is >= quant_range_x times the recent average range; the breakout rule is unchanged.


Strategy (as traded on the TradingView script "Volume Profile and Indicator PalSamnifty"):

  1. ARROW  -- the script's "EMA Engulf Arrow": a candle whose range engulfs the whole
     EMA ribbon (EMA 12,15,18,21,24,27,30,33,36), closes in the arrow's direction, and
     all nine EMAs are moving the same way.
         up   : high > ribbonHigh and low < ribbonLow and close > open and every EMA rising
         down : high > ribbonHigh and low < ribbonLow and close < open and every EMA falling
  2. BREAKOUT -- after the arrow, a candle CLOSES beyond the high (up) / low (down) of the
     previous N candles. The breakout candle's time is the EVENT START.
  3. ENTRY -- when a QuantLens signal arrives, both the SPOT chart and the OPTION chart must
     show an arrow followed by a breakout (spot in the signal's direction: up for CE, down
     for PE; the bought option itself must break out upward), within the wait window.

Pure functions, no Qt, so the numbers are unit-tested. Candles are built from the app's own
live snapshots (and back-filled from stored snapshots), one candle per ``candle_minutes``.
"""
from __future__ import annotations

from datetime import datetime, timedelta

RIBBON = (12, 15, 18, 21, 24, 27, 30, 33, 36)

CFG = {
    "enabled": True,
    "breakout_n": 10,        # breakout = close beyond the previous N candles' high/low
    "arrow_lookback": 30,    # an arrow counts if it is within the last N closed candles
    "wait_minutes": 15,      # how long after the alert we keep waiting for the setup
    "candle_minutes": 1,     # candle size
    "warmup": 40,            # candles needed before the EMA ribbon is trusted
    "legacy_arrow": False,   # False = pure-quant thrust signal (z-score + range expansion); True = old EMA-ribbon engulf arrow
    "quant_lookback": 20,    # candles used for the volatility / average-range baseline
    "quant_z": 2.0,          # thrust = 1-candle return at least this many standard deviations of recent returns
    "quant_range_x": 1.5,    # ... and the candle's range at least this multiple of the recent average range
    "early_entry": True,     # READY on the option's thrust itself (no separate breakout wait); spot only must not oppose
    "early_fresh": 5,        # the thrust must be within the last N closed candles to count as an early entry
    "spot_lean_lookback": 5, # spot is judged over the last N candles
    "spot_oppose_sd": 0.5,   # spot "opposes" the signal when it moved against it by more than this many sd (5-candle scale)
    "from_decline": True,    # OPTION breakout must come from a decline (closed under its own trailing average just before the thrust)
    "decline_window": 5,     # candles before the arrow in which the option must have closed below its trailing average
}

SPOT = "SPOT"

# Entry-gate profiles. STRICT is the original rule and the default, so nothing changes until the
# trader's EOD "My entry" ratings (entry_learning.py) show another profile catches more good entries.
#   spot_required  READY also needs arrow + breakout on the SPOT chart
#   arrow          "engulf": candle engulfs the whole EMA ribbon with all 9 EMAs moving the same way
#                  "trend":  candle closes beyond the ribbon, in its direction, with >= TREND_MIN_EMAS EMAs moving that way
PROFILES = {
    "STRICT": {"spot_required": True, "arrow": "engulf"},
    "OPTION_ONLY": {"spot_required": False, "arrow": "engulf"},
    "OPTION_TREND": {"spot_required": False, "arrow": "trend"},
}
DEFAULT_PROFILE = "STRICT"
TREND_MIN_EMAS = 7


def profile_cfg(profile):
    """Settings dict for a profile name (unknown / None -> the strict default)."""
    if isinstance(profile, dict):
        return {"spot_required": bool(profile.get("spot_required", True)), "arrow": profile.get("arrow", "engulf")}
    return PROFILES.get(str(profile or "").upper(), PROFILES[DEFAULT_PROFILE])


def _num(v):
    try:
        if v is None or v == "":
            return None
        f = float(v)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


# ------------------------------------------------------------------ indicators
def ema(values, n):
    """Pine-style ta.ema: seeded with the first value, alpha = 2/(n+1)."""
    out, prev = [], None
    a = 2.0 / (n + 1)
    for v in values:
        prev = v if prev is None else a * v + (1 - a) * prev
        out.append(prev)
    return out


import threading

_SIG_CACHE = {}
_SIG_CACHE_MAX = 512
_SIG_LOCK = threading.Lock()          # the EOD replay runs in a worker thread, the live check on the GUI thread


def engulf_signals(candles, warmup=None, mode="engulf"):
    """+1 / -1 / 0 per candle (candle = [t, o, h, l, c]). ``mode``: "engulf" (original) or "trend".

    Memoised on the exact candle values: the live check re-reads the same closed candles on every tick
    (once per alert, per profile, per track), so the nine EMAs are computed once per distinct series
    and minute instead of on every call. The key is the full candle data, so a changed candle can never
    return a stale answer; the result is identical to ``_engulf_signals``.
    """
    warmup = CFG["warmup"] if warmup is None else warmup
    key = (mode, warmup, bool(CFG["legacy_arrow"]), CFG["quant_z"], CFG["quant_range_x"], tuple(map(tuple, candles)))
    with _SIG_LOCK:
        hit = _SIG_CACHE.get(key)
    if hit is None:
        hit = _engulf_signals(candles, warmup, mode)       # computed outside the lock
        with _SIG_LOCK:
            if len(_SIG_CACHE) >= _SIG_CACHE_MAX:
                _SIG_CACHE.pop(next(iter(_SIG_CACHE)), None)   # oldest entry out
            _SIG_CACHE[key] = hit
    return list(hit)


def _quant_signals(candles, warmup=None):
    """Pure-quant thrust: +1 / -1 / 0 per candle (candle = [t, o, h, l, c]).

    A candle is a thrust when (1) its close-to-close return is >= ``quant_z`` standard deviations of the
    previous ``quant_lookback`` returns (a statistically unusual move, no indicator) and (2) its true range
    (high-low, including any gap from the prior close) is >= ``quant_range_x`` times the recent average range (real participation, not a one-tick gap).
    """
    warmup = CFG["warmup"] if warmup is None else warmup
    L = max(5, int(CFG["quant_lookback"]))
    n = len(candles)
    sig = [0] * n
    closes = [c[4] for c in candles]
    rets = [0.0] + [((closes[i] - closes[i - 1]) / closes[i - 1]) if closes[i - 1] else 0.0 for i in range(1, n)]
    for i in range(L + 1, n):
        if i + 1 < warmup:
            continue
        base = rets[i - L:i]
        mean = sum(base) / L
        sd = (sum((r - mean) ** 2 for r in base) / L) ** 0.5
        sd = max(sd, 1e-4)                                   # floor: a flat series must not make every tick a "thrust"
        z = (rets[i] - mean) / sd
        def tr(j):                                            # true range: gaps between candles count
            pc = closes[j - 1]
            return max(candles[j][2], pc) - min(candles[j][3], pc)
        avg_rng = sum(tr(j) for j in range(i - L, i)) / L
        rng = tr(i)
        if avg_rng > 0 and rng < CFG["quant_range_x"] * avg_rng:
            continue
        if z >= CFG["quant_z"] and rets[i] > 0:
            sig[i] = 1
        elif z <= -CFG["quant_z"] and rets[i] < 0:
            sig[i] = -1
    return sig


def _engulf_signals(candles, warmup=None, mode="engulf"):
    """The uncached computation (see engulf_signals)."""
    if not CFG["legacy_arrow"]:
        return _quant_signals(candles, warmup)
    warmup = CFG["warmup"] if warmup is None else warmup
    n = len(candles)
    sig = [0] * n
    if n < 2:
        return sig
    closes = [c[4] for c in candles]
    emas = [ema(closes, p) for p in RIBBON]
    for i in range(1, n):
        if i + 1 < warmup:
            continue
        _t, o, h, l, c = candles[i]
        vals = [e[i] for e in emas]
        rh, rl = max(vals), min(vals)
        if mode == "trend":
            n_up = sum(1 for e in emas if e[i] > e[i - 1])
            n_dn = sum(1 for e in emas if e[i] < e[i - 1])
            if c > o and c > rh and n_up >= TREND_MIN_EMAS:
                sig[i] = 1
            elif c < o and c < rl and n_dn >= TREND_MIN_EMAS:
                sig[i] = -1
            continue
        if not (h > rh and l < rl):
            continue
        up = all(e[i] > e[i - 1] for e in emas)
        down = all(e[i] < e[i - 1] for e in emas)
        if c > o and up:
            sig[i] = 1
        elif c < o and down:
            sig[i] = -1
    return sig


def is_breakout(candles, i, direction, n=None):
    n = CFG["breakout_n"] if n is None else n
    if i < n:
        return False
    if direction > 0:
        return candles[i][4] > max(c[2] for c in candles[i - n:i])
    return candles[i][4] < min(c[3] for c in candles[i - n:i])


def _came_from_decline(candles, a, window=None):
    """True if, in the ``window`` candles before arrow ``a``, price closed below its trailing average
    (i.e. the option was falling / sitting under its own recent average before it broke up)."""
    window = CFG["decline_window"] if window is None else window
    closes = [c[4] for c in candles]
    L = max(5, int(CFG["quant_lookback"]))
    for i in range(max(1, a - window), a):
        base = closes[max(0, i - L):i]
        if base and closes[i] < sum(base) / len(base):          # closed under its own recent average
            return True
    return False


def spot_leaning(candles, direction):
    """(ok, text): has spot NOT moved against the signal over the last few candles? Judged in standard
    deviations of its own recent 1-candle returns, so it adapts to how quiet or fast the day is."""
    lb = int(CFG["spot_lean_lookback"])
    L = max(5, int(CFG["quant_lookback"]))
    if len(candles) < max(L + 1, lb + 1):
        return False, "not enough spot candles"
    closes = [c[4] for c in candles]
    rets = [((closes[i] - closes[i - 1]) / closes[i - 1]) if closes[i - 1] else 0.0 for i in range(len(closes) - L, len(closes))]
    mean = sum(rets) / L
    sd = max((sum((r - mean) ** 2 for r in rets) / L) ** 0.5, 1e-4) * (lb ** 0.5)
    move = (closes[-1] - closes[-1 - lb]) / closes[-1 - lb] * (1 if direction > 0 else -1)
    z = move / sd
    return z >= -CFG["spot_oppose_sd"], f"spot {z:+.1f} sd {'with' if z >= 0 else 'against'} the signal"


def scan(candles, direction, lookback=None, n=None, warmup=None, mode="engulf", from_decline=False, early=False):
    """Look for ``arrow (direction) -> breakout`` in the last ``lookback`` closed candles.

    state: WARMUP | NO_ARROW | ARROW (arrow seen, waiting for breakout) | BREAKOUT.
    The newest arrow that already has a breakout after it wins.
    """
    lookback = CFG["arrow_lookback"] if lookback is None else lookback
    warmup = CFG["warmup"] if warmup is None else warmup
    res = {"state": "WARMUP", "arrow_time": None, "breakout_time": None, "candles": len(candles)}
    if len(candles) < warmup:
        return res
    sig = engulf_signals(candles, warmup, mode)
    first = max(0, len(candles) - lookback)
    arrows = [i for i in range(first, len(candles)) if sig[i] == direction]
    if from_decline and direction > 0:
        arrows = [i for i in arrows if _came_from_decline(candles, i)]
    if not arrows:
        res["state"] = "NO_ARROW"
        return res
    res["state"] = "ARROW"
    res["arrow_time"] = candles[arrows[-1]][0]
    for a in reversed(arrows):
        for j in range(a + 1, len(candles)):
            if is_breakout(candles, j, direction, n):
                res.update(state="BREAKOUT", arrow_time=candles[a][0], breakout_time=candles[j][0])
                return res
    if early and arrows[-1] >= len(candles) - int(CFG["early_fresh"]):
        # EARLY entry: a fresh qualifying thrust is itself the entry; do not wait for the breakout to print
        res.update(state="BREAKOUT", breakout_time=candles[arrows[-1]][0], early=True)
    return res


# ------------------------------------------------------------------ candle book
class CandleBook:
    """Minute candles for the spot and for every (strike, side) option, built from snapshots."""

    def __init__(self):
        self.key = None
        self.series = {}
        self.last_tick = None          # DATA time (market timestamp) of the latest snapshot

    def reset(self, key=None):
        self.key = key
        self.series = {}
        self.last_tick = None

    @staticmethod
    def _bucket(ts):
        m = max(1, int(CFG["candle_minutes"]))
        return ts.replace(second=0, microsecond=0, minute=ts.minute - ts.minute % m)

    def _add(self, name, t, price):
        if price is None:
            return
        s = self.series.setdefault(name, [])
        if s and s[-1][0] == t:
            c = s[-1]
            c[2] = max(c[2], price); c[3] = min(c[3], price); c[4] = price
        elif not s or t > s[-1][0]:
            s.append([t, price, price, price, price])

    def add_tick(self, ts, spot, rows):
        """rows: iterable of (strike, ce_ltp, pe_ltp)."""
        if self.last_tick is None or ts > self.last_tick:
            self.last_tick = ts
        t = self._bucket(ts)
        self._add(SPOT, t, _num(spot))
        for strike, ce, pe in rows:
            k = _num(strike)
            if k is None:
                continue
            self._add((k, "CE"), t, _num(ce))
            self._add((k, "PE"), t, _num(pe))

    def merge_history(self, other):
        """Prepend an older book's candles that finished before our first candle."""
        for name, old in other.series.items():
            cur = self.series.get(name)
            if not cur:
                self.series[name] = [c[:] for c in old]
                continue
            first = cur[0][0]
            self.series[name] = [c[:] for c in old if c[0] < first] + cur

    def last_price(self, name):
        """Latest price of a series (includes the still-forming candle), or None."""
        s = self.series.get(name)
        return s[-1][4] if s else None

    def closed(self, name, now):
        cur = self._bucket(now)
        return [c for c in self.series.get(name, []) if c[0] < cur]


def book_from_rows(history):
    """history: iterable of (datetime, spot, [(strike, ce, pe), ...]) oldest first."""
    b = CandleBook()
    for ts, spot, rows in history:
        b.add_tick(ts, spot, rows)
    return b


# ------------------------------------------------------------------ entry check
def _fmt(t):
    return t.strftime("%H:%M") if t else "—"


def evaluate_entry(book, side, strike, alert_time, now, profile=None):
    """Entry status for one alert.

    Returns {"status": READY|WAIT|EXPIRED|OFF, "event_start": datetime|None, "detail": str,
             "spot": scan, "option": scan, "profile": name}. With the default STRICT profile READY needs
    arrow + breakout on BOTH charts; other profiles (see PROFILES) may not need the spot chart.
    """
    pname = str(profile if isinstance(profile, str) else DEFAULT_PROFILE).upper()
    pc = profile_cfg(profile)
    if not CFG["enabled"]:
        return {"status": "OFF", "event_start": None, "detail": "entry check is off", "spot": None, "option": None}
    side = str(side or "").upper()
    side = "CE" if side.startswith(("CE", "CALL")) else "PE" if side.startswith(("PE", "PUT")) else ""
    k = _num(strike)
    if not side or k is None:
        return {"status": "WAIT", "event_start": None, "detail": "alert has no strike/side", "spot": None, "option": None}
    spot_dir = 1 if side == "CE" else -1           # CE needs spot up; PE needs spot down
    early = bool(CFG.get("early_entry"))
    spot_c = book.closed(SPOT, now)
    spot = scan(spot_c, spot_dir, mode=pc["arrow"])
    opt = scan(book.closed((k, side), now), 1, mode=pc["arrow"], from_decline=bool(CFG.get("from_decline")), early=early)
    spot_text = None
    if early and pc["spot_required"]:
        ok_s, spot_text = spot_leaning(spot_c, spot_dir)
        spot = {"state": "BREAKOUT" if ok_s else "NO_ARROW", "arrow_time": None,
                "breakout_time": opt.get("breakout_time"), "candles": len(spot_c)}      # the bought option must break out upward
    opt_ok = opt["state"] == "BREAKOUT"
    ok = opt_ok and (spot["state"] == "BREAKOUT" or not pc["spot_required"])

    def line(name, r, arrow):
        if r["state"] == "WARMUP":
            return f"{name}: warming up ({r['candles']}/{CFG['warmup']} candles)"
        if r["state"] == "NO_ARROW":
            return f"{name}: no {arrow} thrust"
        if r["state"] == "ARROW":
            return f"{name}: {arrow} thrust {_fmt(r['arrow_time'])}, waiting breakout"
        if r.get("early"):
            return f"{name}: {arrow} thrust {_fmt(r['arrow_time'])} → early entry"
        return f"{name}: {arrow} thrust {_fmt(r['arrow_time'])} → breakout {_fmt(r['breakout_time'])}"

    spot_line = (f"Spot: {spot_text}" if spot_text else
                 line("Spot" if pc["spot_required"] else "Spot (not required)", spot, "▲" if spot_dir > 0 else "▼"))
    detail = " | ".join((spot_line,
                         line(f"{int(k)} {side}", opt, "▲ (from decline)" if CFG.get("from_decline") else "▲")))
    age_min = (now - alert_time).total_seconds() / 60.0 if alert_time else 0.0
    if ok:
        status = "READY"
    elif age_min > CFG["wait_minutes"]:
        status = "EXPIRED"
    else:
        status = "WAIT"
    ev = (spot["breakout_time"] if spot["state"] == "BREAKOUT" else opt["breakout_time"]) if ok else None
    return {"status": status, "event_start": ev, "detail": detail, "spot": spot, "option": opt, "profile": pname}


def parse_time(text):
    """Best-effort parse of an alert/snapshot timestamp to a naive datetime."""
    t = str(text or "").strip().replace("T", " ").split("+")[0].rstrip("Z")
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M",
                "%d-%b-%Y %H:%M:%S", "%d-%b-%Y %H:%M"):
        try:
            return datetime.strptime(t, fmt)
        except ValueError:
            continue
    return None


def seed_book_from_db(raw, symbol, expiry, now=None, minutes=None, until=None, all_ticks=False, strikes=None):
    """Back-fill candles from today's stored snapshots so the EMA ribbon is warm at start-up.

    Reads the last ``minutes`` of stored snapshots (default: warmup + lookback + 15), keeping the
    first and last snapshot of each candle minute -- enough for open/high/low/close without
    reading every stored chain. Runs in a worker thread; merge the result with
    ``CandleBook.merge_history``.

    ``until``: ignore snapshots after this time (used to replay a past alert); ``all_ticks``: keep
    every snapshot of a minute instead of just the first and last, so highs/lows match what a live
    run would have seen (slower; used by the EOD entry replay). ``strikes``: only build candles for
    these strikes (the replay needs one); the spot is always built.
    """
    now = now or datetime.now()
    minutes = minutes or (CFG["warmup"] + CFG["arrow_lookback"] + 15) * max(1, int(CFG["candle_minutes"]))
    since = now - timedelta(minutes=minutes)
    headers = raw.get_snapshots_for_expiry(symbol, expiry, trading_date=now.date()) or []
    picked, last_bucket = [], None
    stamped = []
    for h in headers:
        ts = parse_time(h.get("market_timestamp"))
        if ts is not None and ts >= since and (until is None or ts <= until):
            stamped.append((ts, h))
    by_minute = {}
    for ts, h in stamped:
        by_minute.setdefault(CandleBook._bucket(ts), []).append((ts, h))
    for _bucket, items in sorted(by_minute.items()):
        if all_ticks:
            picked.extend(items)
            continue
        picked.append(items[0])
        if len(items) > 1:
            picked.append(items[-1])
    history = []
    want = None if strikes is None else {k for k in (_num(x) for x in strikes) if k is not None}
    for ts, h in picked:
        rows = []
        for r in raw.get_strikes_for_snapshot(symbol, h["snapshot_id"]) or []:
            if want is not None and _num(r.get("strike")) not in want:
                continue
            rows.append((r.get("strike"), r.get("ce_ltp"), r.get("pe_ltp")))
        history.append((ts, h.get("underlying_value"), rows))
    return book_from_rows(history)
