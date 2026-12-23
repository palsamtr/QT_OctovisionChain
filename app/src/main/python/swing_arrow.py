"""Recent-low + first-arrow confirmation (the "arrow after the low" rule).

The trader's rule, read off the TradingView chart: price makes a recent LOW, then the
EMA-ribbon engulf arrow (arrow_breakout.engulf_signals) prints. The FIRST arrow after the low is
the entry arrow; later arrows are chasing. Mirror image for a falling direction (recent HIGH,
then a down arrow).

Pure function, no Qt, no I/O. Candle = [t, o, h, l, c], oldest first, CLOSED candles only.
"""
from __future__ import annotations

import arrow_breakout as ab

CFG = {
    "low_lookback": 40,     # the recent low/high is searched in the last N closed candles
    "max_arrow_gap": 10,    # the first arrow must print within N candles after the low
    "max_arrow_age": 5,     # ... and be at most N candles old (else we would be chasing)
    "min_low_depth": 1,     # the low must be at least this many candles before the last one
}


def confirm(candles, direction=1, mode="engulf", warmup=None, cfg=None):
    """state: WARMUP | NO_LOW | NO_ARROW | LATE_ARROW | STALE_ARROW | CONFIRMED.

    direction +1: recent low then an UP arrow (buy the option, or spot up for CE).
    direction -1: recent high then a DOWN arrow (spot down for PE).
    Returns a dict with low_time, arrow_time, gap (candles low->arrow), age (candles since
    arrow), arrow_count (arrows after the low) and a human ``detail``.
    """
    c = dict(CFG, **(cfg or {}))
    warmup = ab.CFG["warmup"] if warmup is None else warmup
    n = len(candles)
    res = {"state": "WARMUP", "low_time": None, "arrow_time": None, "gap": None,
           "age": None, "arrow_count": 0, "detail": f"warming up ({n}/{warmup} candles)"}
    if n < warmup:
        return res
    first = max(0, n - int(c["low_lookback"]))
    if direction > 0:
        idx = min(range(first, n), key=lambda i: (candles[i][3], -i))   # lowest low, latest on a tie
    else:
        idx = max(range(first, n), key=lambda i: (candles[i][2], i))    # highest high, latest on a tie
    res["low_time"] = candles[idx][0]
    if n - 1 - idx < int(c["min_low_depth"]):
        res.update(state="NO_LOW", detail="price is still making the low/high (no candle after it)")
        return res
    sig = ab.engulf_signals(candles, warmup, mode)
    arrows = [i for i in range(idx + 1, n) if sig[i] == direction]
    res["arrow_count"] = len(arrows)
    if not arrows:
        res.update(state="NO_ARROW", detail="no arrow after the recent " + ("low" if direction > 0 else "high"))
        return res
    a = arrows[0]
    res.update(arrow_time=candles[a][0], gap=a - idx, age=n - 1 - a)
    if res["gap"] > int(c["max_arrow_gap"]):
        res.update(state="LATE_ARROW", detail=f"first arrow came {res['gap']} candles after the low (max {c['max_arrow_gap']})")
    elif res["age"] > int(c["max_arrow_age"]):
        res.update(state="STALE_ARROW", detail=f"first arrow is {res['age']} candles old (max {c['max_arrow_age']}) - chasing")
    else:
        res.update(state="CONFIRMED", detail=f"first arrow {res['gap']} candles after the low, {res['age']} candles ago"
                                             + (f", {len(arrows)} arrows since" if len(arrows) > 1 else ""))
    return res
