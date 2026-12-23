"""Exit learning: the trailing-exit rule learns from the user's exit ratings and from the Events.

Pure Python (no Qt, no DB) -- the trade log rows go in, the exit rule comes out.

Two sources of learning, both small, bounded and auditable (same philosophy as
feedback_learning.py):

1. USER RATINGS of a closed trade's exit
     GOOD       the exit was fine
     TOO_EARLY  it got out before the move ended   -> wider trail, longer hold
     TOO_LATE   it gave back too much              -> tighter trail, shorter hold
     BAD        it was wrong for another reason     -> counted, never moves the rule
   Ratings are pooled per Event when that Event has enough rated trades, otherwise
   per instrument.

2. EVENT PATTERN: trades that came from the same lead Event show how long that Event's
   move usually takes to peak. When an Event has enough closed trades, the hold time for
   its next trade follows that time-to-peak (the move is over about then).

Safety:
* With no ratings and no Event history the output is exactly the default rule
  (20% trail, 30 minute hold), so shipping this changes nothing until you rate exits.
* Nothing moves until MIN_RATINGS ratings exist; the effect ramps in up to FULL_AT. The LEARNED READY track
  (app.py) calls with min_ratings=1, so there every saved rating moves the rule a little (1/FULL_AT of the swing).
* Every value is clamped (trail 10-35 %, hold 15-60 min).
* Old ratings fade (half-life 60 days).
* The rule a trade actually used is stored on its row, so every result stays explainable.
"""
from __future__ import annotations

from datetime import datetime
from statistics import median

RATINGS = ("GOOD", "TOO_EARLY", "TOO_LATE", "BAD")

BASE = {"trail_pct": 20.0, "max_hold_min": 30}
TRAIL_LIMITS = (10.0, 35.0)
HOLD_LIMITS = (15, 60)

MIN_RATINGS = 5          # ratings needed before the rule moves at all (the LEARNED track passes min_ratings=1)
FULL_AT = 15             # ratings at which the effect reaches its cap
MIN_EVENT_TRADES = 3     # closed trades an Event needs before it shapes the hold time
MIN_EVENT_RATINGS = 3    # rated trades an Event needs before its own ratings are used
HALF_LIFE_DAYS = 60.0
TRAIL_SWING = 0.35       # at full evidence + all one-sided ratings: trail x 0.65 .. x 1.35
HOLD_SWING = 0.50
TS_FMT = "%Y-%m-%d %H:%M:%S"


def _parse(s):
    if isinstance(s, datetime):
        return s
    try:
        return datetime.strptime(str(s)[:19], TS_FMT)
    except (TypeError, ValueError):
        return None


def _num(v):
    try:
        if v is None or v == "":
            return None
        f = float(v)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


def _clamp(v, lo, hi):
    return max(lo, min(hi, v))


def normalize_rating(value):
    v = str(value or "").strip().upper().replace(" ", "_")
    if v in ("CLEAR", "", "NONE"):
        return "CLEAR"
    if v in RATINGS:
        return v
    raise ValueError(f"Unknown exit rating: {value!r}")


def time_to_peak_min(rec):
    """Minutes from READY to the best price seen (None if unknown)."""
    ready, peak = _parse(rec.get("ready_time")), _parse(rec.get("peak_time"))
    if ready is None or peak is None or peak < ready:
        return None
    return (peak - ready).total_seconds() / 60.0


def give_back_pct(rec):
    """How much of the peak price the exit gave up, in % of the peak."""
    pk, ex = _num(rec.get("peak_price")), _num(rec.get("exit_price"))
    if not pk or ex is None or pk <= 0:
        return None
    return round((pk - ex) / pk * 100.0, 1)


def _weight(rec, now):
    t = _parse(rec.get("rated_at")) or _parse(rec.get("exit_time")) or now
    age = max(0.0, (now - t).total_seconds() / 86400.0)
    return 0.5 ** (age / HALF_LIFE_DAYS)


def _rated(trades, instrument=None, event_id=None):
    out = []
    for r in trades:
        if r.get("status") != "CLOSED" or r.get("exit_rating") not in RATINGS:
            continue
        if instrument and str(r.get("instrument") or "").upper() != str(instrument).upper():
            continue
        if event_id is not None and str(r.get("event_id") or "") != str(event_id):
            continue
        out.append(r)
    return out


def rating_effect(rated, now=None, min_ratings=None):
    """-> (trail_mult, hold_mult, n, score). score>0 = exits were too early, <0 = too late."""
    now = now or datetime.now()
    mr = MIN_RATINGS if min_ratings is None else int(min_ratings)
    n = len(rated)
    if n < mr:
        return 1.0, 1.0, n, 0.0
    early = late = total = 0.0
    for r in rated:
        w = _weight(r, now)
        total += w
        if r["exit_rating"] == "TOO_EARLY":
            early += w
        elif r["exit_rating"] == "TOO_LATE":
            late += w
    score = (early - late) / total if total > 0 else 0.0     # GOOD / BAD only dilute
    ramp = _clamp((n - mr + 1) / float(FULL_AT - mr + 1), 0.0, 1.0)
    return 1.0 + TRAIL_SWING * score * ramp, 1.0 + HOLD_SWING * score * ramp, n, score


def event_profile(trades, event_id):
    """Typical time-to-peak of this Event's closed trades, or None if too little history."""
    if event_id is None:
        return None
    ttp, gb = [], []
    for r in trades:
        if r.get("status") != "CLOSED" or str(r.get("event_id") or "") != str(event_id):
            continue
        t = time_to_peak_min(r)
        if t is not None:
            ttp.append(t)
        g = give_back_pct(r)
        if g is not None:
            gb.append(g)
    if len(ttp) < MIN_EVENT_TRADES:
        return None
    return {"n": len(ttp), "median_time_to_peak_min": round(median(ttp), 1),
            "median_give_back_pct": round(median(gb), 1) if gb else None}


def compute_exit_params(trades, instrument=None, event_id=None, now=None, min_ratings=None):
    """The exit rule for the NEXT trade.

    ``trades``: iterable of trade-log records. Returns
    {trail_pct, max_hold_min, source, n_ratings, n_event_trades, note}.
    """
    now = now or datetime.now()
    mr = MIN_RATINGS if min_ratings is None else int(min_ratings)
    trades = list(trades)
    trail, hold = BASE["trail_pct"], float(BASE["max_hold_min"])
    source, parts = "DEFAULT", []

    prof = event_profile(trades, event_id)
    if prof:
        hold = prof["median_time_to_peak_min"] * 1.25
        source = "EVENT"
        parts.append(f"Event #{event_id}: moves peak after ~{prof['median_time_to_peak_min']:g} min "
                     f"(n={prof['n']})")

    ev_rated = _rated(trades, event_id=event_id) if event_id is not None else []
    if len(ev_rated) >= MIN_EVENT_RATINGS:
        pool, scope = ev_rated, f"Event #{event_id}"
    else:
        pool, scope = _rated(trades, instrument=instrument), (str(instrument or "all").upper())
    t_mult, h_mult, n, score = rating_effect(pool, now, mr)
    if n >= mr:
        trail *= t_mult
        hold *= h_mult
        if source == "DEFAULT":
            source = "RATINGS"
        parts.append(f"{scope}: {n} exit ratings, "
                     + ("too early" if score > 0.05 else "too late" if score < -0.05 else "balanced"))
    elif pool:
        parts.append(f"{scope}: {n}/{mr} exit ratings (not enough to change anything yet)")

    trail = round(_clamp(trail, *TRAIL_LIMITS) * 2) / 2.0
    hold = int(round(_clamp(hold, *HOLD_LIMITS)))
    return {"trail_pct": trail, "max_hold_min": hold, "source": source, "n_ratings": n,
            "n_event_trades": prof["n"] if prof else 0,
            "note": "; ".join(parts) or "default rule (no exit learning yet)"}


def summary_text(trades, now=None):
    """One line per instrument for the learning label."""
    trades = list(trades)
    insts = sorted({str(r.get("instrument") or "").upper() for r in trades if r.get("instrument")})
    if not insts:
        return "Exit learning: no trades yet."
    lines = []
    for inst in insts:
        p = compute_exit_params(trades, inst, None, now)
        n = len(_rated(trades, instrument=inst))
        lines.append(f"{inst}: trail {p['trail_pct']:g}% · hold {p['max_hold_min']} min "
                     f"({n} exit ratings{'' if n >= MIN_RATINGS else f', needs {MIN_RATINGS}'})")
    return "Exit learning — " + " | ".join(lines)
