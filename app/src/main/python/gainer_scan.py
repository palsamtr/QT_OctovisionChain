"""Daily top-gainer scan: find the tradable option strikes that really blasted, and the same-side strikes that did not.

Pure Python (no Qt, no DB). The engine hands in one day's snapshots for one expiry:

    snaps = [{"ts": "2026-11-02 09:31:00", "spot": 24510.0,
              "rows": {24500.0: {"ce": {"ltp":..,"bid":..,"ask":..,"volume":..},
                                  "pe": {...}}, ...}}, ...]          # chronological

What it does, per side (CE and PE separately):
  1. For every strike, find the biggest low -> later-peak rise of its premium (the "multiple").
  2. The START is where the move first became catchable: the first point after the low where the premium is
     up ``start_frac`` from the low. (Marking the exact low would be hindsight nobody can trade.)
  3. A candidate must be tradable AT THE START: premium >= ``min_start_premium``, a real two-sided quote with a
     sane spread, and some volume. This removes the Rs 0.5 -> Rs 3 "blasts" on dead strikes.
  4. Rank by multiple; keep the top N.
  5. For each gainer, the same-side losers: neighbouring strikes (within ``loser_steps``), tradable at the same
     start, that returned the least over the same window. These are the "looked fine, did not pay" strikes.
  6. Also record whether spot was leaning WITH the option move just before the start (used to learn whether
     the "spot must not oppose" rule helps or only blocks option-led blasts).
"""
from __future__ import annotations

import math

CFG = {
    "top_n": 5,
    "min_start_premium": 5.0,     # Rs, at the catchable start
    "min_low_premium": 0.5,       # ignore series whose low is below this (multiples are noise)
    "start_frac": 0.15,           # start = first point this much above the low
    "max_spread": 0.25,           # (ask - bid) / mid at the start
    "min_points": 6,              # snapshots a strike must have
    "blast_multiple": 5.0,        # flag "5x"
    "loser_steps": 3,             # neighbours within this many strike steps
    "loser_count": 3,
    "spot_lookback": 5,           # snapshots of spot before the start
    "spot_rule_min_events": 8,    # option events needed before the spot rule may be relaxed
    "spot_rule_against_frac": 0.25,   # relax when at least this share of blasts had spot moving AGAINST them
}


def _num(v):
    try:
        if v is None or v == "":
            return None
        f = float(v)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


def _quote_ok(q, cfg):
    bid, ask = _num(q.get("bid")), _num(q.get("ask"))
    if bid is None or ask is None or bid <= 0 or ask <= 0 or ask < bid:
        return False, None
    mid = (bid + ask) / 2.0
    sp = (ask - bid) / mid if mid > 0 else None
    return (sp is not None and sp <= cfg["max_spread"]), sp


def _step(strikes):
    ks = sorted(set(strikes))
    gaps = [b - a for a, b in zip(ks, ks[1:]) if b - a > 1e-9]
    return min(gaps) if gaps else None


def _series(snaps, side):
    """{strike: [(snap_index, quote dict)]} for strikes with a positive premium."""
    out = {}
    for i, s in enumerate(snaps):
        for k, r in (s.get("rows") or {}).items():
            q = (r or {}).get(side.lower()) or {}
            ltp = _num(q.get("ltp"))
            if ltp is not None and ltp > 0:
                out.setdefault(float(k), []).append((i, q))
    return out


def _best_rise(pts):
    """pts: [(snap_index, ltp)] -> (low_pos, peak_pos, multiple) for the biggest low->later-peak rise, or None."""
    best = None
    lo_pos = 0
    for j, (_i, p) in enumerate(pts):
        if p < pts[lo_pos][1]:
            lo_pos = j
        if j > lo_pos and pts[lo_pos][1] > 0:
            m = p / pts[lo_pos][1]
            if best is None or m > best[2]:
                best = (lo_pos, j, m)
    return best


def _spot_lean(snaps, start_i, sign, cfg):
    """% move of spot over the snapshots before the start, signed so + means "with the option's direction"."""
    lb = int(cfg["spot_lookback"])
    a, b = start_i - lb, start_i
    if a < 0:
        return None
    s0, s1 = _num(snaps[a].get("spot")), _num(snaps[b].get("spot"))
    if not s0 or s1 is None:
        return None
    return (s1 - s0) / s0 * 100.0 * sign


def find_gainers(snaps, side, cfg=None):
    """Top tradable gainers of one side. Each: dict(side, strike, low_i, start_i, peak_i, low, start, peak, multiple,
    catch_multiple, spread, is_blast, spot_lean, losers)."""
    cfg = {**CFG, **(cfg or {})}
    side = side.upper()
    ser = _series(snaps, side)
    step = _step(ser.keys())
    sign = 1.0 if side == "CE" else -1.0          # CE blast = spot up, PE blast = spot down
    cands = []
    for k, rows in ser.items():
        if len(rows) < cfg["min_points"]:
            continue
        pts = [(i, _num(q.get("ltp"))) for i, q in rows]
        br = _best_rise(pts)
        if br is None:
            continue
        lo_pos, pk_pos, mult = br
        low = pts[lo_pos][1]
        peak = pts[pk_pos][1]
        if low < cfg["min_low_premium"] or mult <= 1.0:
            continue
        # catchable start: first point after the low where the premium is up start_frac
        st_pos = None
        for j in range(lo_pos, pk_pos + 1):
            if pts[j][1] >= low * (1.0 + cfg["start_frac"]):
                st_pos = j
                break
        if st_pos is None:
            continue
        start = pts[st_pos][1]
        q = rows[st_pos][1]
        qok, sp = _quote_ok(q, cfg)
        if start < cfg["min_start_premium"] or not qok or (_num(q.get("volume")) or 0) <= 0:
            continue
        cands.append({
            "side": side, "strike": k,
            "low_i": pts[lo_pos][0], "start_i": pts[st_pos][0], "peak_i": pts[pk_pos][0],
            "low": low, "start": start, "peak": peak,
            "multiple": mult, "catch_multiple": peak / start if start > 0 else None,
            "spread": sp, "is_blast": mult >= cfg["blast_multiple"],
            "spot_lean": _spot_lean(snaps, pts[st_pos][0], sign, cfg),
        })
    cands.sort(key=lambda c: c["multiple"], reverse=True)
    top = cands[:int(cfg["top_n"])]
    for c in top:
        c["losers"] = pair_losers(snaps, c, ser, step, cfg)
    return top


def pair_losers(snaps, gainer, ser, step, cfg=None):
    """Same-side neighbours of ``gainer`` (tradable at its start) ranked by how little they returned to its peak."""
    cfg = {**CFG, **(cfg or {})}
    if not step:
        return []
    si, pi = gainer["start_i"], gainer["peak_i"]
    out = []
    for k, rows in ser.items():
        if abs(k - gainer["strike"]) < 1e-9 or abs(k - gainer["strike"]) > cfg["loser_steps"] * step + 1e-9:
            continue
        by_i = {i: q for i, q in rows}
        q0, q1 = by_i.get(si), by_i.get(pi)
        if not q0 or not q1:
            continue
        p0, p1 = _num(q0.get("ltp")), _num(q1.get("ltp"))
        if not p0 or p1 is None or p0 < cfg["min_start_premium"]:
            continue
        ok, sp = _quote_ok(q0, cfg)
        if not ok or (_num(q0.get("volume")) or 0) <= 0:
            continue
        out.append({"strike": k, "start": p0, "end": p1, "ret_pct": (p1 - p0) / p0 * 100.0, "spread": sp})
    out.sort(key=lambda r: r["ret_pct"])
    return out[:int(cfg["loser_count"])]


def scan_day(snaps, cfg=None):
    """{"CE": [...], "PE": [...]} top gainers with losers, timestamps filled in."""
    res = {}
    for side in ("CE", "PE"):
        g = find_gainers(snaps, side, cfg)
        for c in g:
            for key in ("low", "start", "peak"):
                c[f"{key}_ts"] = snaps[c[f"{key}_i"]].get("ts")
        res[side] = g
    return res


def learn_spot_rule(leans, cfg=None):
    """leans: pre-start spot lean (%, + = with the option move) of each recorded option blast.

    The early-entry check "spot must not oppose the signal" is only worth keeping if blasts usually have spot behind
    them. When a meaningful share of your blasts started with spot moving AGAINST them (IV / gamma led), the check
    would have blocked them, so it is relaxed (never blocks). Needs ``spot_rule_min_events`` events."""
    cfg = {**CFG, **(cfg or {})}
    vals = [v for v in leans if v is not None]
    n = len(vals)
    if n < cfg["spot_rule_min_events"]:
        return {"relax": False, "n": n, "against_frac": None,
                "text": f"spot rule unchanged: needs {cfg['spot_rule_min_events']}+ option events with spot data (has {n})"}
    against = sum(1 for v in vals if v < 0) / n
    relax = against >= cfg["spot_rule_against_frac"]
    return {"relax": relax, "n": n, "against_frac": against,
            "text": (f"{against:.0%} of your {n} blasts started with spot moving against them - "
                     + ("the 'spot must not oppose' check is OFF so it does not block them" if relax
                        else "below the limit, so the 'spot must not oppose' check stays ON"))}
