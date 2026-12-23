"""Strike learning: which strike offset (ATM, +1, -1 ...) actually made money, per side.

Pure Python (no Qt, no DB). Alerts and trade-log records go in, a small score bonus per
(side, offset) comes out. The live strike ranking (quantlense_engine.rank_live_option_candidates)
adds that bonus to each candidate's score, so it only BREAKS CLOSE CALLS -- it can never lift an
untradable or illiquid strike (those are filtered out before ranking) and it is capped.

Safety (same philosophy as exit_learning.py / feedback_learning.py):
* Nothing changes until there are enough closed trades (MIN_TOTAL overall, MIN_BUCKET per offset).
* Each offset's average result is shrunk toward the side's overall average (K pseudo-trades), so a
  couple of lucky trades cannot create a preference.
* The bonus is clamped to +/- MAX_BONUS score points (the ranking scale is 0-100).
* Old trades fade (half-life 60 days).
* Only the result of the trade (pnl %) is used -- never the strike's own pre-trade score.

Honest limit: it only learns from strikes QuantLens actually recommended and you traded, so an
offset it never picked has no evidence and gets no bonus.
"""
from __future__ import annotations

import json
from datetime import datetime

MIN_TOTAL = 15          # closed trades needed (per side) before any bonus
MIN_BUCKET = 5          # closed trades needed at one offset
SHRINK_K = 5.0          # pseudo-trades pulling an offset toward the side average
PNL_PER_POINT = 10.0    # 10 percentage points of average pnl = 1 score point
MAX_BONUS = 4.0         # score points (hysteresis is 3.0, so it can decide near-ties only)
MAX_OFFSET = 6
HALF_LIFE_DAYS = 60.0


def _num(v):
    try:
        if v is None or v == "":
            return None
        f = float(v)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


def _side(v):
    s = str(v or "").strip().upper()
    return "CE" if s.startswith(("CE", "CALL")) else "PE" if s.startswith(("PE", "PUT")) else None


def alert_offset(alert):
    """ATM-relative strike offset the alert recommended (rounded to a whole step), or None."""
    cand = alert.get("trade_candidate_json")
    try:
        cand = json.loads(cand) if isinstance(cand, str) else cand
    except (TypeError, ValueError):
        cand = None
    off = _num((cand or {}).get("relative_strike_offset")) if isinstance(cand, dict) else None
    if off is None:
        off = _num(alert.get("recommended_relative_strike"))
    if off is None:
        return None
    return int(max(-MAX_OFFSET, min(MAX_OFFSET, round(off))))


def _weight(ts, now):
    try:
        t = datetime.strptime(str(ts or "")[:19], "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return 1.0
    return 0.5 ** (max(0.0, (now - t).total_seconds() / 86400.0) / HALF_LIFE_DAYS)


def build(alerts, trades, now=None):
    """-> {"prior": {"CE|0": bonus, ...}, "sides": {side: {...stats...}}, "built_at": str}.

    ``trades`` maps alert_id (str) -> trade-log record; only CLOSED trades with a pnl count.
    FINGERPRINT / blind-test alerts are included only if they were really traded (they have a
    closed trade record), exactly like any other alert.
    """
    now = now or datetime.now()
    rows = {"CE": [], "PE": []}
    for a in alerts or []:
        t = (trades or {}).get(str(a.get("alert_id")))
        if not t or str(t.get("status") or "").upper() != "CLOSED":
            continue
        pnl = _num(t.get("pnl_pct"))
        side = _side(a.get("recommended_side"))
        off = alert_offset(a)
        if pnl is None or side is None or off is None:
            continue
        rows[side].append((off, pnl, _weight(a.get("created_at"), now)))

    prior, sides = {}, {}
    for side, data in rows.items():
        total_w = sum(w for _, _, w in data)
        info = {"n": len(data), "mean_pnl": None, "offsets": {}, "active": False}
        sides[side] = info
        if not data or total_w <= 0:
            continue
        m0 = sum(p * w for _, p, w in data) / total_w
        info["mean_pnl"] = round(m0, 2)
        info["active"] = len(data) >= MIN_TOTAL
        buckets = {}
        for off, p, w in data:
            b = buckets.setdefault(off, [0.0, 0.0, 0])
            b[0] += w; b[1] += p * w; b[2] += 1
        for off, (bw, bp, n) in sorted(buckets.items()):
            mean_b = bp / bw if bw else m0
            shrunk = (bw * mean_b + SHRINK_K * m0) / (bw + SHRINK_K)
            bonus = 0.0
            if info["active"] and n >= MIN_BUCKET:
                bonus = max(-MAX_BONUS, min(MAX_BONUS, (shrunk - m0) / PNL_PER_POINT))
            info["offsets"][str(off)] = {"n": n, "mean_pnl": round(mean_b, 2),
                                         "shrunk_pnl": round(shrunk, 2), "bonus": round(bonus, 2)}
            if bonus:
                prior[f"{side}|{off}"] = round(bonus, 3)
    return {"built_at": now.strftime("%Y-%m-%d %H:%M:%S"), "prior": prior, "sides": sides}


def prior_lookup(prior):
    """{"CE|0": 1.2} -> {("CE", 0): 1.2}"""
    out = {}
    for k, v in (prior or {}).items():
        try:
            side, off = k.split("|")
            out[(side, int(off))] = float(v)
        except (ValueError, TypeError):
            continue
    return out


def describe(side_info):
    if not side_info or not side_info.get("n"):
        return "no closed trades yet"
    if not side_info.get("active"):
        return f"{side_info['n']} closed trades - needs {MIN_TOTAL} before it affects strike choice"
    parts = [f"{int(k):+d}: {v['bonus']:+.1f} ({v['n']} trades, avg {v['mean_pnl']:+.0f}%)"
             for k, v in sorted(side_info["offsets"].items(), key=lambda kv: int(kv[0]))]
    return "; ".join(parts)
