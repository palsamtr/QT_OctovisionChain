"""End-of-day alert review helpers.

At the close the trader reviews the whole day's alerts in one sitting.  To make
that quick, each alert is shown with what the market actually did afterwards
(how far the underlying moved in the alert's favour / against it before the
close) and a *suggested* verdict.  Suggestions are only hints: nothing is saved
as feedback until the trader confirms it.

Pure functions, no DB access.
"""
from __future__ import annotations

from typing import Any, Dict, Optional, Sequence, Tuple

UP_SIDES = ("CE", "CALL", "BUY_CE", "BULLISH")
DOWN_SIDES = ("PE", "PUT", "BUY_PE", "BEARISH")

# Fractions of the day's high-low range (so the rule scales across symbols).
STRONG = 0.25      # a move this big (vs. the day's range) is decisive
WEAK = 0.12        # smaller than this is noise
BOTH = 0.20        # both directions at least this big -> mixed


def side_sign(side: Any) -> int:
    s = str(side or "").upper()
    return 1 if s in UP_SIDES else -1 if s in DOWN_SIDES else 0


def move_stats(side: Any, start_price: Optional[float],
               later_prices: Sequence[float], day_range_pct: Optional[float]) -> Dict[str, Optional[float]]:
    """How far the underlying moved with / against the alert until the close."""
    sign = side_sign(side)
    prices = [float(p) for p in later_prices if p is not None]
    if not sign or not start_price or start_price <= 0 or len(prices) < 3:
        return {"fav_pct": None, "adv_pct": None, "close_pct": None,
                "day_range_pct": day_range_pct, "samples": len(prices)}
    up = (max(prices) - start_price) / start_price * 100.0
    down = (start_price - min(prices)) / start_price * 100.0
    close = (prices[-1] - start_price) / start_price * 100.0 * sign
    fav, adv = (max(0.0, up), max(0.0, down)) if sign > 0 else (max(0.0, down), max(0.0, up))
    return {"fav_pct": fav, "adv_pct": adv, "close_pct": close,
            "day_range_pct": day_range_pct, "samples": len(prices)}


def suggest_verdict(stats: Dict[str, Optional[float]]) -> Tuple[Optional[str], str]:
    """(verdict or None, short reason).  None means 'no clear call - you decide'."""
    fav, adv, rng = stats.get("fav_pct"), stats.get("adv_pct"), stats.get("day_range_pct")
    if fav is None or adv is None or not rng or rng <= 0:
        return None, "not enough data after the alert"
    f, a = fav / rng, adv / rng
    if f >= STRONG and a <= WEAK:
        return "CORRECT", f"moved {fav:.2f}% your way, only {adv:.2f}% against"
    if a >= STRONG and f < WEAK:
        return "WRONG", f"moved {adv:.2f}% against, only {fav:.2f}% your way"
    if f >= BOTH and a >= BOTH:
        return "PARTIAL", f"swung both ways ({fav:.2f}% for, {adv:.2f}% against)"
    return None, f"no clear move ({fav:.2f}% for, {adv:.2f}% against)"
