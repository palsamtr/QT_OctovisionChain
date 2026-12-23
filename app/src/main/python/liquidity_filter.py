"""
Liquidity/spread filter for a recommended option leg.

Quantlense's similarity matching (quantlense_engine.py) picks a side
(CE/PE) and an ATM-relative strike offset purely from pattern similarity
and historical option-return evidence. It never looks at whether that
strike is actually tradable *right now* -- bid/ask are captured on
every snapshot (raw_database_engine.py: ce_bid/ce_ask/pe_bid/pe_ask)
but nothing downstream reads them.

This module is the missing check: given the current full chain and a
preferred (side, ATM-relative offset), return the nearest strike within
+/-MAX_OFFSET_STRIKES of ATM that clears a basic liquidity bar (a real
two-sided quote, spread within tolerance). It does not invent trades or
override similarity -- it only answers "of the strikes near what the
pattern suggests, which one is actually quotable."

Design constraints carried over from the project's existing decisions:
- Comparison window is +/-6 strikes from ATM (matches the previously
  decided liquidity/spread filter radius for the suggested leg).
- This never blocks an alert from firing. Alerts fire on similarity
  match alone, per that decision. This only annotates the recommended
  strike with a liquidity verdict, and substitutes a nearby liquid
  strike when the pattern's exact offset isn't tradable.
"""
from __future__ import annotations
from typing import Any, Dict, List, Optional

MAX_OFFSET_STRIKES = 6
DEFAULT_MAX_SPREAD_PCT = 8.0
MIN_QUOTE = 0.05  # a bid/ask of 0 or None means "no market", not "free"


def _num(v):
    try:
        x = float(v)
        return None if x != x else x  # NaN check without importing math
    except (TypeError, ValueError):
        return None


def _row_quote(row: Dict[str, Any], side: str):
    """Returns (bid, ask) for 'CE' or 'PE' from a raw_strikes row, using
    the storage column names raw_database_engine.py actually writes
    (ce_bid/ce_ask/pe_bid/pe_ask), falling back to parser.py's in-memory
    names (CE_Bid/CE_Ask/PE_Bid/PE_Ask) so this works against either a
    stored row or a freshly-parsed one."""
    s = side.lower()
    bid = row.get(f"{s}_bid", row.get(f"{side}_Bid"))
    ask = row.get(f"{s}_ask", row.get(f"{side}_Ask"))
    return _num(bid), _num(ask)


def _row_offset(row: Dict[str, Any], atm_strike: float, step: float) -> Optional[int]:
    strike = _num(row.get("strike", row.get("Strike")))
    if strike is None or not step:
        return None
    return int(round((strike - atm_strike) / step))


def quote_quality(bid: Optional[float], ask: Optional[float]):
    """Classifies one (bid, ask) pair. Returns (liquid: bool, spread_pct:
    float|None, reason: str)."""
    if bid is None or ask is None or bid < MIN_QUOTE or ask < MIN_QUOTE:
        return False, None, "no two-sided quote"
    if ask < bid:
        return False, None, "crossed/invalid quote"
    mid = (bid + ask) / 2.0
    if mid <= 0:
        return False, None, "no two-sided quote"
    spread_pct = (ask - bid) / mid * 100.0
    if spread_pct > DEFAULT_MAX_SPREAD_PCT:
        return False, spread_pct, f"spread {spread_pct:.1f}% > {DEFAULT_MAX_SPREAD_PCT:.0f}% cap"
    return True, spread_pct, "ok"


def find_liquid_strike(
    strikes: List[Dict[str, Any]],
    atm_strike: float,
    step: float,
    side: str,
    preferred_offset: int,
    max_offset: int = MAX_OFFSET_STRIKES,
    max_spread_pct: float = DEFAULT_MAX_SPREAD_PCT,
) -> Dict[str, Any]:
    """Finds the best tradable strike for `side` near `preferred_offset`.

    Search order: exact preferred offset first, then outward by
    distance (|preferred_offset - offset|), restricted to
    [-max_offset, +max_offset] from ATM. Returns the first strike that
    clears quote_quality(); if none does, returns the preferred offset's
    row anyway (or None) with liquid=False so the caller can still show
    it, clearly flagged as illiquid.

    Return shape:
        {
          "strike": float | None,
          "offset": int | None,
          "bid": float | None, "ask": float | None,
          "spread_pct": float | None,
          "liquid": bool,
          "adjusted": bool,      # True if we moved off preferred_offset
          "reason": str,
        }
    """
    if not strikes or not step or atm_strike is None:
        return {"strike": None, "offset": preferred_offset, "bid": None, "ask": None,
                "spread_pct": None, "liquid": False, "adjusted": False,
                "reason": "no chain data available for liquidity check"}

    by_offset: Dict[int, Dict[str, Any]] = {}
    for row in strikes:
        off = _row_offset(row, atm_strike, step)
        if off is None or abs(off) > max_offset:
            continue
        by_offset[off] = row

    if not by_offset:
        return {"strike": None, "offset": preferred_offset, "bid": None, "ask": None,
                "spread_pct": None, "liquid": False, "adjusted": False,
                "reason": f"no strikes within +/-{max_offset} of ATM in stored chain"}

    candidates = sorted(by_offset.keys(), key=lambda o: abs(o - preferred_offset))
    fallback_row, fallback_off = None, None

    for off in candidates:
        row = by_offset[off]
        bid, ask = _row_quote(row, side)
        liquid, spread_pct, reason = quote_quality(bid, ask)
        if fallback_row is None:
            fallback_row, fallback_off = row, off
            fallback_bid, fallback_ask, fallback_spread, fallback_reason = bid, ask, spread_pct, reason
        if liquid:
            strike_val = _num(row.get("strike", row.get("Strike")))
            return {
                "strike": strike_val, "offset": off,
                "bid": bid, "ask": ask, "spread_pct": spread_pct,
                "liquid": True, "adjusted": (off != preferred_offset),
                "reason": ("matches pattern strike, liquid" if off == preferred_offset
                           else f"pattern strike illiquid; nearest liquid strike is {off:+d} from ATM"),
            }

    # Nothing in range cleared the bar -- surface the preferred/nearest
    # strike anyway (unchanged recommendation), but flagged.
    strike_val = _num(fallback_row.get("strike", fallback_row.get("Strike"))) if fallback_row else None
    return {
        "strike": strike_val, "offset": fallback_off,
        "bid": fallback_bid, "ask": fallback_ask, "spread_pct": fallback_spread,
        "liquid": False, "adjusted": False,
        "reason": f"no liquid strike within +/-{max_offset} of ATM on {side} ({fallback_reason})",
    }
