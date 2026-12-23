"""
QLV data-quality gate.

Quality is evaluated before any derived Greek is calculated. The module
distinguishes inputs required for Greeks from inputs required for liquidity.
It never manufactures missing market values.
"""
from __future__ import annotations

import math
from datetime import datetime
from typing import Any, Dict, Optional

def _num(value: Any) -> Optional[float]:
    try:
        if value is None or value == "":
            return None
        x = float(value)
        return x if math.isfinite(x) else None
    except (TypeError, ValueError):
        return None

def _parse_datetime(value: Any) -> Optional[datetime]:
    if not value:
        return None
    text = str(value).strip()
    for fmt in (
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
        "%d-%b-%Y %H:%M:%S",
        "%d-%b-%Y",
    ):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).replace(tzinfo=None)
    except ValueError:
        return None

def _expiry_dte(expiry: Any, market_timestamp: Any) -> Optional[float]:
    e = _parse_datetime(expiry)
    m = _parse_datetime(market_timestamp)
    if e is None or m is None:
        return None
    return (e - m).total_seconds() / 86400.0

def validate_option_inputs(
    *,
    instrument: str,
    underlying: Any,
    strike: Any,
    implied_volatility: Any,
    expiry: Any,
    market_timestamp: Any,
    bid: Any = None,
    ask: Any = None,
    ltp: Any = None,
    reference_timestamp: Any = None,
    max_age_seconds: Optional[float] = None,
) -> Dict[str, Any]:
    """Validate one option row before derived calculations."""
    u = _num(underlying)
    k = _num(strike)
    iv_raw = _num(implied_volatility)
    # NSE impliedVolatility is represented as percentage points (e.g. 18.0
    # means 18%). Greeks consume decimal volatility (0.18).
    iv = (iv_raw / 100.0) if iv_raw is not None else None
    b = _num(bid)
    a = _num(ask)
    last = _num(ltp)
    dte = _expiry_dte(expiry, market_timestamp)

    timestamp_age_seconds = None
    if reference_timestamp is not None:
        mdt = _parse_datetime(market_timestamp)
        rdt = _parse_datetime(reference_timestamp)
        if mdt is None or rdt is None:
            timestamp_age_seconds = None
            if max_age_seconds is not None:
                reasons_timestamp = ["TIMESTAMP_INVALID"]
            else:
                reasons_timestamp = []
        else:
            timestamp_age_seconds = (rdt - mdt).total_seconds()
            reasons_timestamp = (
                ["DATA_STALE"] if max_age_seconds is not None
                and timestamp_age_seconds > float(max_age_seconds) else []
            )
    else:
        reasons_timestamp = []

    reasons = list(reasons_timestamp)
    if u is None or u <= 0:
        reasons.append("UNDERLYING_INVALID")
    if k is None or k <= 0:
        reasons.append("STRIKE_INVALID")
    if iv is None or iv <= 0 or iv > 5.0:
        reasons.append("IV_INVALID_OR_MISSING")
    if dte is None or dte <= 0:
        reasons.append("DTE_INVALID_OR_EXPIRED")

    # Quote validation is independent: missing quotes do not invalidate
    # Black-Scholes inputs, but crossed/invalid quotes invalidate liquidity.
    liquidity_ok = True
    liquidity_reasons = []
    if b is not None and b < 0:
        liquidity_ok = False
        liquidity_reasons.append("BID_NEGATIVE")
    if a is not None and a < 0:
        liquidity_ok = False
        liquidity_reasons.append("ASK_NEGATIVE")
    if b is not None and a is not None:
        if a < b:
            liquidity_ok = False
            liquidity_reasons.append("CROSSED_QUOTE")
        if a == 0 and b == 0:
            liquidity_ok = False
            liquidity_reasons.append("ZERO_QUOTE")
    if last is not None and last < 0:
        liquidity_ok = False
        liquidity_reasons.append("LTP_NEGATIVE")

    greek_ready = not reasons
    return {
        "quality_ok": greek_ready,
        "greek_ready": greek_ready,
        "liquidity_ok": liquidity_ok and bool(b is not None and a is not None),
        "reasons": reasons,
        "liquidity_reasons": liquidity_reasons,
        "dte": dte,
        "timestamp_age_seconds": timestamp_age_seconds,
        "underlying": u,
        "strike": k,
        "iv": iv,
        "iv_raw_percent": iv_raw,
        "bid": b,
        "ask": a,
        "ltp": last,
        "instrument": str(instrument or "").upper(),
    }

def validate_snapshot_rows(header: Dict[str, Any], rows: list[Dict[str, Any]]) -> Dict[str, Any]:
    """Validate both CE and PE rows; returns auditable aggregate quality."""
    underlying = header.get("underlying_value", header.get("underlying"))
    expiry = header.get("expiry")
    ts = header.get("market_timestamp", header.get("timestamp"))
    results = []
    for row in rows or []:
        strike = row.get("strike", row.get("Strike"))
        for side in ("ce", "pe"):
            prefix = side.upper()
            results.append(validate_option_inputs(
                instrument=header.get("symbol", header.get("instrument", "")),
                underlying=underlying,
                strike=strike,
                implied_volatility=row.get(f"{side}_iv", row.get(f"{prefix}_IV")),
                expiry=expiry,
                market_timestamp=ts,
                bid=row.get(f"{side}_bid", row.get(f"{prefix}_Bid")),
                ask=row.get(f"{side}_ask", row.get(f"{prefix}_Ask")),
                ltp=row.get(f"{side}_ltp", row.get(f"{prefix}_LTP")),
            ))
    ready = sum(1 for x in results if x["greek_ready"])
    liquid = sum(1 for x in results if x["liquidity_ok"])
    return {
        "row_count": len(results),
        "greek_ready_count": ready,
        "liquid_quote_count": liquid,
        "greek_ready": bool(results) and ready == len(results),
        "quality_ok": bool(results) and ready == len(results),
        "results": results,
    }
