"""
QLV Black-Scholes Greeks.

Index options (NIFTY/BANKNIFTY and configured NSE index symbols) are treated
as European. NSE stock options are American-style in contract form; this
module deliberately uses a Black-Scholes European approximation for them and
labels that assumption rather than pretending to price early exercise.

Risk-free rate and dividend yield are explicit stored assumptions.
"""
from __future__ import annotations

import math
from datetime import datetime
from typing import Any, Dict, Optional

DEFAULT_RISK_FREE_RATE = 0.065
DEFAULT_DIVIDEND_YIELD = 0.0
INDEX_SYMBOLS = {
    "NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "NIFTYNXT50"
}

def _norm_pdf(x: float) -> float:
    return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)

def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))

def _parse_dt(value: Any) -> Optional[datetime]:
    if not value:
        return None
    text = str(value).strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S",
                "%d-%b-%Y %H:%M:%S", "%d-%b-%Y"):
        try:
            return datetime.strptime(text, fmt)
        except ValueError:
            pass
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).replace(tzinfo=None)
    except ValueError:
        return None

def year_fraction(expiry: Any, market_timestamp: Any) -> Optional[float]:
    e, m = _parse_dt(expiry), _parse_dt(market_timestamp)
    if e is None or m is None:
        return None
    seconds = (e - m).total_seconds()
    return seconds / (365.0 * 86400.0) if seconds > 0 else None

def pricing_model_for(instrument: str) -> str:
    return "BS-European" if str(instrument or "").upper() in INDEX_SYMBOLS else "BS-American-approx"

def black_scholes_greeks(
    *,
    instrument: str,
    option_type: str,
    spot: float,
    strike: float,
    implied_volatility: float,
    expiry: Any,
    market_timestamp: Any,
    risk_free_rate: float = DEFAULT_RISK_FREE_RATE,
    dividend_yield: float = DEFAULT_DIVIDEND_YIELD,
) -> Dict[str, Any]:
    """Return Greeks or an explicit refusal reason. IV is decimal, e.g. 0.18."""
    model = pricing_model_for(instrument)
    T = year_fraction(expiry, market_timestamp)
    vals = (spot, strike, implied_volatility, risk_free_rate, dividend_yield)
    if any(v is None or not math.isfinite(float(v)) for v in vals):
        return {"greeks_ready": False, "reason": "NON_FINITE_INPUT", "pricing_model": model}
    if spot <= 0 or strike <= 0 or implied_volatility <= 0 or T is None or T <= 0:
        return {"greeks_ready": False, "reason": "INVALID_PRICING_INPUT", "pricing_model": model}

    side = str(option_type or "").upper()
    if side not in {"CE", "PE", "CALL", "PUT"}:
        return {"greeks_ready": False, "reason": "INVALID_OPTION_TYPE", "pricing_model": model}

    q, r, sigma = float(dividend_yield), float(risk_free_rate), float(implied_volatility)
    S, K = float(spot), float(strike)
    sqrtT = math.sqrt(T)
    d1 = (math.log(S / K) + (r - q + 0.5 * sigma * sigma) * T) / (sigma * sqrtT)
    d2 = d1 - sigma * sqrtT
    Nd1, Nd2 = _norm_cdf(d1), _norm_cdf(d2)
    nd1 = _norm_pdf(d1)
    disc_q, disc_r = math.exp(-q*T), math.exp(-r*T)

    if side in {"CE", "CALL"}:
        delta = disc_q * Nd1
        theta = (
            -(S * disc_q * nd1 * sigma) / (2.0 * sqrtT)
            - r * K * disc_r * Nd2
            + q * S * disc_q * Nd1
        ) / 365.0
    else:
        delta = disc_q * (Nd1 - 1.0)
        theta = (
            -(S * disc_q * nd1 * sigma) / (2.0 * sqrtT)
            + r * K * disc_r * _norm_cdf(-d2)
            - q * S * disc_q * _norm_cdf(-d1)
        ) / 365.0

    gamma = disc_q * nd1 / (S * sigma * sqrtT)
    vega = S * disc_q * nd1 * sqrtT / 100.0  # per 1 volatility-point change

    return {
        "greeks_ready": True,
        "pricing_model": model,
        "risk_free_rate": r,
        "dividend_yield": q,
        "time_to_expiry_years": T,
        "delta": delta,
        "gamma": gamma,
        "theta_per_day": theta,
        "vega_per_vol_point": vega,
        "d1": d1,
        "d2": d2,
        "assumption_label": (
            "European Black-Scholes" if model == "BS-European"
            else "European Black-Scholes approximation for American-style NSE stock option"
        ),
    }
