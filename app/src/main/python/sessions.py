"""Trading-session hours per instrument (IST).

NSE index/stock options trade 09:15-15:30. MCX commodity options (CRUDEOILM,
CRUDEOIL, GOLDM, NATURALGAS, ...) trade 09:00-23:30 (the close moves to 23:55
when US daylight saving is in force -- see MCX circulars; override below).
"""
from __future__ import annotations

NSE_SESSION = ((9, 15), (15, 30))
MCX_SESSION = ((9, 0), (23, 30))

MCX_SYMBOLS = {"CRUDEOILM", "CRUDEOIL", "NATURALGAS", "NATGASMINI", "GOLD", "GOLDM", "GOLDPETAL",
               "SILVER", "SILVERM", "SILVERMIC", "COPPER", "ZINC", "LEAD", "ALUMINIUM", "NICKEL"}

# Manual override, e.g. {"CRUDEOILM": ((9, 0), (23, 55))}
OVERRIDES: dict = {}


def is_mcx(symbol) -> bool:
    return str(symbol or "").strip().upper() in MCX_SYMBOLS


def session_for(symbol):
    """((open_h, open_m), (close_h, close_m)) for an instrument."""
    key = str(symbol or "").strip().upper()
    if key in OVERRIDES:
        return OVERRIDES[key]
    return MCX_SESSION if key in MCX_SYMBOLS else NSE_SESSION


def close_for(symbol):
    return session_for(symbol)[1]
