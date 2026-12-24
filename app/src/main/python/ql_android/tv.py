"""TradingView option symbols for a signal."""
from datetime import datetime


def chart_symbols(n):
    """(signal symbol, opposite symbol) for TradingView, e.g. NSE:NIFTY261229C25550. None if data is missing."""
    side = str(n.get("side") or "").upper()
    inst = str(n.get("instrument") or "").upper().replace(" ", "")
    exp = None
    for fmt in ("%Y-%m-%d", "%d-%b-%Y", "%d-%m-%Y", "%d %b %Y"):
        try:
            exp = datetime.strptime(str(n.get("expiry")).strip()[:11].strip(), fmt)
            break
        except ValueError:
            pass
    try:
        strike = f"{float(n.get('strike')):g}"
    except (TypeError, ValueError):
        return None
    if side not in ("CE", "PE") or not inst or not exp:
        return None
    base = f"{'BSE' if inst in ('SENSEX', 'BANKEX') else 'NSE'}:{inst}{exp:%y%m%d}"
    cp = ("C", "P") if side == "CE" else ("P", "C")
    return base + cp[0] + strike, base + cp[1] + strike
