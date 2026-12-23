"""QuantLens V1 two-expiry session policy."""
from datetime import datetime

_FORMATS = ("%d-%b-%Y", "%d-%B-%Y", "%Y-%m-%d")

def select_two_expiries(expiry_dates):
    """Return nearest and next valid expiry, in chronological order."""
    values=[]
    for value in expiry_dates or []:
        s=str(value).strip()
        if s and s not in values:
            values.append(s)
    parsed=[]
    for s in values:
        for fmt in _FORMATS:
            try:
                parsed.append((datetime.strptime(s,fmt),s))
                break
            except ValueError:
                continue
    if parsed:
        parsed.sort(key=lambda x:x[0])
        return [s for _,s in parsed[:2]]
    return values[:2]
