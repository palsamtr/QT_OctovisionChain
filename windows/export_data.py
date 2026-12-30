"""CE and PE candles from Dhan's Data API, saved as CSV. Read only: it never touches orders."""
import csv
import datetime
import re
import time
from pathlib import Path

FIELDS = ("open", "high", "low", "close", "volume", "open_interest")
IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))


def symbols(instrument, strike, expiry):
    """TradingView-style CE and PE symbols, which the contract lookup understands."""
    name = instrument.strip().upper().replace(" ", "")
    exchange = "BSE" if name in ("SENSEX", "BANKEX") else "NSE"
    day = datetime.date.fromisoformat(expiry)
    return {side: f"{exchange}:{name}{day:%y%m%d}{side[0]}{float(strike):g}" for side in ("CE", "PE")}


def candles(broker, symbol, start, end, interval):
    """{time: [open, high, low, close, volume, open interest]}; dates are inclusive."""
    exchange, row, _ = broker.contract(symbol)
    out, first = {}, start
    while first <= end:                                     # Dhan allows 90 days per request
        last = min(first + datetime.timedelta(days=89), end)
        data = broker._call("POST", "/charts/intraday", json={
            "securityId": str(row["SECURITY_ID"]), "exchangeSegment": exchange + "_FNO",
            "instrument": row.get("INSTRUMENT") or "OPTIDX", "interval": str(interval), "oi": True,
            "fromDate": f"{first} 00:00:00", "toDate": f"{last} 23:59:59"})
        for i, stamp in enumerate(data.get("timestamp") or []):
            at = datetime.datetime.fromtimestamp(stamp, IST)
            if start <= at.date() <= end:
                out[at.strftime("%Y-%m-%d %H:%M")] = [
                    (data.get(f) or [])[i] if i < len(data.get(f) or []) else "" for f in FIELDS]
        first = last + datetime.timedelta(days=1)
        time.sleep(0.25)                                    # stay under the request rate limit
    return out


def write(path, header, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def export(broker, instrument, strike, expiry, start, end, interval, folder):
    """Writes the CE, PE and combined files. Returns a message for the person."""
    start, end = datetime.date.fromisoformat(start), datetime.date.fromisoformat(end or start)
    if start > end:
        raise ValueError("The From date is after the To date.")
    pair = symbols(instrument, strike, expiry)
    data = {side: candles(broker, symbol, start, end, interval) for side, symbol in pair.items()}
    if not any(data.values()):
        raise ValueError("Dhan returned no candles for these dates.")
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    name = re.sub(r"[^A-Za-z0-9.\-]", "", instrument.upper())
    stem = f"{name}_{float(strike):g}_exp{expiry}_{start}_to_{end}_{interval}m"
    for side, rows in data.items():
        write(folder / f"{stem}_{side}.csv", ["time", *FIELDS], [[t, *rows[t]] for t in sorted(rows)])
    blank = [""] * len(FIELDS)
    write(folder / f"{stem}_CE_PE.csv", ["time"] + [f"{s}_{f}" for s in data for f in FIELDS],
          [[t, *data["CE"].get(t, blank), *data["PE"].get(t, blank)]
           for t in sorted(set(data["CE"]) | set(data["PE"]))])
    return f"Saved {len(data['CE'])} CE and {len(data['PE'])} PE candles in {folder}"
