"""One row per script per date, from the PC's signals and the phone's. Only today's rows may switch the chart."""
import time

from ql_android.tv import chart_symbols


def today():
    return time.strftime("%Y-%m-%d")


def signal_date(row):
    """The signal's own date. A phone tap on an older signal keeps that older date."""
    return str(row.get("date") or row.get("created_at") or row.get("at") or "")[:10]


def build(own, mobile):
    """own: Signals tab rows. mobile: phone rows. Newest first."""
    found = {}
    entries = [("PC", r, str(r.get("time") or ""), r.get("match_pct")) for r in own]
    entries += [("Phone", r, str(r.get("at") or "")[11:19], r.get("match")) for r in mobile]
    entries.sort(key=lambda e: (signal_date(e[1]), e[2]), reverse=True)
    for source, row, at, match in entries:
        pair = chart_symbols(row)
        if not pair:                        # no strike, side or expiry: nothing to chart
            continue
        date = signal_date(row)
        item = found.get((date, pair[0]))
        if item is None:
            found[date, pair[0]] = {
                "date": date, "time": at, "symbol": pair[0], "source": source, "match": match,
                **{k: row.get(k) for k in ("instrument", "strike", "side", "expiry")}}
            continue
        if item["source"] != source:
            item["source"] = "Both"
        item["match"] = item["match"] or match
    return list(found.values())


def next_today(rows, last):
    """The next of today's rows after symbol `last`, for chart rotation. None if there are none."""
    now = [r for r in rows if r["date"] == today()]
    if not now:
        return None
    symbols = [r["symbol"] for r in now]
    return now[(symbols.index(last) + 1) % len(now) if last in symbols else 0]
