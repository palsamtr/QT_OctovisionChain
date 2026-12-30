"""Watchlist: unique per date, both sources, only today's rows rotate."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT / "windows"), str(ROOT / "app" / "src" / "main" / "python")]
from watchlist import build, next_today, today  # noqa: E402

OLD = "2020-01-01"


def row(strike, side="CE", **more):
    return dict(instrument="NIFTY", strike=strike, side=side, expiry="2026-12-29", **more)


own = [row(25500, date=today(), time="10:00:00", match_pct=80.0),
       row(25500, date=today(), time="11:00:00", match_pct=85.0),
       row(25500, date=OLD, time="10:00:00"),
       row(None, date=today(), time="10:00:00")]
phone = [row("25500.0", at=today() + " 11:05:00", date=today()),
         row(25600, "PE", at=today() + " 09:30:00"),              # saved before dates were stored
         row(25700, at=today() + " 12:00:00", date=OLD)]          # phone tap on an old signal
rows = build(own, phone)
keys = [(r["date"], r["symbol"]) for r in rows]
assert len(keys) == len(set(keys)) == 4, rows
assert rows[0]["source"] == "Both" and rows[0]["time"] == "11:05:00" and rows[0]["match"] == 85.0, rows[0]
assert [r["date"] for r in rows] == [today(), today(), OLD, OLD]
first = next_today(rows, None)
second = next_today(rows, first["symbol"])
assert {first["date"], second["date"]} == {today()} and first != second
assert next_today(rows, second["symbol"]) == first
assert next_today([r for r in rows if r["date"] == OLD], None) is None
print("watchlist OK")
