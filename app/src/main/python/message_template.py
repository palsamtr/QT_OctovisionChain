"""User-editable Telegram message templates (new alert / trade ready).

Pure Python (no Qt). A template is plain text with ``{placeholders}``. Missing data renders
as an em dash, never an invented number. Unknown ``{names}`` are left as typed so a typo is
visible in the preview instead of silently vanishing. Any other brace is left alone, so a
template can never raise.
"""
from __future__ import annotations

import re
from datetime import datetime

import alert_message as am

MODE_STANDARD = "STANDARD"   # the built-in full message
MODE_CUSTOM = "CUSTOM"       # the user's template

ALERT_FIELDS = [
    ("alert_id", "alert number"), ("instrument", "NIFTY…"), ("side", "CE / PE"),
    ("direction", "BULLISH (CE)…"), ("strike", "recommended strike"), ("contract", "NIFTY 25000 CE"),
    ("expiry", "expiry date"), ("date", "alert date"), ("time", "alert time"),
    ("entry", "entry price"), ("confidence", "confidence label"), ("similarity", "best similarity %"),
    ("match_pct", "forensic match %"), ("spread", "bid-ask spread %"), ("liquidity", "liquidity status"),
    ("rank1", "1st ranked strike"), ("rank2", "2nd ranked strike"), ("rank3", "3rd ranked strike"),
    ("event_id", "matched event #"), ("reason", "engine reason"),
    ("full_message", "the whole standard message"),
]
READY_FIELDS = [
    ("alert_id", "alert number"), ("instrument", "NIFTY…"), ("side", "CE / PE"),
    ("strike", "strike"), ("contract", "NIFTY 25000 CE"), ("alert_time", "when the alert fired"),
    ("ready_time", "when it became READY"), ("event_start", "breakout candle time"),
    ("lead_min", "minutes alert → ready"), ("entry", "option price at ready"),
    ("detail", "spot / option arrow-breakout detail"), ("trail_pct", "exit trail %"),
    ("max_hold_min", "max hold minutes"), ("hedge", "hedge recommendation"),
    ("full_message", "the whole standard message"),
]

EXIT_FIELDS = [
    ("alert_id", "alert number"), ("instrument", "NIFTY…"), ("side", "CE / PE"),
    ("strike", "strike"), ("contract", "NIFTY 25000 CE"), ("entry", "entry price"),
    ("ready_time", "when it became READY"), ("exit_price", "exit price"), ("exit_time", "exit time"),
    ("exit_reason", "TRAIL / WINDOW / SESSION"), ("pnl_pct", "exit vs entry %"),
    ("peak_price", "highest price after ready"), ("peak_time", "time of that peak"),
    ("peak_pnl_pct", "peak vs entry %"), ("held_min", "minutes held"),
    ("full_message", "the whole standard message"),
]

DEFAULT_ALERT_TEMPLATE = (
    "🔔 {contract}  @ ₹{entry}\n"
    "{direction} • {date} {time}\n"
    "Similarity {similarity} • Confidence {confidence}\n"
    "1st {rank1} | 2nd {rank2} | 3rd {rank3}"
)
DEFAULT_READY_TEMPLATE = (
    "✅ TRADE READY #{alert_id}\n"
    "{contract}  @ ₹{entry}\n"
    "Ready {ready_time}  (breakout candle {event_start})\n"
    "Alert → ready: {lead_min} min\n"
    "{hedge}"
)

_PH = re.compile(r"\{([A-Za-z0-9_]+)\}")


def render(template: str, ctx: dict) -> str:
    """Fill ``{name}`` placeholders from ``ctx``. Never raises."""
    def sub(m):
        k = m.group(1)
        return str(ctx[k]) if k in ctx else m.group(0)
    return _PH.sub(sub, template or "")


def unknown_placeholders(template: str, fields) -> list:
    known = {k for k, _ in fields}
    return sorted({m for m in _PH.findall(template or "") if m not in known})


def _contract(inst, strike, side):
    parts = [str(inst or ""), "" if strike in (None, "", am.DASH) else str(strike), side or ""]
    return " ".join(p for p in parts if p and p != am.DASH) or am.DASH


def alert_context(alert: dict) -> dict:
    side = str(alert.get("recommended_side") or alert.get("directional_side") or "").upper()
    direction = {"CE": "BULLISH (CE)", "PE": "BEARISH (PE)"}.get(side, "UNRESOLVED")
    ts = alert.get("market_timestamp") or alert.get("created_at")
    entry = am._f(alert.get("entry_price"))
    spread = am._f(alert.get("quoted_spread_pct"))
    top3 = am.top3_candidates(alert)
    liq_ok = bool(alert.get("liquidity_ok"))
    eid = am.best_event_id(alert)
    strike = am.strike_txt(alert.get("recommended_strike"))
    return {
        "alert_id": alert.get("alert_id", am.DASH), "instrument": alert.get("instrument") or am.DASH,
        "side": side or am.DASH, "direction": direction, "strike": strike,
        "contract": _contract(alert.get("instrument"), strike, side),
        "expiry": am.date_txt(alert.get("expiry")), "date": am.date_txt(ts), "time": am.time_txt(ts),
        "entry": am.DASH if entry is None else f"{entry:,.2f}",
        "confidence": alert.get("forensic_confidence_label") or am.pct(alert.get("forensic_confidence")),
        "similarity": am.pct(alert.get("best_similarity")), "match_pct": am.pct(alert.get("forensic_match_pct")),
        "spread": am.DASH if spread is None else f"{spread:.2f}%",
        "liquidity": "OK" if liq_ok else (alert.get("liquidity_reason") or am.DASH),
        "rank1": am.rank_line(top3, 1, side), "rank2": am.rank_line(top3, 2, side),
        "rank3": am.rank_line(top3, 3, side),
        "event_id": am.DASH if eid in (None, "") else f"#{eid}",
        "reason": alert.get("reason") or am.DASH,
        "full_message": am.format_alert_message(alert),
    }


def _hms(t):
    if isinstance(t, datetime):
        return t.strftime("%H:%M:%S")
    return am.time_txt(t) if t else am.DASH


def ready_context(alert, ready_time, entry_price, event_start, detail="", lead_min=None,
                  trail_pct=20.0, max_hold_min=30, full_message="", hedge="") -> dict:
    side = str(alert.get("recommended_side") or "").upper()
    strike = am.strike_txt(alert.get("recommended_strike"))
    entry = am._f(entry_price)
    return {
        "alert_id": alert.get("alert_id", am.DASH), "instrument": alert.get("instrument") or am.DASH,
        "side": side or am.DASH, "strike": strike, "contract": _contract(alert.get("instrument"), strike, side),
        "alert_time": am.time_txt(alert.get("created_at") or alert.get("market_timestamp")),
        "ready_time": _hms(ready_time), "event_start": _hms(event_start),
        "lead_min": am.DASH if lead_min is None else f"{lead_min:g}",
        "entry": am.DASH if entry is None else f"{entry:,.2f}",
        "detail": detail or am.DASH, "trail_pct": f"{trail_pct:g}", "max_hold_min": f"{max_hold_min:g}",
        "hedge": hedge or "🛡 HEDGE: —", "full_message": full_message,
    }


def sample_ready_context() -> dict:
    return {"alert_id": 0, "instrument": "NIFTY", "side": "CE", "strike": "24,500",
            "contract": "NIFTY 24,500 CE", "alert_time": "10:55:12", "ready_time": "11:00:03",
            "event_start": "10:59:00", "lead_min": "4.9", "entry": "120.50",
            "detail": "Spot: ▲ arrow 10:52 → breakout 10:59 | 24500 CE: ▲ arrow 10:54 → breakout 10:59",
            "trail_pct": "20", "max_hold_min": "30", "full_message": "(standard TRADE READY message)",
            "hedge": "🛡 HEDGE (option buying first)\n✅ Optional: SELL 24,650 CE @ ₹38 against BUY 24,500 CE @ ₹120.5\n   Net debit ₹82.5 (−31.5% cost) • max loss ₹82.5 • max profit ₹67.5 • R:R 0.82"}


DEFAULT_EXIT_TEMPLATE = (
    "🏁 TRADE EXIT #{alert_id}  ({exit_reason})\n"
    "{contract}\n"
    "Entry ₹{entry} @ {ready_time}\n"
    "Exit  ₹{exit_price} @ {exit_time}  ({pnl_pct}%)\n"
    "Peak ₹{peak_price} @ {peak_time}  ({peak_pnl_pct}%)"
)


def _px(v):
    x = am._f(v)
    return am.DASH if x is None else f"{x:,.2f}"


def _pc(v):
    x = am._f(v)
    return am.DASH if x is None else f"{x:+.1f}"


def exit_context(rec: dict, full_message: str = "") -> dict:
    """Context for a closed trade-log record (trade_log.TradeLog record)."""
    side = str(rec.get("side") or "").upper()
    strike = am.strike_txt(rec.get("strike"))
    held = am.DASH
    try:
        a = datetime.strptime(str(rec.get("ready_time"))[:19], "%Y-%m-%d %H:%M:%S")
        b = datetime.strptime(str(rec.get("exit_time"))[:19], "%Y-%m-%d %H:%M:%S")
        held = f"{(b - a).total_seconds() / 60.0:.1f}"
    except (TypeError, ValueError):
        pass
    return {
        "alert_id": rec.get("alert_id", am.DASH), "instrument": rec.get("instrument") or am.DASH,
        "side": side or am.DASH, "strike": strike, "contract": _contract(rec.get("instrument"), strike, side),
        "entry": _px(rec.get("entry_price")), "ready_time": _hms(rec.get("ready_time")),
        "exit_price": _px(rec.get("exit_price")), "exit_time": _hms(rec.get("exit_time")),
        "exit_reason": rec.get("exit_reason") or am.DASH, "pnl_pct": _pc(rec.get("pnl_pct")),
        "peak_price": _px(rec.get("peak_price")), "peak_time": _hms(rec.get("peak_time")),
        "peak_pnl_pct": _pc(rec.get("peak_pnl_pct")), "held_min": held, "full_message": full_message,
    }


def sample_exit_record() -> dict:
    return {"alert_id": 0, "instrument": "NIFTY", "side": "CE", "strike": 24500, "entry_price": 120.5,
            "ready_time": "2026-10-20 11:00:03", "exit_price": 141.0, "exit_time": "2026-10-20 11:12:40",
            "exit_reason": "TRAIL", "pnl_pct": 17.0, "peak_price": 176.0, "peak_time": "2026-10-20 11:08:10",
            "peak_pnl_pct": 46.1}
