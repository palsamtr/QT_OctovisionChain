"""Text and links for the one-click 'post this signal' buttons (pure Python)."""
from __future__ import annotations

from urllib.parse import quote

DISCLAIMER = "For educational purposes only, not investment advice."
HASHTAGS = "#Nifty #OptionsTrading #Education"
FACEBOOK_URL = "https://www.facebook.com/"
X_MAX = 280


def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def signal_text(alert, hashtags=HASHTAGS, disclaimer=DISCLAIMER):
    """One short post for an alert: instrument, strike, side, time, how strong the match was."""
    a = alert or {}
    strike = _num(a.get("recommended_strike"))
    parts = [f"{a.get('instrument') or ''} {strike:g} {a.get('recommended_side') or ''}".strip() + " signal"
             if strike is not None else f"{a.get('instrument') or ''} {a.get('recommended_side') or ''}".strip() + " signal"]
    ts = str(a.get("market_timestamp") or a.get("created_at") or "")
    if len(ts) >= 16:
        parts.append(f"at {ts[11:16]}")
    exp = a.get("expiry")
    if exp:
        parts.append(f"({exp})")
    sim = _num(a.get("best_similarity"))
    if sim is not None:
        parts.append(f"| match {sim * (100 if sim <= 1.0 else 1):.0f}%")
    label = str(a.get("forensic_confidence_label") or "").strip()
    if label:
        parts.append(f"| confidence {label.title()}")
    tail = " ".join(x for x in (hashtags, disclaimer) if x)
    return " ".join(parts) + "\n" + tail


def x_text(text):
    """Trimmed to X's length, keeping the disclaimer line."""
    if len(text) <= X_MAX:
        return text
    head, _, tail = text.partition("\n")
    room = X_MAX - len(tail) - 2
    return (head[:max(0, room - 1)].rstrip() + "…\n" + tail)[:X_MAX]


def x_url(text):
    return "https://x.com/intent/post?text=" + quote(x_text(text), safe="")
