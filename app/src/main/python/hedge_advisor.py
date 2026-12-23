"""Hedging recommendation for an OPTION-BUYING trade (the long CE / PE is the trade; the hedge is optional).

Pure Python, no Qt. Inputs are live chain rows (dicts with the app's column names:
Strike, CE_LTP/CE_Bid/CE_Ask/CE_OI/CE_IV, PE_...), the alerted side and strike, and spot.
All numbers are per unit (multiply by your lot size). Prices used are what you would really get:
buy legs at the ASK (fallback LTP), sell legs at the BID.

Option buying has priority, so the default answer is **no hedge** -- stay naked long and keep
the full upside (the 2x / 3x "blast" this system looks for). A hedge is recommended only when
it is cheap to do and clearly useful:

  A) DEBIT SPREAD  (sell a further-OTM option of the same side: CE -> bull call spread,
     PE -> bear put spread). The credit pays part of the premium, which cuts theta / IV-crush
     risk and lowers the loss if the trade fails. The price: profit is capped at the short strike.
     Rule: pick the FARTHEST liquid short strike that still returns at least ``min_offset_pct``
     of the premium and keeps reward:risk >= ``min_rr`` -- farthest = least profit given up.
  B) OPPOSITE-SIDE PROTECTION (buy a cheap opposite option). Shown only as a costly alternative:
     it adds a second premium that also decays.

Verdicts: HEDGE_OPTIONAL (A passes the rules), NO_HEDGE (stay naked long), NO_DATA.
"""
from __future__ import annotations

from datetime import datetime

CFG = {
    "enabled": True,
    "mode": "AUTO",             # AUTO (spread if it qualifies) | SPREAD (always show best spread) | BOTH (also show opposite-side)
    "min_offset_pct": 25.0,     # short-leg credit must cover at least this % of the long premium
    "min_rr": 1.0,              # spread max-profit : max-loss (>= 1 = can win at least what it can lose)
    "max_steps": 6,             # how many strikes away the short leg may be
    "max_spread_pct": 20.0,     # reject a short leg whose bid-ask spread is wider than this % of mid
}

NO_HEDGE, HEDGE_OPTIONAL, NO_DATA = "NO_HEDGE", "HEDGE_OPTIONAL", "NO_DATA"


def _num(v):
    try:
        if v is None or v == "":
            return None
        f = float(v)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


def _book(rows):
    out = {}
    for r in rows or []:
        k = _num(r.get("Strike", r.get("strike")))
        if k is not None:
            out[k] = r
    return out


def _px(r, side, key):
    """key in LTP|Bid|Ask|OI|IV; accepts app names (CE_LTP) or db names (ce_ltp)."""
    for name in (f"{side}_{key}", f"{side.lower()}_{key.lower()}"):
        if name in r:
            return _num(r[name])
    return None


def _buy_price(r, side):
    ask = _px(r, side, "Ask")
    return ask if ask and ask > 0 else _px(r, side, "LTP")


def _sell_price(r, side):
    bid = _px(r, side, "Bid")
    return bid if bid and bid > 0 else None            # never assume a fill without a bid


def _spread_pct(r, side):
    bid, ask = _px(r, side, "Bid"), _px(r, side, "Ask")
    if not bid or not ask or bid <= 0 or ask <= 0:
        return None
    mid = (bid + ask) / 2.0
    return (ask - bid) / mid * 100.0


def days_to_expiry(expiry, now=None):
    now = now or datetime.now()
    text = str(expiry or "").strip().replace("T", " ").split(" ")[0]
    for fmt in ("%Y-%m-%d", "%d-%b-%Y", "%d-%B-%Y"):
        try:
            return (datetime.strptime(text, fmt).date() - now.date()).days
        except ValueError:
            continue
    return None


def _step(strikes):
    diffs = sorted({round(b - a, 4) for a, b in zip(strikes, strikes[1:]) if b - a > 0})
    return diffs[0] if diffs else None


def recommend(rows, side, strike, spot=None, dte=None, cfg=None):
    """Hedge recommendation for a long ``side`` ('CE'|'PE') at ``strike``. Returns a dict."""
    c = dict(CFG); c.update(cfg or {})
    side = str(side or "").upper()
    side = "CE" if side.startswith(("CE", "CALL")) else "PE" if side.startswith(("PE", "PUT")) else ""
    K = _num(strike)
    res = {"verdict": NO_DATA, "side": side, "strike": K, "long_price": None, "spread": None,
           "opposite": None, "reasons": [], "notes": [], "dte": dte}
    if not c["enabled"]:
        res["reasons"].append("hedge advice is off")
        return res
    book = _book(rows)
    if not side or K is None or K not in book:
        res["reasons"].append("alerted strike not in the live chain")
        return res
    long_px = _buy_price(book[K], side)
    if not long_px or long_px <= 0:
        res["reasons"].append("no price for the alerted option")
        return res
    res["long_price"] = round(long_px, 2)
    strikes = sorted(book)
    step = _step(strikes)
    direction = 1 if side == "CE" else -1               # short leg is further OTM: higher for CE, lower for PE

    # ---- A) debit spread candidates
    cands = []
    for n in range(1, int(c["max_steps"]) + 1):
        ks = K + direction * n * step if step else None
        if ks is None or ks not in book:
            continue
        credit = _sell_price(book[ks], side)
        sp = _spread_pct(book[ks], side)
        if credit is None or credit <= 0:
            continue
        if sp is not None and sp > c["max_spread_pct"]:
            continue
        debit = long_px - credit
        width = abs(ks - K)
        max_profit = width - debit
        if debit <= 0 or max_profit <= 0:
            continue
        cands.append({
            "short_strike": ks, "steps": n, "credit": round(credit, 2), "net_debit": round(debit, 2),
            "offset_pct": round(credit / long_px * 100.0, 1), "max_loss": round(debit, 2),
            "max_profit": round(max_profit, 2), "rr": round(max_profit / debit, 2),
            "breakeven": round(K + direction * debit, 2), "short_oi": _px(book[ks], side, "OI"),
            "short_spread_pct": None if sp is None else round(sp, 1),
        })
    good = [x for x in cands if x["offset_pct"] >= c["min_offset_pct"] and x["rr"] >= c["min_rr"]]
    best = max(good, key=lambda x: x["steps"]) if good else None   # farthest qualifying = least upside given up
    if best is None and cands:
        best = max(cands, key=lambda x: x["offset_pct"])           # closest to useful, flagged as weak
        best = dict(best, weak=True)
    res["spread"] = best

    # ---- B) opposite-side protection (costly alternative)
    opp_side = "PE" if side == "CE" else "CE"
    opp = None
    for ko in sorted(strikes, key=lambda k: abs(k - (_num(spot) or K))):
        px = _buy_price(book[ko], opp_side)
        if not px or px <= 0:
            continue
        cost_pct = px / long_px * 100.0
        if 10.0 <= cost_pct <= 40.0:
            opp = {"strike": ko, "side": opp_side, "price": round(px, 2), "cost_pct": round(cost_pct, 1),
                   "total_outlay": round(long_px + px, 2)}
            break
    res["opposite"] = opp

    # ---- verdict (option buying has priority: default is NO_HEDGE)
    if best and not best.get("weak"):
        res["verdict"] = HEDGE_OPTIONAL
        res["reasons"].append(f"short {best['short_strike']:g} {side} pays {best['offset_pct']:g}% of the premium, "
                              f"reward:risk {best['rr']:g}")
    else:
        res["verdict"] = NO_HEDGE
        if best:
            res["reasons"].append(f"best spread only offsets {best['offset_pct']:g}% (< {c['min_offset_pct']:g}%) "
                                  f"or reward:risk {best['rr']:g} < {c['min_rr']:g}")
        else:
            res["reasons"].append("no liquid further-OTM strike to sell against it")
    if c["mode"] == "SPREAD" and best and res["verdict"] == NO_HEDGE:
        res["notes"].append("shown because mode = always show best spread")
    if dte is not None and dte <= 1:
        res["notes"].append("expiry day/next day: theta is heavy, so a spread helps, but moves are fast — exit quickly")
    if best:
        res["notes"].append(f"spread caps profit at ₹{best['max_profit']:g}/unit; naked long keeps unlimited upside")
    return res


def hedge_lines(rec, mode=None):
    """Plain-text lines for the popup / Telegram. Empty list when there is nothing to say."""
    if not rec or rec.get("verdict") == NO_DATA:
        return []
    mode = mode or CFG["mode"]
    side, K = rec["side"], rec["strike"]
    out = ["🛡 HEDGE (option buying first)"]
    sp = rec.get("spread")
    if rec["verdict"] == HEDGE_OPTIONAL and sp:
        out += [f"✅ Optional: SELL {sp['short_strike']:g} {side} @ ₹{sp['credit']:g} against BUY {K:g} {side} @ ₹{rec['long_price']:g}",
                f"   Net debit ₹{sp['net_debit']:g} (−{sp['offset_pct']:g}% cost) • max loss ₹{sp['max_loss']:g} • "
                f"max profit ₹{sp['max_profit']:g} • R:R {sp['rr']:g} • breakeven {sp['breakeven']:g}"]
    else:
        out.append("➡ No hedge: stay long, keep full upside. " + "; ".join(rec["reasons"][:1]))
        if sp and mode in ("SPREAD", "BOTH"):
            out.append(f"   (best spread if wanted: sell {sp['short_strike']:g} {side} @ ₹{sp['credit']:g}, "
                       f"net debit ₹{sp['net_debit']:g}, R:R {sp['rr']:g})")
    opp = rec.get("opposite")
    if opp and mode == "BOTH":
        out.append(f"   Costly alternative: BUY {opp['strike']:g} {opp['side']} @ ₹{opp['price']:g} "
                   f"(+{opp['cost_pct']:g}% outlay, also decays)")
    for n in rec.get("notes", [])[:2]:
        out.append(f"   ℹ {n}")
    return out


def hedge_summary(rec):
    """Short one-liner for the trade log."""
    if not rec or rec.get("verdict") == NO_DATA:
        return None
    sp = rec.get("spread")
    if rec["verdict"] == HEDGE_OPTIONAL and sp:
        return f"SELL {sp['short_strike']:g} {rec['side']} @ {sp['credit']:g} (net debit {sp['net_debit']:g}, R:R {sp['rr']:g})"
    return "NO HEDGE"


# --------------------------------------------------------------------- plans (1, 2, 3)
# Exchange lot sizes (NSE, from Jan 2026). Editable in Settings because the exchange revises them.
LOT_SIZES = {"NIFTY": 65, "BANKNIFTY": 30, "FINNIFTY": 60, "MIDCPNIFTY": 120}


def lot_size(instrument, override=None):
    if override and int(override) > 0:
        return int(override)
    return LOT_SIZES.get(str(instrument or "").upper(), 1)


def _leg(action, side, strike, price):
    return {"action": action, "side": side, "strike": float(strike), "price": float(price)}


def leg_value(leg, S):
    intrinsic = max(S - leg["strike"], 0.0) if leg["side"] == "CE" else max(leg["strike"] - S, 0.0)
    return intrinsic - leg["price"] if leg["action"] == "BUY" else leg["price"] - intrinsic


def payoff(legs, S):
    """Profit/loss per unit at expiry if the underlying finishes at S."""
    return sum(leg_value(l, S) for l in legs)


def analyse_legs(legs):
    """Capital / max loss / max profit / breakevens for a leg set (all per unit). Exact: the payoff
    is piecewise-linear with kinks only at the leg strikes."""
    kinks = sorted({l["strike"] for l in legs})
    far = max(kinks) * 2.0
    xs = [0.0] + kinks + [far]
    ys = [payoff(legs, x) for x in xs]
    be = []
    for (x0, y0), (x1, y1) in zip(zip(xs, ys), zip(xs[1:], ys[1:])):
        if y0 == 0.0:
            be.append(x0)
        elif y0 * y1 < 0:
            be.append(x0 + (0.0 - y0) * (x1 - x0) / (y1 - y0))
    if ys[-1] == 0.0:
        be.append(xs[-1])
    net_long_calls = sum((1 if l["action"] == "BUY" else -1) for l in legs if l["side"] == "CE")
    debit = sum(l["price"] if l["action"] == "BUY" else -l["price"] for l in legs)
    return {"capital": round(max(debit, 0.0), 2), "max_loss": round(-min(ys), 2),
            "max_profit": None if net_long_calls > 0 else round(max(ys), 2),
            "breakevens": sorted({round(b, 2) for b in be})}


def build_plans(rec, instrument=None, lots=1, lot_override=None):
    """Up to three ranked plans: naked long, debit spread, opposite-side protection.

    Ranking (option buying first): spread first only when it passes the rules (HEDGE_OPTIONAL);
    otherwise the naked long is #1. Capital is the premium outlay (net debit for a spread; both
    premiums for the opposite-side plan); brokerage/charges excluded. A debit spread normally gets
    full margin benefit, so its blocked capital is about the net debit -- confirm with your broker.
    """
    if not rec or rec.get("verdict") == NO_DATA or not rec.get("long_price"):
        return []
    side, K, lp = rec["side"], rec["strike"], rec["long_price"]
    lot = lot_size(instrument, lot_override) * max(1, int(lots or 1))
    base = _leg("BUY", side, K, lp)
    raw = []
    raw.append(("NAKED", "Stay long (no hedge)", [base],
                "Full upside; the most you can lose is the premium."))
    sp = rec.get("spread")
    if sp:
        name = "Bull call spread" if side == "CE" else "Bear put spread"
        raw.append(("SPREAD", name, [base, _leg("SELL", side, sp["short_strike"], sp["credit"])],
                    f"Cuts cost {sp['offset_pct']:g}% and theta/IV risk; profit capped at {sp['short_strike']:g}."
                    + (" (weak: below your offset/R:R rules)" if sp.get("weak") else "")))
    op = rec.get("opposite")
    if op:
        raw.append(("OPPOSITE", f"Add {op['strike']:g} {op['side']} protection",
                    [base, _leg("BUY", op["side"], op["strike"], op["price"])],
                    "Pays if the move reverses hard; costs a 2nd premium that also decays."))
    order = ["SPREAD", "NAKED", "OPPOSITE"] if rec["verdict"] == HEDGE_OPTIONAL else ["NAKED", "SPREAD", "OPPOSITE"]
    plans = []
    for key in order:
        for k, title, legs, note in raw:
            if k != key:
                continue
            a = analyse_legs(legs)
            plans.append({"rank": len(plans) + 1, "key": key, "title": title, "legs": legs, "note": note,
                          "lot": lot, "lots": max(1, int(lots or 1)), "recommended": len(plans) == 0,
                          "capital_unit": a["capital"], "capital": round(a["capital"] * lot, 0),
                          "max_loss_unit": a["max_loss"], "max_loss": round(a["max_loss"] * lot, 0),
                          "max_profit_unit": a["max_profit"],
                          "max_profit": None if a["max_profit"] is None else round(a["max_profit"] * lot, 0),
                          "breakevens": a["breakevens"]})
    return plans


def _inr(v):
    return f"₹{v:,.0f}"


def plan_lines(plans):
    """Text for popup / Telegram: plans 1, 2, 3 with capital required."""
    if not plans:
        return []
    lot = plans[0]["lot"]
    out = [f"🛡 HEDGE PLANS — option buying first  (qty {lot}: {plans[0]['lots']} lot × {lot // plans[0]['lots']})"]
    for p in plans:
        legs = " / ".join(f"{l['action']} {l['strike']:g} {l['side']} @ ₹{l['price']:g}" for l in p["legs"])
        tag = "  ⭐ RECOMMENDED" if p["recommended"] else ""
        out.append(f"#{p['rank']} {p['title']}{tag}")
        out.append(f"   {legs}")
        out.append(f"   💼 Capital required {_inr(p['capital'])} • Max loss {_inr(p['max_loss'])} • Max profit "
                   + ("unlimited" if p["max_profit"] is None else _inr(p["max_profit"]))
                   + " • BE " + (", ".join(f"{b:,.0f}" for b in p["breakevens"]) or "—"))
        out.append(f"   ℹ {p['note']}")
    return out


def plans_summary(plans):
    """One-liner for the trade log."""
    if not plans:
        return None
    return " | ".join(f"#{p['rank']} {p['key']} cap {p['capital']:,.0f}" for p in plans)


def payoff_series(plans, spot=None, points=61):
    """x grid + per-plan P&L (₹ for the whole position) for charting."""
    if not plans:
        return {"x": [], "series": {}}
    ks = [l["strike"] for p in plans for l in p["legs"]] + ([float(spot)] if spot else [])
    lo, hi = min(ks), max(ks)
    pad = max((hi - lo) * 0.35, 1.0)
    lo, hi = max(lo - pad, 0.0), hi + pad
    xs = [lo + (hi - lo) * i / (points - 1) for i in range(points)]
    return {"x": xs, "series": {p["key"]: [payoff(p["legs"], x) * p["lot"] for x in xs] for p in plans}}

