"""Blast scoring: did an alert's option premium 'blast'?

DEFINITION (as specified by the user)
    BLAST  = the alerted option's premium reaches at least ``multiple`` x its
             entry price (default 3x) WITHOUT RETRACING.

    "Without retracing" is made precise as a running-peak rule: the path starts
    with peak = entry; every later price raises the peak if higher; if the
    price ever falls more than ``max_retrace_pct`` below the running peak
    BEFORE the target is reached, the alert is a failure (FAILED_RETRACE).
    Because the peak starts at the entry price, this also covers an immediate
    drop below entry (a stop-out). Default ``max_retrace_pct`` = 30.

Entry price is the ASK of the recommended contract at the alert snapshot
(falls back to LTP), i.e. what a buyer would really pay. The path is the LTP
of that same contract in every later snapshot of the same session (to 15:30).

GOOD TRADE (second, lower tier): the premium reaches ``good_multiple`` (default
2x, i.e. doubles) before any retrace beyond tolerance. A trader exiting at 2x
banked a good trade even if the premium later fell back, so GOOD is a success.

Statuses: BLAST (>= multiple, no retrace), GOOD (>= good multiple but not a
blast), FAILED_RETRACE (retraced before the good multiple), FAILED_NO_TARGET
(session ended without reaching the good multiple), OPEN (session not finished
and nothing decided yet), NO_DATA.

Caveat: scoring is only as fine as your snapshot cadence; a spike and drop
between two polls cannot be seen.
"""
from __future__ import annotations

import csv
from datetime import datetime

DEFAULT_MULTIPLE = 3.0
DEFAULT_GOOD_MULTIPLE = 2.0   # a "good trade": premium at least doubles
DEFAULT_MAX_RETRACE_PCT = 30.0
SESSION_CLOSE = (15, 30)      # NSE default; other markets via sessions.close_for(instrument)


def _num(v):
    try:
        if v is None or v == "":
            return None
        f = float(v)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


def _dt(text):
    t = str(text or "").strip().replace("T", " ").split("+")[0]
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return datetime.strptime(t, fmt)
        except ValueError:
            continue
    return None


def _contract_row(raw, inst, snap, strike, side):
    rows = raw.get_strikes_for_snapshot(inst, snap["snapshot_id"])
    for r in rows or []:
        k = _num(r.get("strike"))
        if k is not None and abs(k - strike) < 1e-6:
            pre = side.lower()
            return (_num(r.get(f"{pre}_ltp")), _num(r.get(f"{pre}_ask")))
    return (None, None)


def evaluate_blast(raw, alert, multiple=None, max_retrace_pct=None, headers=None, good_multiple=None):
    """Score one alert row (dict). ``raw`` needs get_snapshots_for_expiry and
    get_strikes_for_snapshot. ``headers`` may pass a pre-fetched snapshot list."""
    multiple = DEFAULT_MULTIPLE if multiple is None else multiple
    max_retrace_pct = DEFAULT_MAX_RETRACE_PCT if max_retrace_pct is None else max_retrace_pct
    good_multiple = DEFAULT_GOOD_MULTIPLE if good_multiple is None else good_multiple
    good_multiple = min(float(good_multiple), float(multiple))
    inst = alert.get("instrument"); expiry = alert.get("expiry")
    side = str(alert.get("recommended_side") or "").upper()
    strike = _num(alert.get("recommended_strike"))
    res = {"alert_id": alert.get("alert_id"), "status": "NO_DATA", "entry": None,
           "peak": None, "peak_multiple": None, "max_retrace_pct": None,
           "minutes_to_target": None, "instrument": inst, "side": side, "strike": strike}
    if side not in ("CE", "PE") or strike is None or not inst or not expiry:
        return res
    t_alert = _dt(alert.get("market_timestamp"))
    if t_alert is None:
        return res
    hs = headers if headers is not None else raw.get_snapshots_for_expiry(inst, expiry, ascending=True)
    seq = []
    for h in hs:
        th = _dt(h.get("market_timestamp_sort") or h.get("market_timestamp"))
        if th is not None:
            seq.append((th, h))
    seq.sort(key=lambda x: x[0])
    start_i = None
    uid = alert.get("current_snapshot_uid")
    for i, (th, h) in enumerate(seq):
        if uid and h.get("snapshot_uid") == uid:
            start_i = i; break
    if start_i is None:
        for i, (th, h) in enumerate(seq):
            if th >= t_alert:
                start_i = i; break
    if start_i is None:
        return res
    t0, h0 = seq[start_i]
    ltp0, ask0 = _contract_row(raw, inst, h0, strike, side)
    entry = ask0 if ask0 and ask0 > 0 else ltp0
    if not entry or entry <= 0:
        return res
    from sessions import close_for
    close_hm = close_for(inst) if inst else SESSION_CLOSE
    close = t0.replace(hour=close_hm[0], minute=close_hm[1], second=0, microsecond=0)
    target = entry * float(multiple)
    good_target = entry * good_multiple
    good_at = None
    peak = entry
    worst = 0.0
    last_t = t0
    seen_after = 0
    for th, h in seq[start_i + 1:]:
        if th.date() != t0.date() or th > close:
            break
        ltp, _ask = _contract_row(raw, inst, h, strike, side)
        if not ltp or ltp <= 0:
            continue
        seen_after += 1
        last_t = th
        peak = max(peak, ltp)
        retrace = (peak - ltp) / peak * 100.0
        worst = max(worst, retrace)
        res.update(entry=round(entry, 2), peak=round(peak, 2),
                   peak_multiple=round(peak / entry, 2), max_retrace_pct=round(worst, 1))
        if good_at is None and ltp >= good_target:
            good_at = round((th - t0).total_seconds() / 60.0, 1)
            res["minutes_to_good"] = good_at
            res["trigger_time"] = th.strftime("%Y-%m-%d %H:%M:%S")
            res["trigger_price"] = round(ltp, 2)
        if ltp >= target:
            res["status"] = "BLAST"
            res["minutes_to_target"] = round((th - t0).total_seconds() / 60.0, 1)
            return res
        if retrace > max_retrace_pct:
            # A retrace after the good multiple was banked is still a good trade.
            res["status"] = "GOOD" if good_at is not None else "FAILED_RETRACE"
            return res
    res.update(entry=round(entry, 2), peak=round(peak, 2),
               peak_multiple=round(peak / entry, 2), max_retrace_pct=round(worst, 1))
    if seen_after == 0:
        res["status"] = "NO_DATA"
    elif good_at is not None:
        res["status"] = "GOOD"      # doubled; may still upgrade to BLAST if the session is open
    elif (last_t.hour, last_t.minute) >= (close_hm[0], close_hm[1] - 5) or seq[-1][0].date() > t0.date():
        res["status"] = "FAILED_NO_TARGET"
    else:
        res["status"] = "OPEN"
    return res


def compute_triggers(raw, alerts, good_multiple=None):
    """Trigger info for the Alerts table: the moment the alerted contract's
    premium first reached the good-trade multiple (default 2x) after the alert.

    Returns {alert_id: {"trigger_time", "trigger_price", "lead_min", "final"}}.
    ``final`` is True once the answer can no longer change (a trigger was
    found, or the alert failed / the session ended without one); False while
    it is still OPEN or has no data yet, so callers can re-check it later.
    Trigger fields are None when not (yet) triggered.
    """
    cache, out = {}, {}
    for a in alerts:
        aid = a.get("alert_id")
        key = (a.get("instrument"), a.get("expiry"))
        if key not in cache:
            try:
                cache[key] = raw.get_snapshots_for_expiry(key[0], key[1], ascending=True)
            except Exception:
                cache[key] = []
        r = evaluate_blast(raw, a, headers=cache[key], good_multiple=good_multiple)
        item = {"trigger_time": r.get("trigger_time"), "trigger_price": r.get("trigger_price"),
                "lead_min": r.get("minutes_to_good"),
                "final": r["status"] in ("BLAST", "GOOD", "FAILED_RETRACE", "FAILED_NO_TARGET")}
        out[aid] = item
    return out


def score_alerts(raw, alerts, multiple=None, max_retrace_pct=None):
    multiple = DEFAULT_MULTIPLE if multiple is None else multiple
    max_retrace_pct = DEFAULT_MAX_RETRACE_PCT if max_retrace_pct is None else max_retrace_pct
    cache = {}
    out = []
    for a in alerts:
        key = (a.get("instrument"), a.get("expiry"))
        if key not in cache:
            try:
                cache[key] = raw.get_snapshots_for_expiry(key[0], key[1], ascending=True)
            except Exception:
                cache[key] = []
        r = evaluate_blast(raw, a, multiple, max_retrace_pct, headers=cache[key])
        sim = _num(a.get("best_similarity"))
        r["similarity_pct"] = None if sim is None else round(sim * 100.0, 1)
        reason = str(a.get("reason") or "")
        r["side_check"] = (reason.split("Side check:")[1].split()[0] if "Side check:" in reason else "")
        r["alert_time"] = a.get("market_timestamp")
        out.append(r)
    return out


def summarize(results, multiple=None, max_retrace_pct=None, good_multiple=None):
    multiple = DEFAULT_MULTIPLE if multiple is None else multiple
    max_retrace_pct = DEFAULT_MAX_RETRACE_PCT if max_retrace_pct is None else max_retrace_pct
    good_multiple = min(DEFAULT_GOOD_MULTIPLE if good_multiple is None else good_multiple, multiple)
    fails = ("FAILED_RETRACE", "FAILED_NO_TARGET")
    decided = [r for r in results if r["status"] in ("BLAST", "GOOD") + fails]
    blasts = [r for r in decided if r["status"] == "BLAST"]
    goods = [r for r in decided if r["status"] in ("BLAST", "GOOD")]     # >= good multiple
    lines = [f"GOOD TRADE = premium reaches {good_multiple:g}x entry (ask); BLAST = {multiple:g}x, "
             f"both without a retrace > {max_retrace_pct:g}% from the running peak, same session.",
             f"Alerts scored: {len(results)}   decided: {len(decided)}   "
             f"open: {sum(r['status']=='OPEN' for r in results)}   "
             f"no data: {sum(r['status']=='NO_DATA' for r in results)}"]
    if not decided:
        lines.append("Nothing decided yet - no hit rate to report.")
        return "\n".join(lines)
    lines.append(f"GOOD TRADES (>= {good_multiple:g}x): {len(goods)} / {len(decided)}  =  "
                 f"{100.0*len(goods)/len(decided):.1f}%")
    lines.append(f"BLASTS (>= {multiple:g}x): {len(blasts)} / {len(decided)}  =  "
                 f"{100.0*len(blasts)/len(decided):.1f}%")
    lines.append(f"  failed after retrace: {sum(r['status']=='FAILED_RETRACE' for r in decided)}   "
                 f"never reached {good_multiple:g}x: {sum(r['status']=='FAILED_NO_TARGET' for r in decided)}")
    pm = sorted(r["peak_multiple"] for r in decided if r["peak_multiple"] is not None)
    if pm:
        lines.append(f"  median best multiple reached: {pm[len(pm)//2]:.2f}x   max: {pm[-1]:.2f}x")
    ttg = [r.get("minutes_to_good") for r in goods if r.get("minutes_to_good") is not None]
    if ttg:
        lines.append(f"  median minutes to {good_multiple:g}x: {sorted(ttg)[len(ttg)//2]:.1f}")

    def bucket(title, keyfn):
        groups = {}
        for r in decided:
            groups.setdefault(keyfn(r), []).append(r)
        lines.append(f"\nGood-trade rate by {title}:")
        for k in sorted(groups, key=str):
            g = groups[k]; b = sum(x["status"] in ("BLAST", "GOOD") for x in g)
            lines.append(f"  {str(k):<14} {b:>3}/{len(g):<3} = {100.0*b/len(g):5.1f}%")

    def sim_bucket(r):
        s = r.get("similarity_pct")
        return "unknown" if s is None else ("<75" if s < 75 else "75-80" if s < 80 else "80-90" if s < 90 else "90+")
    bucket("similarity %", sim_bucket)
    bucket("side", lambda r: r.get("side") or "?")
    bucket("side check", lambda r: r.get("side_check") or "(none)")
    return "\n".join(lines)


COLUMNS = ["alert_id", "alert_time", "instrument", "side", "strike", "similarity_pct",
           "side_check", "status", "entry", "peak", "peak_multiple", "max_retrace_pct",
           "minutes_to_target", "minutes_to_good"]


def write_csv(results, path):
    with open(path, "w", newline="", encoding="utf-8-sig") as fh:
        w = csv.DictWriter(fh, fieldnames=COLUMNS, extrasaction="ignore")
        w.writeheader()
        w.writerows(results)
    return len(results)


if __name__ == "__main__":  # python blast_scorer.py [multiple] [max_retrace_pct] [out.csv]
    import sys
    from pathlib import Path
    from app_paths import app_dir
    from database_manager import DatabaseManager
    from raw_database_engine import RawDatabaseEngine
    import quantlense_engine as qe
    mult = float(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_MULTIPLE
    rt = float(sys.argv[2]) if len(sys.argv) > 2 else DEFAULT_MAX_RETRACE_PCT
    dbm = DatabaseManager(base_dir=str(Path(app_dir()) / "Database"))
    raw = RawDatabaseEngine(dbm)
    eng = qe.QuantlenseEngine(dbm, raw)
    res = score_alerts(raw, eng.list_alerts(limit=100000), mult, rt)
    print(summarize(res, mult, rt))
    if len(sys.argv) > 3:
        print("wrote", write_csv(res, sys.argv[3]), "rows to", sys.argv[3])
