"""Entry learning: the TRADE READY gate learns from the trader's EOD "My entry" ratings.

Pure Python (no Qt) apart from the optional DB read in ``diagnose_alert``; unit-tested.

Why: the arrow + breakout check (arrow_breakout.py) is deliberately strict, so a trade the
trader judges a GOOD ENTRY can still never turn READY (for example because the SPOT chart had
no arrow although the option broke out cleanly). At the close the trader marks:

    GOOD_ENTRY   this was a good entry -- TRADE READY should have fired
    BAD_ENTRY    this was not a good entry -- TRADE READY should NOT fire for it

For every rated alert QuantLens REPLAYS the alert's window from the stored snapshots and asks,
for each gate profile in ``arrow_breakout.PROFILES``, "would it have been READY, and when?".
That answer, plus the reason the strict gate blocked it, is stored with the rating.

Learning picks the profile for the LIVE check from those stored answers:

    score(profile) = weight of GOOD entries it catches  -  weight of BAD entries it also fires on
    a looser profile replaces STRICT as soon as it gains at least MIN_GAIN over STRICT

Safety (same philosophy as exit_learning.py / feedback_learning.py):
* With no usable ratings the result is exactly the original STRICT rule. Every saved review then
  re-scores the profiles at once; a BAD entry that a looser profile also fires on cancels the
  gain of a GOOD one, so the gate moves back to STRICT by itself.
* The choice is one of three fixed, named profiles -- nothing is invented or fine-tuned per trade.
* Alerts whose replay had too little data are stored but never counted (no fabricated answers).
* Old ratings fade (half-life 60 days); every row keeps its replay result, so it is explainable.
* Your ratings never touch the evidence databases; they live in ``entry_review.json``.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
from pathlib import Path

import arrow_breakout as ab

RATINGS = ("GOOD_ENTRY", "BAD_ENTRY")
ORDER = ("STRICT", "OPTION_ONLY", "OPTION_TREND")      # strictest first; wins ties

MIN_RATINGS = 1          # learns from every saved review (raise to make the gate move more slowly)
MIN_GOOD = 1             # a missed GOOD entry is what justifies loosening the gate
MIN_GAIN = 1.0           # a profile must beat STRICT by at least one trade (weighted)
FALSE_ALARM_WEIGHT = 1.0
HALF_LIFE_DAYS = 60.0
TS_FMT = "%Y-%m-%d %H:%M:%S"

BLOCK_TEXT = {
    "READY": "STRICT gate was READY",
    "SPOT_GATE": "spot chart had no arrow + breakout (the option did)",
    "NO_OPTION_ARROW": "option had no arrow",
    "NO_OPTION_BREAKOUT": "option arrow seen, but no breakout inside the wait window",
    "NO_DATA": "not enough stored candles to replay",
}


def _parse(s):
    if isinstance(s, datetime):
        return s
    try:
        return datetime.strptime(str(s)[:19], TS_FMT)
    except (TypeError, ValueError):
        return None


def _fmt(t):
    return t.strftime(TS_FMT) if isinstance(t, datetime) else (t or None)


def normalize_rating(value):
    v = str(value or "").strip().upper().replace(" ", "_")
    if v in ("", "CLEAR", "NONE"):
        return "CLEAR"
    if v in RATINGS:
        return v
    raise ValueError(f"Unknown entry rating: {value!r}")


def default_path(legacy_root=None):
    """Next to trade_log.json, in the stable QuantLensData folder."""
    import trade_log
    return trade_log.default_path(legacy_root).with_name("entry_review.json")


def alert_time(alert):
    """Replay time of an alert. Market time first: the replay candles are bucketed by market time."""
    return ab.parse_time(alert.get("market_timestamp")) or ab.parse_time(alert.get("created_at"))


# ------------------------------------------------------------------ replay
def replay_profiles(book, side, strike, start, wait_min=None):
    """First READY time per profile inside [start, start + wait_min], stepping one candle at a time.

    Returns {"profiles": {name: {"ready_time", "lead_min"}}, "blocked_by", "detail", "usable"}.
    ``usable`` is False when the spot or option series is still warming up at the end of the
    window: then "not READY" would only mean "no data", so the row is never counted.
    """
    wait_min = ab.CFG["wait_minutes"] if wait_min is None else wait_min
    base = ab.CandleBook._bucket(start)
    out = {name: {"ready_time": None, "lead_min": None} for name in ORDER}
    last = None
    for k in range(1, int(wait_min) + 2):
        now = base + timedelta(minutes=k, seconds=1)
        if now > start + timedelta(minutes=wait_min, seconds=61):
            break
        for name in ORDER:
            if out[name]["ready_time"] is not None:
                continue
            res = ab.evaluate_entry(book, side, strike, start, now, profile=name)
            if name == "STRICT":
                last = res
            if res["status"] == "READY":
                out[name] = {"ready_time": _fmt(now), "lead_min": round((now - start).total_seconds() / 60.0, 1)}
    return {"profiles": out, **_classify(last, out["STRICT"]["ready_time"] is not None)}


def _classify(strict_res, strict_ready):
    if not strict_res or not strict_res.get("option"):
        return {"blocked_by": "NO_DATA", "detail": "", "usable": False}
    spot, opt = strict_res["spot"], strict_res["option"]
    usable = spot["state"] != "WARMUP" and opt["state"] != "WARMUP"
    if strict_ready:
        why = "READY"
    elif not usable:
        why = "NO_DATA"
    elif opt["state"] == "BREAKOUT" and spot["state"] != "BREAKOUT":
        why = "SPOT_GATE"
    elif opt["state"] == "NO_ARROW":
        why = "NO_OPTION_ARROW"
    else:
        why = "NO_OPTION_BREAKOUT"
    return {"blocked_by": why, "detail": strict_res.get("detail") or "", "usable": usable}


def diagnose_alert(raw, alert, wait_min=None):
    """Rebuild the alert's candles from stored snapshots and replay every profile.

    ``raw``: the RawDatabaseEngine. Returns the replay dict, or one with usable=False when the
    day's snapshots are not stored (never a guess)."""
    t0 = alert_time(alert)
    sym, exp = alert.get("instrument"), alert.get("expiry")
    wait_min = ab.CFG["wait_minutes"] if wait_min is None else wait_min
    empty = {"profiles": {n: {"ready_time": None, "lead_min": None} for n in ORDER},
             "blocked_by": "NO_DATA", "detail": "", "usable": False}
    if raw is None or t0 is None or not sym or not exp:
        return empty
    end = min(t0 + timedelta(minutes=wait_min + 2), t0.replace(hour=23, minute=59, second=0))
    minutes = (ab.CFG["warmup"] + ab.CFG["arrow_lookback"] + 15 + wait_min + 5) * max(1, int(ab.CFG["candle_minutes"]))
    side = str(alert.get("recommended_side") or alert.get("side") or "")
    strike = alert.get("recommended_strike") if alert.get("recommended_strike") is not None else alert.get("strike")
    book = ab.seed_book_from_db(raw, sym, exp, now=end, minutes=minutes, until=end, all_ticks=True,
                                strikes=None if strike is None else [strike])   # only the traded strike is replayed
    return replay_profiles(book, side, strike, t0, wait_min)


# ------------------------------------------------------------------ store
class EntryReviewStore:
    """entry_review.json: one record per alert the trader rated, with its replay result."""

    def __init__(self, path):
        self.path = Path(path)
        self.records = {}
        self.load()

    def load(self):
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            self.records = data if isinstance(data, dict) else {}
        except (OSError, ValueError):
            self.records = {}

    def save(self):
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(self.records, indent=1, default=str), encoding="utf-8")
            os.replace(tmp, self.path)
            return True
        except OSError:
            return False

    def get(self, alert_id):
        return self.records.get(str(alert_id))

    def rate(self, alert, rating, note="", diagnosis=None, now=None):
        """Store (or CLEAR) the trader's entry rating for one alert. Returns the record or None."""
        rating = normalize_rating(rating)
        aid = str(alert.get("alert_id"))
        if rating == "CLEAR":
            if self.records.pop(aid, None) is not None:
                self.save()
            return None
        diag = diagnosis or {}
        rec = {
            "alert_id": alert.get("alert_id"),
            "instrument": alert.get("instrument"),
            "expiry": alert.get("expiry"),
            "strike": alert.get("recommended_strike", alert.get("strike")),
            "side": str(alert.get("recommended_side") or alert.get("side") or "").upper(),
            "alert_time": _fmt(alert_time(alert)),
            "rating": rating,
            "note": str(note or "").strip() or None,
            "rated_at": _fmt(now or datetime.now()),
            "usable": bool(diag.get("usable", False)),
            "blocked_by": diag.get("blocked_by") or "NO_DATA",
            "detail": diag.get("detail") or "",
            "profiles": diag.get("profiles") or {},
        }
        self.records[aid] = rec
        self.save()
        return rec


# ------------------------------------------------------------------ learning
def _weight(rec, now):
    t = _parse(rec.get("rated_at")) or now
    age = max(0.0, (now - t).total_seconds() / 86400.0)
    return 0.5 ** (age / HALF_LIFE_DAYS)


def _ready(rec, name):
    return bool(((rec.get("profiles") or {}).get(name) or {}).get("ready_time"))


def _pool(records, instrument=None):
    out = []
    for r in records:
        if r.get("rating") not in RATINGS or not r.get("usable") or not r.get("profiles"):
            continue
        if instrument and str(r.get("instrument") or "").upper() != str(instrument).upper():
            continue
        out.append(r)
    return out


def score_profiles(pool, now=None):
    now = now or datetime.now()
    scores = {}
    for name in ORDER:
        caught = missed = false_alarm = 0.0
        for r in pool:
            w, hit = _weight(r, now), _ready(r, name)
            if r["rating"] == "GOOD_ENTRY":
                caught, missed = (caught + w, missed) if hit else (caught, missed + w)
            elif hit:
                false_alarm += w
        scores[name] = {"caught": round(caught, 2), "missed": round(missed, 2),
                        "false_alarms": round(false_alarm, 2),
                        "score": round(caught - FALSE_ALARM_WEIGHT * false_alarm, 2)}
    return scores


def compute_entry_profile(records, instrument=None, now=None):
    """The entry gate for the NEXT alert.

    ``records``: iterable of entry-review records. Returns {profile, spot_required, arrow, source,
    n_ratings, n_good, n_bad, scores, note}. STRICT (the original rule) unless the evidence is
    sufficient and clearly better for another profile."""
    now = now or datetime.now()
    pool = _pool(list(records), instrument)
    n_good = sum(1 for r in pool if r["rating"] == "GOOD_ENTRY")
    n_bad = len(pool) - n_good
    base = {"profile": "STRICT", "source": "DEFAULT", "n_ratings": len(pool), "n_good": n_good, "n_bad": n_bad,
            "scores": {}, **ab.profile_cfg("STRICT")}
    scope = str(instrument or "all").upper()
    if len(pool) < MIN_RATINGS or n_good < MIN_GOOD:
        base["note"] = (f"{scope}: {len(pool)}/{MIN_RATINGS} entry ratings, {n_good}/{MIN_GOOD} good "
                        "(not enough to change the gate yet)" if pool else "default gate (no entry ratings yet)")
        return base
    scores = score_profiles(pool, now)
    best, best_gain = "STRICT", 0.0
    for name in ORDER[1:]:
        gain = scores[name]["score"] - scores["STRICT"]["score"]
        if gain >= MIN_GAIN and gain > best_gain + 1e-9:
            best, best_gain = name, gain
    base.update(scores=scores, profile=best, **ab.profile_cfg(best))
    if best == "STRICT":
        base["note"] = (f"{scope}: {len(pool)} entry ratings, STRICT already fits "
                        f"(catches {scores['STRICT']['caught']:g} of {scores['STRICT']['caught'] + scores['STRICT']['missed']:g} good)")
    else:
        s, st = scores[best], scores["STRICT"]
        base["source"] = "RATINGS"
        base["note"] = (f"{scope}: {len(pool)} entry ratings -> {best}: catches {s['caught']:g} good "
                        f"(STRICT {st['caught']:g}), {s['false_alarms']:g} false alarm(s) (STRICT {st['false_alarms']:g})")
    return base


def summary_text(records, now=None):
    """One line per instrument for the EOD learning label."""
    records = list(records)
    insts = sorted({str(r.get("instrument") or "").upper() for r in records if r.get("instrument")})
    if not insts:
        return "Entry learning — no entry ratings yet. Mark GOOD ENTRY / BAD ENTRY in 'My entry' and SAVE RATINGS."
    parts = []
    for inst in insts:
        p = compute_entry_profile(records, inst, now)
        parts.append(f"{inst}: {p['profile']} gate ({p['n_ratings']} usable ratings"
                     f"{'' if p['n_ratings'] >= MIN_RATINGS else f', needs {MIN_RATINGS}'})")
    return "Entry learning — " + " | ".join(parts)


def entry_cell_text(rec):
    """Short text for the EOD table: what the replay found for a rated alert."""
    if not rec:
        return ""
    why = BLOCK_TEXT.get(rec.get("blocked_by"), rec.get("blocked_by") or "")
    return why
