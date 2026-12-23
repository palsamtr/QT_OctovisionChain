"""Good-trade / bad-trade fingerprints, one pair for CE and one pair for PE.

Pure Python (no Qt, no DB): alert rows + trade-log records go in, a fingerprint comes out.

Idea (in plain words)
---------------------
Sort past trades into piles -- GOOD CE, BAD CE, GOOD PE, BAD PE -- write down what each one
looked like (similarity band, stage, expiry confirmation, time of day, ...), and keep only
the clues that DIFFER between the good pile and the bad pile:

    GOOD SIGNAL  appears in most good trades and clearly less often in bad ones
    RED FLAG     appears in most bad trades and clearly less often in good ones

A clue that is common to good AND bad trades tells you nothing, so it is dropped.

Safety (same philosophy as feedback_learning.py / exit_learning.py)
-------------------------------------------------------------------
Alert rule (strict): a live alert qualifies only if EVERY core clue (present in all good trades)
is present AND no red flag (common in bad trades) is present.

* Nothing is shown as "READY" until there are enough good AND bad trades; before that the
  numbers are listed as provisional and the status says so.
* A clue needs a minimum number of trades behind it (no one-off coincidences).
* Leave-one-out check: every trade is scored by a fingerprint built WITHOUT it. If that
  cannot separate good from bad, the status says "UNPROVEN" and nothing should rely on it.
* Old trades fade (half-life 60 days).
* The file is written atomically to its own JSON; the evidence databases are never touched.
* Blind-test alerts are never counted. Verdicts that do not say right/wrong (PARTIAL,
  TOO_EARLY, TOO_LATE, MISSED_MOVE) and trades without a result are left out, not guessed.
"""
from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path

VERSION = 1

CFG = {
    "min_good": 5,          # good trades needed per side before the fingerprint is READY
    "min_bad": 3,           # bad trades needed per side
    "good_support": 0.70,   # a GOOD SIGNAL must appear in at least this share of good trades
    "flag_support": 0.60,   # a RED FLAG must appear in at least this share of bad trades
    "min_gap": 0.25,        # ...and differ from the other pile by at least this much
    "min_count": 3,         # ...and have at least this many real trades behind it
    "half_life_days": 60.0,
    "core_support": 1.0,    # a CORE clue is present in this share of ALL good trades (1.0 = every one)
    "alert_cooldown_min": 15,  # same setup cannot raise another FINGERPRINT alert inside this window
    "cv_cap": 800,          # most recent labelled trades used for the leave-one-out check
    "cv_min_precision": 0.60,
    "cv_min_lift": 0.10,    # precision must beat the plain good-trade rate by this much
    "cv_min_predicted": 3,
}

GOOD_VERDICTS = {"CORRECT"}
BAD_VERDICTS = {"WRONG", "NOT_ACTIONABLE"}

TS_FORMATS = (("%Y-%m-%d %H:%M:%S", 19), ("%Y-%m-%dT%H:%M:%S", 19), ("%Y-%m-%d %H:%M", 16), ("%Y-%m-%d", 10))


# --------------------------------------------------------------------------- helpers
def _num(v):
    try:
        if v is None or v == "":
            return None
        f = float(v)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


def _parse_ts(v):
    if isinstance(v, datetime):
        return v
    s = str(v or "").strip()
    for fmt, n in TS_FORMATS:
        try:
            return datetime.strptime(s[:n], fmt)
        except ValueError:
            continue
    return None


def normalize_side(v):
    s = str(v or "").strip().upper()
    if s.startswith(("CE", "CALL")):
        return "CE"
    if s.startswith(("PE", "PUT")):
        return "PE"
    return None


def default_path():
    base = Path(os.environ.get("QUANTLENS_DATA_DIR") or (Path.home() / "QuantLensData"))
    return base / "fingerprints.json"


def _band(value, edges, labels):
    """labels has len(edges)+1 entries: value < edges[0] -> labels[0], ..."""
    for edge, lab in zip(edges, labels):
        if value < edge:
            return lab
    return labels[-1]


def _pct_value(v):
    """Similarities arrive as 0-1 fractions or 0-100 percentages."""
    x = _num(v)
    if x is None:
        return None
    return x * 100.0 if x <= 1.0 else x


# --------------------------------------------------------------------------- labelling
def label_trade(alert, trade=None):
    """('GOOD'|'BAD'|None, source). The user's verdict wins over the trade result."""
    if str(alert.get("alert_type") or "").upper().startswith("BLIND_TEST") or \
            str(alert.get("mode") or "").upper() == "BLIND_TEST":
        return None, "blind_test"
    if str(alert.get("alert_type") or "").upper() == "FINGERPRINT":
        return None, "fingerprint_alert"       # never learn from our own output (feedback loop)
    verdict = str(alert.get("user_verdict") or "").strip().upper()
    if verdict in GOOD_VERDICTS:
        return "GOOD", "verdict"
    if verdict in BAD_VERDICTS:
        return "BAD", "verdict"
    if verdict:      # PARTIAL / TOO_EARLY / TOO_LATE / MISSED_MOVE: not a clear right/wrong
        return None, "unclear_verdict"
    if trade and str(trade.get("status") or "").upper() == "CLOSED":
        pnl = _num(trade.get("pnl_pct"))
        if pnl is not None and pnl > 0:
            return "GOOD", "trade_result"
        if pnl is not None and pnl < 0:
            return "BAD", "trade_result"
    return None, "no_result"


# --------------------------------------------------------------------------- features
def extract_features(alert, trade=None):
    """Set of 'name=value' tokens describing one alert (and its trade, if any).

    Only what was known at alert time (plus the trade's lead time) is used -- never the
    outcome -- so the same function can score a live alert.
    """
    f = set()

    sim = _pct_value(alert.get("best_similarity"))
    if sim is not None:
        f.add("similarity=" + _band(sim, (75, 85, 92), ("<75%", "75-85%", "85-92%", "92%+")))
    imm = _pct_value(alert.get("immediate_similarity"))
    if imm is not None:
        f.add("immediate_sim=" + _band(imm, (75, 85, 92), ("<75%", "75-85%", "85-92%", "92%+")))
    seq = _pct_value(alert.get("sequential_similarity"))
    if seq is not None:
        f.add("sequential_sim=" + _band(seq, (75, 85, 92), ("<75%", "75-85%", "85-92%", "92%+")))

    stage = alert.get("stage")
    if stage not in (None, ""):
        f.add(f"stage={stage}")
    for key in ("alert_type", "match_engine", "expiry_confirmation_status",
                "forensic_confidence_label", "confirmation_status", "signal_state"):
        v = str(alert.get(key) or "").strip().upper()
        if v:
            f.add(f"{key}={v}")

    n = _num(alert.get("match_count"))
    if n is not None:
        f.add("matched_events=" + _band(n, (2, 4), ("1", "2-3", "4+")))
    conf = _pct_value(alert.get("forensic_confidence"))
    if conf is not None:
        f.add("confidence=" + _band(conf, (65, 80), ("<65%", "65-80%", "80%+")))

    ivf = _num(alert.get("iv_regime_factor"))
    if ivf is not None:
        f.add("iv_regime=" + _band(ivf, (0.9, 1.0001), ("IV-regime weak", "IV-regime mild", "IV-regime aligned")))
    liq = alert.get("liquidity_ok")
    if liq not in (None, ""):
        f.add("liquidity=" + ("OK" if str(liq).strip().lower() in ("1", "true", "yes") else "POOR"))
    spread = _num(alert.get("quoted_spread_pct"))
    if spread is not None:
        f.add("spread=" + _band(spread, (1.0, 3.0), ("tight", "normal", "wide")))
    rr = _num(alert.get("risk_reward_ratio"))
    if rr is not None:
        f.add("risk_reward=" + _band(rr, (1.0, 2.0), ("<1", "1-2", "2+")))

    ts = _parse_ts(alert.get("market_timestamp")) or _parse_ts(alert.get("created_at"))
    if ts is not None:
        f.add("time_of_day=" + _band(ts.hour * 60 + ts.minute, (600, 720, 840),
                                     ("open <10:00", "morning 10-12", "midday 12-14", "late 14:00+")))

    if trade:
        lead = _num(trade.get("lead_min"))
        if lead is not None:
            f.add("lead_to_ready=" + _band(lead, (3, 8, 15), ("<3 min", "3-8 min", "8-15 min", "15+ min")))
    return f


# --------------------------------------------------------------------------- core maths
def _weight(created_at, now, half_life):
    ts = _parse_ts(created_at)
    if ts is None or half_life <= 0:
        return 1.0
    age = max(0.0, (now - ts).total_seconds() / 86400.0)
    return 0.5 ** (age / half_life)


class _Counts:
    """Weighted + raw presence counts per token, with O(features) add/remove (for leave-one-out)."""

    def __init__(self):
        self.tok = {}                       # token -> [good_w, bad_w, good_n, bad_n]
        self.gw = self.bw = 0.0
        self.gn = self.bn = 0

    def add(self, tokens, good, w, sign=1):
        if good:
            self.gw += sign * w; self.gn += sign
        else:
            self.bw += sign * w; self.bn += sign
        for t in tokens:
            c = self.tok.setdefault(t, [0.0, 0.0, 0, 0])
            if good:
                c[0] += sign * w; c[2] += sign
            else:
                c[1] += sign * w; c[3] += sign


def _select(counts, cfg):
    """(good_signals, red_flags) from the counts, each a list of dicts, strongest first."""
    good, flags = [], []
    G, B = counts.gw, counts.bw
    for token, (gw, bw, gn, bn) in counts.tok.items():
        rg = (gw + 1.0) / (G + 2.0)         # Laplace-smoothed share of each pile containing the clue
        rb = (bw + 1.0) / (B + 2.0)
        if gn >= cfg["min_count"] and rg >= cfg["good_support"] and rg - rb >= cfg["min_gap"]:
            good.append({"token": token, "rate_good": rg, "rate_bad": rb, "gap": rg - rb,
                         "core": bool(counts.gn and gn / counts.gn >= cfg["core_support"] - 1e-9),
                         "good_present": gn, "good_total": counts.gn,
                         "bad_present": bn, "bad_total": counts.bn})
        elif bn >= cfg["min_count"] and rb >= cfg["flag_support"] and rb - rg >= cfg["min_gap"]:
            flags.append({"token": token, "rate_good": rg, "rate_bad": rb, "gap": rb - rg,
                          "good_present": gn, "good_total": counts.gn,
                          "bad_present": bn, "bad_total": counts.bn})
    good.sort(key=lambda d: (not d["core"], -d["gap"], d["token"]))
    flags.sort(key=lambda d: (-d["gap"], d["token"]))
    return good, flags


def evaluate(side_fp, tokens, cfg=None):
    """How a set of feature tokens lines up with one side's fingerprint.

    STRICT rule: ``passes`` only when every CORE good clue (present in all good trades) is present
    and none of the red flags (common in bad trades) is present.
    """
    tokens = set(tokens or ())
    sigs = (side_fp or {}).get("good_signals", [])
    good = [x["token"] for x in sigs]
    core = [x["token"] for x in sigs if x.get("core")]
    flags = [x["token"] for x in (side_fp or {}).get("red_flags", [])]
    hit = [t for t in good if t in tokens]
    miss = [t for t in good if t not in tokens]
    core_hit = [t for t in core if t in tokens]
    core_miss = [t for t in core if t not in tokens]
    hit_flags = [t for t in flags if t in tokens]
    frac = (len(hit) / len(good)) if good else 0.0
    passes = bool(core) and not core_miss and not hit_flags
    return {"good_total": len(good), "good_matched": len(hit), "good_fraction": frac,
            "core_total": len(core), "core_matched": len(core_hit), "core_missing": core_miss,
            "matched": hit, "missing": miss, "red_flags": hit_flags, "passes": passes}


def _leave_one_out(rows, counts, cfg):
    """Would a fingerprint built WITHOUT each trade have recognised it?"""
    cv_rows = rows[-cfg["cv_cap"]:]
    tp = fp = fn = tn = 0
    for tokens, good, w in cv_rows:
        counts.add(tokens, good, w, sign=-1)
        g, fl = _select(counts, cfg)
        counts.add(tokens, good, w, sign=+1)
        fp_like = {"good_signals": g, "red_flags": fl}
        passed = evaluate(fp_like, tokens, cfg)["passes"]
        if passed and good:
            tp += 1
        elif passed and not good:
            fp += 1
        elif not passed and good:
            fn += 1
        else:
            tn += 1
    n = tp + fp + fn + tn
    predicted = tp + fp
    base = ((tp + fn) / n) if n else None
    precision = (tp / predicted) if predicted else None
    recall = ((tp / (tp + fn)) if (tp + fn) else None)
    ok = (precision is not None and predicted >= cfg["cv_min_predicted"]
          and precision >= cfg["cv_min_precision"]
          and base is not None and precision >= base + cfg["cv_min_lift"])
    return {"checked": n, "predicted_good": predicted, "true_good": tp, "false_good": fp,
            "missed_good": fn, "precision": precision, "recall": recall,
            "base_rate": base, "proven": bool(ok)}


def _empty_side():
    return {"n_good": 0, "n_bad": 0, "status": "NOT_ENOUGH_DATA", "status_text": "",
            "good_signals": [], "red_flags": [], "check": None}


def build(alerts, trades=None, now=None, cfg=None):
    """Build both sides' fingerprints.

    alerts : iterable of alert dicts (with ``user_verdict`` already attached, as list_alerts does)
    trades : dict alert_id(str) -> trade-log record, or None
    """
    cfg = dict(CFG, **(cfg or {}))
    now = now or datetime.now()
    trades = trades or {}
    rows = {"CE": [], "PE": []}
    skipped = {"fingerprint_alert": 0, "blind_test": 0, "unclear_verdict": 0, "no_result": 0, "no_side": 0}
    for a in alerts or []:
        trade = trades.get(str(a.get("alert_id")))
        label, why = label_trade(a, trade)
        side = normalize_side(a.get("recommended_side") or a.get("directional_side"))
        if label is None:
            skipped[why] = skipped.get(why, 0) + 1
            continue
        if side is None:
            skipped["no_side"] += 1
            continue
        w = _weight(a.get("created_at") or a.get("market_timestamp"), now, cfg["half_life_days"])
        rows[side].append((extract_features(a, trade), label == "GOOD", w,
                           str(a.get("created_at") or a.get("market_timestamp") or "")))

    out = {"version": VERSION, "built_at": now.strftime("%Y-%m-%d %H:%M:%S"),
           "config": {k: cfg[k] for k in ("min_good", "min_bad", "good_support", "flag_support",
                                          "min_gap", "min_count", "half_life_days", "core_support")},
           "skipped": skipped, "sides": {}}
    for side in ("CE", "PE"):
        s = _empty_side()
        data = sorted(rows[side], key=lambda r: r[3])      # oldest -> newest
        counts = _Counts()
        for tokens, good, w, _ in data:
            counts.add(tokens, good, w)
        s["n_good"], s["n_bad"] = counts.gn, counts.bn
        s["good_signals"], s["red_flags"] = _select(counts, cfg) if (counts.gn and counts.bn) else ([], [])
        short_good, short_bad = counts.gn < cfg["min_good"], counts.bn < cfg["min_bad"]
        if short_good or short_bad:
            need = []
            if short_good:
                need.append(f"{cfg['min_good'] - counts.gn} more good")
            if short_bad:
                need.append(f"{cfg['min_bad'] - counts.bn} more bad")
            s["status"] = "NOT_ENOUGH_DATA"
            s["status_text"] = f"Provisional - needs {' and '.join(need)} trade(s) before it can be trusted."
        else:
            loo_rows = [(t, g, w) for t, g, w, _ in data]
            s["check"] = _leave_one_out(loo_rows, counts, cfg)
            if not s["good_signals"]:
                s["status"] = "NO_PATTERN"
                s["status_text"] = "No clue is common to good trades and rare in bad ones yet."
            elif s["check"]["proven"]:
                s["status"] = "READY"
                s["status_text"] = (f"Held-out check passed: {s['check']['true_good']} of "
                                    f"{s['check']['predicted_good']} trades it would have picked were good.")
            else:
                s["status"] = "UNPROVEN"
                s["status_text"] = "Built, but a fingerprint made without each trade could not separate good from bad - do not rely on it."
        out["sides"][side] = s
    return out


# --------------------------------------------------------------------------- storage
def save(fp, path=None):
    """Atomic write (temp file + replace) so a crash can never leave a half-written file."""
    path = Path(path or default_path())
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(fp, indent=1, default=str), encoding="utf-8")
    os.replace(tmp, path)
    return path


def load(path=None):
    path = Path(path or default_path())
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) and "sides" in data else None
    except (OSError, ValueError):
        return None


def data_signature(alerts, trades=None):
    """Cheap fingerprint of 'everything the builder reads', so the app can tell when a rebuild is due."""
    n = 0
    verdicts = 0
    h = 0
    for a in alerts or []:
        n += 1
        v = str(a.get("user_verdict") or "")
        if v:
            verdicts += 1
        h = (h * 31 + hash((a.get("alert_id"), v))) & 0xFFFFFFFF
    closed = 0
    for r in (trades or {}).values():
        if str(r.get("status") or "").upper() == "CLOSED":
            closed += 1
            h = (h * 31 + hash((r.get("alert_id"), r.get("pnl_pct")))) & 0xFFFFFFFF
    return (n, verdicts, closed, h)
