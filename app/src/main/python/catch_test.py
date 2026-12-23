"""TEST CATCH: would QuantLens have warned before a move the trader recorded?

Pure helpers (no DB/UI). The engine replays each recorded Event's own frozen
snapshots through the live matcher with that Event removed from the library
(leave-one-out), so an Event can never "catch" itself. This module turns the
replay result into: caught / caught on the wrong side / missed, how early, and
why a miss happened.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional

CAUGHT, WRONG_SIDE, MISSED = "CAUGHT", "WRONG_SIDE", "MISSED"
NO_SIMILAR, BELOW, QUARANTINED, NO_DATA = "NO_SIMILAR_EVENT", "BELOW_THRESHOLD", "QUARANTINED", "NO_DATA"

_FORMATS = ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M")


def parse_ts(value: Any) -> Optional[datetime]:
    s = str(value or "").strip().replace("Z", "")[:19]
    for f in _FORMATS:
        try:
            return datetime.strptime(s, f)
        except ValueError:
            continue
    return None


def _direction(value: Any) -> Optional[str]:
    v = str(value or "").strip().upper()
    return v if v in ("UP", "DOWN") else None


def classify_catch(event: Dict[str, Any], replay: Dict[str, Any], threshold: float,
                   event_directions: Dict[int, Optional[str]],
                   learning_model: Any = None) -> Dict[str, Any]:
    """Classify one leave-one-out replay.

    ``learning_model`` (optional FeedbackLearningModel) makes the test behave like
    live alerts: a quarantined Event is ignored and each Event's own threshold
    offset is applied. Only the top match of each snapshot is considered.
    """
    eid = int(event["event_id"])
    out: Dict[str, Any] = {
        "event_id": eid, "instrument": event.get("instrument"), "move_start": event.get("move_start"),
        "move_end": event.get("move_end"), "direction": _direction(event.get("direction")),
        "status": MISSED, "reason": None, "best_similarity": None, "best_event_id": None,
        "alert_time": None, "matched_event_id": None, "similarity": None,
        "minutes_before_move_end": None, "before_move_start": None, "gap_to_threshold": None,
    }
    timeline: List[Dict[str, Any]] = list(replay.get("match_timeline") or [])
    if not replay.get("snapshots_replayed"):
        out["reason"] = NO_DATA
        return out
    if not timeline:
        out["reason"] = NO_SIMILAR
        return out

    best = max(timeline, key=lambda t: float(t.get("similarity") or 0))
    out["best_similarity"] = round(float(best.get("similarity") or 0), 4)
    out["best_event_id"] = best.get("event_id")

    fired, blocked_by_learning = None, False
    for t in timeline:                                    # time order: the first eligible one is when a live tick would alert
        sim = float(t.get("similarity") or 0)
        tid = t.get("event_id")
        need = float(threshold)
        if learning_model is not None and tid is not None:
            if learning_model.is_quarantined(tid):
                if sim >= need:
                    blocked_by_learning = True
                continue
            need = max(0.0, need + float(learning_model.threshold_offset(tid)))
        if sim >= need:
            fired = t
            break

    if fired is None:
        out["reason"] = QUARANTINED if blocked_by_learning else BELOW
        out["gap_to_threshold"] = round(float(threshold) - out["best_similarity"], 4)
        return out

    mid = fired.get("event_id")
    out.update(matched_event_id=mid, similarity=round(float(fired.get("similarity") or 0), 4),
               alert_time=fired.get("snapshot_timestamp"))
    t_alert, t_end, t_start = parse_ts(out["alert_time"]), parse_ts(event.get("move_end")), parse_ts(event.get("move_start"))
    if t_alert and t_end:
        out["minutes_before_move_end"] = round((t_end - t_alert).total_seconds() / 60.0, 2)
    if t_alert and t_start:
        out["before_move_start"] = t_alert <= t_start
    want, got = out["direction"], event_directions.get(int(mid)) if mid is not None else None
    out["status"] = WRONG_SIDE if (want and got and want != got) else CAUGHT
    return out


def summarize(results: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
    rows = list(results)
    n = len(rows)
    caught = [r for r in rows if r["status"] == CAUGHT]
    wrong = [r for r in rows if r["status"] == WRONG_SIDE]
    missed = [r for r in rows if r["status"] == MISSED]
    leads = [r["minutes_before_move_end"] for r in caught if r.get("minutes_before_move_end") is not None]
    reasons: Dict[str, int] = {}
    for r in missed:
        reasons[r["reason"]] = reasons.get(r["reason"], 0) + 1
    return {"tested": n, "caught": len(caught), "wrong_side": len(wrong), "missed": len(missed),
            "catch_rate": (len(caught) / n) if n else None,
            "avg_minutes_before_move_end": (sum(leads) / len(leads)) if leads else None,
            "miss_reasons": reasons}


def summary_text(s: Dict[str, Any]) -> str:
    if not s["tested"]:
        return "No recorded moves to test."
    txt = f"Caught {s['caught']} of {s['tested']} recorded moves ({s['catch_rate'] * 100:.0f}%)"
    if s["wrong_side"]:
        txt += f", {s['wrong_side']} on the wrong side"
    if s["missed"]:
        why = ", ".join(f"{k.replace('_', ' ').lower()} {v}" for k, v in sorted(s["miss_reasons"].items()))
        txt += f", {s['missed']} missed ({why})"
    if s["avg_minutes_before_move_end"] is not None:
        txt += f". Average warning: {s['avg_minutes_before_move_end']:.1f} min before the move ended"
    return txt + "."
