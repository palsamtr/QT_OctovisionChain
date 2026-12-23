"""User-feedback learning layer.

Turns the verdicts a trader gives on alerts (CORRECT / WRONG / PARTIAL /
TOO_EARLY / TOO_LATE / MISSED_MOVE / NOT_ACTIONABLE) into three bounded,
auditable behaviour changes:

1. **Per-Event trust** - every historical Event carries a Beta posterior of
   "when this Event was part of an alert, was the alert right?".  Credit for
   a verdict is shared across the Events that produced the alert in
   proportion to how strongly each one matched, so one bad alert does not
   blame every Event equally.  The posterior yields
     * a ranking multiplier (used to weight CE/PE evidence and to pick the
       lead Event), and
     * a small threshold offset (Events that keep producing wrong alerts need
       a stronger match; Events that keep being right may fire a little
       earlier).
2. **Confidence calibration** - the raw forensic confidence is mapped through
   a monotone (isotonic) curve fitted on rated alerts, so "HIGH" comes to mean
   "historically right most of the time" instead of "high similarity".
3. **Quarantine** - an Event with enough evidence that it is reliably wrong
   (Wilson upper bound of its hit rate < 35%) stops triggering alerts.
   Because quarantined Events can no longer collect fresh feedback, the
   quarantine expires on its own as old feedback decays (half-life below),
   after which the Event is re-tested.
4. **Event-aware confidence** - the lead Event's own track record is blended
   into the alert's confidence, so an alert driven by a proven-junk Event
   says LOW and one driven by a proven-good Event says HIGH.
5. **Timing memory** - TOO_EARLY / TOO_LATE counts are tracked per Event so
   the UI can show a learned timing bias.

Design rules (why this is safe):
* Pure functions + plain dicts. No DB access here; the engine feeds rows in.
* With no feedback every output is the identity (multiplier 1.0, offset 0.0,
  calibrated == raw), so shipping this changes nothing until a user rates
  alerts.
* Every effect is capped (multiplier 0.75-1.25, offset +-0.05) and ramps in
  with the amount of evidence, so a single click cannot swing behaviour.
* Feedback is append-only; the latest row per alert wins and CLEAR retracts a
  verdict, so any learned state can be reproduced or rolled back by editing
  feedback, never by editing weights.
* Old feedback decays (default half-life 60 days) so the model follows the
  market instead of freezing on history.
"""
from __future__ import annotations

import json
import math
from collections import defaultdict
from datetime import datetime
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

MODEL_VERSION = "QL-FEEDBACK-LEARNING-1.0"

# Verdict -> how "right" the alert was, 0..1.  TOO_EARLY / TOO_LATE mean the
# pattern was real but the timing was off, so they count as mostly-right.
VERDICT_SCORE: Dict[str, float] = {
    "CORRECT": 1.0,
    "MISSED_MOVE": 0.7,      # fired, but the real move was bigger / elsewhere
    "TOO_EARLY": 0.6,
    "TOO_LATE": 0.6,
    "PARTIAL": 0.5,
    "NOT_ACTIONABLE": 0.35,  # real pattern but unusable (liquidity, spread...)
    "WRONG": 0.0,
}
VERDICTS: Tuple[str, ...] = tuple(VERDICT_SCORE) + ("CLEAR",)

SOURCE_WEIGHT = {"USER": 1.0, "AUTO_OUTCOME": 0.5}

# Tunables - all bounded.
PRIOR_A = 2.0              # Beta prior pseudo-counts (mean 0.5)
PRIOR_B = 2.0
MIN_EVIDENCE = 3.0         # effect ramps in until this much weighted evidence
MAX_MULTIPLIER_DELTA = 0.25
MAX_THRESHOLD_OFFSET = 0.05
CREDIT_SHARPNESS = 4.0     # best match gets full credit, weaker ones fade fast
CALIBRATION_MIN_WEIGHT = 8.0
CALIBRATION_TRUST_K = 30.0
DEFAULT_HALF_LIFE_DAYS = 60.0
QUARANTINE_MIN_EVIDENCE = 8.0   # weighted verdicts needed before quarantine
QUARANTINE_MAX_UPPER = 0.35     # Wilson upper bound of hit rate must be below this
EVENT_CONFIDENCE_K = 10.0       # evidence at which the Event's record gets 50% say

MODES = ("OFF", "SHADOW", "ACTIVE")


def normalize_verdict(verdict: Any) -> str:
    v = str(verdict or "").strip().upper().replace(" ", "_").replace("-", "_")
    if v not in VERDICTS:
        raise ValueError(f"Unknown verdict {verdict!r}; expected one of {', '.join(VERDICTS)}")
    return v


def normalize_mode(mode: Any) -> str:
    m = str(mode or "").strip().upper()
    return m if m in MODES else "ACTIVE"


def _num(v: Any) -> Optional[float]:
    try:
        if v is None or v == "":
            return None
        x = float(v)
        return x if math.isfinite(x) else None
    except (TypeError, ValueError):
        return None


def _parse_ts(value: Any) -> Optional[datetime]:
    text = str(value or "").strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d"):
        try:
            return datetime.strptime(text[:26] if "%f" in fmt else text[:19], fmt)
        except ValueError:
            continue
    return None


def _decay(created_at: Any, now: datetime, half_life_days: float) -> float:
    ts = _parse_ts(created_at)
    if ts is None or half_life_days <= 0:
        return 1.0
    age_days = max(0.0, (now - ts).total_seconds() / 86400.0)
    return 0.5 ** (age_days / half_life_days)


def alert_event_credit(alert: Mapping[str, Any]) -> Dict[int, float]:
    """Return {event_id: credit in (0,1]} for the Events behind one alert.

    The strongest match gets 1.0; weaker matches get (sim / best) ** 4, so the
    Event that really drove the alert absorbs most of the verdict.
    """
    sims: Dict[int, float] = {}
    raw = alert.get("matched_event_summaries_json")
    if isinstance(raw, str) and raw:
        try:
            raw = json.loads(raw)
        except Exception:
            raw = None
    if isinstance(raw, list):
        for item in raw:
            if not isinstance(item, Mapping):
                continue
            try:
                eid = int(item.get("event_id"))
            except (TypeError, ValueError):
                continue
            sim = _num(item.get("similarity"))
            sims[eid] = max(sims.get(eid, 0.0), sim if sim is not None and sim > 0 else 1.0)
    if not sims:
        for part in str(alert.get("matched_event_ids") or "").split(","):
            part = part.strip()
            if part.isdigit():
                sims[int(part)] = 1.0
    if not sims:
        return {}
    best = max(sims.values()) or 1.0
    return {eid: (s / best) ** CREDIT_SHARPNESS for eid, s in sims.items()}


def _wilson_upper(successes: float, trials: float, z: float = 1.645) -> float:
    """One-sided 95% Wilson upper bound; works with fractional (weighted) counts."""
    if trials <= 0:
        return 1.0
    p = min(1.0, max(0.0, successes / trials))
    denom = 1.0 + z * z / trials
    centre = p + z * z / (2 * trials)
    margin = z * math.sqrt(p * (1 - p) / trials + z * z / (4 * trials * trials))
    return min(1.0, (centre + margin) / denom)


class _EventStat:
    __slots__ = ("a", "b", "n", "too_early", "too_late", "verdicts")

    def __init__(self) -> None:
        self.a = 0.0
        self.b = 0.0
        self.n = 0.0
        self.too_early = 0.0
        self.too_late = 0.0
        self.verdicts = 0


def _isotonic(points: List[Tuple[float, float, float]]) -> List[Tuple[float, float, float]]:
    """Weighted pool-adjacent-violators.  points = (x, y, w) sorted by x."""
    # Pool observations with (nearly) the same confidence first: PAV on raw
    # ties would otherwise leave a spurious up/down step at a single x.
    pooled: Dict[float, List[float]] = {}
    for x, y, w in points:
        if w <= 0:
            continue
        slot = pooled.setdefault(round(x, 2), [0.0, 0.0, 0.0])
        slot[0] += x * w
        slot[1] += y * w
        slot[2] += w
    blocks: List[List[float]] = []  # [sum_wx, sum_wy, sum_w]
    for key in sorted(pooled):
        blocks.append(list(pooled[key]))
        while len(blocks) > 1 and blocks[-2][1] / blocks[-2][2] > blocks[-1][1] / blocks[-1][2]:
            top = blocks.pop()
            blocks[-1] = [blocks[-1][0] + top[0], blocks[-1][1] + top[1], blocks[-1][2] + top[2]]
    return [(b[0] / b[2], b[1] / b[2], b[2]) for b in blocks]


class FeedbackLearningModel:
    """Immutable snapshot of what feedback has taught the system so far."""

    def __init__(self) -> None:
        self.version = MODEL_VERSION
        self.built_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        self.feedback_count = 0          # alerts with an effective verdict
        self.effective_weight = 0.0
        self.verdict_counts: Dict[str, int] = defaultdict(int)
        self._events: Dict[int, _EventStat] = {}
        self._calibration: List[Tuple[float, float, float]] = []
        self._cal_weight = 0.0
        self.hit_rate: Optional[float] = None

    # ------------------------------------------------------------ build
    @classmethod
    def build(
        cls,
        feedback_rows: Iterable[Mapping[str, Any]],
        alerts_by_id: Mapping[int, Mapping[str, Any]],
        now: Optional[datetime] = None,
        half_life_days: float = DEFAULT_HALF_LIFE_DAYS,
    ) -> "FeedbackLearningModel":
        model = cls()
        now = now or datetime.now()

        # Latest row per alert wins; a USER row beats an AUTO_OUTCOME row.
        latest: Dict[int, Mapping[str, Any]] = {}
        for row in sorted(feedback_rows or [], key=lambda r: int(r.get("feedback_id") or 0)):
            try:
                aid = int(row.get("alert_id"))
            except (TypeError, ValueError):
                continue
            prev = latest.get(aid)
            if prev is not None and str(prev.get("source") or "USER") == "USER" \
                    and str(row.get("source") or "USER") != "USER":
                continue
            latest[aid] = row

        cal_points: List[Tuple[float, float, float]] = []
        total_w = 0.0
        score_w = 0.0
        for aid, row in latest.items():
            try:
                verdict = normalize_verdict(row.get("verdict"))
            except ValueError:
                continue
            if verdict == "CLEAR":
                continue
            alert = alerts_by_id.get(aid)
            if not alert:
                continue
            score = VERDICT_SCORE[verdict]
            w = SOURCE_WEIGHT.get(str(row.get("source") or "USER"), 1.0) * _decay(
                row.get("created_at"), now, half_life_days)
            if w <= 0:
                continue
            model.feedback_count += 1
            model.verdict_counts[verdict] += 1
            model.effective_weight += w
            total_w += w
            score_w += w * score

            for eid, credit in alert_event_credit(alert).items():
                st = model._events.setdefault(eid, _EventStat())
                cw = w * credit
                st.a += cw * score
                st.b += cw * (1.0 - score)
                st.n += cw
                st.verdicts += 1
                if verdict == "TOO_EARLY":
                    st.too_early += cw
                elif verdict == "TOO_LATE":
                    st.too_late += cw

            conf = _num(alert.get("forensic_confidence"))
            raw = _num(alert.get("raw_forensic_confidence"))
            conf = raw if raw is not None else conf   # always calibrate the RAW value
            if conf is not None:
                cal_points.append((min(1.0, max(0.0, conf)), score, w))

        model.hit_rate = (score_w / total_w) if total_w > 0 else None
        model._cal_weight = sum(p[2] for p in cal_points)
        if model._cal_weight >= CALIBRATION_MIN_WEIGHT:
            model._calibration = _isotonic(cal_points)
        return model

    # ------------------------------------------------------ per-Event trust
    def _effect(self, event_id: Any) -> Tuple[float, float, float]:
        """(signed effect in [-1,1], posterior mean, evidence n)."""
        try:
            st = self._events.get(int(event_id))
        except (TypeError, ValueError):
            st = None
        if st is None or st.n <= 0:
            return 0.0, 0.5, 0.0
        mean = (st.a + PRIOR_A) / (st.n + PRIOR_A + PRIOR_B)
        ramp = min(1.0, st.n / MIN_EVIDENCE)
        return (mean - 0.5) * 2.0 * ramp, mean, st.n

    def event_multiplier(self, event_id: Any) -> float:
        """Ranking weight 0.75..1.25 (1.0 == no feedback / neutral)."""
        return 1.0 + MAX_MULTIPLIER_DELTA * self._effect(event_id)[0]

    def threshold_offset(self, event_id: Any) -> float:
        """Added to the match threshold for this Event (-0.05..+0.05)."""
        return -MAX_THRESHOLD_OFFSET * self._effect(event_id)[0]

    def is_quarantined(self, event_id: Any) -> bool:
        """True when feedback proves this Event is reliably wrong."""
        try:
            st = self._events.get(int(event_id))
        except (TypeError, ValueError):
            return False
        return bool(st and st.n >= QUARANTINE_MIN_EVIDENCE
                    and _wilson_upper(st.a, st.n) < QUARANTINE_MAX_UPPER)

    def quarantined_events(self) -> List[int]:
        return sorted(e for e in self._events if self.is_quarantined(e))

    def confidence_for(self, raw_confidence: Optional[float], lead_event_id: Any = None) -> Optional[float]:
        """Calibrated confidence, blended with the lead Event's own record."""
        cal = self.calibrate(raw_confidence)
        c = _num(cal)
        if c is None:
            return cal
        _, mean, n = self._effect(lead_event_id)
        if n <= 0:
            return c
        tau = n / (n + EVENT_CONFIDENCE_K)
        return min(1.0, max(0.0, (1.0 - tau) * c + tau * mean))

    def min_threshold_offset(self) -> float:
        """Most negative offset across all Events (<= 0), used to widen the
        matcher's candidate net so a trusted Event can fire slightly earlier."""
        lo = 0.0
        for eid in self._events:
            lo = min(lo, self.threshold_offset(eid))
        return lo

    def timing_bias(self, event_id: Any) -> Optional[float]:
        """-1 (usually TOO_EARLY) .. +1 (usually TOO_LATE); None if no timing votes."""
        try:
            st = self._events.get(int(event_id))
        except (TypeError, ValueError):
            return None
        if st is None or (st.too_early + st.too_late) <= 0:
            return None
        return (st.too_late - st.too_early) / (st.too_late + st.too_early)

    def filter_matches(self, matches: List[Dict[str, Any]], base_threshold: float,
                       apply: bool = True) -> Tuple[List[Dict[str, Any]], List[int]]:
        """Apply the per-Event threshold offset.

        Returns (kept_matches, dropped_event_ids).  Every match is annotated
        with its multiplier/offset.  With apply=False (SHADOW) nothing is
        removed but would-be drops are still reported.
        """
        kept: List[Dict[str, Any]] = []
        dropped: List[int] = []
        for m in matches or []:
            eid = m.get("event_id")
            if eid is None:
                eid = (m.get("event") or {}).get("event_id")
            off = self.threshold_offset(eid)
            mult = self.event_multiplier(eid)
            quarantined = self.is_quarantined(eid)
            m["learning_multiplier"] = mult
            m["learning_threshold_offset"] = off
            m["learning_quarantined"] = quarantined
            if quarantined or float(m.get("similarity") or 0.0) < float(base_threshold) + off:
                try:
                    dropped.append(int(eid))
                except (TypeError, ValueError):
                    pass
                if apply:
                    continue
            kept.append(m)
        return kept, dropped

    # ----------------------------------------------------- confidence maps
    def calibrate(self, confidence: Optional[float]) -> Optional[float]:
        c = _num(confidence)
        if c is None:
            return confidence
        if not self._calibration:
            return c
        pts = self._calibration
        if c <= pts[0][0]:
            iso = pts[0][1]
        elif c >= pts[-1][0]:
            iso = pts[-1][1]
        else:
            iso = pts[-1][1]
            for (x0, y0, _), (x1, y1, _) in zip(pts, pts[1:]):
                if x0 <= c <= x1:
                    iso = y0 if x1 == x0 else y0 + (y1 - y0) * (c - x0) / (x1 - x0)
                    break
        trust = self._cal_weight / (self._cal_weight + CALIBRATION_TRUST_K)
        return min(1.0, max(0.0, (1.0 - trust) * c + trust * iso))

    @staticmethod
    def label(confidence: Optional[float]) -> Optional[str]:
        c = _num(confidence)
        if c is None:
            return None
        return "HIGH" if c >= 0.80 else "MEDIUM" if c >= 0.65 else "LOW"

    # ------------------------------------------------------------ reporting
    def event_report(self, limit: int = 10) -> List[Dict[str, Any]]:
        rows = []
        for eid, st in self._events.items():
            eff, mean, n = self._effect(eid)
            rows.append({
                "event_id": eid, "evidence": round(n, 2), "trust": round(mean, 3),
                "multiplier": round(self.event_multiplier(eid), 3),
                "threshold_offset": round(self.threshold_offset(eid), 4),
                "quarantined": self.is_quarantined(eid),
                "timing_bias": self.timing_bias(eid),
            })
        rows.sort(key=lambda r: r["trust"])
        return rows[:limit] if limit else rows

    def summary(self) -> Dict[str, Any]:
        trusted = sum(1 for e in self._events if self.event_multiplier(e) > 1.0)
        distrusted = sum(1 for e in self._events if self.event_multiplier(e) < 1.0)
        return {
            "model_version": self.version,
            "built_at": self.built_at,
            "rated_alerts": self.feedback_count,
            "hit_rate": self.hit_rate,
            "verdict_counts": dict(self.verdict_counts),
            "events_with_feedback": len(self._events),
            "events_trusted_more": trusted,
            "events_trusted_less": distrusted,
            "events_quarantined": len(self.quarantined_events()),
            "calibration_active": bool(self._calibration),
            "calibration_weight": round(self._cal_weight, 2),
        }

    def summary_text(self) -> str:
        s = self.summary()
        if not s["rated_alerts"]:
            return "Learning: no feedback yet - rate alerts to teach QuantLens."
        hit = "n/a" if s["hit_rate"] is None else f"{s['hit_rate']:.0%}"
        return (f"Learning: {s['rated_alerts']} rated alerts · accuracy {hit} · "
                f"{s['events_trusted_more']} Events trusted more, {s['events_trusted_less']} less, "
                f"{s['events_quarantined']} quarantined · "
                f"confidence calibration {'ON' if s['calibration_active'] else 'warming up'}")
