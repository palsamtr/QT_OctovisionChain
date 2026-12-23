"""Live rolling forensic evidence accumulator.

This is deliberately separate from the canonical historical library.  The
reference library is read-only during recognition; this module holds only the
current, in-memory evidence state for the live/replay session.

It never changes canonical similarity math or alert thresholds.  It turns the
sequence of already-computed matcher observations into an auditable evolving
signal: strengthening, weakening, persistence, peak and stage progression.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class _Evidence:
    event_id: int
    observations: int = 0
    ema: float = 0.0
    previous: Optional[float] = None
    peak: float = 0.0
    last_similarity: float = 0.0
    last_stage: int = 0
    last_stage_label: str = "NONE"
    above_threshold_streak: int = 0
    max_streak: int = 0
    last_timestamp: Optional[str] = None
    last_expiry: Optional[str] = None
    history: List[float] = field(default_factory=list)


class RollingForensicEvidence:
    """Maintain per-event rolling evidence without contaminating the library."""

    VERSION = "QL-ROLLING-EVIDENCE-1.0"

    def __init__(self, alpha: float = 0.35, history_limit: int = 120):
        if not 0.0 < float(alpha) <= 1.0:
            raise ValueError("alpha must be in (0, 1]")
        self.alpha = float(alpha)
        self.history_limit = max(10, int(history_limit))
        self._items: Dict[Tuple[str, int], _Evidence] = {}
        self._session_key: Optional[str] = None
        self._last_timestamp: Optional[str] = None

    def reset(self) -> None:
        self._items.clear()
        self._session_key = None
        self._last_timestamp = None

    def begin_session(self, session_key: str) -> None:
        key = str(session_key)
        if self._session_key != key:
            self.reset()
            self._session_key = key

    def observe(
        self,
        symbol: str,
        event_id: int,
        similarity: float,
        *,
        stage: int = 0,
        stage_label: str = "NONE",
        timestamp: Optional[str] = None,
        expiry: Optional[str] = None,
        threshold: float = 0.72,
    ) -> Dict[str, Any]:
        """Add one matcher observation for one historical Event.

        The supplied similarity is the canonical matcher score.  This class
        only aggregates its time evolution; it never modifies that score.
        Duplicate timestamps are ignored so a repeated UI evaluation cannot
        manufacture persistence.
        """
        symbol = str(symbol or "").upper()
        eid = int(event_id)
        score = max(0.0, min(1.0, float(similarity or 0.0)))
        ts = str(timestamp) if timestamp is not None else None
        key = (symbol, eid)
        item = self._items.get(key)

        if item is not None and ts is not None and item.last_timestamp == ts:
            return self._as_dict(symbol, item, threshold)

        if item is None:
            item = _Evidence(event_id=eid)
            self._items[key] = item

        item.previous = item.last_similarity if item.observations else None
        item.last_similarity = score
        item.peak = max(item.peak, score)
        item.observations += 1
        if item.observations == 1:
            item.ema = score
        else:
            item.ema = self.alpha * score + (1.0 - self.alpha) * item.ema
        item.last_stage = max(item.last_stage, int(stage or 0))
        item.last_stage_label = str(stage_label or item.last_stage_label or "NONE")
        item.last_timestamp = ts
        item.last_expiry = str(expiry) if expiry is not None else item.last_expiry
        item.history.append(score)
        if len(item.history) > self.history_limit:
            del item.history[:-self.history_limit]

        if score >= float(threshold):
            item.above_threshold_streak += 1
            item.max_streak = max(item.max_streak, item.above_threshold_streak)
        else:
            item.above_threshold_streak = 0

        return self._as_dict(symbol, item, threshold)

    def _as_dict(self, symbol: str, item: _Evidence, threshold: float) -> Dict[str, Any]:
        delta = 0.0 if item.previous is None else item.last_similarity - item.previous
        ema_delta = item.last_similarity - item.ema
        if delta > 0.01:
            trend = "STRENGTHENING"
        elif delta < -0.01:
            trend = "WEAKENING"
        else:
            trend = "STABLE"
        return {
            "version": self.VERSION,
            "symbol": symbol,
            "event_id": item.event_id,
            "observations": item.observations,
            "raw_similarity": round(item.last_similarity, 6),
            "rolling_evidence": round(item.ema, 6),
            "previous_similarity": None if item.previous is None else round(item.previous, 6),
            "delta": round(delta, 6),
            "ema_delta": round(ema_delta, 6),
            "peak_similarity": round(item.peak, 6),
            "stage": item.last_stage,
            "stage_label": item.last_stage_label,
            "trend": trend,
            "above_threshold_streak": item.above_threshold_streak,
            "max_threshold_streak": item.max_streak,
            "threshold": float(threshold),
            "threshold_crossed": item.last_similarity >= float(threshold),
            "persistent_threshold_crossing": item.max_streak >= 2,
            "last_timestamp": item.last_timestamp,
            "last_expiry": item.last_expiry,
            "history": list(item.history),
        }

    def snapshot(self, symbol: Optional[str] = None, limit: int = 50, threshold: float = 0.72) -> List[Dict[str, Any]]:
        prefix = str(symbol).upper() if symbol else None
        rows = []
        for (sym, _), item in self._items.items():
            if prefix and sym != prefix:
                continue
            rows.append(self._as_dict(sym, item, threshold))
        rows.sort(key=lambda r: (float(r["rolling_evidence"]), int(r["observations"])), reverse=True)
        return rows[: max(1, int(limit))]

    def top(self, symbol: str, threshold: float = 0.72) -> Optional[Dict[str, Any]]:
        rows = self.snapshot(symbol=symbol, limit=1, threshold=threshold)
        return rows[0] if rows else None
