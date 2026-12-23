"""Shared incremental sequential learning/recognition layer.

The model is intentionally small and additive: canonical forensic feature and
similarity math remain unchanged.  It turns persisted Event relationships into
a reusable learned library, then observes a replay/live sequence one state at
a time.  A single observation may match many learned Events; a learned
relationship may accumulate many Events.
"""
from __future__ import annotations
import json
from typing import Any, Dict, Iterable, List

from evolving_pattern_memory import build_signature, similarity

MODEL_VERSION = "QL-SEQUENTIAL-LEARNING-1.1"


def _json(value, default):
    if isinstance(value, (dict, list)):
        return value
    try:
        out = json.loads(value or "")
        return out if out is not None else default
    except Exception:
        return default


class SequentialLearningModel:
    """Incremental learned relationship library used by training and replay."""

    def __init__(self, threshold: float = 0.72):
        self.threshold = float(threshold)
        self.library: List[Dict[str, Any]] = []
        self.observations = 0
        self.match_count = 0

    def train_from_relationships(self, relationships: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
        """Build the learned library before any replay observation is scored."""
        self.library = []
        for rel in relationships or []:
            event_id = rel.get("event_id")
            if event_id is None:
                continue
            behaviours = _json(rel.get("behaviours"), [])
            if not behaviours:
                signature = _json(rel.get("relationship_signature_json"), {})
                behaviours = signature.get("behaviours", []) if isinstance(signature, dict) else []
            if not behaviours:
                continue
            model_rel = dict(rel)
            model_rel["behaviours"] = behaviours
            model_rel["learned_signature"] = build_signature(model_rel)
            self.library.append(model_rel)
        return {
            "model_version": MODEL_VERSION,
            "trained": bool(self.library),
            "learned_relationships": len(self.library),
            "learned_events": len({int(x["event_id"]) for x in self.library}),
        }

    def observe(self, current_relationship: Dict[str, Any], *, threshold: float | None = None,
                limit: int = 50) -> List[Dict[str, Any]]:
        """Score the current evolving sequence against the learned library."""
        self.observations += 1
        if not current_relationship or not self.library:
            return []
        current = build_signature(current_relationship)
        gate = self.threshold if threshold is None else float(threshold)
        results: List[Dict[str, Any]] = []
        for rel in self.library:
            learned = rel.get("learned_signature", {})
            # Replay does not know which lookback window the hidden Event used.
            # Compare the evolving sequence structurally and let the persisted
            # learned relationship retain the authoritative lookback label.
            comparable = {"aggregate": dict(current.get("aggregate", {}))}
            comparable["aggregate"]["sequence.lookback_minutes"] = float(
                learned.get("aggregate", {}).get("sequence.lookback_minutes", 0.0)
            )
            score = similarity(comparable, learned)
            if score >= gate:
                results.append({
                    "event_id": int(rel["event_id"]),
                    "lookback_minutes": float(rel.get("lookback_minutes") or 0),
                    "similarity": float(score),
                    "stage_label": "LEARNED_SEQUENCE",
                    "stage": 2,
                    "learning_model_version": MODEL_VERSION,
                    "source": "SEQUENTIAL_LEARNED_LIBRARY",
                    "behaviour_count": int(rel.get("behaviour_count") or len(rel.get("behaviours") or [])),
                })
        results.sort(key=lambda x: x["similarity"], reverse=True)
        self.match_count += len(results)
        return results[:limit]
