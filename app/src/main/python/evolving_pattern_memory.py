"""Many-to-many evolving historical pattern memory.

This layer is additive to the canonical forensic matcher. It does not change
its similarity math or thresholds. It stores a compact, recurrence-aware
representation of an Event's sequential behaviour so one observation can
contribute to many historical Events and a recurring pattern can grow over
many Events.
"""
from __future__ import annotations
import json
from collections import defaultdict
from typing import Any, Dict, Iterable, List, Optional, Tuple

from pattern_similarity import flatten_numeric, similarity_detailed

MEMORY_VERSION = "QL-EVOLVING-MEMORY-1.0"
DEFAULT_CLUSTER_THRESHOLD = 0.72


def _json(v, default):
    if isinstance(v, (dict, list)):
        return v
    try:
        x = json.loads(v or "")
        return x if x is not None else default
    except Exception:
        return default


def build_signature(relationship: Dict[str, Any]) -> Dict[str, Any]:
    """Build a length-tolerant aggregate signature from a sequential chain."""
    behaviours = _json(relationship.get("behaviours"), [])
    if not behaviours:
        # Stored relationship signatures may already contain the behaviour list.
        raw = _json(relationship.get("relationship_signature_json"), {})
        behaviours = raw.get("behaviours") if isinstance(raw, dict) else []
    sums: Dict[str, float] = defaultdict(float)
    counts: Dict[str, int] = defaultdict(int)
    for member in behaviours or []:
        sig = member.get("signature", {}) if isinstance(member, dict) else {}
        for key, value in flatten_numeric(sig).items():
            sums[key] += float(value)
            counts[key] += 1
    aggregate = {k: sums[k] / counts[k] for k in sums if counts[k]}
    aggregate["sequence.behaviour_count"] = float(len(behaviours or []))
    aggregate["sequence.lookback_minutes"] = float(relationship.get("lookback_minutes") or 0.0)
    return {
        "memory_version": MEMORY_VERSION,
        "lookback_minutes": float(relationship.get("lookback_minutes") or 0.0),
        "behaviour_count": len(behaviours or []),
        "aggregate": aggregate,
    }


def similarity(a: Dict[str, Any], b: Dict[str, Any]) -> float:
    aa = (a or {}).get("aggregate", a or {})
    bb = (b or {}).get("aggregate", b or {})
    return float(similarity_detailed(aa, bb).get("score", 0.0))


def merge_representative(current: Dict[str, Any], incoming: Dict[str, Any], count: int) -> Dict[str, Any]:
    """Online centroid update; count is the number of members before incoming."""
    n = max(1, int(count))
    ca = (current or {}).get("aggregate", {})
    ia = (incoming or {}).get("aggregate", {})
    keys = set(ca) | set(ia)
    out = {}
    for key in keys:
        if key in ca and key in ia:
            out[key] = (float(ca[key]) * n + float(ia[key])) / (n + 1)
        elif key in ca:
            out[key] = float(ca[key])
        else:
            out[key] = float(ia[key])
    return {
        "memory_version": MEMORY_VERSION,
        "lookback_minutes": float(incoming.get("lookback_minutes") or current.get("lookback_minutes") or 0.0),
        "behaviour_count": int(round(out.get("sequence.behaviour_count", incoming.get("behaviour_count", 0)))),
        "aggregate": out,
    }


def direction_counts(events: Iterable[Dict[str, Any]]) -> Dict[str, int]:
    out = {"UP": 0, "DOWN": 0, "OTHER": 0}
    for e in events:
        d = str(e.get("direction") or "OTHER").upper()
        out[d if d in ("UP", "DOWN") else "OTHER"] += 1
    return out
