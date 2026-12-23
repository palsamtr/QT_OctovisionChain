"""FIX8 sequential chain intelligence.

Additive, dependency-light chain layer for QuantLens FIX7.6.

Core model:
    Pattern/state -> Transition -> ChainStep -> ordered Chain.

This module intentionally does not predict prices. It measures whether the
current *developing* chain is following the ordered backend of a historical
move.  It is tail-anchored and rolling: the live tail is always the point of
comparison.

The module is pure Python and can later be moved behind a C++ implementation
without changing the chain contract.
"""
from __future__ import annotations

from dataclasses import dataclass, asdict
from datetime import datetime
import json
import math
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple


FIX8_CHAIN_VERSION = "QL-CHAIN-8.0"


def _num(v: Any) -> Optional[float]:
    try:
        if v in (None, "", "-"):
            return None
        x = float(v)
        return x if math.isfinite(x) else None
    except Exception:
        return None


def _flatten_numeric(obj: Any, prefix: str = "") -> Dict[str, float]:
    out: Dict[str, float] = {}
    if isinstance(obj, dict):
        for k, v in obj.items():
            key = f"{prefix}.{k}" if prefix else str(k)
            out.update(_flatten_numeric(v, key))
    elif isinstance(obj, (int, float)) and not isinstance(obj, bool):
        x = float(obj)
        if math.isfinite(x):
            out[prefix] = x
    return out


def _direction(delta: float) -> str:
    if abs(delta) <= 1e-12:
        return "FLAT"
    return "UP" if delta > 0 else "DOWN"


def _parse_ts(v: Any) -> Optional[datetime]:
    if not v:
        return None
    s = str(v).strip()
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        # QuantLens timestamps commonly omit the timezone.
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f"):
            try:
                return datetime.strptime(s, fmt)
            except ValueError:
                pass
    return None


def _seconds(a: Any, b: Any) -> Optional[float]:
    da, db = _parse_ts(a), _parse_ts(b)
    if da is None or db is None:
        return None
    return max(0.0, (db - da).total_seconds())


def _state_similarity(a: Dict[str, Any], b: Dict[str, Any]) -> Tuple[float, int]:
    """Magnitude similarity of common numeric state fields.

    Uses bounded relative difference so a few large fields cannot dominate.
    Missing fields are excluded rather than treated as zero.
    """
    fa, fb = _flatten_numeric(a), _flatten_numeric(b)
    common = sorted(set(fa) & set(fb))
    if not common:
        return 0.0, 0
    scores = []
    for k in common:
        x, y = fa[k], fb[k]
        scale = max(abs(x), abs(y), 1e-9)
        scores.append(max(0.0, 1.0 - abs(x - y) / scale))
    return sum(scores) / len(scores), len(common)


def _transition(a: Dict[str, Any], b: Dict[str, Any]) -> Dict[str, Any]:
    fa, fb = _flatten_numeric(a), _flatten_numeric(b)
    common = sorted(set(fa) & set(fb))
    fields: Dict[str, Dict[str, Any]] = {}
    for key in common:
        x, y = fa[key], fb[key]
        scale = max(abs(x), abs(y), 1e-9)
        d = y - x
        fields[key] = {
            "relative_change": round(d / scale, 10),
            "direction": _direction(d),
        }
    return {"field_count": len(fields), "fields": fields}


def _transition_similarity(a: Dict[str, Any], b: Dict[str, Any]) -> Tuple[float, int]:
    fa = a.get("fields") if isinstance(a, dict) else {}
    fb = b.get("fields") if isinstance(b, dict) else {}
    if not isinstance(fa, dict) or not isinstance(fb, dict):
        return 0.0, 0
    common = sorted(set(fa) & set(fb))
    if not common:
        return 0.0, 0
    scores = []
    for k in common:
        av, bv = fa[k], fb[k]
        ad, bd = _num(av.get("relative_change")), _num(bv.get("relative_change"))
        if ad is None or bd is None:
            continue
        # Direction agreement is intentionally stronger than magnitude.
        direction_score = 1.0 if av.get("direction") == bv.get("direction") else 0.0
        mag_score = max(0.0, 1.0 - abs(ad - bd) / max(abs(ad), abs(bd), 1e-9))
        scores.append(0.65 * direction_score + 0.35 * mag_score)
    return (sum(scores) / len(scores), len(scores)) if scores else (0.0, 0)


@dataclass(frozen=True)
class ChainStep:
    position: int
    pattern_id: int
    pattern_sequence: int
    start_timestamp: Optional[str]
    end_timestamp: Optional[str]
    state: Dict[str, Any]

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ChainTransition:
    position: int
    from_pattern_id: int
    to_pattern_id: int
    elapsed_seconds: Optional[float]
    signature: Dict[str, Any]

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class BehaviourChain:
    steps: List[ChainStep]
    transitions: List[ChainTransition]
    source: str = "UNKNOWN"

    @property
    def length(self) -> int:
        return len(self.steps)

    @property
    def start_sequence(self) -> Optional[int]:
        return self.steps[0].pattern_sequence if self.steps else None

    @property
    def end_sequence(self) -> Optional[int]:
        return self.steps[-1].pattern_sequence if self.steps else None

    def tail(self, length: int) -> "BehaviourChain":
        n = max(0, int(length))
        if n == 0:
            return BehaviourChain([], [], self.source)
        steps = self.steps[-n:]
        start = len(self.steps) - len(steps)
        transitions = self.transitions[start:]
        return BehaviourChain(steps, transitions, self.source)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "chain_version": FIX8_CHAIN_VERSION,
            "source": self.source,
            "steps": [s.to_dict() for s in self.steps],
            "transitions": [t.to_dict() for t in self.transitions],
        }


def _pattern_state(row: Dict[str, Any]) -> Dict[str, Any]:
    raw = row.get("pattern_signature_json") or row.get("pattern_signature") or "{}"
    if isinstance(raw, dict):
        return raw
    try:
        obj = json.loads(raw)
        return obj if isinstance(obj, dict) else {}
    except Exception:
        return {}


def build_rolling_chain(patterns: Sequence[Dict[str, Any]], source: str = "UNKNOWN") -> BehaviourChain:
    """Build a chronological rolling chain from contiguous Data Patterns.

    Every adjacent pattern creates one explicit transition. No three-pattern
    block is required. Gaps reset the chain so a discontinuity cannot silently
    become a valid transition.
    """
    rows = sorted(
        [dict(p) for p in patterns],
        key=lambda x: int(x.get("pattern_sequence") or 0),
    )
    steps: List[ChainStep] = []
    transitions: List[ChainTransition] = []

    prev: Optional[Dict[str, Any]] = None
    for row in rows:
        seq = int(row.get("pattern_sequence") or 0)
        if seq <= 0:
            continue
        if prev is not None:
            pseq = int(prev.get("pattern_sequence") or 0)
            if seq != pseq + 1:
                # Discontinuity: start a new contiguous run.
                steps = []
                transitions = []
        step = ChainStep(
            position=len(steps) + 1,
            pattern_id=int(row["pattern_id"]),
            pattern_sequence=seq,
            start_timestamp=row.get("start_market_timestamp"),
            end_timestamp=row.get("end_market_timestamp"),
            state=_pattern_state(row),
        )
        if steps:
            prior = steps[-1]
            sig = _transition(prior.state, step.state)
            transitions.append(
                ChainTransition(
                    position=len(transitions) + 1,
                    from_pattern_id=prior.pattern_id,
                    to_pattern_id=step.pattern_id,
                    elapsed_seconds=_seconds(prior.end_timestamp, step.start_timestamp),
                    signature=sig,
                )
            )
        steps.append(step)
        prev = row
    return BehaviourChain(steps=steps, transitions=transitions, source=source)


def compare_tail_to_history(
    live: BehaviourChain,
    historical: BehaviourChain,
    *,
    max_steps: Optional[int] = None,
) -> Dict[str, Any]:
    """Tail-anchor the live chain to the historical chain.

    The latest live step is always aligned to the latest historical step.
    Earlier live steps align backwards. No arbitrary historical window search.
    """
    if not live.steps or not historical.steps:
        return {
            "chain_version": FIX8_CHAIN_VERSION,
            "score": 0.0,
            "state_score": 0.0,
            "transition_score": 0.0,
            "timing_score": 0.0,
            "matched_steps": 0,
            "historical_steps": len(historical.steps),
            "live_steps": len(live.steps),
        }

    n = min(len(live.steps), len(historical.steps))
    if max_steps is not None:
        n = min(n, max(1, int(max_steps)))

    ls = live.steps[-n:]
    hs = historical.steps[-n:]
    state_scores: List[float] = []
    coverage: List[int] = []

    for a, b in zip(ls, hs):
        s, c = _state_similarity(a.state, b.state)
        state_scores.append(s)
        coverage.append(c)

    transition_scores: List[float] = []
    timing_scores: List[float] = []
    transition_count = min(len(ls) - 1, len(hs) - 1)
    for i in range(transition_count):
        # Map the transition positions inside the selected tails.
        live_t = live.transitions[-transition_count + i]
        hist_t = historical.transitions[-transition_count + i]
        ts, _ = _transition_similarity(live_t.signature, hist_t.signature)
        transition_scores.append(ts)

        la, ha = live_t.elapsed_seconds, hist_t.elapsed_seconds
        if la is not None and ha is not None:
            scale = max(abs(la), abs(ha), 1.0)
            timing_scores.append(max(0.0, 1.0 - abs(la - ha) / scale))

    state_score = sum(state_scores) / len(state_scores) if state_scores else 0.0
    transition_score = sum(transition_scores) / len(transition_scores) if transition_scores else state_score
    timing_score = sum(timing_scores) / len(timing_scores) if timing_scores else 1.0

    completion = n / max(1, len(historical.steps))
    # Completion is informational, not a reason to inflate similarity.
    score = 0.45 * state_score + 0.40 * transition_score + 0.15 * timing_score

    return {
        "chain_version": FIX8_CHAIN_VERSION,
        "score": round(score, 6),
        "state_score": round(state_score, 6),
        "transition_score": round(transition_score, 6),
        "timing_score": round(timing_score, 6),
        "matched_steps": n,
        "historical_steps": len(historical.steps),
        "live_steps": len(live.steps),
        "completion": round(completion, 6),
        "state_coverage": sum(coverage),
        "tail_anchored": True,
        "live_end_pattern_id": ls[-1].pattern_id,
        "historical_end_pattern_id": hs[-1].pattern_id,
    }


def rank_historical_backends(
    live: BehaviourChain,
    historical: Iterable[Tuple[Any, BehaviourChain]],
    *,
    max_steps: Optional[int] = None,
    limit: int = 5,
) -> List[Dict[str, Any]]:
    results = []
    for event_id, chain in historical:
        result = compare_tail_to_history(live, chain, max_steps=max_steps)
        result["event_id"] = event_id
        results.append(result)
    results.sort(key=lambda r: (r["score"], r["transition_score"], r["state_score"]), reverse=True)
    return results[: max(1, int(limit))]
