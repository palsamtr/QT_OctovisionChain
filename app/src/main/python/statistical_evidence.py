"""
Small, dependency-free statistical helpers used by QLV evidence ranking.
"""
from __future__ import annotations
import math
from typing import Any, Dict, Optional

def wilson_interval(successes: int, trials: int, z: float = 1.959963984540054) -> Dict[str, Optional[float]]:
    n, k = int(trials), int(successes)
    if n <= 0 or k < 0 or k > n:
        return {"rate": None, "lower": None, "upper": None, "half_width": None}
    p = k / n
    denom = 1.0 + z*z/n
    centre = (p + z*z/(2*n)) / denom
    margin = z * math.sqrt((p*(1-p)/n) + z*z/(4*n*n)) / denom
    return {
        "rate": p,
        "lower": max(0.0, centre-margin),
        "upper": min(1.0, centre+margin),
        "half_width": margin,
    }

def evidence_stage(
    *,
    sample_count: int,
    half_width: Optional[float],
    supported_half_width: float = 0.15,
    mature_half_width: float = 0.08,
) -> str:
    if sample_count <= 0 or half_width is None:
        return "OBSERVED"
    if half_width <= mature_half_width:
        return "MATURE"
    if half_width <= supported_half_width:
        return "SUPPORTED"
    return "LEARNING"
