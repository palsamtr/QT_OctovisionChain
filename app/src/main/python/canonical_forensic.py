"""Canonical QuantLens forensic signature contract.

Historical Event Creation and realtime forensic processing MUST use the same
pure builders and signature version.  This module contains only deterministic
math/serialization helpers; it has no DB or UI dependencies.
"""
from __future__ import annotations

import json
import math
from statistics import mean
from typing import Any, Dict, Sequence, Tuple

CANONICAL_SIGNATURE_VERSION = "QL-FOR-1.0"


def safe_json(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), sort_keys=True, default=str)


def num(v):
    if v in (None, "", "-"):
        return None
    try:
        x = float(v)
        return None if not math.isfinite(x) else x
    except Exception:
        return None


def delta(a, b):
    a, b = num(a), num(b)
    return None if a is None or b is None else b - a


def pct(a, b):
    a, b = num(a), num(b)
    if a is None or b is None or abs(a) < 1e-12:
        return None
    return (b - a) / abs(a) * 100.0


def direction(v, eps=1e-12):
    v = num(v)
    if v is None or abs(v) <= eps:
        return "FLAT"
    return "UP" if v > 0 else "DOWN"


def _mean(values):
    vals = [float(v) for v in values if num(v) is not None]
    return mean(vals) if vals else None


def build_data_pattern_signature(header_start: Dict[str, Any], header_end: Dict[str, Any],
                                 changes: Sequence[Dict[str, Any]], atms: Sequence[Any]) -> Tuple[str, Dict[str, Any]]:
    """Canonical Data Pattern signature. No absolute strike/price identity."""
    u_pct = pct(header_start.get("underlying_value"), header_end.get("underlying_value"))
    atm_pct = pct(atms[0], atms[-1]) if atms else None
    sig = {
        "signature_version": CANONICAL_SIGNATURE_VERSION,
        "underlying_return_pct": u_pct,
        "atm_return_pct": atm_pct,
        "ce_ltp_pct_mean": _mean([r.get("ce_ltp_pct") for r in changes]),
        "pe_ltp_pct_mean": _mean([r.get("pe_ltp_pct") for r in changes]),
        "ce_oi_pct_mean": _mean([r.get("ce_oi_pct") for r in changes]),
        "pe_oi_pct_mean": _mean([r.get("pe_oi_pct") for r in changes]),
        "ce_volume_pct_mean": _mean([r.get("ce_volume_pct") for r in changes]),
        "pe_volume_pct_mean": _mean([r.get("pe_volume_pct") for r in changes]),
        "ce_iv_pct_mean": _mean([r.get("ce_iv_pct") for r in changes]),
        "pe_iv_pct_mean": _mean([r.get("pe_iv_pct") for r in changes]),
        "ce_bid_pct_mean": _mean([r.get("ce_bid_pct") for r in changes]),
        "ce_ask_pct_mean": _mean([r.get("ce_ask_pct") for r in changes]),
        "pe_bid_pct_mean": _mean([r.get("pe_bid_pct") for r in changes]),
        "pe_ask_pct_mean": _mean([r.get("pe_ask_pct") for r in changes]),
        "ce_pe_ltp_relative_mean": _mean([r.get("ce_pe_ltp_relative_ratio") for r in changes]),
        "ce_pe_oi_relative_mean": _mean([r.get("ce_pe_oi_relative_ratio") for r in changes]),
        "ce_pe_volume_relative_mean": _mean([r.get("ce_pe_volume_relative_ratio") for r in changes]),
        "ce_pe_iv_relative_mean": _mean([r.get("ce_pe_iv_relative_ratio") for r in changes]),
        "atm_offsets": sorted({int(r["atm_offset"]) for r in changes}),
        "ce_bid_ask_relationship_counts": {
            rel: sum(1 for r in changes if r.get("ce_bid_ask_relationship") == rel)
            for rel in ("UP_UP", "DOWN_DOWN", "UP_DOWN", "DOWN_UP", "FLAT_OR_MISSING")
        },
        "pe_bid_ask_relationship_counts": {
            rel: sum(1 for r in changes if r.get("pe_bid_ask_relationship") == rel)
            for rel in ("UP_UP", "DOWN_DOWN", "UP_DOWN", "DOWN_UP", "FLAT_OR_MISSING")
        },
        "relationship_counts": {
            rel: sum(1 for r in changes if r.get("ce_price_oi_relation") == rel)
            for rel in ("PRICE_UP_OI_UP", "PRICE_DOWN_OI_DOWN", "PRICE_UP_OI_DOWN", "PRICE_DOWN_OI_UP", "NO_CLEAR_RELATION")
        },
    }
    return safe_json(sig), sig


def _flatten_numeric(obj, prefix=""):
    out = {}
    if isinstance(obj, dict):
        for k, v in obj.items():
            out.update(_flatten_numeric(v, f"{prefix}.{k}" if prefix else str(k)))
    elif isinstance(obj, (int, float)) and math.isfinite(float(obj)):
        out[prefix] = float(obj)
    return out


def build_sequential_behaviour_signature(pattern_signatures: Sequence[Dict[str, Any]], pattern_ids: Sequence[int]):
    """Canonical 3-pattern transition signature."""
    sigs = [x if isinstance(x, dict) else {} for x in pattern_signatures]
    flat = [_flatten_numeric(x) for x in sigs]
    common = sorted(set(flat[0]) & set(flat[1]) & set(flat[2])) if len(flat) == 3 else []
    transitions = []
    for pos, (a, b) in enumerate(((flat[0], flat[1]), (flat[1], flat[2])), 1):
        fields = {}
        for key in common:
            x, y = a[key], b[key]
            scale = max(abs(x), abs(y), 1e-12)
            d = y - x
            fields[key] = {
                "relative_change": round(d / scale, 10),
                "direction": direction(d),
            }
        transitions.append({"from_pattern": pos, "to_pattern": pos + 1, "fields": fields})
    rel_values = [v["relative_change"] for t in transitions for v in t["fields"].values()]
    summary = {
        "pattern_count": len(sigs),
        "common_numeric_fields": len(common),
        "transition_count": len(transitions),
        "mean_relative_transition": round(mean(rel_values), 10) if rel_values else None,
        "up_transitions": sum(v["direction"] == "UP" for t in transitions for v in t["fields"].values()),
        "down_transitions": sum(v["direction"] == "DOWN" for t in transitions for v in t["fields"].values()),
        "flat_transitions": sum(v["direction"] == "FLAT" for t in transitions for v in t["fields"].values()),
    }
    obj = {
        "signature_version": CANONICAL_SIGNATURE_VERSION,
        "patterns": [int(x) for x in pattern_ids],
        "relative_transition_summary": summary,
    }
    return safe_json(obj), obj, transitions
