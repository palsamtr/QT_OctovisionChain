"""Shared pattern-similarity scoring core.

Extracted verbatim (behavior-preserving) from QuantlenseEngine so that
find_matches() (the live realtime path) and evaluate_watch() /
confirm_with_lookback() (the WATCH/CONFIRMED path) share exactly one
mathematical definition of similarity instead of two independently
maintained ones. Every constant and formula below is unchanged from
its origin in quantlense_engine.py -- this module only moves the code,
it does not alter thresholds, scales, or math.

No self/DB access here: pure functions over plain dicts/numbers, so
both callers can use them without depending on engine internals.
"""
from __future__ import annotations
import math

# -- similarity field handling -----------------------------------
# tanh(x/scale) needs a scale matched to what the field actually
# ranges over, or it either saturates to a near-constant "match"
# (values far outside the scale) or barely moves off zero (values
# far inside it) -- either way the field stops carrying real
# information and just dilutes the average. Fields below get an
# explicit scale; anything not listed keeps the original default
# (5.0), preserving existing behaviour for every pre-existing
# z-scored/ratio field untouched by this fix.
# NOTE: dict order matters -- similarity_field_scale() returns the
# FIRST suffix match, so more specific suffixes (_spread_pct) must
# be listed before the generic one (_pct) they would otherwise be
# shadowed by.
SIMILARITY_FIELD_SCALES = {
    "_spread_pct": 0.05,     # spread/LTP as a raw fraction, e.g. 0.01-0.05
    "_book_imbalance": 0.6,  # already normalized to [-1, 1]
    "atm_iv": 15.0,          # chain-wide IV level, e.g. 10-40
    # FIX: generic OI/volume/LTP %-change fields (ce_oi_pct, pe_volume_pct,
    # etc.) were previously falling through to the z-score default of 5.0.
    # _pct() clips to [-100, 100], and real OI/volume swings routinely
    # exceed 20-30% -- under scale=5.0, tanh(x/5) saturates to ~1.0 by
    # x=~15-20, so most meaningful moves all read as "maximally different"
    # and the field's actual magnitude stopped carrying information.
    # Scale=30 keeps the curve informative across the realistic range
    # (tanh(15/30)=0.45, tanh(50/30)=0.85, tanh(100/30)=0.995) instead of
    # saturating almost immediately.
    "_pct": 30.0,
}

# Raw/absolute fields excluded from similarity entirely -- each one
# either (a) duplicates a properly scaled field already present in
# the same pattern (oi/chg_oi/volume next to their _z/_ratio forms;
# spread next to spread_pct; bid_qty/ask_qty next to book_imbalance),
# or (b) is an absolute price/strike/count level that is never
# meaningfully comparable across two different dates or price
# regimes (underlying, atm_strike, ltp, bid, ask, and the
# microstructure coverage bookkeeping fields, which describe data
# quality, not market state).
SIMILARITY_EXCLUDE_SUFFIXES = (
    "_oi", "_chg_oi", "_volume", "_ltp",
    "_bid", "_ask", "_bid_qty", "_ask_qty", "_spread",
)
SIMILARITY_EXCLUDE_EXACT_LEAVES = (
    "underlying", "atm_strike",
    "microstructure_fields_present", "microstructure_fields_total",
    "microstructure_coverage",
)

# IV-regime discount constants (unchanged from origin).
REGIME_PENALTY_WEIGHT = 0.5
REGIME_MIN_FACTOR = 0.4


def flatten_numeric(obj, prefix=""):
    out = {}
    if isinstance(obj, dict):
        for k, v in obj.items():
            out.update(flatten_numeric(v, f"{prefix}.{k}" if prefix else k))
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            out.update(flatten_numeric(v, f"{prefix}[{i}]"))
    elif isinstance(obj, (int, float)) and math.isfinite(float(obj)):
        out[prefix] = float(obj)
    return out


def similarity_field_scale(key):
    leaf = key.rsplit(".", 1)[-1].split("[")[0]
    for suffix, scale in SIMILARITY_FIELD_SCALES.items():
        if leaf.endswith(suffix):
            return scale
    return 5.0


def similarity_excluded(key):
    leaf = key.rsplit(".", 1)[-1].split("[")[0]
    if leaf in SIMILARITY_EXCLUDE_EXACT_LEAVES:
        return True
    return any(leaf.endswith(suf) for suf in SIMILARITY_EXCLUDE_SUFFIXES)


def similarity_detailed(a, b):
    """Canonical similarity with transparent field-level evidence.

    The scalar score is exactly the original similarity() formula:
    45% magnitude agreement + 35% sign agreement + 20% coverage.
    No constants or weighting are changed.
    """
    af = flatten_numeric(a)
    bf = flatten_numeric(b)
    af = {k: v for k, v in af.items() if not similarity_excluded(k)}
    bf = {k: v for k, v in bf.items() if not similarity_excluded(k)}
    common = set(af) & set(bf)
    if not common:
        return {
            "score": 0.0,
            "components": {},
            "evidence_count": 0,
        }

    err = []
    agree = []
    components = {}
    for k in common:
        x, y = af[k], bf[k]
        scale = similarity_field_scale(k)
        field_err = abs(math.tanh(x / scale) - math.tanh(y / scale))
        field_agree = 1.0 if x == 0 or y == 0 or (x > 0) == (y > 0) else 0.0
        err.append(field_err)
        agree.append(field_agree)
        components[k] = round(1.0 - field_err, 6)

    coverage = len(common) / max(1, len(af))
    score = max(0.0, min(1.0,
        0.45 * (1 - sum(err) / len(err))
        + 0.35 * (sum(agree) / len(agree))
        + 0.20 * min(1, coverage)
    ))
    return {
        "score": score,
        "components": components,
        "evidence_count": len(common),
    }


def similarity(a, b):
    """Return the canonical scalar similarity score."""
    return similarity_detailed(a, b)["score"]

def iv_regime_factor(current_iv, event_iv):
    """Discount multiplier for how far current live ATM IV is from
    the ATM IV this specific event was recorded at. Applied AFTER
    similarity() and BEFORE the match threshold check, so a strong
    regime mismatch can push an otherwise-good structural match
    below threshold -- a real gate, not a soft nudge inside the
    averaged similarity vector.
    """
    if current_iv is None or event_iv is None or event_iv <= 0:
        return 1.0
    rel_dist = abs(current_iv - event_iv) / event_iv
    factor = 1.0 - REGIME_PENALTY_WEIGHT * min(1.0, rel_dist)
    return max(REGIME_MIN_FACTOR, factor)


def shrunk_success_rate(worked, total):
    """Beta(1,1) (Laplace) smoothing toward the neutral prior of 0.5.

    Raw success_rate treats n=1 (one WORKED or FAILED alert) with the
    same confidence as n=20 -- a single outcome could flip it from
    None straight to 0.0 or 1.0. This lets weighting logic downstream
    treat thin evidence cautiously and only trust the rate strongly
    once enough scored alerts have accumulated.
    """
    return (worked + 1) / (total + 2)
