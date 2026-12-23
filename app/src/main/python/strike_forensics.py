"""Strike forensics: learn WHICH strike pays, and WHY, from recorded events, verdicts and good/bad trades.

Pure Python (no Qt, no DB). The engine hands in candidate strikes (one row per strike of one side, taken
from the chain snapshot at the moment an event started / an alert fired) and what they went on to return.

Method (per side, CE and PE separately):
  1. Every candidate strike is turned into a few comparable features (how far OTM, delta, premium, spread,
     volume / OI depth percentile, IV, theta burden, volume growth, OI change).
  2. "Paid" strikes (label 1) = the best tradable strikes of each event by realised option return, plus the
     strikes of your GOOD closed trades. Label 0 = the other strikes of those events, plus your BAD trades.
     Every event counts with the trust your verdicts gave it (events whose alerts WORKED weigh more).
  3. For each feature we learn the winners' sweet spot (weighted mean and spread) and how well "being close
     to the sweet spot" separates winners from the rest. That separation is the feature's weight; a feature
     that does not separate them gets weight 0 - so the reason a strike paid is whatever data says it is.
  4. Honesty check: leave-one-event-out. For each event, fit on the others and see whether the model's top
     strike is one of that event's paid strikes, versus what picking at random would achieve. Only a side that
     beats chance clearly is READY and allowed to steer live strike selection; otherwise it is only shown.
"""
from __future__ import annotations

import json
import math
import os

CFG = {
    "paid_top_n": 3,          # best N tradable strikes of an event count as "paid"
    "min_paid_return_pct": 10.0,   # a "paid" strike must actually have returned at least this much
    "min_premium": 1.0,       # ignore sub-rupee premiums (return% is noise there)
    "min_groups": 5,          # events needed per side before the model is trusted
    "min_pos": 8,             # paid samples needed per side
    "min_feature_gain": 0.05, # a feature whose closeness gap (paid - rest) is below this gets weight 0
    "heldout_margin": 0.10,   # held-out top-1 hit rate must beat chance by this much ...
    "heldout_ratio": 1.25,    # ... and by this factor
    "sigma_floor_frac": 0.15, # sweet-spot width never narrower than this fraction of the field's spread
    "max_groups": 300,        # newest events used
    "neighbour_steps": 3,     # a non-paid strike within this many steps of a paid strike is a "neighbour" negative ...
    "neighbour_boost": 2.0,   # ... and counts this much more than far-away strikes (total negative weight unchanged)
}

FEATURES = ("otm_steps", "abs_delta", "log_premium", "spread_pct", "vol_pct", "oi_pct",
            "iv", "theta_burden", "vol_growth", "oi_change")

LABELS = {
    "otm_steps": ("how far OTM (steps)", "{:.1f}"),
    "abs_delta": ("delta", "{:.2f}"),
    "log_premium": ("premium (Rs)", None),            # shown as exp(value)
    "spread_pct": ("bid-ask spread %", "pct"),
    "vol_pct": ("volume depth (percentile)", "pct"),
    "oi_pct": ("OI depth (percentile)", "pct"),
    "iv": ("IV", "{:.1f}"),
    "theta_burden": ("theta as % of premium", "pct"),
    "vol_growth": ("volume growth %", "{:.0f}"),
    "oi_change": ("OI change %", "{:.0f}"),
}


def _num(v):
    try:
        if v is None or v == "":
            return None
        f = float(v)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


def _pct_rank(value, values):
    vals = sorted(v for v in values if v is not None)
    if value is None or not vals:
        return None
    if len(vals) == 1:
        return 1.0
    return sum(1 for v in vals if v <= value) / len(vals)


def _clip(v, lo, hi):
    return None if v is None else max(lo, min(hi, v))


def featurize(cands, side, anchor, step):
    """Add ``row["f"]`` (feature dict, None where unknown) to each candidate row of ONE side.

    Candidate keys used: strike, ltp, volume, oi, delta, theta, iv, spread_pct (fraction),
    volume_growth_pct, oi_change_pct. ``anchor`` is the stable ATM, ``step`` the strike step.
    """
    vols = [_num(c.get("volume")) for c in cands]
    ois = [_num(c.get("oi")) for c in cands]
    for c in cands:
        k = _num(c.get("strike"))
        ltp = _num(c.get("ltp"))
        d = _num(c.get("delta"))
        otm = None
        if k is not None and anchor is not None and step:
            otm = ((k - anchor) if side == "CE" else (anchor - k)) / step
        th = _num(c.get("theta"))
        c["f"] = {
            "otm_steps": otm,
            "abs_delta": abs(d) if d is not None else None,
            "log_premium": math.log(ltp) if ltp is not None and ltp > 0 else None,
            "spread_pct": _clip(_num(c.get("spread_pct")), 0.0, 0.5),
            "vol_pct": _pct_rank(_num(c.get("volume")), vols),
            "oi_pct": _pct_rank(_num(c.get("oi")), ois),
            "iv": _num(c.get("iv")),
            "theta_burden": (_clip(abs(th) / ltp, 0.0, 1.0) if th is not None and ltp else None),
            "vol_growth": _clip(_num(c.get("volume_growth_pct")), -100.0, 300.0),
            "oi_change": _clip(_num(c.get("oi_change_pct")), -100.0, 300.0),
        }
    return cands


# ------------------------------------------------------------------ learning
def _wstats(vals_w):
    """weighted mean / std of [(value, weight)]"""
    tw = sum(w for _, w in vals_w)
    if tw <= 0:
        return None, None
    m = sum(v * w for v, w in vals_w) / tw
    var = sum(w * (v - m) ** 2 for v, w in vals_w) / tw
    return m, math.sqrt(var)


def _closeness(x, mu, sigma):
    if x is None:
        return None
    z = (x - mu) / sigma
    return math.exp(-0.5 * min(z * z, 36.0))


def _fit_side(samples):
    """samples: [{"f": {...}, "label": 0/1, "w": float}] -> {feature: {...}} or {}"""
    pos = [s for s in samples if s["label"] == 1 and s["w"] > 0]
    neg = [s for s in samples if s["label"] == 0 and s["w"] > 0]
    if not pos or not neg:
        return {}
    model, gains = {}, {}
    for f in FEATURES:
        pv = [(s["f"][f], s["w"]) for s in pos if s["f"].get(f) is not None]
        av = [(s["f"][f], s["w"]) for s in samples if s["f"].get(f) is not None and s["w"] > 0]
        if len(pv) < 3 or len(av) < 6:
            continue
        mu, sd = _wstats(pv)
        amu, asd = _wstats(av)
        sigma = max(sd or 0.0, CFG["sigma_floor_frac"] * (asd or 0.0), 1e-6)
        pc = [(_closeness(s["f"][f], mu, sigma), s["w"]) for s in pos if s["f"].get(f) is not None]
        nc = [(_closeness(s["f"][f], mu, sigma), s["w"]) for s in neg if s["f"].get(f) is not None]
        if not nc:
            continue
        gain = _wstats(pc)[0] - _wstats(nc)[0]
        if gain < CFG["min_feature_gain"]:
            continue
        gains[f] = gain
        model[f] = {"mu": mu, "sigma": sigma, "field_mean": amu, "gain": gain}
    tot = sum(gains.values())
    for f in model:
        model[f]["weight"] = gains[f] / tot if tot > 0 else 0.0
    return model


def score(side_model, f):
    """0-100: how closely a strike's features sit on the learned sweet spot. None when nothing to judge by."""
    feats = (side_model or {}).get("features") or {}
    num = den = 0.0
    for name, p in feats.items():
        c = _closeness((f or {}).get(name), p["mu"], p["sigma"])
        if c is None:
            continue
        num += p["weight"] * c
        den += p["weight"]
    return None if den <= 0 else 100.0 * num / den


def _heldout(samples_by_group):
    """Leave-one-event-out: does the model's top strike land on a paid strike? -> (hit_rate, chance, n)"""
    gids = [g for g, ss in samples_by_group.items()
            if g.startswith("E") and any(s["label"] == 1 for s in ss) and len(ss) >= 4]
    hits = chance = n = 0.0
    for g in gids:
        rest = [s for h, ss in samples_by_group.items() if h != g for s in ss]
        feats = _fit_side(rest)
        if not feats:
            continue
        m = {"features": {f: p for f, p in feats.items()}}
        scored = [(score(m, s["f"]), s) for s in samples_by_group[g]]
        scored = [(v, s) for v, s in scored if v is not None]
        if not scored:
            continue
        top = max(scored, key=lambda x: x[0])[1]
        n += 1
        hits += 1 if top["label"] == 1 else 0
        chance += sum(1 for s in samples_by_group[g] if s["label"] == 1) / len(samples_by_group[g])
    return (hits / n, chance / n, int(n)) if n else (None, None, 0)


def describe_feature(name, p):
    label, fmt = LABELS[name]
    def show(v):
        if name == "log_premium":
            return f"Rs {math.exp(v):.1f}"
        if fmt == "pct":
            return f"{v * 100:.0f}%"
        return fmt.format(v)
    return (f"{label}: winners sat around {show(p['mu'])}, the whole chain averaged {show(p['field_mean'])}"
            f"  (weight {p['weight']:.0%})")


def build(samples):
    """samples: [{"side","group","f","label","w"}]  ->  model dict (JSON-safe)."""
    out = {"sides": {}, "n_samples": len(samples)}
    for side in ("CE", "PE"):
        ss = [s for s in samples if s["side"] == side]
        by_group = {}
        for s in ss:
            by_group.setdefault(s["group"], []).append(s)
        gkeys = sorted((g for g in by_group if g.startswith("E")), reverse=True)[:CFG["max_groups"]]
        keep = set(gkeys) | {g for g in by_group if not g.startswith("E")}
        by_group = {g: v for g, v in by_group.items() if g in keep}
        ss = [s for v in by_group.values() for s in v]
        n_pos = sum(1 for s in ss if s["label"] == 1)
        n_events = len([g for g in by_group if g.startswith("E") and any(s["label"] == 1 for s in by_group[g])])
        info = {"n_events": n_events, "n_paid": n_pos, "n_other": len(ss) - n_pos,
                "features": {}, "reasons": [], "status": "NOT_ENOUGH_DATA", "heldout_hit": None, "chance": None}
        if n_events < CFG["min_groups"] or n_pos < CFG["min_pos"]:
            info["status_text"] = (f"needs {CFG['min_groups']}+ events with a paid strike and {CFG['min_pos']}+ paid strikes "
                                   f"(has {n_events} / {n_pos}); live strike choice stays on history + live chain")
            out["sides"][side] = info
            continue
        feats = _fit_side(ss)
        info["features"] = feats
        info["reasons"] = [describe_feature(f, p) for f, p in sorted(feats.items(), key=lambda kv: -kv[1]["weight"])]
        hit, chance, n = _heldout(by_group)
        info["heldout_hit"], info["chance"], info["heldout_n"] = hit, chance, n
        if not feats:
            info["status"] = "NO_PATTERN"
            info["status_text"] = "no strike feature separates the paid strikes from the rest"
        elif hit is not None and hit >= chance + CFG["heldout_margin"] and hit >= chance * CFG["heldout_ratio"]:
            info["status"] = "READY"
            info["status_text"] = (f"on unseen events the model's top strike was a paid strike {hit:.0%} of the time "
                                   f"(random picking: {chance:.0%}, {n} events)")
        else:
            info["status"] = "UNPROVEN"
            info["status_text"] = ("shown but NOT steering live picks: on unseen events its top strike was paid "
                                   + (f"{hit:.0%} vs {chance:.0%} by chance ({n} events)" if hit is not None else "too rarely to test"))
        out["sides"][side] = info
    return out


# ------------------------------------------------------------------ storage
def default_path():
    return os.path.join(os.path.expanduser("~"), "QuantLensData", "strike_model.json")


def save(model, path=None):
    path = path or default_path()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(model, fh, indent=1)
    os.replace(tmp, path)


def load(path=None):
    try:
        with open(path or default_path(), encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return None
