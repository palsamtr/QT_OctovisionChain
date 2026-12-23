"""Realtime matcher for the persisted QuantLens forensic hierarchy.

The matcher consumes the already-built forensic layers. It does not rebuild
relationships from market_raw.db during matching.

Hierarchy:
    latest Data Pattern -> early candidate
    completed Sequential Behaviours -> developing candidate
    current Behaviour Chain -> full/partial historical Pattern Relationship

All matching features are relative/normalized. Absolute strike and price
levels are never used as pattern identity.
"""
from __future__ import annotations

import json
import threading
from typing import Any, Dict, List, Optional, Sequence, Tuple
import math
from canonical_forensic import CANONICAL_SIGNATURE_VERSION
from pattern_similarity import similarity_detailed as _shared_similarity_detailed
from rolling_forensic_evidence import RollingForensicEvidence

FORENSIC_DB = "forensic_relationship"
PATTERN_TABLE = "data_patterns"
BEHAVIOUR_TABLE = "sequential_behaviours"
BEHAVIOUR_MEMBER_TABLE = "behaviour_members"
EVENT_DB = "event_raw"  # Three-Database Architecture: see quantlense_engine.EVENT_DB
REL_TABLE = "event_pattern_relationships"
SECONDARY_REL_TABLE = "event_expiry_pattern_relationships"


def signature_similarity(a: Any, b: Any) -> Tuple[float, int, Dict[str, float]]:
    """Canonical matcher scoring shared with the rest of QuantLens."""
    d = _shared_similarity_detailed(a, b)
    return float(d.get("score", 0.0)), int(d.get("evidence_count", 0)), dict(d.get("components") or {})


def _json(value: Any, default: Any):
    try:
        obj = json.loads(value or "") if isinstance(value, str) else value
        return obj if obj is not None else default
    except Exception:
        return default


class ForensicRealtimeMatcher:
    def __init__(self, dbm, forensic_engine, candidate_limit: int = 128):
        self.dbm = dbm
        self.forensic = forensic_engine
        # Historical forensic structures are immutable for matching purposes
        # once an event is recorded. Cache their parsed signatures so repeated
        # live matches do not re-read/re-parse the same SQLite JSON.
        self.candidate_limit = max(16, int(candidate_limit))
        self._pattern_cache: Dict[int, Dict[str, Any]] = {}
        self._behaviour_cache: Dict[int, Dict[str, Any]] = {}
        self._event_relation_cache: Dict[Tuple[int, str, str], List[Dict[str, Any]]] = {}
        # Current-session evidence only. The canonical forensic library remains read-only.
        self.rolling_evidence = RollingForensicEvidence()
        self._suppress_rolling = False
        # PERF: per-evaluation memo of pure DB reads / JSON parses (see begin_tick).
        self._tick_memo: Optional[Dict[Any, Any]] = None
        self._tick_owner: Optional[int] = None

    def begin_tick(self, owner_thread_id: int) -> None:
        """Start memoizing event relationship reads for ONE live evaluation.

        The three realtime stages x two expiries read the same historical
        relationship rows and re-parse the same large JSON blobs. Within one
        evaluation (single thread, engine lock held) they cannot change, so
        they are read once. The memo is discarded by end_tick(); it is only
        ever used by the owning thread.
        """
        self._tick_memo = {}
        self._tick_owner = owner_thread_id

    def end_tick(self) -> None:
        self._tick_memo = None
        self._tick_owner = None

    def _memo(self, key, fn):
        memo = self._tick_memo
        if memo is None or self._tick_owner != threading.get_ident():
            return fn()
        if key not in memo:
            memo[key] = fn()
        return memo[key]

    @staticmethod
    def _candidate_features(signature: Dict[str, Any]) -> Tuple[int, ...]:
        """Cheap, deliberately broad directional fingerprint.

        This is a SCREEN only; it is never the final similarity score. Missing
        or flat fields map to 0, so a historical pattern is not discarded just
        because one field is unavailable.
        """
        keys = (
            "underlying_return_pct", "atm_return_pct",
            "ce_ltp_pct_mean", "pe_ltp_pct_mean",
            "ce_oi_pct_mean", "pe_oi_pct_mean",
            "ce_volume_pct_mean", "pe_volume_pct_mean",
            "ce_iv_pct_mean", "pe_iv_pct_mean",
        )
        out=[]
        for k in keys:
            try:
                v=float(signature.get(k))
            except (TypeError, ValueError):
                v=0.0
            out.append(1 if v > 1e-12 else -1 if v < -1e-12 else 0)
        rel=signature.get("relationship_counts") or {}
        rel_keys=("PRICE_UP_OI_UP","PRICE_DOWN_OI_DOWN","PRICE_UP_OI_DOWN","PRICE_DOWN_OI_UP")
        counts=[]
        for k in rel_keys:
            try: counts.append(float(rel.get(k,0) or 0))
            except (TypeError,ValueError): counts.append(0.0)
        if counts and max(counts)>0:
            dominant=counts.index(max(counts))+1
        else:
            dominant=0
        out.append(dominant)
        return tuple(out)

    @staticmethod
    def _candidate_score(current: Dict[str, Any], historical: Dict[str, Any]) -> float:
        a=ForensicRealtimeMatcher._candidate_features(current)
        b=ForensicRealtimeMatcher._candidate_features(historical)
        if not a or not b: return 0.0
        agree=0.0; comparable=0.0
        for x,y in zip(a,b):
            if x==0 or y==0:
                continue
            comparable += 1.0
            if x==y: agree += 1.0
        # Very broad screen: no comparable directional evidence means neutral.
        return agree/comparable if comparable else 0.0

    def _screen_patterns(self, current: Dict[str, Any], historical: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Return a bounded candidate set before expensive deep similarity.

        The screen is recall-first: all patterns are retained when the set is
        already small; otherwise the highest broad directional compatibility
        plus a small neutral quota are passed to deep matching.
        """
        hist=[p for p in historical if p]
        if len(hist) <= self.candidate_limit:
            return hist
        ranked=sorted(((self._candidate_score(current,p), p) for p in hist),
                      key=lambda x:x[0], reverse=True)
        # Reserve a small part of the fixed budget for neutral/zero-evidence
        # candidates. The total deep-comparison budget never exceeds
        # candidate_limit.
        neutral_quota=min(8, max(0, self.candidate_limit // 8))
        keep_quota=max(0, self.candidate_limit-neutral_quota)
        keep=ranked[:keep_quota]
        neutral=[p for score,p in ranked[keep_quota:] if score <= 0.0][:neutral_quota]
        return [p for _,p in keep] + neutral

    def _event_relationships(self, event_id: int, table: str = REL_TABLE, expiry: Optional[str] = None):
        where={"event_id": int(event_id)}
        if expiry and table == SECONDARY_REL_TABLE:
            where["expiry"] = str(expiry)
        return self._memo(("rels", int(event_id), table, where.get("expiry")),
                          lambda: self.dbm.get_records(EVENT_DB, table, where=where, order_by="lookback_minutes", ascending=True))

    def _relationship_behaviours(self, rel: Dict[str, Any]) -> List[Dict[str, Any]]:
        # (rel, result) tuple keeps ``rel`` alive so its id() cannot be recycled mid-tick.
        return self._memo(("rel_beh", id(rel)),
                          lambda: (rel, self._relationship_behaviours_uncached(rel)))[1]

    def _relationship_behaviours_uncached(self, rel: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Resolve a relationship's sequential-behaviour signatures.

        Prefers the persistent forensic_relationship.sequential_behaviours
        table via behaviour_ids_json -- populated when the relationship was
        built from Events created via the live/persisted forensic library.
        Falls back to the inline behaviour signatures embedded directly in
        relationship_signature_json when behaviour_ids_json is empty.

        That fallback matters: Events built via SequentialEventTrainer's
        isolated temp-DB training (source "sequential_event_trainer" in
        quantlense_engine._build_event_pattern_relationships) never had
        real behaviour_ids -- the temp DB's primary keys are discarded when
        the training scope closes, so behaviour_ids_json is stored as `[]`
        for those relationships even though the learned signatures
        themselves were exported and persisted inline. Without this
        fallback, _behaviour_obj() lookups against behaviour_ids_json
        always returned nothing for trained Events, so
        FULL_SEQUENCE/PARTIAL_SEQUENCE matching could never fire for any
        Event created via training -- only Events built directly from an
        already-persisted forensic_relationship.sequential_behaviours
        history could ever match. This is the "training and matching not
        matching" gap.
        """
        hist_behaviour_ids = [int(x) for x in _json(rel.get("behaviour_ids_json"), [])]
        if hist_behaviour_ids:
            return [b for b in (self._behaviour_obj(bid) for bid in hist_behaviour_ids) if b]
        rel_obj = _json(rel.get("relationship_signature_json"), {})
        inline = rel_obj.get("behaviours") if isinstance(rel_obj, dict) else None
        if not isinstance(inline, list):
            return []
        fallback_version = str(rel.get("signature_version") or CANONICAL_SIGNATURE_VERSION)
        out: List[Dict[str, Any]] = []
        for item in inline:
            if not isinstance(item, dict):
                continue
            sig = item.get("signature")
            if isinstance(sig, dict) and sig:
                sig = dict(sig)
                sig.setdefault("signature_version", fallback_version)
                out.append(sig)
        return out

    def _historical_pattern_ids(self, relationship: Dict[str, Any]) -> List[int]:
        ids = []
        behaviour_ids = [int(x) for x in _json(relationship.get("behaviour_ids_json"), [])]
        for bid in behaviour_ids:
            members = self.dbm.get_records(FORENSIC_DB, BEHAVIOUR_MEMBER_TABLE,
                                           where={"behaviour_id": bid}, order_by="position", ascending=True)
            ids.extend(int(m["pattern_id"]) for m in members if m.get("pattern_id") is not None)
        return ids

    def _relationship_patterns(self, rel: Dict[str, Any]) -> List[Dict[str, Any]]:
        # (rel, result) tuple keeps ``rel`` alive so its id() cannot be recycled mid-tick.
        return self._memo(("rel_pat", id(rel)),
                          lambda: (rel, self._relationship_patterns_uncached(rel)))[1]

    def _relationship_patterns_uncached(self, rel: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Resolve a relationship's Data-Pattern-level signatures.

        Mirrors _relationship_behaviours(): prefers the persistent
        forensic_relationship.data_patterns table via behaviour_ids_json ->
        behaviour_members -> pattern_id (unchanged for Events built directly
        from the persisted forensic library). Falls back to the inline
        pattern signatures embedded in relationship_signature_json's
        "patterns" list when no persisted pattern_ids resolve -- the case
        for trained Events, whose exported patterns
        (sequential_event_trainer.py's "learned_patterns") never had real
        pattern_ids either. Without this, trained Events could reach
        FULL_SEQUENCE/PARTIAL_SEQUENCE (via _relationship_behaviours) but
        never the earliest stage-1 EARLY_DATA_PATTERN match on a single live
        data point -- the "alert as early as possible" case.
        """
        hist_pattern_ids = self._historical_pattern_ids(rel)
        if hist_pattern_ids:
            return [p for p in (self._pattern_obj(pid) for pid in hist_pattern_ids) if p]
        rel_obj = _json(rel.get("relationship_signature_json"), {})
        inline = rel_obj.get("patterns") if isinstance(rel_obj, dict) else None
        if not isinstance(inline, list):
            return []
        fallback_version = str(rel.get("signature_version") or CANONICAL_SIGNATURE_VERSION)
        out: List[Dict[str, Any]] = []
        for item in inline:
            if not isinstance(item, dict):
                continue
            sig = item.get("signature")
            if isinstance(sig, dict) and sig:
                sig = dict(sig)
                sig.setdefault("signature_version", fallback_version)
                out.append(sig)
        return out

    def _pattern_obj(self, pattern_id: int) -> Optional[Dict[str, Any]]:
        pid=int(pattern_id)
        if pid in self._pattern_cache:
            return self._pattern_cache[pid]
        rows = self.dbm.get_records(FORENSIC_DB, PATTERN_TABLE,
                                    where={"pattern_id": pid}, limit=1)
        if not rows:
            return None
        obj = _json(rows[0].get("pattern_signature_json"), {})
        if isinstance(obj, dict):
            obj.setdefault("signature_version", rows[0].get("signature_version") or CANONICAL_SIGNATURE_VERSION)
            self._pattern_cache[pid]=obj
        return obj

    def _behaviour_obj(self, behaviour_id: int) -> Optional[Dict[str, Any]]:
        bid=int(behaviour_id)
        if bid in self._behaviour_cache:
            return self._behaviour_cache[bid]
        rows = self.dbm.get_records(FORENSIC_DB, BEHAVIOUR_TABLE,
                                    where={"behaviour_id": bid}, limit=1)
        if not rows:
            return None
        obj = _json(rows[0].get("behaviour_signature_json"), {})
        if isinstance(obj, dict):
            obj.setdefault("signature_version", rows[0].get("signature_version") or CANONICAL_SIGNATURE_VERSION)
            self._behaviour_cache[bid]=obj
        return obj

    @staticmethod
    def _best_window(current: Sequence[Dict[str, Any]], historical: Sequence[Dict[str, Any]]):
        n = len(current)
        if not n or not historical:
            return 0.0, 0, None, {}
        if n > len(historical):
            return 0.0, 0, None, {}
        best = (0.0, 0, None, {})
        for i in range(0, len(historical) - n + 1):
            scores = []
            evidence = 0
            comp = {}
            for a, b in zip(current, historical[i:i+n]):
                s, e, c = signature_similarity(a, b)
                scores.append(s); evidence += e
                comp.update(c)
            score = sum(scores) / len(scores) if scores else 0.0
            if score > best[0]:
                best = (score, evidence, i, comp)
        return best

    def _latest_pattern(self, symbol: str, expiry: str):
        rows = self.dbm.get_records(FORENSIC_DB, PATTERN_TABLE,
            where={"symbol": str(symbol).upper(), "expiry": str(expiry)},
            order_by="end_market_timestamp", ascending=False, limit=1)
        return rows[0] if rows else None

    def _completed_behaviours(self, symbol: str, expiry: str, trading_date: str, limit: int = 50):
        return self.dbm.get_records(FORENSIC_DB, BEHAVIOUR_TABLE,
            where={"symbol": str(symbol).upper(), "expiry": str(expiry), "trading_date": str(trading_date)},
            order_by="behaviour_sequence", ascending=False, limit=limit)[::-1]

    def _all_events(self) -> List[Dict[str, Any]]:
        rows = self.dbm.get_records(EVENT_DB, REL_TABLE, order_by="event_id", ascending=True)
        ids = []
        for r in rows:
            try: ids.append(int(r.get("event_id")))
            except (TypeError, ValueError): pass
        return [{"event_id": eid} for eid in sorted(set(ids))]

    def match(self, symbol: str, expiry: str, events: Optional[Sequence[Dict[str, Any]]] = None,
              threshold: float = 0.72, limit: int = 50, relationship_table: str = REL_TABLE) -> List[Dict[str, Any]]:
        """Match current live forensic state against historical events.

        ``events=None`` is the blind mode used by replay/validation: the matcher
        discovers the candidate event IDs from its persisted event library rather
        than being handed the originating event identity.
        """
        latest = self._latest_pattern(symbol, expiry)
        if not latest:
            return []
        current_pattern = _json(latest.get("pattern_signature_json"), {})
        current_version = str(latest.get("signature_version") or current_pattern.get("signature_version") or "")
        current_behaviours = self._completed_behaviours(symbol, expiry, str(latest.get("trading_date") or ""))
        current_behaviour_objs = [self._behaviour_obj(int(b["behaviour_id"])) for b in current_behaviours]
        current_behaviour_objs = [b for b in current_behaviour_objs if b and str(b.get("signature_version") or CANONICAL_SIGNATURE_VERSION) == str(current_pattern.get("signature_version") or current_version or CANONICAL_SIGNATURE_VERSION)]
        results = []
        saw_relationship = False
        events = list(events) if events is not None else self._all_events()

        for event in events:
            if str(event.get("status") or "ACTIVE").upper() != "ACTIVE":
                continue
            event_id = int(event["event_id"])
            relationships = self._event_relationships(event_id, relationship_table, expiry if relationship_table == SECONDARY_REL_TABLE else None)
            if not relationships:
                continue
            saw_relationship = True
            best = None
            for rel in relationships:
                rel_version = str(rel.get("signature_version") or CANONICAL_SIGNATURE_VERSION)
                if rel_version != str(current_pattern.get("signature_version") or current_version or CANONICAL_SIGNATURE_VERSION):
                    continue
                hist_patterns = self._relationship_patterns(rel)
                hist_patterns = [p for p in hist_patterns if str(p.get("signature_version") or CANONICAL_SIGNATURE_VERSION) == str(current_pattern.get("signature_version") or current_version or CANONICAL_SIGNATURE_VERSION)]
                candidate_patterns = self._screen_patterns(current_pattern, hist_patterns)
                immediate = 0.0; immediate_e = 0; immediate_c = {}
                for hp in candidate_patterns:
                    s, e, c = signature_similarity(current_pattern, hp)
                    if s > immediate:
                        immediate, immediate_e, immediate_c = s, e, c

                hist_behaviours = self._relationship_behaviours(rel)
                sequential = 0.0; seq_e = 0; seq_c = {}; window_start = None
                if current_behaviour_objs and hist_behaviours:
                    sequential, seq_e, window_start, seq_c = self._best_window(current_behaviour_objs, hist_behaviours)

                # Progressive score: a completed sequence carries more weight;
                # an immediate Data Pattern remains useful as an early signal.
                if sequential > 0:
                    coverage = min(1.0, len(current_behaviour_objs) / max(1, len(hist_behaviours)))
                    score = sequential * (0.65 + 0.35 * coverage)
                    stage = 3 if coverage >= 0.999 else 2
                    label = "FULL_SEQUENCE" if stage == 3 else "PARTIAL_SEQUENCE"
                else:
                    score = immediate
                    stage = 1
                    label = "EARLY_DATA_PATTERN"

                item = {
                    "event_id": event_id,
                    "lookback_minutes": float(rel.get("lookback_minutes") or 0),
                    "similarity": float(score),
                    "immediate_similarity": float(immediate),
                    "sequential_similarity": float(sequential),
                    "stage": stage,
                    "stage_label": label,
                    "coverage": (min(1.0, len(current_behaviour_objs) / max(1, len(hist_behaviours))) if hist_behaviours else 0.0),
                    "evidence_count": int(max(immediate_e, seq_e)),
                    "matched_components": {"immediate": immediate_c, "sequential": seq_c},
                    "matched_behaviour_window_start": window_start,
                    "current_pattern_sequence": int(latest.get("pattern_sequence") or 0),
                    "current_behaviour_count": len(current_behaviour_objs),
                    "historical_behaviour_count": len(hist_behaviours),
                    "historical_pattern_count": len(hist_patterns),
                    "candidate_pattern_count": len(candidate_patterns),
                    "candidate_screened": len(candidate_patterns) < len(hist_patterns),
                    "event": event,
                }
                if best is None or item["similarity"] > best["similarity"]:
                    best = item
            if best and not self._suppress_rolling:
                # Observe every historical Event, including sub-threshold evidence.
                # This is what makes the live forensic state genuinely rolling.
                ts = latest.get("end_market_timestamp") or latest.get("market_timestamp")
                rolling = self.rolling_evidence.observe(
                    str(symbol).upper(), event_id, best.get("similarity", 0.0),
                    stage=int(best.get("stage") or 0),
                    stage_label=best.get("stage_label") or "NONE",
                    timestamp=ts, expiry=expiry, threshold=float(threshold),
                )
                best["rolling_evidence"] = rolling.get("rolling_evidence")
                best["evidence_delta"] = rolling.get("delta")
                best["evidence_trend"] = rolling.get("trend")
                best["evidence_observations"] = rolling.get("observations")
                best["evidence_peak"] = rolling.get("peak_similarity")
                best["evidence_persistent"] = rolling.get("persistent_threshold_crossing")
                best["evidence_history"] = rolling.get("history")
            if best and best["similarity"] >= threshold:
                results.append(best)

        results.sort(key=lambda x: x["similarity"], reverse=True)
        return results[:limit] if saw_relationship else None

    def rolling_snapshot(self, symbol: str, threshold: float = 0.72, limit: int = 50) -> List[Dict[str, Any]]:
        """Return current in-memory rolling evidence without mutating the library."""
        return self.rolling_evidence.snapshot(symbol=symbol, threshold=threshold, limit=limit)

    def reset_rolling_evidence(self) -> None:
        """Reset only the current live evidence session."""
        self.rolling_evidence.reset()

    @staticmethod
    def _merge_result(near: Dict[str, Any], nxt: Optional[Dict[str, Any]], next_available: bool) -> Dict[str, Any]:
        """Attach cross-expiry confirmation without changing the near-expiry match score."""
        out = dict(near)
        if not nxt:
            status = "NEAR_ONLY" if next_available else "PENDING"
        else:
            # A supporting next-expiry match is evidence of the same historical
            # event structure in the second expiry. It never blocks the near
            # expiry match and never uses DTE.
            status = "SUPPORTING" if float(nxt.get("similarity") or 0.0) >= 0.72 else "NEAR_ONLY"
        out["cross_expiry_confirmation"] = status
        out["cross_expiry_match"] = bool(nxt)
        out["next_expiry_similarity"] = float((nxt or {}).get("similarity") or 0.0)
        out["next_expiry_stage"] = (nxt or {}).get("stage")
        out["next_expiry_stage_label"] = (nxt or {}).get("stage_label")
        out["dte_used_for_matching"] = False
        return out

    def match_multi_expiry(self, symbol: str, near_expiry: str, next_expiry: Optional[str],
                           events: Sequence[Dict[str, Any]], threshold: float = 0.72,
                           limit: int = 50) -> List[Dict[str, Any]]:
        """Near-expiry speed match plus optional next-expiry confirmation.

        Near expiry remains the alert-producing layer. The next expiry is only
        supporting forensic evidence; DTE is intentionally not calculated,
        scored, or used as a gate.
        """
        near = self.match(symbol, near_expiry, events, threshold=threshold, limit=limit, relationship_table=REL_TABLE) or []
        if not near:
            return None
        if not next_expiry:
            return [self._merge_result(m, None, False) for m in near]
        self._suppress_rolling = True
        try:
            secondary = self.match(symbol, next_expiry, events, threshold=0.0, limit=max(limit, len(events)), relationship_table=SECONDARY_REL_TABLE) or []
        finally:
            self._suppress_rolling = False
        by_event = {}
        for m in secondary:
            eid=int(m.get("event_id"))
            if eid not in by_event or float(m.get("similarity") or 0.0) > float(by_event[eid].get("similarity") or 0.0):
                by_event[eid]=m
        out=[self._merge_result(m, by_event.get(int(m.get("event_id"))), True) for m in near]
        out.sort(key=lambda x: float(x.get("similarity") or 0.0), reverse=True)
        return out[:limit]
