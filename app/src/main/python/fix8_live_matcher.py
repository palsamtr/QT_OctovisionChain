"""FIX8 live matcher.

Connects the FIX8 chain engine to QuantLens' persisted forensic layers and can emit an independent FIX8 live alert alongside the existing FIX7.6 alert path.  Historical candidates are built from
user-recorded Event relationships; the current trading date is excluded from
the historical library to prevent same-day identity leakage.
"""
from __future__ import annotations

import json
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from fix8_chain_engine import build_rolling_chain, rank_historical_backends

EVENT_DB = "event_raw"  # Three-Database Architecture: see quantlense_engine.EVENT_DB
FORENSIC_DB = "forensic_relationship"
EVENTS_TABLE = "events"
EVENT_REL_TABLE = "event_pattern_relationships"
BEHAVIOUR_TABLE = "sequential_behaviours"
SHADOW_TABLE = "fix8_shadow_matches"
ALERTS_TABLE = "quantlense_alerts"

DEFAULT_FIX8_THRESHOLD = 0.72
DEFAULT_FIX8_MIN_STEPS = 2


def _safe_json(v: Any) -> str:
    return json.dumps(v if v is not None else {}, separators=(",", ":"), ensure_ascii=False)


def _parse_json(v: Any, default: Any):
    if isinstance(v, (dict, list)):
        return v
    try:
        obj = json.loads(v or "")
        return obj
    except Exception:
        return default


class Fix8LiveMatcher:
    def __init__(self, dbm):
        self.dbm = dbm
        self.ensure_schema()

    def ensure_schema(self) -> None:
        self.dbm.create_table(
            EVENT_DB,
            SHADOW_TABLE,
            columns={
                "shadow_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
                "market_timestamp": "TEXT NOT NULL",
                "instrument": "TEXT NOT NULL",
                "expiry": "TEXT NOT NULL",
                "trading_date": "TEXT",
                "best_event_id": "INTEGER",
                "best_score": "REAL",
                "state_score": "REAL",
                "transition_score": "REAL",
                "timing_score": "REAL",
                "matched_steps": "INTEGER",
                "historical_steps": "INTEGER",
                "completion": "REAL",
                "stage": "TEXT NOT NULL",
                "candidates_json": "TEXT NOT NULL DEFAULT '[]'",
                "created_at": "TEXT NOT NULL",
            },
            indexes=[
                ("market_timestamp", "instrument", "expiry"),
                ("best_event_id",),
            ],
        )

    def _latest_live_behaviours(self, instrument: str, expiry: str) -> Tuple[List[Dict[str, Any]], Optional[str]]:
        rows = self.dbm.get_records(
            FORENSIC_DB,
            BEHAVIOUR_TABLE,
            where={"symbol": str(instrument).upper(), "expiry": str(expiry)},
            order_by="behaviour_sequence",
            ascending=True,
        )
        if not rows:
            return [], None
        # Current day is determined from the newest persisted forensic behaviour.
        trading_date = str(rows[-1].get("trading_date") or "")
        rows = [r for r in rows if str(r.get("trading_date") or "") == trading_date]
        # Only a contiguous tail is valid.  This prevents an old gap from being
        # silently bridged into the current live chain.
        tail: List[Dict[str, Any]] = []
        expected = None
        for row in reversed(rows):
            seq = int(row.get("behaviour_sequence") or 0)
            if expected is None:
                expected = seq
                tail.append(row)
                expected -= 1
            elif seq == expected:
                tail.append(row)
                expected -= 1
            else:
                break
        tail.reverse()
        return tail, trading_date

    @staticmethod
    def _behaviour_rows_to_chain(rows: List[Dict[str, Any]], source: str):
        converted = []
        for r in rows:
            sig = _parse_json(r.get("behaviour_signature_json"), {})
            converted.append({
                "pattern_id": int(r.get("behaviour_id") or 0),
                "pattern_sequence": int(r.get("behaviour_sequence") or 0),
                "start_market_timestamp": r.get("start_timestamp"),
                "end_market_timestamp": r.get("end_timestamp"),
                "pattern_signature_json": sig,
            })
        return build_rolling_chain(converted, source=source)

    def _historical_event_chains(self, instrument: str, expiry: str, current_date: str):
        events = self.dbm.get_records(
            EVENT_DB,
            EVENTS_TABLE,
            where={"instrument": str(instrument).upper()},
            order_by="event_id",
            ascending=True,
        )
        out = []
        for event in events:
            eid = int(event.get("event_id") or 0)
            if not eid:
                continue
            if str(event.get("expiry") or "") != str(expiry):
                continue
            move_start = str(event.get("move_start") or "")
            if not move_start:
                continue
            # Same-day events are deliberately excluded from the historical
            # library. They can only become reusable evidence on a later day.
            if current_date and move_start[:10] >= current_date:
                continue
            rels = self.dbm.get_records(
                EVENT_DB,
                EVENT_REL_TABLE,
                where={"event_id": eid},
                order_by="lookback_minutes",
                ascending=False,
            )
            if not rels:
                continue
            # Prefer the longest fully constructed pre-move context.
            rel = max(rels, key=lambda r: float(r.get("lookback_minutes") or 0.0))
            rel_obj = _parse_json(rel.get("relationship_signature_json"), {})
            behaviours = rel_obj.get("behaviours") if isinstance(rel_obj, dict) else None
            if not behaviours:
                behaviours = []
                ids = _parse_json(rel.get("behaviour_ids_json"), [])
                seqs = _parse_json(rel.get("behaviour_sequences_json"), [])
                for bid, seq in zip(ids or [], seqs or []):
                    b = self.dbm.get_record(FORENSIC_DB, BEHAVIOUR_TABLE, where={"behaviour_id": int(bid)})
                    if b:
                        behaviours.append({
                            "behaviour_id": int(b["behaviour_id"]),
                            "sequence": int(seq),
                            "signature": _parse_json(b.get("behaviour_signature_json"), {}),
                            "start_timestamp": b.get("start_timestamp"),
                            "end_timestamp": b.get("end_timestamp"),
                        })
            converted = []
            for b in behaviours:
                bid = int(b.get("behaviour_id") or 0)
                db_b = self.dbm.get_record(FORENSIC_DB, BEHAVIOUR_TABLE, where={"behaviour_id": bid}) if bid else None
                converted.append({
                    "pattern_id": bid,
                    "pattern_sequence": int(b.get("sequence") or b.get("behaviour_sequence") or (db_b or {}).get("behaviour_sequence") or 0),
                    "start_market_timestamp": b.get("start_timestamp") or (db_b or {}).get("start_timestamp") or rel.get("context_start"),
                    "end_market_timestamp": b.get("end_timestamp") or (db_b or {}).get("end_timestamp") or rel.get("context_end"),
                    "pattern_signature_json": b.get("signature") or (db_b or {}).get("behaviour_signature_json") or {},
                })
            chain = build_rolling_chain(converted, source=f"EVENT:{eid}")
            if chain.length >= DEFAULT_FIX8_MIN_STEPS:
                out.append((eid, chain))
        return out

    def build_alert_payload(self, result: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Decide whether a FIX8 chain match qualifies as an alert, and if so
        build its payload -- but never persist it directly.

        This method owns exactly one thing: the FIX8-specific *decision*
        (score/threshold, a resolvable historical Event) and *content*
        (chain-match reason, scores, direction) of a candidate alert, plus
        dedup lookup against already-persisted rows (trading date +
        instrument + expiry + historical Event).

        It deliberately does NOT call ``insert_record`` itself. FIX8 used to
        be a fully independent alert-writing path (a "legacy/FIX8/side-
        channel decision path") that bypassed the canonical enrich -> filter
        -> insert sequence the forensic realtime stages use
        (``_safe_enrich_with_learning`` / ``_filter_alert_columns`` /
        ``QuantlenseEngine._commit_canonical_alert``). Persistence for a new
        FIX8 alert now happens exclusively through that one canonical commit
        point, called by ``QuantlenseEngine.evaluate_realtime_fix8`` -- so
        Realtime and FIX8 write through the exact same alert-decision/
        builder path.

        Returns:
        - an already-persisted row (has ``alert_id``) when an equivalent
          alert already exists (dedup hit) -- nothing new to commit.
        - an unpersisted payload dict (no ``alert_id`` key) for the caller
          to pass into the canonical commit path.
        - ``None`` when the match doesn't qualify as an alert at all.
        """
        score = float(result.get("best_score") or 0.0)
        if score < float(result.get("threshold") or DEFAULT_FIX8_THRESHOLD):
            return None
        event_id = int(result.get("best_event_id") or 0)
        if not event_id:
            return None
        trading_date = str(result.get("trading_date") or "")
        existing = self.dbm.get_records(
            EVENT_DB, ALERTS_TABLE,
            where={"instrument": result["instrument"]},
            order_by="alert_id", ascending=False,
        )
        for row in existing:
            if (str(row.get("alert_type") or "").upper() == "FIX8_ENTRY"
                    and str(row.get("expiry") or "") == str(result.get("expiry") or "")
                    and str(row.get("market_timestamp") or "") == str(result.get("market_timestamp") or "")
                    and str(row.get("matched_event_ids") or "") == str(event_id)):
                return row
            if (str(row.get("alert_type") or "").upper() == "FIX8_ENTRY"
                    and str(row.get("expiry") or "") == str(result.get("expiry") or "")
                    and str(row.get("matched_event_ids") or "") == str(event_id)
                    and str(row.get("created_at") or "")[:10] == trading_date):
                return row

        event = self.dbm.get_record(EVENT_DB, EVENTS_TABLE, {"event_id": event_id}) or {}
        direction = str(event.get("direction") or "UNKNOWN").upper()
        reason = (
            f"FIX8 ENTRY MATCH: historical Event #{event_id} matched the live "
            f"behavioural chain. State {float(result.get('state_score') or 0):.1%}, "
            f"transition {float(result.get('transition_score') or 0):.1%}, "
            f"timing {float(result.get('timing_score') or 0):.1%}; "
            f"chain score {score:.1%}; {int(result.get('matched_steps') or 0)}/"
            f"{int(result.get('historical_steps') or 0)} steps."
        )
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        data = {
            "created_at": now,
            "instrument": result["instrument"],
            "mode": "FIX8_LIVE",
            "expiry": result.get("expiry"),
            "market_timestamp": result.get("market_timestamp"),
            "lookback_start_timestamp": result.get("lookback_start_timestamp"),
            "current_snapshot_uid": None,
            "matched_event_snapshot_uids": None,
            "current_price": None,
            "match_count": 1,
            "best_similarity": score,
            "matched_event_ids": str(event_id),
            "recommended_side": direction if direction in ("UP", "DOWN") else "UNRESOLVED",
            "recommended_strike": None,
            "ce_score": None,
            "pe_score": None,
            "reason": reason,
            "trade_candidate_json": _safe_json({
                "engine": "FIX8",
                "stage": result.get("stage"),
                "state_score": result.get("state_score"),
                "transition_score": result.get("transition_score"),
                "timing_score": result.get("timing_score"),
                "matched_steps": result.get("matched_steps"),
                "historical_steps": result.get("historical_steps"),
                "completion": result.get("completion"),
            }),
            "historical_top_ce_json": "[]",
            "historical_top_pe_json": "[]",
            "directional_top3_json": "[]",
            "counter_direction_top3_json": "[]",
            "directional_side": direction if direction in ("UP", "DOWN") else None,
            "counter_direction_side": None,
            "live_top3_source": "FIX8",
            "live_top3_start_snapshot_uid": None,
            "live_top3_end_snapshot_uid": None,
            "alert_type": "FIX8_ENTRY",
            # Match provenance: FIX8's own independently-computed chain
            # score/threshold, sourced from the exact `score`/`result`
            # values that just gated this alert above -- never substituted
            # with a Forensic percentage. See ALERT_COLUMNS for the
            # field contract; _link_dual_engine_alerts (quantlense_engine.py)
            # is the only place match_engine is later widened to
            # "FORENSIC + FIX8", when Forensic independently matched too.
            "match_engine": "FIX8",
            "fix8_match_pct": score,
            "fix8_threshold_pct": float(result.get("threshold") or DEFAULT_FIX8_THRESHOLD),
            "immediate_similarity": None,
            "sequential_similarity": score,
            "confirmation_status": "FIX8_CHAIN_CONFIRMED",
            "status": "NEW",
            "outcome": None,
            "liquidity_ok": None,
            "liquidity_reason": None,
            "quoted_spread_pct": None,
            "current_atm_iv": None,
            "event_atm_iv": None,
            "iv_regime_factor": None,
            "horizon": "INTRADAY",
            "position_status": "NOT_OPEN",
            "thesis_status": "NOT_STARTED",
            "entry_timestamp": result.get("market_timestamp"),
            "exit_timestamp": None,
            "management_note": "FIX8 independent live entry alert.",
            "matched_expiries": str(result.get("expiry") or ""),
            "expiry_match_scores": _safe_json({str(result.get("expiry") or ""): score}),
            "forensic_confidence": score,
            "forensic_confidence_label": "FIX8_CHAIN",
            "expiry_confirmation_status": "FIX8_CHAIN",
            "entry_price": None,
            "stop_loss_price": None,
            "sl_buffer_points": None,
            "sl_buffer_pct": None,
            "target_price": None,
            "target_points": None,
            "target_pct": None,
            "risk_points": None,
            "reward_points": None,
            "risk_reward_ratio": None,
            "entry_method": "FIX8_CHAIN_MATCH",
            "sl_method": None,
            "target_method": None,
        }
        # No insert here -- see build_alert_payload's docstring. The caller
        # (QuantlenseEngine.evaluate_realtime_fix8) commits this payload
        # through the same canonical alert path Realtime uses.
        return data

    def evaluate(self, instrument: str, expiry: str, market_timestamp: Optional[str] = None,
                 threshold: float = DEFAULT_FIX8_THRESHOLD,
                 min_steps: int = DEFAULT_FIX8_MIN_STEPS,
                 limit: int = 5) -> Optional[Dict[str, Any]]:
        live_rows, trading_date = self._latest_live_behaviours(instrument, expiry)
        if len(live_rows) < int(min_steps):
            return None
        live_chain = self._behaviour_rows_to_chain(live_rows, "LIVE")
        if live_chain.length < int(min_steps):
            return None
        historical = self._historical_event_chains(instrument, expiry, trading_date or "")
        if not historical:
            return None
        ranked = rank_historical_backends(live_chain, historical, limit=max(1, int(limit)))
        if not ranked:
            return None
        best = ranked[0]
        score = float(best.get("score") or 0.0)
        if score < float(threshold):
            stage = "WATCH"
        elif best.get("matched_steps", 0) >= 3:
            stage = "STRONG_CHAIN"
        else:
            stage = "EARLY_CHAIN"
        result = {
            "market_timestamp": market_timestamp or (live_rows[-1].get("end_timestamp") if live_rows else None),
            # First observation's timestamp in the live behaviour chain this
            # evaluation actually matched against -- FIX8's equivalent of
            # the forensic path's lookback_start_timestamp (see
            # QuantlenseEngine._current_pattern's window_start_timestamp).
            "lookback_start_timestamp": live_rows[0].get("start_timestamp") if live_rows else None,
            "instrument": str(instrument).upper(),
            "expiry": str(expiry),
            "trading_date": trading_date,
            "stage": stage,
            "threshold": float(threshold),
            "best_event_id": int(best["event_id"]),
            "best_score": score,
            "state_score": float(best.get("state_score") or 0.0),
            "transition_score": float(best.get("transition_score") or 0.0),
            "timing_score": float(best.get("timing_score") or 0.0),
            "matched_steps": int(best.get("matched_steps") or 0),
            "historical_steps": int(best.get("historical_steps") or 0),
            "completion": float(best.get("completion") or 0.0),
            "candidates": ranked,
        }
        # Deduplicate by the market timestamp / instrument / expiry.
        existing = self.dbm.get_records(EVENT_DB, SHADOW_TABLE,
            where={"market_timestamp": str(result["market_timestamp"] or ""),
                   "instrument": result["instrument"], "expiry": result["expiry"]},
            order_by="shadow_id", ascending=False)
        if not existing:
            self.dbm.insert_record(EVENT_DB, SHADOW_TABLE, {
                "market_timestamp": str(result["market_timestamp"] or ""),
                "instrument": result["instrument"], "expiry": result["expiry"],
                "trading_date": result["trading_date"], "best_event_id": result["best_event_id"],
                "best_score": result["best_score"], "state_score": result["state_score"],
                "transition_score": result["transition_score"], "timing_score": result["timing_score"],
                "matched_steps": result["matched_steps"], "historical_steps": result["historical_steps"],
                "completion": result["completion"], "stage": result["stage"],
                "candidates_json": _safe_json(ranked),
                "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            })
        return result
