"""Sequential historical training/backfeed for QuantLens.

Historical Event creation must exercise the same snapshot-by-snapshot forensic
state transition used by live ingestion.  This module deliberately feeds one
raw snapshot at a time into an isolated forensic engine.  It never reads the
future move outcome while producing the training trace.
"""
from __future__ import annotations

import json
import statistics
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Dict, Iterable, List, Optional

from database_manager import DatabaseManager
from raw_database_engine import RawDatabaseEngine
from models.raw_snapshot import RawSnapshot
from forensic_relationship_engine import ForensicRelationshipEngine
from sequential_backfeed import prepare_rows, feed_sequential

TRAINING_MODEL_VERSION = "QL-SEQUENTIAL-TRAIN-1.0"


def _json(v, default):
    if isinstance(v, (dict, list)):
        return v
    try:
        x = json.loads(v or "{}")
        return x if x is not None else default
    except Exception:
        return default


def _timestamp(v: Any) -> Optional[datetime]:
    if not v:
        return None
    s = str(v).replace("Z", "")
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(s[:26], fmt)
        except ValueError:
            pass
    return None


def _effective_interval(rows: List[Dict[str, Any]], fallback: float) -> float:
    times = []
    seen = set()
    for row in rows:
        uid = str(row.get("snapshot_uid") or "")
        if uid and uid in seen:
            continue
        seen.add(uid)
        t = _timestamp(row.get("market_timestamp_sort") or row.get("market_timestamp"))
        if t is not None:
            times.append(t)
    gaps = [(b - a).total_seconds() for a, b in zip(times, times[1:])]
    gaps = [g for g in gaps if g > 0]
    if not gaps:
        return max(0.1, float(fallback))
    return max(0.1, float(statistics.median(gaps)))


def _row_to_snapshot(row: Dict[str, Any]) -> RawSnapshot:
    stored = _json(row.get("strikes_json"), [])
    field_map = {
        "strike": "Strike", "ce_oi": "CE_OI", "ce_chg_oi": "CE_ChgOI",
        "ce_volume": "CE_Volume", "ce_iv": "CE_IV", "ce_ltp": "CE_LTP",
        "ce_bid": "CE_Bid", "ce_ask": "CE_Ask",
        "ce_bid_qty": "CE_BidQty", "ce_ask_qty": "CE_AskQty",
        "pe_oi": "PE_OI", "pe_chg_oi": "PE_ChgOI", "pe_volume": "PE_Volume",
        "pe_iv": "PE_IV", "pe_ltp": "PE_LTP", "pe_bid": "PE_Bid", "pe_ask": "PE_Ask",
        "pe_bid_qty": "PE_BidQty", "pe_ask_qty": "PE_AskQty",
    }
    strikes = []
    for item in stored if isinstance(stored, list) else []:
        if not isinstance(item, dict):
            continue
        strikes.append({field_map.get(k, k): v for k, v in item.items()})
    return RawSnapshot(
        symbol=str(row.get("instrument") or "").upper(),
        expiry=str(row.get("expiry") or ""),
        mode="HISTORICAL_TRAIN",
        market_timestamp=row.get("market_timestamp"),
        fetch_timestamp=row.get("fetch_timestamp") or row.get("market_timestamp"),
        underlying_value=row.get("underlying_value"),
        strikes=strikes,
        raw_payload=_json(row.get("snapshot_json"), {}),
        source="HISTORICAL_TRAIN",
    )


class SequentialEventTrainer:
    """Feed an Event's pre-start raw evidence one snapshot at a time."""

    def __init__(self, fetch_delay_sec: float = 10.0):
        self.fetch_delay_sec = max(0.1, float(fetch_delay_sec))

    def train(self, rows: Iterable[Dict[str, Any]], *, symbol: str,
              expiry: Optional[str] = None, progress_callback=None) -> Dict[str, Any]:
        rows = prepare_rows(rows, symbol=symbol, expiry=expiry)
        if not rows:
            return {
                "status": "INSUFFICIENT_DATA",
                "training_model_version": TRAINING_MODEL_VERSION,
                "snapshots_seen": 0, "patterns_created": 0, "behaviours_created": 0,
                "trace": [], "effective_interval_sec": self.fetch_delay_sec,
            }

        effective = _effective_interval(rows, self.fetch_delay_sec)
        with TemporaryDirectory(prefix="quantlens_seq_train_") as tmp:
            dbm = DatabaseManager(base_dir=str(Path(tmp)))
            raw = RawDatabaseEngine(dbm)
            forensic = ForensicRelationshipEngine(
                dbm, raw, fetch_delay_sec=self.fetch_delay_sec, patterns_per_behaviour=3
            )
            def _process(row, idx):
                snap = _row_to_snapshot(row)
                stored = raw.store_snapshot(snap)
                step = {
                    "index": idx, "snapshot_uid": row.get("snapshot_uid"),
                    "timestamp": row.get("market_timestamp"), "status": stored.get("status"),
                    "snapshot_id": stored.get("snapshot_id"), "pattern_id": None, "behaviour_id": None,
                }
                if stored.get("status") in ("stored", "duplicate"):
                    # Storage deduplication must not suppress canonical training.
                    out = forensic.process_snapshot(int(stored["snapshot_id"]))
                    step.update({"forensic_status": out.get("status"), "pattern_id": out.get("pattern_id"),
                                 "behaviour_id": out.get("behaviour_id"), "snapshot_sequence": out.get("snapshot_sequence"), "processing_status": "processed"})
                return step
            fed = feed_sequential(rows, _process, symbol=symbol, expiry=expiry, progress_callback=progress_callback)
            rows = fed["rows"]
            trace = fed["trace"]

            patterns = forensic.list_patterns(symbol, expiry or str(rows[0].get("expiry") or ""), str(rows[0].get("market_date") or rows[0].get("trading_date") or ""))
            behaviours = dbm.get_records(
                "forensic_relationship", "sequential_behaviours",
                where={
                    "symbol": symbol,
                    "expiry": expiry or str(rows[0].get("expiry") or ""),
                    "trading_date": str(rows[0].get("market_date") or rows[0].get("trading_date") or ""),
                }, order_by="behaviour_sequence", ascending=True,
            )
            # Export the learned mathematical behaviour AND pattern signatures
            # before the isolated DB disappears. Event creation persists these
            # signatures into the canonical Event relationship library; Blind
            # Test then loads that library without depending on temporary DB
            # primary keys.
            #
            # Patterns are exported alongside behaviours (not just
            # behaviours) so a trained Event can still produce an early
            # ("EARLY_DATA_PATTERN" / stage 1) match on a single live data
            # point, not only once a full sequential behaviour has completed
            # -- matching the product goal of alerting as early as possible
            # once live conditions start resembling a recorded historical
            # move, not only after the full sequence has replayed.
            learned_patterns = []
            for p in patterns:
                learned_patterns.append({
                    "pattern_sequence": int(p.get("pattern_sequence") or 0),
                    "start_timestamp": p.get("start_market_timestamp"),
                    "end_timestamp": p.get("end_market_timestamp"),
                    "signature": _json(p.get("pattern_signature_json"), {}),
                    "signature_version": p.get("signature_version") or "QL-FOR-1.0",
                })
            learned_behaviours = []
            for b in behaviours:
                learned_behaviours.append({
                    "behaviour_sequence": int(b.get("behaviour_sequence") or 0),
                    "start_timestamp": b.get("start_timestamp"),
                    "end_timestamp": b.get("end_timestamp"),
                    "signature": _json(b.get("behaviour_signature_json") or b.get("behaviour_signature"), {}),
                    "transition_signature": _json(b.get("transition_signature_json"), {}),
                    "signature_version": b.get("signature_version") or "QL-FOR-1.0",
                })
            result = {
                "status": "READY" if rows else "INSUFFICIENT_DATA",
                "training_model_version": TRAINING_MODEL_VERSION,
                "snapshots_seen": len(rows),
                "patterns_created": len(patterns),
                "behaviours_created": len(behaviours),
                "pattern_ids": [int(x["pattern_id"]) for x in patterns],
                "behaviour_ids": [int(x["behaviour_id"]) for x in behaviours],
                "learned_behaviours": learned_behaviours,
                "learned_patterns": learned_patterns,
                "effective_interval_sec": round(effective, 3),
                "configured_fetch_delay_sec": round(self.fetch_delay_sec, 3),
                "trace": trace,
                "future_outcome_used": False,
                "isolated_training_db": True,
            }
            # Windows cannot remove a TemporaryDirectory containing SQLite WAL/
            # SHM files while a connection is still open. Close every DB before
            # leaving the temporary training scope so the learned trace is not
            # lost with a WinError 32.
            dbm.close_all()
            return result
