
"""Quantlense event learning + realtime pattern matching engine.

The existing application remains the market-data acquisition layer:
FETCH/ANALYSE -> parse -> display -> M2.1 raw database.

This module is the intelligence layer added on top of that raw history.
A user-recorded event is proof that a move happened. The engine looks
backward from the move start/end, extracts the observed sequential
configuration, and stores that event-specific configuration as its pattern.
Live snapshots are compared with those stored event patterns.
"""
from __future__ import annotations
from two_expiry_policy import select_two_expiries
import json, logging, math, threading, statistics, sqlite3
from pathlib import Path
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

from statistical_evidence import evidence_stage, wilson_interval
import os
import bisect
from eod_review import move_stats as _eod_move_stats, suggest_verdict as _eod_suggest
from feedback_learning import (FeedbackLearningModel, normalize_verdict as _fb_normalize_verdict,
                               normalize_mode as _fb_normalize_mode, VERDICTS as FEEDBACK_VERDICTS)

from data_quality import validate_option_inputs
from greeks import black_scholes_greeks, DEFAULT_RISK_FREE_RATE, DEFAULT_DIVIDEND_YIELD

from database_manager import DatabaseManager
from raw_database_engine import RawDatabaseEngine, RAW_DB_NAME, SNAPSHOTS_TABLE
from forensic_relationship_engine import ForensicRelationshipEngine
from forensic_realtime_matcher import ForensicRealtimeMatcher
from liquidity_filter import find_liquid_strike, MAX_OFFSET_STRIKES, DEFAULT_MAX_SPREAD_PCT
from liquidity_filter import quote_quality as _lf_quote_quality
import strike_forensics as _sf
import gainer_scan as _gs
import arrow_breakout as _ab

def _sf_side(v):
    t=str(v or '').strip().upper()
    return 'CE' if t.startswith(('CE','CALL')) else 'PE' if t.startswith(('PE','PUT')) else None
RECO_MAX_OFFSET_STEPS = int(MAX_OFFSET_STRIKES)
_AB_SPOT_OPPOSE_DEFAULT = float(_ab.CFG.get("spot_oppose_sd", 0.5))

# Score points (0-100 scale) a new best strike must beat the previously
# recommended strike by before the recommendation moves. Anti-flap only; it
# never excludes a strike.
RECO_HYSTERESIS_SCORE = 3.0
# Strike choice is driven by what PAID in the matched recorded events (their stored best strikes, as
# ATM-relative offsets). The live chain score only breaks ties / vets tradability. 0 disables history.
HIST_NEIGHBOUR_CREDIT = 0.5
# Final strike score = weighted mean of whichever of these exist: the learned strike model (which features made
# strikes pay in events / verdicts / trades), the matched events' best strikes, and the live-chain score.
STRIKE_BLEND = {"model": 0.50, "hist": 0.30, "live": 0.20}
# Recommended strike must stay near the money. The live ranking used to span
# the FULL chain with 60% of the score on one-snapshot % return, which let a
# cheap far-from-ATM option (tiny premium -> huge % tick) win and get
# suggested. Hard cap in strike steps (same radius as the liquidity filter),
# plus a proximity term in the score so closer strikes win near-ties.
RECO_MAX_OFFSET_STEPS = 6  # refreshed from liquidity_filter.MAX_OFFSET_STRIKES below
# Strike selection is a BUYER's directional-trade choice, not a momentum chase:
# delta fit (target ~0.50, i.e. ATM/1-step), execution cost (spread), depth
# (absolute volume + OI), theta burden and flow confirmation. The last-tick %
# gain is only a 5% tie-breaker.
RECO_TARGET_DELTA = 0.50
RECO_DELTA_TOLERANCE = 0.30
# FIX77: the market-signal terms (premium move, volume growth, OI change) used to carry only 15%,
# so ~70% of the score was static "ATM + tight + deep" and the pick was nearly always the same
# strike. They now carry 34%. Tradability is still enforced BEFORE ranking (two-sided quote within
# the spread cap, real volume/OI, within +/-6 steps of ATM), so a thin or far-OTM strike cannot win
# on a one-tick % spike. Weights sum to 1.0.
RECO_WEIGHTS = {
    "delta_fit": 0.18, "spread_tightness": 0.15, "quote_completeness": 0.04,
    "volume_depth": 0.10, "oi_depth": 0.10, "volume_growth": 0.12,
    "oi_change": 0.12, "direction_alignment": 0.04, "theta_burden": 0.05,
    "return_pct": 0.10,
}
from canonical_forensic import CANONICAL_SIGNATURE_VERSION
from sequential_event_trainer import SequentialEventTrainer, TRAINING_MODEL_VERSION
from fix8_live_matcher import Fix8LiveMatcher, DEFAULT_FIX8_THRESHOLD, DEFAULT_FIX8_MIN_STEPS
from evolving_pattern_memory import build_signature as _build_evolving_signature, similarity as _evolving_similarity, merge_representative as _merge_evolving_representative, DEFAULT_CLUSTER_THRESHOLD
from pattern_similarity import (
    flatten_numeric as _shared_flatten_numeric,
    similarity as _shared_similarity,
    similarity_field_scale as _shared_similarity_field_scale,
    similarity_excluded as _shared_similarity_excluded,
    iv_regime_factor as _shared_iv_regime_factor,
    shrunk_success_rate as _shared_shrunk_success_rate,
)

# Library module: attach only a NullHandler by default (same convention as
# database_manager.py). Call logging.basicConfig(...) or attach a handler to
# the "quantlense_engine" logger in your application to see this output.
_log = logging.getLogger("quantlense_engine")
_log.addHandler(logging.NullHandler())

EVENT_RAW_DB = "event_raw"
# Three-Database Architecture (session 25): normal operation uses only
# three physical databases -- market_raw, forensic_relationship, and this
# one, event_raw. EVENT_DB used to point at a separate physical file,
# "event_context.db", which held event/alert/forensic-context tables
# alongside event_raw.db's raw snapshot archive -- a fourth durable
# database in practice, and the exact "database proliferation" the
# architecture requirement calls out. EVENT_DB and EVENT_RAW_DB now
# resolve to the SAME physical file ("event_raw.db"); every EVENT_DB
# table (events, quantlense_alerts, forensic_event_contexts, etc.) and
# EVENT_RAW_TABLE (event_raw_snapshots) simply live side by side in one
# database, opened once. See docs/THREE_DATABASE_ARCHITECTURE_CONSOLIDATION_PLAN.md
# and _migrate_legacy_event_context_db() below for the one-time migration
# that moves any prior installation's event_context.db data across.
EVENT_DB = "event_raw"
_LEGACY_EVENT_CONTEXT_DB = "event_context"  # read-only, migration source only
EVENTS_TABLE = "events"
CONTINUOUS_LEARNING_TABLE = "continuous_learning_state"
ALERTS_TABLE = "quantlense_alerts"
FEEDBACK_TABLE = "alert_feedback"

# Append-only user (and optional auto-outcome) verdicts on alerts. The latest
# row per alert wins; verdict CLEAR retracts. Nothing here is ever updated or
# deleted, so any learned state can be reproduced from this table alone.
FEEDBACK_COLUMNS = {
    "feedback_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
    "alert_id": "INTEGER NOT NULL",
    "created_at": "TEXT NOT NULL",
    "verdict": "TEXT NOT NULL",
    "source": "TEXT NOT NULL DEFAULT 'USER'",
    "note": "TEXT",
    "side_override": "TEXT",
    "strike_override": "REAL",
    "took_trade": "INTEGER",
    "learning_mode": "TEXT",
}
EVENT_RAW_TABLE = "event_raw_snapshots"
EVENT_FEATURE_TABLE = "event_feature_marks"
EVENT_TRAINING_TRACE_TABLE = "event_training_trace"

EVENT_TRAINING_TRACE_COLUMNS = {
    "trace_id":"INTEGER PRIMARY KEY AUTOINCREMENT",
    "event_id":"INTEGER NOT NULL",
    "position":"INTEGER NOT NULL",
    "snapshot_id":"INTEGER",
    "snapshot_uid":"TEXT",
    "market_timestamp":"TEXT",
    "forensic_status":"TEXT",
    "pattern_id":"INTEGER",
    "behaviour_id":"INTEGER",
    "snapshot_sequence":"INTEGER",
    "created_at":"TEXT NOT NULL",
}

EVENT_RAW_COLUMNS = {
    "mark_id":"INTEGER PRIMARY KEY AUTOINCREMENT",
    "event_id":"INTEGER NOT NULL",
    "snapshot_id":"INTEGER NOT NULL",
    "snapshot_uid":"TEXT NOT NULL",
    "instrument":"TEXT NOT NULL",
    "market_date":"TEXT NOT NULL",
    "expiry":"TEXT",
    "market_timestamp":"TEXT NOT NULL",
    "underlying_value":"REAL",
    "fetch_timestamp":"TEXT",
    "role":"TEXT NOT NULL",
    "relative_seconds":"INTEGER",
    "created_at":"TEXT NOT NULL",
    "snapshot_json":"TEXT NOT NULL DEFAULT '{}'",
    "strikes_json":"TEXT NOT NULL DEFAULT '[]'",
    "storage_kind":"TEXT NOT NULL DEFAULT 'FULL'",
    "previous_snapshot_uid":"TEXT",
    "base_snapshot_uid":"TEXT",
    "delta_json":"TEXT NOT NULL DEFAULT '{}'",
}
FORENSIC_CONTEXT_TABLE = "forensic_event_contexts"
FORENSIC_CONTEXT_COLUMNS = {
    "context_id":"INTEGER PRIMARY KEY AUTOINCREMENT",
    "event_id":"INTEGER NOT NULL UNIQUE",
    "context_version":"INTEGER NOT NULL DEFAULT 1",
    "instrument":"TEXT NOT NULL",
    "event_timestamp":"TEXT NOT NULL",
    "lookback_minutes":"REAL NOT NULL",
    "lookback_mode":"TEXT NOT NULL",
    "context_start":"TEXT","context_end":"TEXT",
    "identity_json":"TEXT NOT NULL","immediate_context_json":"TEXT NOT NULL",
    "sequential_context_json":"TEXT NOT NULL","relationship_context_json":"TEXT NOT NULL",
    "multi_expiry_context_json":"TEXT NOT NULL","option_context_json":"TEXT NOT NULL",
    "event_evolution_json":"TEXT NOT NULL","matching_context_json":"TEXT NOT NULL",
    "raw_context_start_uid":"TEXT","raw_context_end_uid":"TEXT",
    "created_at":"TEXT NOT NULL","updated_at":"TEXT NOT NULL",
}

FORENSIC_STAGE_TABLE = "forensic_event_stages"
FORENSIC_STAGE_COLUMNS = {
    "stage_id":"INTEGER PRIMARY KEY AUTOINCREMENT",
    "event_id":"INTEGER NOT NULL",
    "stage":"INTEGER NOT NULL",
    "stage_label":"TEXT NOT NULL",
    "lookback_minutes":"REAL NOT NULL",
    "context_count":"INTEGER NOT NULL DEFAULT 0",
    "context_lookbacks_json":"TEXT NOT NULL DEFAULT '[]'",
    "stage_context_json":"TEXT NOT NULL",
    "created_at":"TEXT NOT NULL",
    "updated_at":"TEXT NOT NULL",
}

FORENSIC_MATCH_TABLE = "forensic_context_matches"
FORENSIC_MATCH_COLUMNS = {
    "match_id":"INTEGER PRIMARY KEY AUTOINCREMENT",
    "market_timestamp":"TEXT NOT NULL",
    "instrument":"TEXT NOT NULL",
    "historical_event_id":"INTEGER NOT NULL",
    "stage":"INTEGER NOT NULL",
    "lookback_minutes":"REAL NOT NULL",
    "similarity":"REAL NOT NULL",
    "matched_components_json":"TEXT NOT NULL",
    "created_at":"TEXT NOT NULL",
}

EVENT_FEATURE_COLUMNS = {
    "feature_mark_id":"INTEGER PRIMARY KEY AUTOINCREMENT",
    "event_id":"INTEGER NOT NULL",
    "snapshot_id":"INTEGER NOT NULL",
    "role":"TEXT NOT NULL",
    "sequence_index":"INTEGER",
    "feature_json":"TEXT NOT NULL",
    "created_at":"TEXT NOT NULL",
}

EVENT_COLUMNS = {
    "event_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
    "instrument": "TEXT NOT NULL",
    "mode": "TEXT",
    "event_type": "TEXT NOT NULL DEFAULT 'AUTO'",
    "horizon": "TEXT NOT NULL DEFAULT 'INTRADAY'",
    "entry_cutoff_minutes": "INTEGER",
    "entry_cutoff_timestamp": "TEXT",
    "expiry": "TEXT",
    "market_date": "TEXT NOT NULL",
    "move_start": "TEXT NOT NULL",
    "move_end": "TEXT NOT NULL",
    "start_price": "REAL",
    "end_price": "REAL",
    "direction": "TEXT",
    "low_after_start": "REAL",
    "low_after_start_time": "TEXT",
    "high_after_start": "REAL",
    "high_after_start_time": "TEXT",
    "directional_reference_price": "REAL",
    "directional_reference_time": "TEXT",
    "lookback_minutes": "INTEGER NOT NULL DEFAULT 10",
    "lookback_contexts_json": "TEXT",
    "lookback_mode": "TEXT NOT NULL DEFAULT 'TIME'",
    "lookback_start_snapshot_uid": "TEXT",
    "event_snapshot_uid": "TEXT",
    "event_start_snapshot_uid": "TEXT",
    "lookback_end_snapshot_uid": "TEXT",
    "lookback_snapshot_count": "INTEGER",
    "pre_start_pattern": "TEXT NOT NULL",
    "pre_end_pattern": "TEXT",
    "pre_start_trajectory": "TEXT",
    "pre_end_trajectory": "TEXT",
    "pattern_summary": "TEXT",
    "ce_best_return": "REAL",
    "ce_best_strike": "REAL",
    "pe_best_return": "REAL",
    "pe_best_strike": "REAL",
    "best_option_type": "TEXT",
    "best_option_strike": "REAL",
    "best_option_score": "REAL",
    "best_option_return": "REAL",
    "option_analysis_json": "TEXT",
    "reference_option": "TEXT",
    "event_source": "TEXT NOT NULL DEFAULT 'SPOT'",
    "underlying_instrument": "TEXT",
    "option_type": "TEXT",
    "option_strike": "REAL",
    "status": "TEXT NOT NULL DEFAULT 'ACTIVE'",
    "notes": "TEXT",
    "tags": "TEXT",
    "created_at": "TEXT NOT NULL",
    "updated_at": "TEXT NOT NULL",
}
EVENT_PATTERN_CONTEXT_TABLE = "event_pattern_contexts"
EVENT_PATTERN_RELATIONSHIP_TABLE = "event_pattern_relationships"
EVOLVING_PATTERN_TABLE = "evolving_pattern_memory"
EVOLVING_PATTERN_COLUMNS = {
    "memory_id":"INTEGER PRIMARY KEY AUTOINCREMENT",
    "instrument":"TEXT NOT NULL",
    "expiry":"TEXT NOT NULL",
    "lookback_minutes":"REAL NOT NULL",
    "representative_signature_json":"TEXT NOT NULL",
    "member_event_ids_json":"TEXT NOT NULL",
    "member_count":"INTEGER NOT NULL DEFAULT 0",
    "up_count":"INTEGER NOT NULL DEFAULT 0",
    "down_count":"INTEGER NOT NULL DEFAULT 0",
    "other_count":"INTEGER NOT NULL DEFAULT 0",
    "last_event_id":"INTEGER",
    "last_event_timestamp":"TEXT",
    "created_at":"TEXT NOT NULL",
    "updated_at":"TEXT NOT NULL",
}
EVENT_EXPIRY_RELATIONSHIP_TABLE = "event_expiry_pattern_relationships"
EVENT_PATTERN_CONTEXT_COLUMNS = {
    "context_id":"INTEGER PRIMARY KEY AUTOINCREMENT",
    "event_id":"INTEGER NOT NULL",
    "lookback_minutes":"INTEGER NOT NULL",
    "pattern_json":"TEXT NOT NULL",
    "data_coverage":"REAL",
    "created_at":"TEXT NOT NULL",
}
EVENT_PATTERN_RELATIONSHIP_COLUMNS = {
    "relationship_id":"INTEGER PRIMARY KEY AUTOINCREMENT",
    "event_id":"INTEGER NOT NULL",
    "lookback_minutes":"REAL NOT NULL",
    "context_start":"TEXT NOT NULL",
    "context_end":"TEXT NOT NULL",
    "behaviour_count":"INTEGER NOT NULL",
    "behaviour_ids_json":"TEXT NOT NULL",
    "behaviour_sequences_json":"TEXT NOT NULL",
    "relationship_signature_json":"TEXT NOT NULL",
    "signature_version":"TEXT NOT NULL DEFAULT 'QL-FOR-1.0'",
    "source_chain_ids_json":"TEXT NOT NULL",
    "created_at":"TEXT NOT NULL",
}
EVENT_EXPIRY_RELATIONSHIP_COLUMNS = {
    "relationship_id":"INTEGER PRIMARY KEY AUTOINCREMENT",
    "event_id":"INTEGER NOT NULL", "expiry":"TEXT NOT NULL",
    "lookback_minutes":"REAL NOT NULL", "context_start":"TEXT NOT NULL", "context_end":"TEXT NOT NULL",
    "behaviour_count":"INTEGER NOT NULL", "behaviour_ids_json":"TEXT NOT NULL",
    "behaviour_sequences_json":"TEXT NOT NULL", "relationship_signature_json":"TEXT NOT NULL",
    "signature_version":"TEXT NOT NULL DEFAULT 'QL-FOR-1.0'", "created_at":"TEXT NOT NULL",
}

EVENT_MATCH_TABLE = "event_historical_matches"
EVENT_MATCH_COLUMNS = {
    "match_id":"INTEGER PRIMARY KEY AUTOINCREMENT",
    "current_event_id":"INTEGER NOT NULL",
    "historical_event_id":"INTEGER NOT NULL",
    "match_score":"REAL NOT NULL",
    "sequence_similarity":"REAL",
    "propagation_similarity":"REAL",
    "correlation_similarity":"REAL",
    "direction_match":"INTEGER",
    "matched_reasons_json":"TEXT",
    "evidence_count":"INTEGER",
    "created_at":"TEXT NOT NULL",
}
EVENT_CORRELATION_TABLE = "event_correlations"
EVENT_CORRELATION_COLUMNS = {
    "correlation_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
    "event_id": "INTEGER NOT NULL",
    "market_timestamp": "TEXT NOT NULL",
    "underlying_price": "REAL",
    "option_type": "TEXT",
    "option_strike": "REAL",
    "option_ltp": "REAL",
    "option_oi": "REAL",
    "option_chg_oi": "REAL",
    "option_volume": "REAL",
    "option_iv": "REAL",
    "relative_seconds": "INTEGER",
    "correlation_json": "TEXT NOT NULL",
    "created_at": "TEXT NOT NULL",
}

EVENT_OBSERVATION_COLUMNS = {
    "observation_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
    "event_id": "INTEGER NOT NULL",
    "market_timestamp": "TEXT NOT NULL",
    "symbol": "TEXT NOT NULL",
    "expiry": "TEXT",
    "underlying_price": "REAL",
    "snapshot_uid": "TEXT",
    "relative_seconds": "INTEGER",
    "role": "TEXT",
    "created_at": "TEXT NOT NULL",
}

EVENT_OUTCOME_COLUMNS = {
    "outcome_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
    "event_id": "INTEGER NOT NULL",
    "instrument": "TEXT NOT NULL",
    "expiry": "TEXT",
    "option_type": "TEXT",
    "strike": "REAL",
    "evaluation_timestamp": "TEXT NOT NULL",
    "favorable_excursion": "REAL",
    "adverse_excursion": "REAL",
    "outcome_return": "REAL",
    "thesis_valid": "INTEGER",
    "outcome_label": "TEXT",
    "outcome_json": "TEXT NOT NULL",
    "created_at": "TEXT NOT NULL",
}

CANDIDATE_DISCOVERY_COLUMNS = {
    "candidate_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
    "source_event_id": "INTEGER NOT NULL",
    "evaluation_timestamp": "TEXT NOT NULL",
    "symbol": "TEXT NOT NULL",
    "expiry": "TEXT",
    "option_type": "TEXT",
    "strike": "REAL",
    "match_count": "INTEGER",
    "evidence_json": "TEXT NOT NULL",
    "status": "TEXT NOT NULL DEFAULT 'WATCH'",
    "created_at": "TEXT NOT NULL",
}

PATTERN_TEMPLATE_COLUMNS = {
    "template_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
    "source_event_id": "INTEGER NOT NULL",
    "template_name": "TEXT NOT NULL",
    "symbol": "TEXT NOT NULL",
    "event_source": "TEXT NOT NULL",
    "expiry": "TEXT",
    "option_type": "TEXT",
    "option_strike": "REAL",
    "template_json": "TEXT NOT NULL",
    "created_at": "TEXT NOT NULL",
    "active": "INTEGER NOT NULL DEFAULT 1",
}

PATTERN_MATCH_COLUMNS = {
    "match_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
    "template_id": "INTEGER NOT NULL",
    "matched_at": "TEXT NOT NULL",
    "symbol": "TEXT NOT NULL",
    "match_json": "TEXT NOT NULL",
    "ce_candidate": "TEXT",
    "pe_candidate": "TEXT",
    "evidence_level": "TEXT NOT NULL DEFAULT 'DAY1'",
    "historical_sample_count": "INTEGER NOT NULL DEFAULT 0",
    "created_at": "TEXT NOT NULL",
}

BUYER_CANDIDATE_COLUMNS = {
    "buyer_candidate_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
    "event_id": "INTEGER",
    "evaluated_at": "TEXT NOT NULL",
    "symbol": "TEXT NOT NULL",
    "direction": "TEXT",
    "option_type": "TEXT",
    "strike": "REAL",
    "expiry": "TEXT",
    "buyer_state": "TEXT NOT NULL DEFAULT 'WATCH'",
    "timing_state": "TEXT",
    "liquidity_state": "TEXT",
    "iv_state": "TEXT",
    "responsiveness_state": "TEXT",
    "evidence_level": "TEXT NOT NULL DEFAULT 'DAY1'",
    "historical_sample_count": "INTEGER NOT NULL DEFAULT 0",
    "invalidation_note": "TEXT",
    "evidence_json": "TEXT NOT NULL",
    "created_at": "TEXT NOT NULL",
}

ALERT_OUTCOME_COLUMNS = {
    "outcome_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
    "alert_id": "INTEGER",
    "event_id": "INTEGER",
    "recorded_at": "TEXT NOT NULL",
    "actual_move_start_time": "TEXT",
    "low_after_alert": "REAL",
    "high_after_alert": "REAL",
    "move_start_price": "REAL",
    "move_direction": "TEXT",
    "time_to_move_seconds": "INTEGER",
    "alert_to_move_start_seconds": "INTEGER",
    "entry_to_move_start_seconds": "INTEGER",
    "favorable_move_pct": "REAL",
    "adverse_move_pct": "REAL",
    "potential_move_pct": "REAL",
    "observed_range_pct": "REAL",
    "user_entry_time": "TEXT",
    "user_entry_price": "REAL",
    "user_sl_price": "REAL",
    "user_exit_time": "TEXT",
    "user_exit_price": "REAL",
    "close_price": "REAL",
    "close_time": "TEXT",
    "observation_end_time": "TEXT",
    "low_after_entry": "REAL",
    "low_after_entry_time": "TEXT",
    "high_after_entry": "REAL",
    "high_after_entry_time": "TEXT",
    "time_entry_to_low_seconds": "INTEGER",
    "time_entry_to_high_seconds": "INTEGER",
    "time_low_to_high_seconds": "INTEGER",
    "time_entry_to_exit_seconds": "INTEGER",
    "mae_points": "REAL",
    "mfe_points": "REAL",
    "mae_pct": "REAL",
    "mfe_pct": "REAL",
    "realized_pnl_points": "REAL",
    "realized_pnl_pct": "REAL",
    "risk_points_actual": "REAL",
    "r_multiple_actual": "REAL",
    "sl_hit": "INTEGER",
    "sl_hit_time": "TEXT",
    "sl_hit_then_favorable": "INTEGER",
    "direction_correct_after_entry": "INTEGER",
    "user_feedback_score": "REAL",
    "ce_observation": "TEXT",
    "pe_observation": "TEXT",
    "expiry": "TEXT",
    "notes": "TEXT",
    "user_label": "TEXT",
    "outcome_json": "TEXT NOT NULL",
    "created_at": "TEXT NOT NULL",
}

LEARNING_EVIDENCE_COLUMNS = {
    "evidence_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
    "source_type": "TEXT NOT NULL",
    "source_id": "INTEGER",
    "feature_name": "TEXT NOT NULL",
    "feature_value": "REAL",
    "sample_count": "INTEGER NOT NULL DEFAULT 0",
    "mean_value": "REAL",
    "median_value": "REAL",
    "min_value": "REAL",
    "max_value": "REAL",
    "updated_at": "TEXT NOT NULL",
}

ALERT_COLUMNS = {
    "alert_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
    "created_at": "TEXT NOT NULL",
    "instrument": "TEXT NOT NULL",
    "mode": "TEXT",
    "expiry": "TEXT",
    "market_timestamp": "TEXT",
    "lookback_start_timestamp": "TEXT",
    "current_snapshot_uid": "TEXT",
    "matched_event_snapshot_uids": "TEXT",
    "current_price": "REAL",
    "match_count": "INTEGER NOT NULL",
    "best_similarity": "REAL",
    "matched_event_ids": "TEXT",
    "matched_event_summaries_json": "TEXT",
    "recommended_side": "TEXT",
    "recommended_strike": "REAL",
    "ce_score": "REAL",
    "pe_score": "REAL",
    "reason": "TEXT",
    "trade_candidate_json": "TEXT",
    "historical_top_ce_json": "TEXT",
    "historical_top_pe_json": "TEXT",
    "directional_top3_json": "TEXT",
    "counter_direction_top3_json": "TEXT",
    "directional_side": "TEXT",
    "counter_direction_side": "TEXT",
    "live_top3_source": "TEXT",
    "live_top3_start_snapshot_uid": "TEXT",
    "live_top3_end_snapshot_uid": "TEXT",
    "alert_type": "TEXT NOT NULL DEFAULT 'SEQUENTIAL'",
    "immediate_similarity": "REAL",
    "sequential_similarity": "REAL",
    "confirmation_status": "TEXT",
    "status": "TEXT NOT NULL DEFAULT 'NEW'",
    "outcome": "TEXT",
    "liquidity_ok": "INTEGER",
    "liquidity_reason": "TEXT",
    "quoted_spread_pct": "REAL",
    "current_atm_iv": "REAL",
    "event_atm_iv": "REAL",
    "iv_regime_factor": "REAL",
    "horizon": "TEXT",
    "position_status": "TEXT NOT NULL DEFAULT 'NOT_OPEN'",
    "thesis_status": "TEXT NOT NULL DEFAULT 'NOT_STARTED'",
    "entry_timestamp": "TEXT",
    "exit_timestamp": "TEXT",
    "management_note": "TEXT",
    "matched_expiries": "TEXT",
    "expiry_match_scores": "TEXT",
    "forensic_confidence": "REAL",
    "forensic_confidence_label": "TEXT",
    "expiry_confirmation_status": "TEXT",
    "entry_price": "REAL",
    "stop_loss_price": "REAL",
    "sl_buffer_points": "REAL",
    "sl_buffer_pct": "REAL",
    "target_price": "REAL",
    "target_points": "REAL",
    "target_pct": "REAL",
    "risk_points": "REAL",
    "reward_points": "REAL",
    "risk_reward_ratio": "REAL",
    "entry_method": "TEXT",
    "sl_method": "TEXT",
    "target_method": "TEXT",
    "matched_context_count": "INTEGER",
    "matched_contexts_json": "TEXT",
    "stage": "INTEGER",
    "stage_reason": "TEXT",

    # Match provenance (which recognition engine fired, and at what score).
    # These are always set once, at the exact commit point that decided the
    # alert (_evaluate_stage for Forensic, Fix8LiveMatcher.build_alert_payload
    # for FIX8), from the same variable that gated the alert against its
    # threshold. Never recomputed afterward -- a stage-progression update
    # (evaluate_realtime_sequential/_full) may raise best_similarity to a
    # newer, higher Forensic observation, but forensic_match_pct/
    # forensic_threshold_pct always come from that same later call's own
    # decision, never derived independently of it. See AlertPopup /
    # _format_alert_for_telegram for the trader-facing rendering.
    #
    # match_engine: "FORENSIC" | "FIX8" | "FORENSIC + FIX8" -- the last of
    # these only ever set by _link_dual_engine_alerts, when both matchers
    # independently produced an alert for the same instrument/expiry on the
    # same live tick.
    "match_engine": "TEXT",
    # forensic_match_pct: the exact Forensic/context-matcher similarity
    # (0..1) that caused this alert -- always the same value as
    # best_similarity for a Forensic-origin alert, stored under its own
    # explicit name so it survives independently of whatever else touches
    # best_similarity, and so a FIX8-origin alert can carry a FIX8 score in
    # best_similarity while still exposing a cross-linked Forensic score here.
    "forensic_match_pct": "REAL",
    # forensic_threshold_pct: the threshold the Forensic matcher's score was
    # actually compared against to fire this alert (see DEFAULT_MATCH_THRESHOLD
    # / the `threshold` argument threaded through _evaluate_stage).
    "forensic_threshold_pct": "REAL",
    # fix8_match_pct: FIX8's own independently-computed chain score
    # (Fix8LiveMatcher/fix8_chain_engine -- state/transition/timing blend),
    # never substituted with the Forensic percentage.
    "fix8_match_pct": "REAL",
    # fix8_threshold_pct: the threshold FIX8's own score was compared
    # against (see DEFAULT_FIX8_THRESHOLD / Fix8LiveMatcher.evaluate's
    # `threshold` argument).
    "fix8_threshold_pct": "REAL",
    # Universal Replay System: NULL for every live/organic alert. Set to a
    # replay run's run_id only when the alert was produced while a
    # ForensicReplayEngine-free historical replay (see universal_replay.py)
    # was driving this exact same evaluate_realtime()/evaluate_realtime_fix8()
    # path against real historical snapshots. There is no separate replay
    # alert type, table, or commit function -- this column is the only
    # thing that distinguishes a replay-produced alert from a live one, and
    # it exists purely for traceability/cleanup, never to change enrichment,
    # filtering, or notification behaviour.
    "replay_run_id": "TEXT",

    # Live-alert lifecycle (see _signal_identity/_gate_realtime_signal below).
    # last_emitted_similarity: the best_similarity (0..1) of the last row
    # that actually produced a *new* alert/notification for this signal's
    # identity -- NOT the last observation. Only ever overwritten when a
    # new alert row is created (NEW/STRENGTHENED/WEAKENED), never on a
    # same-tier observation-only update.
    "last_emitted_similarity": "REAL",
    # signal_state: NEW | ACTIVE | STRENGTHENED | WEAKENED | SUPERSEDED |
    # COMPLETED | INVALIDATED. Tracks the evolving-signal lifecycle
    # independently of alert_type/stage (which track forensic stage
    # progression, untouched by this fix). SUPERSEDED marks a row whose
    # identity or similarity tier was overtaken by a newer alert row for
    # the same underlying setup -- it is this fix's own addition to the
    # COMPLETED/INVALIDATED terminal pair called out in the spec, kept
    # distinct so a superseded-by-newer-signal row is never confused with
    # an actual trade outcome (see position_status/thesis_status for that).
    "signal_state": "TEXT",
    # Feedback learning: the pre-calibration confidence, which learning mode
    # produced the final one, and a JSON audit of every adjustment applied.
    "raw_forensic_confidence": "REAL",
    "learning_mode": "TEXT",
    "learning_adjustment_json": "TEXT",

}


def _filter_alert_columns(data):
    """Return only the keys that are real ``quantlense_alerts`` columns.

    Several alert-assembly helpers (``_multi_expiry_live_stage``,
    ``enrich_alert_with_applied_learning``) intentionally return extra
    keys for callers/tests to inspect (e.g. ``matched_event_summaries``,
    ``best_matched_event_id``, ``learning_state``, ``applied_learning_metrics``)
    that were never added as real ``ALERT_COLUMNS``. Passing those straight
    into ``insert_record``/``update_record`` raises a raw sqlite
    "no such column" error and silently drops an otherwise-valid alert.
    Always filter through this immediately before writing to
    ``ALERTS_TABLE`` so a valid context match is never lost to a stray key.
    """
    return {k: v for k, v in (data or {}).items() if k in ALERT_COLUMNS}


def _safe_enrich_with_learning(engine, data, log):
    """Apply the applied-learning enrichment stage without risking the alert.

    ``enrich_alert_with_applied_learning()`` runs a second, independent
    enrichment pass (empirical SL/target/timing evidence) *after*
    ``_evaluate_stage()`` has already produced a valid alert dict --
    either a fully enriched one or its own CONTEXT_MATCH_ONLY fallback.
    That second pass calls ``apply_continuous_learning()`` (a DB read/
    aggregate step) unconditionally, with no gating, and previously had
    no try/except around it at any of its three call sites
    (``evaluate_realtime_immediate/sequential/full``). A failure there
    -- a DB error, malformed outcome row, anything -- propagated all the
    way out of ``evaluate_realtime_*`` uncaught, discarding the
    already-valid context-match alert entirely (never inserted, not even
    as a fallback) rather than just skipping the extra learning fields.
    Mirrors ``_evaluate_stage()``'s own principle: enrichment failure
    must never erase an alert that a genuine context match already earned.
    """
    try:
        return engine.enrich_alert_with_applied_learning(data)
    except Exception as exc:
        log.warning(
            "applied-learning enrichment failed for alert on %s/%s -- "
            "keeping the alert as matched, without learning-derived "
            "fields: %s",
            data.get("instrument"), data.get("expiry"), exc
        )
        return data


def _commit_canonical_alert(engine, data, log):
    """The one canonical alert decision/builder commit point.

    Every new realtime alert -- forensic (IMMEDIATE/SEQUENTIAL/FULL stages
    via ``_multi_expiry_live_stage``/``_evaluate_stage``) and FIX8 chain
    matches alike -- must pass through this single function to become a
    persisted ``quantlense_alerts`` row. Before this, FIX8 had its own,
    independent insert call site inside ``Fix8LiveMatcher.emit_live_alert``
    that skipped both the applied-learning enrichment pass and the
    column-filter safety net the forensic path already had -- a legacy/
    side-channel decision path writing into the same table via different
    logic. Now there is exactly one insert call site for new realtime
    alerts, used identically by both paths: enrich -> filter -> insert.
    """
    data = _safe_enrich_with_learning(engine, data, log)
    aid = engine.dbm.insert_record(EVENT_DB, ALERTS_TABLE, _filter_alert_columns(data))
    data["alert_id"] = aid
    return data


# --------------------------------------------------------------------------
# Live-alert identity / lifecycle (Developer Fix Spec items 1-6).
#
# Scope note: this section only changes *when a new alert row is created
# vs. an existing one updated in place* and the bookkeeping fields that
# decision depends on. It does not touch forensic matching, Top-3/strike
# scoring, stage calculation, or the early-detection threshold -- those
# stay exactly as evaluate_realtime_immediate/_sequential/_full and
# _multi_expiry_live_stage already compute them.
# --------------------------------------------------------------------------

SIGNAL_STATE_NEW = "NEW"
SIGNAL_STATE_ACTIVE = "ACTIVE"
SIGNAL_STATE_STRENGTHENED = "STRENGTHENED"
SIGNAL_STATE_WEAKENED = "WEAKENED"
SIGNAL_STATE_SUPERSEDED = "SUPERSEDED"
SIGNAL_STATE_COMPLETED = "COMPLETED"
SIGNAL_STATE_INVALIDATED = "INVALIDATED"

# Rows in these states are no longer "the active signal" for their
# identity -- a fresh observation with the same identity must not be
# folded into them; it starts (or finds) a different active row instead.
SIGNAL_TERMINAL_STATES = frozenset({
    SIGNAL_STATE_SUPERSEDED, SIGNAL_STATE_COMPLETED, SIGNAL_STATE_INVALIDATED,
})

# Percentage-point step for the bidirectional similarity-boundary rule
# (Fix Spec item 2). Kept as its own constant, not inlined, so the golden
# regression test and this logic can never silently drift apart.
SIMILARITY_BOUNDARY_STEP_PCT = 0.5


def _signal_identity(data):
    """The (instrument, expiry, direction, strike) identity tuple.

    Per the spec: a materially different recommendation -- symbol,
    expiry, direction, or recommended strike -- is a new actionable
    signal regardless of similarity. Dynamic fields (LTP, entry price,
    current_price, etc.) deliberately never factor in here.
    """
    strike = _num(data.get("recommended_strike"))
    return (
        str(data.get("instrument") or "").strip().upper(),
        str(data.get("expiry") or "").strip(),
        str(data.get("recommended_side") or "").strip().upper(),
        None if strike is None else round(strike, 2),
    )


def _similarity_pct(data):
    """``best_similarity`` (stored as a 0..1 fraction) as 0..100 points."""
    v = _num(data.get("best_similarity"))
    return 0.0 if v is None else round(v * 100.0, 6)


def _next_grid_boundary(value, step, direction, tol=1e-9):
    """Nearest fixed-grid multiple of ``step`` strictly above/below ``value``.

    The grid is anchored at 0 (..., 73.0, 73.5, 74.0, ...) -- NOT offset
    relative to ``value`` -- so the boundary above 73.3 is 73.5, and the
    boundary above 73.6 is 74.0 (the next grid line up), not "73.6 + step".
    ``direction`` is ``"up"`` or ``"down"``.
    """
    units = value / step
    if direction == "up":
        k = math.floor(units + tol) + 1
    else:
        k = math.ceil(units - tol) - 1
    return round(k * step, 6)


def _similarity_boundary_crossed(last_emitted_pct, new_pct,
                                  step=SIMILARITY_BOUNDARY_STEP_PCT):
    """Deterministic, bidirectional 0.5-point *grid* boundary-crossing check.

    This is NOT a fixed distance from the last emitted value
    (``abs(new - last_emitted) >= step``) -- it is boundary-crossing:
    after an alert is emitted at ``last_emitted_pct``, the next 0.5-point
    grid line above it and the next 0.5-point grid line below it become
    the triggers (e.g. emitted 73.3 -> boundaries 73.0/73.5; emitted 73.6
    -> boundaries 73.5/74.0). Observations up to and including a boundary
    stay in the same tier (not crossed); the first observation strictly
    beyond a boundary, in either direction, is a materially new signal.

    Example: emitted=73.3 -> 73.4 and 73.5 are not crossed (73.5 IS the
    boundary, not beyond it); 73.6 crosses it. Emitted then becomes 73.6
    -> 73.7/73.8/73.9/74.0 are not crossed; 74.1 crosses it. Downward is
    symmetric: emitted=73.6 -> 73.5 is the boundary (not crossed); 73.4
    crosses it.

    ``last_emitted_pct is None`` means there is no active signal yet, so
    any value is a new emission.
    """
    if last_emitted_pct is None:
        return True
    last_r = round(last_emitted_pct, 6)
    new_r = round(new_pct, 6)
    upper = _next_grid_boundary(last_r, step, "up")
    lower = _next_grid_boundary(last_r, step, "down")
    tol = 1e-9
    return new_r > upper + tol or new_r < lower - tol


def _recent_alert_rows(engine, instrument, limit=200):
    if not instrument:
        return []
    return engine.dbm.get_records(
        EVENT_DB, ALERTS_TABLE, where={"instrument": instrument},
        order_by="alert_id", ascending=False, limit=limit,
    )


# Repeat-alert guard. The 0.5-point boundary rule alone makes a setup whose similarity hovers on a
# grid line (73.4 <-> 73.6 <-> 73.4 ...) mint a brand-new alert -- popup and sound -- on EVERY tick.
# Inside this quiet window, a boundary crossing of the SAME signal only creates a new alert when the
# similarity has moved at least QUIET_MIN_MOVE_PTS from the last alert; smaller wobbles just update
# the existing row in place (like any same-tier observation). Set SAME_SIGNAL_QUIET_MIN = 0 to
# restore the original behaviour. Matching, scoring and thresholds are untouched.
SAME_SIGNAL_QUIET_MIN = 15
QUIET_MIN_MOVE_PTS = 2.0


# Re-arm: a signal whose match DISAPPEARED and later CAME BACK is a fresh signal, not a continuation. An
# active alert row is updated in place on every tick the match holds, so its market_timestamp is the last
# tick the match was alive. If the new observation arrives REARM_GAP_MIN or more after that, the match had
# gone away (e.g. 10:00 signal, nothing, then 10:17 signal on the same strike): raise a NEW alert so it can
# be rated on its own and gets its own entry window. A match that simply stays alive keeps updating one row.
REARM_GAP_MIN = 5


def _rearmed(active, data, last_seen=None):
    """True when the match really went away and came back. ``last_seen`` = the last market time the matcher produced
    this identity AT ALL (even on ticks the fingerprint gate held back); without it, the alert row's own last update
    is used, which wrongly looks like a gap when the gate blocked a few ticks in between."""
    if REARM_GAP_MIN <= 0:
        return False
    last = last_seen if last_seen is not None else _timestamp(active.get("market_timestamp"))
    now = _timestamp(data.get("market_timestamp"))
    if last is None or now is None:
        return False
    return (now - last).total_seconds() / 60.0 >= REARM_GAP_MIN


def _repeat_suppressed(active, last_emitted_pct, new_pct, now=None):
    if SAME_SIGNAL_QUIET_MIN <= 0 or last_emitted_pct is None:
        return False
    try:
        created = datetime.strptime(str(active.get("created_at") or "")[:19], "%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError):
        return False                      # unknown emission time: keep the original rule
    age_min = ((now or datetime.now()) - created).total_seconds() / 60.0
    if age_min < 0 or age_min >= SAME_SIGNAL_QUIET_MIN:
        return False
    return abs(new_pct - last_emitted_pct) < QUIET_MIN_MOVE_PTS


def _find_revivable_signal(rows, identity, now=None):
    """The same signal that a strike change superseded a moment ago (A -> B -> A). Within the quiet window it is
    revived in place instead of being re-announced as a brand-new alert with another popup and sound."""
    if SAME_SIGNAL_QUIET_MIN <= 0:
        return None
    for row in rows:
        if str(row.get("alert_type") or "") == "FINGERPRINT" or _signal_identity(row) != identity:
            continue
        if str(row.get("signal_state") or "") != SIGNAL_STATE_SUPERSEDED:
            return None                       # newest row for this identity is not a flip-flop victim
        try:
            created = datetime.strptime(str(row.get("created_at") or "")[:19], "%Y-%m-%d %H:%M:%S")
        except (TypeError, ValueError):
            return None
        age = ((now or datetime.now()) - created).total_seconds() / 60.0
        return row if 0 <= age < SAME_SIGNAL_QUIET_MIN else None
    return None


def _update_signal_in_place(engine, active, data):
    updates = {
        "match_count": data.get("match_count"), "best_similarity": data.get("best_similarity"),
        "match_engine": "FORENSIC + FIX8" if "FIX8" in str(active.get("match_engine") or "") else "FORENSIC",
        "forensic_match_pct": data.get("forensic_match_pct"), "forensic_threshold_pct": data.get("forensic_threshold_pct"),
        "matched_event_ids": data.get("matched_event_ids"), "matched_event_summaries_json": data.get("matched_event_summaries_json"),
        "current_price": data.get("current_price"), "current_snapshot_uid": data.get("current_snapshot_uid"),
        "market_timestamp": data.get("market_timestamp"), "reason": data.get("reason"),
        "matched_expiries": data.get("matched_expiries"), "expiry_match_scores": data.get("expiry_match_scores"),
        "forensic_confidence": data.get("forensic_confidence"), "forensic_confidence_label": data.get("forensic_confidence_label"),
        "expiry_confirmation_status": data.get("expiry_confirmation_status"), "signal_state": SIGNAL_STATE_ACTIVE,
    }
    updates = {k: v for k, v in updates.items() if k in ALERT_COLUMNS}
    engine.dbm.update_record(EVENT_DB, ALERTS_TABLE, updates, {"alert_id": int(active["alert_id"])})
    merged = dict(active)
    merged.update(updates)
    merged["alert_id"] = int(active["alert_id"])
    return merged


def _find_active_signal(rows, identity):
    """Return the current active (non-terminal) alert row for ``identity``.

    ``rows`` is the caller's already-fetched, most-recent-first list for
    this instrument (see ``_recent_alert_rows``). Filters in Python by
    exact identity match -- avoids float-equality surprises on
    ``recommended_strike`` from a raw SQL WHERE.
    """
    for row in rows:
        if str(row.get("alert_type") or "") == "FINGERPRINT":
            continue        # fingerprint alerts are a separate source, never the forensic active signal
        if _signal_identity(row) != identity:
            continue
        if str(row.get("signal_state") or "") in SIGNAL_TERMINAL_STATES:
            # Most recent row for this identity is already terminal --
            # there is no active signal to fold into; a new one starts.
            return None
        return row
    return None


def _find_stale_same_direction_signals(rows, identity):
    """Active rows sharing (instrument, expiry, direction) but a
    *different* strike than ``identity`` -- the ones a strike change
    should supersede (Fix Spec item 2: "the previous signal should no
    longer be treated as the current active signal"). Deliberately
    scoped to the same direction only, so an independent CE and PE
    signal on the same instrument/expiry can stay active side by side.
    """
    instrument, expiry, side, strike = identity
    out, seen_ids = [], set()
    for row in rows:
        if str(row.get("alert_type") or "") == "FINGERPRINT":
            continue
        row_identity = _signal_identity(row)
        if row_identity[:3] != (instrument, expiry, side) or row_identity[3] == strike:
            continue
        if str(row.get("signal_state") or "") in SIGNAL_TERMINAL_STATES:
            continue
        aid = row.get("alert_id")
        if aid is None or aid in seen_ids:
            continue
        seen_ids.add(aid)
        out.append(row)
    return out


# --- Call/put agreement verification (runs before an alert is created) -----
# A match against a recorded Event proposes a direction; this check asks the
# LIVE chain whether BOTH sides actually agree with it before alerting.
#   mode "BLOCK": clear contradictions are suppressed (default)
#   mode "WARN" : never suppressed, verdict is appended to the alert reason
#   mode "OFF"  : check disabled
SIDE_VERIFY_MODE = "BLOCK"
# Learn from blasts: when ON, finished alerts are auto-rated from the blast
# rule (premium >= multiple x entry without retracing -> CORRECT, otherwise
# WRONG) as AUTO_OUTCOME feedback, so event trust follows real blasts.
BLAST_LEARNING = "ON"
SIDE_VERIFY_WINDOW_MINUTES = 5
SIDE_VERIFY_BAND_STEPS = 3          # ATM +/- 3 strikes
SIDE_VERIFY_SPOT_TOL_PCT = 0.03     # underlying drift against the signal tolerated
SIDE_VERIFY_DECAY_TOL_PCT = 1.0     # directional premium decay tolerated
SIDE_VERIFY_MIN_PASS = 3            # of 4 market checks for CONFIRMED


def _verify_side_agreement(engine, data):
    """Judge whether the live call AND put side support ``data``'s signal.

    Market checks over the last few minutes, near the money:
      price     underlying is not moving against the signal
      lead      directional-side premium outperforms the counter-side premium
      no_decay  directional premium is not bleeding
      oi_flow   writer flow agrees (bearish: calls added vs puts; bullish: reverse)
    Execution check: the recommended strike has a real, tight quote.

    Verdicts: CONFIRMED, MIXED (allowed, flagged), CONTRADICTED (price AND
    premium lead both against the signal) or UNTRADABLE (blocked in BLOCK
    mode), SKIPPED (not enough data -> never blocks).
    """
    side = str(data.get("recommended_side") or "").upper()
    inst = data.get("instrument"); expiry = data.get("expiry")
    out = {"verdict": "SKIPPED", "checks": {}, "detail": "", "passed": 0, "total": 0}
    if side not in ("CE", "PE") or not inst or not expiry:
        return out
    try:
        hs = engine.raw.get_snapshots_for_expiry(inst, expiry, ascending=True)
        uid = data.get("current_snapshot_uid")
        end_i = len(hs) - 1
        if uid is not None:
            for i, h in enumerate(hs):
                if h.get("snapshot_uid") == uid:
                    end_i = i; break
        if end_i < 1:
            return out
        last = hs[end_i]
        t_last = _timestamp(last.get("market_timestamp_sort") or last.get("market_timestamp"))
        first = hs[end_i - 1]
        if t_last:
            lo = t_last - timedelta(minutes=SIDE_VERIFY_WINDOW_MINUTES)
            for h in hs[:end_i]:
                th = _timestamp(h.get("market_timestamp_sort") or h.get("market_timestamp"))
                if th and th >= lo:
                    first = h; break
        r1 = engine.raw.get_strikes_for_snapshot(inst, first["snapshot_id"])
        r2 = engine.raw.get_strikes_for_snapshot(inst, last["snapshot_id"])
        u0 = _num(first.get("underlying_value")); u1 = _num(last.get("underlying_value"))
        step = _strike_step(r2)
        if not r1 or not r2 or u0 in (None, 0) or u1 is None or not step:
            return out
        band = SIDE_VERIFY_BAND_STEPS * step + 1e-9
        atm = min((_num(r.get("strike")) for r in r2 if _num(r.get("strike")) is not None),
                  key=lambda k: abs(k - u1))
        m1 = {_num(r.get("strike")): r for r in r1 if _num(r.get("strike")) is not None}
        dirn = 1 if side == "CE" else -1
        ctr = "pe" if side == "CE" else "ce"; dr = side.lower()

        def prem_chg(pref):
            a = b = 0.0
            for r in r2:
                k = _num(r.get("strike"))
                if k is None or abs(k - atm) > band or k not in m1:
                    continue
                x0 = _num(m1[k].get(f"{pref}_ltp")); x1 = _num(r.get(f"{pref}_ltp"))
                if x0 and x0 > 0 and x1 is not None and x1 > 0:
                    a += x0; b += x1
            return None if a <= 0 else (b / a - 1.0) * 100.0

        def oi_chg(pref):
            tot = 0.0; seen = False
            for r in r2:
                k = _num(r.get("strike"))
                if k is None or abs(k - atm) > band or k not in m1:
                    continue
                o0 = _num(m1[k].get(f"{pref}_oi")); o1 = _num(r.get(f"{pref}_oi"))
                if o0 is not None and o1 is not None:
                    tot += o1 - o0; seen = True
            return tot if seen else None

        spot_pct = (u1 / u0 - 1.0) * 100.0
        signed_spot = spot_pct * dirn
        d_chg, c_chg = prem_chg(dr), prem_chg(ctr)
        d_oi, c_oi = oi_chg(dr), oi_chg(ctr)
        checks = {"price": signed_spot >= -SIDE_VERIFY_SPOT_TOL_PCT}
        if d_chg is not None and c_chg is not None:
            checks["lead"] = d_chg - c_chg > 0
        if d_chg is not None:
            checks["no_decay"] = d_chg >= -SIDE_VERIFY_DECAY_TOL_PCT
        if d_oi is not None and c_oi is not None:
            # Bearish: call writers adding more than put writers (c_oi>d_oi where
            # directional side is PE). Bullish: put writers adding more than call.
            checks["oi_flow"] = (c_oi - d_oi) > 0
        out["checks"] = checks
        out["passed"] = sum(1 for v in checks.values() if v)
        out["total"] = len(checks)
        out["detail"] = (
            f"spot {spot_pct:+.2f}%"
            + (f", {side} prem {d_chg:+.1f}% vs {ctr.upper()} {c_chg:+.1f}%"
               if d_chg is not None and c_chg is not None else "")
        )
        # Execution: recommended strike must have a real, tight quote.
        ex_ok = None
        rs = _num(data.get("recommended_strike"))
        if rs is not None:
            row = next((r for r in r2 if _num(r.get("strike")) == rs), None)
            if row is not None:
                bid = _num(row.get(f"{dr}_bid")); ask = _num(row.get(f"{dr}_ask"))
                ltp = _num(row.get(f"{dr}_ltp"))
                if bid and ask and ltp and ask >= bid > 0:
                    ex_ok = ((ask - bid) / ltp * 100.0) <= DEFAULT_MAX_SPREAD_PCT   # cap is in percent
                else:
                    ex_ok = False
        if ex_ok is not None:
            out["execution"] = ex_ok
        if "price" in checks and "lead" in checks and not checks["price"] and not checks["lead"]:
            out["verdict"] = "CONTRADICTED"
        elif ex_ok is False:
            out["verdict"] = "UNTRADABLE"
        elif out["total"] >= 2 and out["passed"] >= min(SIDE_VERIFY_MIN_PASS, out["total"]):
            out["verdict"] = "CONFIRMED"
        elif out["total"] >= 2:
            out["verdict"] = "MIXED"
    except Exception as exc:  # verification must never break alerting
        _log.warning("side verification skipped: %s", exc)
        out["verdict"] = "SKIPPED"
    return out


FP_GATE_SKIP_KEYS = ("signal_state",)       # decided after the gate, so it cannot be judged by it
FP_HELD_MAX = 300
FP_HELD_QUIET_MIN = 30


def _fp_held_path():
    import fingerprint_learning as fl
    return fl.default_path().with_name("held_back.json")


def _fp_load_cached(engine):
    """The saved fingerprint, re-read only when the file changed."""
    import fingerprint_learning as fl
    path = fl.default_path()
    try:
        mt = path.stat().st_mtime
    except OSError:
        return None
    c = engine.__dict__.get("_fp_gate_cache")
    if c is None or c[0] != (str(path), mt):
        c = ((str(path), mt), fl.load(str(path)))
        engine._fp_gate_cache = c
    return c[1]


def fingerprint_gate_check(side_fp, data):
    """-> (passes, info). The learned rule for ONE side: every core good clue present, no red flag present.

    Clues about things this alert does not carry at all (unknown key) are not counted as missing - only a
    key that IS known with a different value is. A side with no core clues is gated by its red flags only."""
    import fingerprint_learning as fl
    toks = {t for t in fl.extract_features(dict(data))
            if t.split("=", 1)[0] not in FP_GATE_SKIP_KEYS}
    known = {t.split("=", 1)[0] for t in toks}
    ev = fl.evaluate(side_fp, toks)
    missing = [t for t in ev["core_missing"] if t.split("=", 1)[0] in known and t.split("=", 1)[0] not in FP_GATE_SKIP_KEYS]
    flags = [t for t in ev["red_flags"]]
    passes = not missing and not flags
    return passes, {"core_total": ev["core_total"], "missing": missing, "red_flags": flags}


def _fingerprint_gate_passes(engine, data, log):
    """All good-trade common clues present and no bad-trade clue, for every Forensic / FIX8 alert.

    Only for a side whose fingerprint is READY (proven on unseen trades); otherwise alerts pass unchanged.
    A blocked alert is not raised; it is logged to held_back.json with the reason so it can be reviewed."""
    if not getattr(engine, "fingerprint_gate", True):
        return True
    if str(data.get("alert_type") or "").upper() == "FINGERPRINT":
        return True
    try:
        import fingerprint_learning as fl
        fp = _fp_load_cached(engine)
        side = fl.normalize_side(data.get("recommended_side"))
        side_fp = ((fp or {}).get("sides") or {}).get(side) if side else None
        if not side_fp or side_fp.get("status") != "READY":
            return True
        ok, info = fingerprint_gate_check(side_fp, data)
        if ok:
            return True
        _log_held_back(engine, data, info, side)
        log.info("alert held back by fingerprint (%s %s %s): missing %s; red flags %s", data.get("instrument"),
                 side, data.get("recommended_strike"), info["missing"], info["red_flags"])
        return False
    except Exception:
        log.warning("fingerprint gate error; letting the alert through", exc_info=True)
        return True


def _log_held_back(engine, data, info, side):
    import json, os
    path = _fp_held_path()
    try:
        rows = json.loads(path.read_text(encoding="utf-8")) if path.exists() else []
    except (OSError, ValueError):
        rows = []
    now = datetime.now()
    key = [str(data.get("instrument")), str(data.get("expiry")), side, _num(data.get("recommended_strike")),
           sorted(info["missing"]), sorted(info["red_flags"])]
    for r in rows:
        if r.get("key") == key:
            try:
                last = datetime.strptime(r["last_seen"], "%Y-%m-%d %H:%M:%S")
            except (KeyError, ValueError):
                last = None
            if last is not None and (now - last).total_seconds() < FP_HELD_QUIET_MIN * 60:
                r["last_seen"] = now.strftime("%Y-%m-%d %H:%M:%S")
                r["seen"] = int(r.get("seen", 1)) + 1
                r["similarity"] = data.get("best_similarity")
                break
    else:
        rows.append({"key": key, "first_seen": now.strftime("%Y-%m-%d %H:%M:%S"), "last_seen": now.strftime("%Y-%m-%d %H:%M:%S"),
                     "seen": 1, "instrument": data.get("instrument"), "expiry": data.get("expiry"), "side": side,
                     "strike": _num(data.get("recommended_strike")), "similarity": data.get("best_similarity"),
                     "source": data.get("match_engine") or data.get("alert_type"),
                     "missing": info["missing"], "red_flags": info["red_flags"]})
    rows = rows[-FP_HELD_MAX:]
    try:
        os.makedirs(os.path.dirname(str(path)), exist_ok=True)
        tmp = str(path) + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(rows, fh)
        os.replace(tmp, str(path))
    except OSError:
        pass


def _gate_realtime_signal(engine, data, log):
    """Decide NEW vs UPDATE for one live observation, per the fix spec:

        observation -> identity -> find active signal with same identity
            none        -> CREATE NEW                         (NEW, popup)
            found, same similarity tier  -> UPDATE, no popup   (ACTIVE)
            found, 0.5-point boundary crossed -> CREATE NEW    (popup)

    "CREATE NEW" always means a fresh ``alert_id`` via
    ``_commit_canonical_alert`` -- the existing alert_id-watermark
    notifier in app.py already pops for any new alert_id and stays
    silent for an in-place UPDATE, so no separate popup flag is needed;
    the backend's row-creation decision *is* the notification decision.
    Any previous active row for the same identity is marked SUPERSEDED
    so it stops being "the" active signal once a newer one exists.
    """
    mode = str(getattr(engine, "side_verify_mode", SIDE_VERIFY_MODE) or "OFF").upper()
    if mode != "OFF":
        ver = _verify_side_agreement(engine, data)
        engine.last_side_verification = ver
        if ver["verdict"] != "SKIPPED":
            tag = f"Side check: {ver['verdict']} {ver['passed']}/{ver['total']} ({ver['detail']})"
            if mode == "BLOCK" and ver["verdict"] in ("CONTRADICTED", "UNTRADABLE"):
                log.info("alert suppressed (%s %s %s): %s", data.get("instrument"),
                         data.get("recommended_side"), data.get("recommended_strike"), tag)
                return None
            data["reason"] = (str(data.get("reason") or "").rstrip() + " | " + tag).lstrip(" |")
    identity = _signal_identity(data)
    # Remember when the matcher last produced this signal, even if the fingerprint gate holds this tick back:
    # "the match went away and came back" (re-arm) must be judged on that, not on the last alert-row update.
    seen = engine.__dict__.setdefault("_obs_last", {})
    last_seen = seen.get(identity)
    now_ts = _timestamp(data.get("market_timestamp"))
    if now_ts is not None:
        seen[identity] = now_ts
        if len(seen) > 2000:
            for k in sorted(seen, key=seen.get)[:1000]:
                seen.pop(k, None)
    if not _fingerprint_gate_passes(engine, data, log):
        return None
    new_pct = _similarity_pct(data)
    rows = _recent_alert_rows(engine, identity[0])
    active = _find_active_signal(rows, identity)

    if active is None:
        revived = _find_revivable_signal(rows, identity)
        if revived is not None and not _rearmed(revived, data, last_seen):
            for stale in _find_stale_same_direction_signals(rows, identity):
                engine.dbm.update_record(EVENT_DB, ALERTS_TABLE, {"signal_state": SIGNAL_STATE_SUPERSEDED},
                                         {"alert_id": int(stale["alert_id"])})
            return _update_signal_in_place(engine, revived, data)
        # No active signal at this exact identity. If the direction
        # (instrument/expiry/side) already had a *different* strike as its
        # active signal, that recommendation just changed -- supersede it
        # so it stops being treated as current (item 2), while leaving any
        # independent opposite-direction signal untouched.
        for stale in _find_stale_same_direction_signals(rows, identity):
            engine.dbm.update_record(
                EVENT_DB, ALERTS_TABLE, {"signal_state": SIGNAL_STATE_SUPERSEDED},
                {"alert_id": int(stale["alert_id"])},
            )
        data["signal_state"] = SIGNAL_STATE_NEW
        data["last_emitted_similarity"] = new_pct / 100.0
        return _commit_canonical_alert(engine, data, log)

    last_emitted_pct = _num(active.get("last_emitted_similarity"))
    last_emitted_pct = None if last_emitted_pct is None else last_emitted_pct * 100.0

    _rearm = _rearmed(active, data, last_seen)
    if not _rearm and (not _similarity_boundary_crossed(last_emitted_pct, new_pct)
                       or _repeat_suppressed(active, last_emitted_pct, new_pct)):
        # Same tier: this is an observation on the existing active signal,
        # not a materially new actionable one. Store/update only -- no new
        # alert_id, so the existing notifier stays silent for it.
        updates = {
            "match_count": data.get("match_count"),
            "best_similarity": data.get("best_similarity"),
            # Kept in lockstep with best_similarity above -- same source
            # (this stage's own `data`), same update cadence, so the two
            # never drift apart. match_engine is preserved rather than
            # reset, exactly like the stage-progression updates above.
            "match_engine": "FORENSIC + FIX8" if "FIX8" in str(active.get("match_engine") or "") else "FORENSIC",
            "forensic_match_pct": data.get("forensic_match_pct"),
            "forensic_threshold_pct": data.get("forensic_threshold_pct"),
            "matched_event_ids": data.get("matched_event_ids"),
            "matched_event_summaries_json": data.get("matched_event_summaries_json"),
            "current_price": data.get("current_price"),
            "current_snapshot_uid": data.get("current_snapshot_uid"),
            "market_timestamp": data.get("market_timestamp"),
            "reason": data.get("reason"),
            "matched_expiries": data.get("matched_expiries"),
            "expiry_match_scores": data.get("expiry_match_scores"),
            "forensic_confidence": data.get("forensic_confidence"),
            "forensic_confidence_label": data.get("forensic_confidence_label"),
            "expiry_confirmation_status": data.get("expiry_confirmation_status"),
            "signal_state": SIGNAL_STATE_ACTIVE,
            # last_emitted_similarity is deliberately NOT touched here.
        }
        updates = {k: v for k, v in updates.items() if k in ALERT_COLUMNS}
        engine.dbm.update_record(EVENT_DB, ALERTS_TABLE, updates,
                                  {"alert_id": int(active["alert_id"])})
        merged = dict(active)
        merged.update(updates)
        merged["alert_id"] = int(active["alert_id"])
        return merged

    # Boundary crossed: a materially new actionable signal. Supersede the
    # previous active row for this identity and commit a fresh alert.
    engine.dbm.update_record(
        EVENT_DB, ALERTS_TABLE, {"signal_state": SIGNAL_STATE_SUPERSEDED},
        {"alert_id": int(active["alert_id"])},
    )
    data["signal_state"] = SIGNAL_STATE_NEW if _rearm else (
        SIGNAL_STATE_STRENGTHENED if last_emitted_pct is not None and new_pct >= last_emitted_pct
        else SIGNAL_STATE_WEAKENED
    )
    data["last_emitted_similarity"] = new_pct / 100.0
    return _commit_canonical_alert(engine, data, log)


POSITION_COLUMNS = {
    "position_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
    "alert_id": "INTEGER NOT NULL",
    "event_id": "INTEGER",
    "instrument": "TEXT NOT NULL",
    "side": "TEXT",
    "strike": "REAL",
    "horizon": "TEXT NOT NULL",
    "opened_at": "TEXT NOT NULL",
    "entry_price": "REAL",
    "status": "TEXT NOT NULL DEFAULT 'OPEN'",
    "thesis_status": "TEXT NOT NULL DEFAULT 'VALID'",
    "last_checked_at": "TEXT",
    "last_check_reason": "TEXT",
    "invalidation_reason": "TEXT",
    "closed_at": "TEXT",
    "exit_price": "REAL",
    "outcome": "TEXT NOT NULL DEFAULT 'UNSCORED'",
    "created_at": "TEXT NOT NULL",
    "updated_at": "TEXT NOT NULL",
}


BASE_FIELDS = ("oi","chg_oi","volume","iv","ltp","bid","ask","bid_qty","ask_qty")
DEFAULT_RELATIVE_STRIKE_RADIUS = None  # full stored chain

DEFAULT_LOOKBACK_MINUTES = 15

DEFAULT_RESAMPLE_POINTS = 12

# Feature keys present on each per-strike transition change dict (see the
# `row["changes"][key] = {...}` construction below). Used by _dominant_behaviour
# to rank which features moved the most across a transition sequence.
METRICS = ("ltp_pct", "oi_pct", "volume_pct", "iv_pct", "spread_pct", "book_imbalance")
DEFAULT_MATCH_THRESHOLD = 0.72

# Adaptive sequential-pattern resolution ---------------------------------
# Resample bin count now scales with the Event's own lookback_minutes
# instead of a single fixed constant. This keeps sequential-pattern
# coverage (see find_matches' SEQUENTIAL threshold) reachable across a
# wide range of intraday/BTST/swing lookback lengths and snapshot
# cadences, instead of forcing every event onto the same fixed grid.
#
# Formula: bins = clamp(round(lookback_minutes / RESAMPLE_MINUTES_PER_BIN),
#                        MIN_RESAMPLE_POINTS, MAX_RESAMPLE_POINTS)
#
# RESAMPLE_MINUTES_PER_BIN=3 is calibrated against a worst-case ~3-minute
# snapshot delay: a bin roughly this wide stays fillable even during a
# slow stretch of fetches, while still giving multiple distinct temporal
# positions across a short intraday window.
MIN_RESAMPLE_POINTS = 4
MAX_RESAMPLE_POINTS = 12
RESAMPLE_MINUTES_PER_BIN = 3.0


def bins_for_lookback(lookback_minutes, minutes_per_bin=RESAMPLE_MINUTES_PER_BIN,
                       min_points=MIN_RESAMPLE_POINTS, max_points=MAX_RESAMPLE_POINTS):
    """Return the resample bin count for a given lookback window.

    Deterministic function of lookback_minutes alone (not of event_type/tag
    and not of how many raw snapshots happen to exist) -- so any two patterns
    built at the same lookback_minutes always land on the same bin count and
    stay directly comparable via find_matches()/_current_pattern(), which
    already rebuilds the live pattern at each historical context's own
    lookback_minutes before scoring.
    """
    try:
        lb = float(lookback_minutes)
    except (TypeError, ValueError):
        lb = float(DEFAULT_LOOKBACK_MINUTES)
    if lb <= 0:
        lb = float(DEFAULT_LOOKBACK_MINUTES)
    raw = round(lb / float(minutes_per_bin))
    return int(max(min_points, min(max_points, raw)))


def bins_for_snapshot_count(snapshot_count, snapshots_per_bin=3.0,
                            min_points=MIN_RESAMPLE_POINTS, max_points=MAX_RESAMPLE_POINTS):
    """Return adaptive sequence bins for an explicit snapshot-range lookback."""
    try:
        n=float(snapshot_count)
    except (TypeError,ValueError):
        n=0.0
    if n<=0: return min_points
    raw=round(n/float(snapshots_per_bin))
    return int(max(min_points,min(max_points,raw)))


def _num(v):
    try:
        x=float(v)
        return None if math.isnan(x) else x
    except (TypeError, ValueError):
        return None


def _pct(a, b):
    a,b=_num(a),_num(b)
    if a is None or b is None or abs(b)<1e-12:
        return 0.0
    return max(-100.0, min(100.0, (a-b)/abs(b)*100.0))


def _timestamp(text):
    if not text: return None
    text=str(text).strip()
    for fmt in ("%Y-%m-%d %H:%M:%S","%d-%b-%Y %H:%M:%S","%d-%b-%Y %H:%M"):
        try: return datetime.strptime(text,fmt)
        except ValueError: pass
    try: return datetime.fromisoformat(text)
    except ValueError: return None


def _safe_json(obj):
    # Local import makes JSON serialization robust in frozen/embedded builds
    # where module globals can be reloaded or partially initialized.
    import json as _json
    return _json.dumps(obj, separators=(",",":"), default=str)


def _safe_json_loads(value, default=None):
    """Best-effort JSON decoding used by event processing paths.

    A malformed/missing JSON field must never turn a recorded event into a
    NameError/secondary exception.  Keep the fallback explicit and auditable.
    """
    import json as _json
    if default is None:
        default = {}
    try:
        if isinstance(value, str):
            return _json.loads(value or "")
        return value if value is not None else default
    except (TypeError, ValueError, _json.JSONDecodeError):
        return default


def _sum(rows, key):
    vals=[_num(r.get(key)) for r in rows]
    vals=[v for v in vals if v is not None]
    return sum(vals) if vals else None


def _atm_row(strikes, underlying):
    u=_num(underlying)
    if not strikes: return None
    valid=[r for r in strikes if _num(r.get("strike")) is not None]
    if not valid: return None
    if u is None:
        return valid[len(valid)//2]
    return min(valid,key=lambda r:abs(_num(r["strike"])-u))


def _zscore(value, values):
    x=_num(value)
    vals=[_num(v) for v in values if _num(v) is not None]
    if x is None or len(vals)<2:
        return 0.0
    mean=sum(vals)/len(vals)
    sd=math.sqrt(sum((v-mean)**2 for v in vals)/len(vals))
    return (x-mean)/sd if sd>1e-12 else 0.0


def _strike_step(rows):
    strikes=sorted({_num(r.get("strike")) for r in rows if _num(r.get("strike")) is not None})
    diffs=[strikes[i+1]-strikes[i] for i in range(len(strikes)-1) if strikes[i+1]>strikes[i]]
    return min(diffs) if diffs else None


# Deadband, as a fraction of one strike step, added on top of the natural
# half-step midpoint before the live ATM anchor is allowed to move to a
# different strike. See _resolve_atm_anchor.
ATM_ANCHOR_DEADBAND_FRACTION = 0.15


def _resolve_atm_anchor(prev_anchor, spot, step):
    """Hysteresis-stabilized ATM anchor strike for live strike selection.

    Root cause this fixes: the live recommended-strike computation used to
    key off the raw, continuously-moving spot price on every single poll
    (``current_atm`` = ``underlying_value``, unrounded). Whenever spot
    happened to be hovering near the midpoint between two adjacent real
    strikes, ordinary tick-to-tick price noise was enough to flip which
    real strike counted as "ATM offset 0" from one poll to the next --
    with no change at all in the matched pattern, direction, or
    similarity. Because ``_signal_identity`` treats a changed
    ``recommended_strike`` as a materially different signal (by design --
    a genuinely different strike really is a different trade), that
    flapping repeatedly minted brand-new alerts/popups for what was really
    one continuous setup, purely from spot micro-movement.

    This applies a standard hysteresis (Schmitt-trigger-style) deadband:
    once an anchor strike is established for an (instrument, expiry), spot
    must move past the natural half-step midpoint by an extra
    ``ATM_ANCHOR_DEADBAND_FRACTION`` of one step before the anchor is
    allowed to move to the next strike. Spot oscillating right at the
    midpoint no longer flips the anchor back and forth every poll; spot
    that has genuinely moved toward a different strike still does, just
    slightly after crossing the raw midpoint rather than exactly at it.

    ``prev_anchor``: the previously resolved anchor for this
    (instrument, expiry), or ``None`` on the first observation.
    """
    if spot is None or not step or step <= 0:
        return spot
    if prev_anchor is None:
        return round(spot / step) * step
    if abs(spot - prev_anchor) > (step / 2.0) + (step * ATM_ANCHOR_DEADBAND_FRACTION):
        return round(spot / step) * step
    return prev_anchor


def _expiry_dte(expiry, timestamp):
    if not expiry or not timestamp:
        return None
    t=_timestamp(timestamp)
    if not t:
        return None
    for fmt in ("%d-%b-%Y","%Y-%m-%d"):
        try:
            e=datetime.strptime(str(expiry)[:11],fmt).date()
            return (e-t.date()).days
        except ValueError:
            pass
    return None


def _feature_availability(strikes):
    """Measure usable microstructure fields without treating missing as zero."""
    names = ("bid","ask","bid_qty","ask_qty")
    total = len(strikes) * len(names) * 2
    present = 0
    for r in strikes:
        for side in ("ce","pe"):
            for name in names:
                v = _num(r.get(f"{side}_{name}",
                              r.get(f"{side.upper()}_{name.upper()}")))
                if v is not None:
                    present += 1
    return {
        "microstructure_fields_present": present,
        "microstructure_fields_total": total,
        "microstructure_coverage": (present / total) if total else 0.0,
    }


def snapshot_features(header, strikes):
    """Full-chain causal state using ATM-relative strike references.

    No fixed ATM±N truncation is applied. Every saved strike is retained;
    the strike key is its signed ATM-relative offset. Scale-sensitive
    quantities are represented with relative/z-scored forms.
    """
    u=_num(header.get("underlying_value"))
    rows=[r for r in strikes if _num(r.get("strike")) is not None]
    rows.sort(key=lambda r:_num(r["strike"]))
    if not rows:
        return {"underlying":u,"pcr_oi":0.0,"pcr_volume":0.0,"atm_iv":0.0,
                "dte":_expiry_dte(header.get("expiry"),header.get("market_timestamp")),
                "strikes":{}}
    atm_i=min(range(len(rows)),key=lambda i:abs(_num(rows[i]["strike"])-u)) if u is not None else len(rows)//2
    atm_strike=_num(rows[atm_i]["strike"])
    step=_strike_step(rows)
    ce_oi=[_num(r.get("ce_oi",r.get("CE_OI"))) or 0 for r in rows]
    pe_oi=[_num(r.get("pe_oi",r.get("PE_OI"))) or 0 for r in rows]
    ce_vol=[_num(r.get("ce_volume",r.get("CE_Volume"))) or 0 for r in rows]
    pe_vol=[_num(r.get("pe_volume",r.get("PE_Volume"))) or 0 for r in rows]
    atm_ce_iv=_num(rows[atm_i].get("ce_iv",rows[atm_i].get("CE_IV"))) or 0
    atm_pe_iv=_num(rows[atm_i].get("pe_iv",rows[atm_i].get("PE_IV"))) or 0
    atm_iv=(atm_ce_iv+atm_pe_iv)/2
    f={"underlying":u,
       "pcr_oi":sum(pe_oi)/sum(ce_oi) if sum(ce_oi)>0 else 0.0,
       "pcr_volume":sum(pe_vol)/sum(ce_vol) if sum(ce_vol)>0 else 0.0,
       "atm_iv":atm_iv,
       "dte":_expiry_dte(header.get("expiry"),header.get("market_timestamp")),
       "atm_strike":atm_strike,"strikes":{}}
    f.update(_feature_availability(rows))
    for r in rows:
        strike=_num(r["strike"])
        off=round((strike-atm_strike)/step) if step and step>0 else 0
        k=str(int(off)); e={}
        for side,ois,vols in (("ce",ce_oi,ce_vol),("pe",pe_oi,pe_vol)):
            def val(field):
                return _num(r.get(f"{side}_{field}",r.get(f"{side.upper()}_{field.upper()}")))
            oi=val("oi"); ch=val("chg_oi"); vol=val("volume"); iv=val("iv")
            ltp=val("ltp"); bid=val("bid"); ask=val("ask")
            bid_qty=val("bid_qty"); ask_qty=val("ask_qty")
            # Greeks are persisted only when the upstream data-quality gate
            # passed. Missing/failed Greeks remain missing and therefore cannot
            # masquerade as a zero feature.
            e[f"{side}_delta"]=val("delta")
            e[f"{side}_gamma"]=val("gamma")
            e[f"{side}_theta"]=val("theta")
            e[f"{side}_vega"]=val("vega")
            e[f"{side}_greeks_model"]=r.get(f"{side}_greeks_model")
            e[f"{side}_greeks_quality"]=r.get(f"{side}_greeks_quality")

            e[f"{side}_oi_z"]=_zscore(oi,ois)
            e[f"{side}_volume_z"]=_zscore(vol,vols)
            e[f"{side}_chg_oi_ratio"]=(ch/abs(oi)) if ch is not None and oi and abs(oi)>1e-12 else 0.0
            e[f"{side}_iv_vs_atm"]=(iv-atm_iv) if iv is not None else None
            e[f"{side}_ltp"]=ltp
            e[f"{side}_oi"]=oi
            e[f"{side}_chg_oi"]=ch
            e[f"{side}_volume"]=vol

            # Microstructure features. Missing values remain missing; they are
            # never converted to zero because zero would create false patterns.
            e[f"{side}_bid"]=bid
            e[f"{side}_ask"]=ask
            e[f"{side}_bid_qty"]=bid_qty
            e[f"{side}_ask_qty"]=ask_qty
            e[f"{side}_spread"]=(ask-bid) if bid is not None and ask is not None else None
            e[f"{side}_spread_pct"]=(
                (ask-bid)/abs(ltp) if bid is not None and ask is not None
                and ltp is not None and abs(ltp)>1e-12 else None
            )
            e[f"{side}_book_imbalance"]=(
                (bid_qty-ask_qty)/(abs(bid_qty)+abs(ask_qty))
                if bid_qty is not None and ask_qty is not None
                and (abs(bid_qty)+abs(ask_qty))>1e-12 else None
            )
        f["strikes"][k]=e
    if step:
        f["ce_wall_offsets"]=[int(round((_num(rows[i]["strike"])-atm_strike)/step))
                              for i in sorted(range(len(rows)),key=lambda i:ce_oi[i],reverse=True)[:3]]
        f["pe_wall_offsets"]=[int(round((_num(rows[i]["strike"])-atm_strike)/step))
                              for i in sorted(range(len(rows)),key=lambda i:pe_oi[i],reverse=True)[:3]]
    else:
        f["ce_wall_offsets"]=[]; f["pe_wall_offsets"]=[]
    return f

def _transition(a,b):
    out={"global":{},"strikes":{}}
    au,bu=_num(a.get("underlying")),_num(b.get("underlying"))
    out["global"]["underlying_pct"]=_pct(bu,au)
    for k in ("pcr_oi","pcr_volume","atm_iv"):
        av,bv=_num(a.get(k)),_num(b.get(k))
        out["global"][f"{k}_change"]=(bv-av) if av is not None and bv is not None else 0.0
    out["global"]["dte"]=b.get("dte")
    out["global"]["ce_walls"]=b.get("ce_wall_offsets",[])
    out["global"]["pe_walls"]=b.get("pe_wall_offsets",[])
    for off in sorted(set(a.get("strikes",{}))|set(b.get("strikes",{})),key=lambda x:int(x)):
        x=a.get("strikes",{}).get(off,{})
        y=b.get("strikes",{}).get(off,{})
        e={}
        for side in ("ce","pe"):
            for field in ("oi","chg_oi","volume","ltp","bid","ask","bid_qty","ask_qty"):
                e[f"{side}_{field}_pct"]=_pct(y.get(f"{side}_{field}"),x.get(f"{side}_{field}"))
            e[f"{side}_oi_z"]=y.get(f"{side}_oi_z",0.0)
            e[f"{side}_volume_z"]=y.get(f"{side}_volume_z",0.0)
            e[f"{side}_chg_oi_ratio"]=y.get(f"{side}_chg_oi_ratio",0.0)
            e[f"{side}_iv_vs_atm"]=y.get(f"{side}_iv_vs_atm")
            for field in ("spread","spread_pct","book_imbalance"):
                e[f"{side}_{field}"]=y.get(f"{side}_{field}")
        out["strikes"][off]=e
    return out


def normalize_pattern(transitions, coverage=None, points=DEFAULT_RESAMPLE_POINTS):
    """Normalize a time-window sequence to fixed temporal bins.
    Snapshot count is not the pattern identity; data coverage is tracked.
    """
    out={"bins":list(transitions)}
    if coverage is not None:
        out["data_coverage"]=float(coverage)
    out["resample_points"]=int(points)
    return out


class QuantlenseEngine:
    def __init__(self, dbm: DatabaseManager, raw_engine: RawDatabaseEngine, fetch_delay_sec: Optional[float] = None):
        self.dbm=dbm
        self.raw=raw_engine
        self._lock=threading.RLock()
        self.forensic_relationship=ForensicRelationshipEngine(self.dbm, self.raw, fetch_delay_sec=fetch_delay_sec, patterns_per_behaviour=3)
        self.forensic_realtime_matcher=ForensicRealtimeMatcher(self.dbm, self.forensic_relationship)
        self.fix8_live_matcher=Fix8LiveMatcher(self.dbm)
        self.ensure_schema()

    def import_event_database(self, source_path, progress_callback=None):
        """Merge an earlier QuantLens events SQLite DB into the current events DB.

        The source is read-only. Existing events are preserved. Event IDs are
        remapped when necessary and dependent event tables are migrated using
        that mapping. Raw snapshot references are remapped by snapshot_uid when
        possible, so the imported Event remains connected to the current raw DB.
        """
        source = Path(source_path).expanduser().resolve()
        if not source.exists() or not source.is_file():
            raise FileNotFoundError(f"Event database not found: {source}")
        if source.suffix.lower() not in {".db", ".sqlite", ".sqlite3"}:
            raise ValueError("Please select a SQLite event database (.db/.sqlite/.sqlite3).")

        self.ensure_schema()
        src = sqlite3.connect(f"file:{source.as_posix()}?mode=ro", uri=True)
        src.row_factory = sqlite3.Row
        dst = self.dbm.open_database(EVENT_DB)
        dst.row_factory = sqlite3.Row

        def table_names(conn):
            return [r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND name NOT LIKE 'sqlite_%'"
            ).fetchall()]

        def table_cols(conn, table):
            return [r[1] for r in conn.execute(
                f'PRAGMA table_info("{table}")'
            ).fetchall()]

        def pk_cols(conn, table):
            return {r[1] for r in conn.execute(
                f'PRAGMA table_info("{table}") WHERE pk > 0'
            ).fetchall()}

        src_tables = table_names(src)
        dst_tables = set(table_names(dst))
        if EVENTS_TABLE not in src_tables:
            raise ValueError("Selected database does not contain an 'events' table.")

        old_events = src.execute(
            f'SELECT * FROM "{EVENTS_TABLE}" ORDER BY event_id'
        ).fetchall()
        total = len(old_events)
        event_map = {}
        imported = skipped = errors = 0

        # Snapshot UID -> current raw snapshot_id mapping.
        raw_uid_map = {}
        try:
            raw_conn = self.raw._dbm.open_database(RAW_DB_NAME)
            for r in raw_conn.execute(
                f'SELECT snapshot_id,snapshot_uid FROM "{SNAPSHOTS_TABLE}" '
                f'WHERE snapshot_uid IS NOT NULL'
            ).fetchall():
                raw_uid_map[str(r[1])] = r[0]
        except Exception:
            raw_uid_map = {}

        event_cols_dst = set(table_cols(dst, EVENTS_TABLE))
        for idx, old in enumerate(old_events, 1):
            try:
                old_id = old["event_id"]
                lookup = {}
                for k in ("instrument","market_date","move_start","move_end","expiry"):
                    if k in old.keys():
                        lookup[k] = old[k]
                existing = None
                if all(k in lookup for k in ("instrument","market_date","move_start","move_end")):
                    existing = dst.execute(
                        f'SELECT event_id FROM "{EVENTS_TABLE}" '
                        f'WHERE instrument=? AND market_date=? AND move_start=? AND move_end=? '
                        f'AND COALESCE(expiry,"")=COALESCE(?,"") LIMIT 1',
                        (lookup["instrument"],lookup["market_date"],
                         lookup["move_start"],lookup["move_end"],lookup.get("expiry")),
                    ).fetchone()
                if existing:
                    event_map[old_id] = existing["event_id"]
                    skipped += 1
                else:
                    cols = [c for c in old.keys() if c in event_cols_dst and c != "event_id"]
                    vals = [old[c] for c in cols]
                    placeholders = ",".join("?" for _ in cols)
                    cur = dst.execute(
                        f'INSERT INTO "{EVENTS_TABLE}" ({",".join(cols)}) '
                        f'VALUES ({placeholders})', vals
                    )
                    event_map[old_id] = cur.lastrowid
                    imported += 1
                dst.commit()
            except Exception:
                dst.rollback()
                errors += 1
                _log.exception("Event DB import failed for event row %s", idx)

            if progress_callback and (idx == 1 or idx % 100 == 0 or idx == total):
                progress_callback(idx, total, imported, skipped, errors)

        # Migrate all dependent event tables that exist in both databases.
        dependent_tables = [
            t for t in src_tables
            if t != EVENTS_TABLE and t in dst_tables
        ]
        dep_imported = 0
        for table in dependent_tables:
            scols = table_cols(src, table)
            dcols = set(table_cols(dst, table))
            common = [c for c in scols if c in dcols]
            if not common:
                continue
            pks = pk_cols(src, table)
            insert_cols = [c for c in common if c not in pks]
            if not insert_cols:
                continue
            try:
                rows = src.execute(f'SELECT * FROM "{table}"').fetchall()
                for row in rows:
                    vals = []
                    skip_row = False
                    for c in insert_cols:
                        v = row[c]
                        if c == "event_id":
                            v = event_map.get(v)
                            if v is None:
                                skip_row = True
                        elif c in ("current_event_id","historical_event_id"):
                            v = event_map.get(v)
                            if v is None:
                                skip_row = True
                        elif c == "snapshot_id":
                            uid = row["snapshot_uid"] if "snapshot_uid" in row.keys() else None
                            v = raw_uid_map.get(str(uid)) if uid else v
                        vals.append(v)
                    if skip_row:
                        continue
                    try:
                        dst.execute(
                            f'INSERT OR IGNORE INTO "{table}" '
                            f'({",".join(insert_cols)}) VALUES '
                            f'({",".join("?" for _ in insert_cols)})', vals
                        )
                        dep_imported += 1
                    except Exception:
                        _log.exception("Dependent event row import failed: %s", table)
                dst.commit()
            except Exception:
                dst.rollback()
                _log.exception("Dependent event table import failed: %s", table)

        src.close()
        return {
            "source": str(source),
            "source_events": total,
            "imported": imported,
            "skipped": skipped,
            "errors": errors,
            "dependent_rows_imported": dep_imported,
            "tables_migrated": dependent_tables,
        }

    def _migrate_event_context_only(self):
        """Move legacy event raw storage out of event_context.db."""
        raw=self.dbm.open_database(EVENT_RAW_DB)
        def cols(c,table):
            return [str(r[1]) for r in c.execute('PRAGMA table_info("%s")'%table).fetchall()]
        if EVENT_DB != EVENT_RAW_DB:
            # Three-Database Architecture (session 25): EVENT_DB and
            # EVENT_RAW_DB are now the same physical database in the
            # current codebase, so this branch -- moving rows between two
            # genuinely different connections -- is legacy-shape-only and
            # never runs today. Guarded rather than deleted: opening the
            # same connection twice under two names here would DROP the
            # very table the trailing index/column block below depends on.
            # _migrate_legacy_event_context_db() is the current migration
            # path (a real separate event_context.db file, if one exists
            # on disk, into this merged database).
            ctx=self.dbm.open_database(EVENT_DB)
            legacy=cols(ctx,EVENT_RAW_TABLE)
            if legacy:
                rows=ctx.execute('SELECT * FROM "%s"'%EVENT_RAW_TABLE).fetchall()
                for r in rows:
                    d=dict(r)
                    raw.execute("""INSERT OR IGNORE INTO event_raw_snapshots
                        (mark_id,event_id,snapshot_id,snapshot_uid,instrument,market_date,expiry,market_timestamp,
                         role,relative_seconds,created_at,snapshot_json,strikes_json)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (d.get("mark_id"),d.get("event_id"),d.get("snapshot_id"),d.get("snapshot_uid") or "",
                         d.get("instrument") or "",d.get("market_date") or "",d.get("expiry"),
                         d.get("market_timestamp") or "",d.get("role") or "EVENT_TIMELINE",d.get("relative_seconds"),
                         d.get("created_at") or datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                         d.get("snapshot_json") or "{}",d.get("strikes_json") or "[]"))
                ctx.execute('DROP TABLE "%s"'%EVENT_RAW_TABLE); ctx.commit()
            existing=cols(ctx,"event_observations")
            if existing and "snapshot_json" in existing:
                tmp="event_observations__legacy_payload"
                ctx.execute('DROP TABLE IF EXISTS "%s"'%tmp)
                ctx.execute('ALTER TABLE "event_observations" RENAME TO "%s"'%tmp)
                ctx.execute("""CREATE TABLE "event_observations" (
                    observation_id INTEGER PRIMARY KEY AUTOINCREMENT,event_id INTEGER NOT NULL,
                    market_timestamp TEXT NOT NULL,symbol TEXT NOT NULL,expiry TEXT,underlying_price REAL,
                    snapshot_uid TEXT,relative_seconds INTEGER,role TEXT,created_at TEXT NOT NULL)""")
                old=set(cols(ctx,tmp)); uid='snapshot_uid' if 'snapshot_uid' in old else 'NULL'
                ctx.execute("""INSERT INTO "event_observations"
                    (observation_id,event_id,market_timestamp,symbol,expiry,underlying_price,snapshot_uid,relative_seconds,role,created_at)
                    SELECT observation_id,event_id,market_timestamp,symbol,expiry,underlying_price,%s,relative_seconds,role,created_at
                    FROM "%s" """%(uid,tmp))
                ctx.execute('DROP TABLE "%s"'%tmp); ctx.commit()
        raw.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_event_raw_unique ON event_raw_snapshots(event_id,snapshot_id,role)")
        raw.execute("CREATE INDEX IF NOT EXISTS idx_event_raw_event_time ON event_raw_snapshots(event_id,market_timestamp)")
        # Replay-critical fields: event_raw must be self-sufficient to reconstruct
        # the original RawSnapshot after the source market_raw database is removed.
        for col, typ in (("underlying_value", "REAL"), ("fetch_timestamp", "TEXT")):
            try:
                raw.execute(f'ALTER TABLE "{EVENT_RAW_TABLE}" ADD COLUMN "{col}" {typ}')
            except Exception:
                pass
        raw.commit()
        raw.commit()

    def _migrate_legacy_event_context_db(self):
        """Three-Database Architecture: one-time, idempotent migration for
        any prior installation that still has a separate event_context.db
        file on disk from before EVENT_DB was repointed to event_raw.

        Generic by design rather than a hardcoded table list: enumerates
        every table that actually exists in the legacy file, and for each
        one that also exists in the (already-created, by this point in
        ensure_schema) event_raw database, copies rows across using
        INSERT OR IGNORE over the intersection of columns -- so it can't
        fail because a column was added/removed on one side. Never DROPs
        a source table; renames it to "<table>__migrated_legacy" once
        copied, so a second run is a fast no-op (nothing left to copy) and
        nothing is destroyed if this needs re-checking later. A completely
        fresh install with no event_context.db file at all returns
        immediately -- this is not on the startup-time critical path for
        the common case.

        A subtlety INSERT OR IGNORE hides rather than raises: if the
        target schema has grown a NOT-NULL column with no DEFAULT since
        the legacy table was created (e.g. event_raw's "events" table
        requires updated_at/pre_start_pattern that an older
        event_context.db's "events" table never had), leaving that
        column out of the INSERT entirely makes SQLite silently discard
        every row as a constraint violation -- IGNORE suppresses the
        error, not just PK/UNIQUE conflicts. So any such column is
        explicitly backfilled with a safe placeholder (current
        timestamp for a *_at/*timestamp* column, 0 for a numeric one,
        '' otherwise) rather than left for SQLite to silently reject.
        """
        try:
            legacy = self.dbm.open_database(_LEGACY_EVENT_CONTEXT_DB, create_if_missing=False)
        except Exception:
            return  # no legacy event_context.db on disk -- nothing to migrate
        target = self.dbm.open_database(EVENT_DB)

        def col_info(c, table):
            # (name, notnull, has_default)
            return [(str(r[1]), bool(r[3]), r[4] is not None)
                    for r in c.execute('PRAGMA table_info("%s")' % table).fetchall()]

        def placeholder_for(col_name):
            lname = col_name.lower()
            if lname.endswith("_at") or "timestamp" in lname:
                return datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            return ""

        legacy_tables = [
            str(r[0]) for r in legacy.execute(
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '%__migrated_legacy'"
            ).fetchall()
        ]
        for table in legacy_tables:
            src_info = col_info(legacy, table)
            src_names = [n for n, _, _ in src_info]
            if not src_names:
                continue
            tgt_info = col_info(target, table)
            tgt_by_name = {n: (notnull, has_default) for n, notnull, has_default in tgt_info}
            if not tgt_by_name:
                # No counterpart in event_raw -- nothing in the current
                # schema reads this table anymore; leave it untouched in
                # the legacy file rather than guessing where it should go.
                continue
            usable = [c for c in src_names if c in tgt_by_name]
            if not usable:
                continue
            # Columns the target requires (NOT NULL, no DEFAULT) that the
            # legacy table doesn't have -- must be backfilled explicitly
            # or INSERT OR IGNORE will silently drop every row.
            required_missing = [
                c for c, (notnull, has_default) in tgt_by_name.items()
                if notnull and not has_default and c not in usable
            ]
            insert_cols = usable + required_missing
            try:
                rows = legacy.execute('SELECT %s FROM "%s"' % (
                    ",".join('"%s"' % c for c in usable), table)).fetchall()
                if rows:
                    col_list = ",".join('"%s"' % c for c in insert_cols)
                    placeholders = ",".join("?" for _ in insert_cols)
                    fallback_values = tuple(placeholder_for(c) for c in required_missing)
                    target.executemany(
                        'INSERT OR IGNORE INTO "%s" (%s) VALUES (%s)' % (table, col_list, placeholders),
                        [tuple(r) + fallback_values for r in rows],
                    )
                    target.commit()
                legacy.execute('DROP TABLE IF EXISTS "%s__migrated_legacy"' % table)
                legacy.execute('ALTER TABLE "%s" RENAME TO "%s__migrated_legacy"' % (table, table))
                legacy.commit()
                print("DEBUG post-commit count:", target.execute(f'SELECT COUNT(*) c FROM "{table}"').fetchone()["c"])
                _log.info("Migrated legacy event_context.db table %r (%d rows) into event_raw.db", table, len(rows))
            except Exception as e:
                # Don't let one malformed legacy table block startup or the
                # rest of the migration -- log and move on to the next table.
                _log.warning("Could not migrate legacy event_context.db table %r: %s", table, e)

    def ensure_schema(self):
        self.dbm.create_table(EVENT_DB,EVENTS_TABLE,columns=EVENT_COLUMNS,
                              indexes=[("instrument","market_date"),("instrument","status")])
        # Safe migration for an earlier Events add-on build. Existing event
        # rows are preserved; only missing trajectory columns are added.
        conn=self.dbm.open_database(EVENT_DB)
        for col,ctype in (("pre_start_trajectory","TEXT"),("pre_end_trajectory","TEXT"),
                          ("low_after_start","REAL"),("low_after_start_time","TEXT"),
                          ("high_after_start","REAL"),("high_after_start_time","TEXT"),
                          ("directional_reference_price","REAL"),("directional_reference_time","TEXT"),
                          ("reference_option","TEXT"),("event_type","TEXT"),("horizon","TEXT"),
                          ("entry_cutoff_minutes","INTEGER"),("entry_cutoff_timestamp","TEXT"),
                          ("lookback_contexts_json","TEXT"),("lookback_mode","TEXT"),
                          ("lookback_start_snapshot_uid","TEXT"),("event_snapshot_uid","TEXT"),
                          ("event_start_snapshot_uid","TEXT"),
                          ("lookback_end_snapshot_uid","TEXT"),("lookback_snapshot_count","INTEGER"),("best_option_type","TEXT"),
                          ("best_option_strike","REAL"),("best_option_score","REAL"),
                          ("best_option_return","REAL"),("option_analysis_json","TEXT")):
            try:
                conn.execute(f'ALTER TABLE "{EVENTS_TABLE}" ADD COLUMN "{col}" {ctype}')
                conn.commit()
            except Exception as e:
                # Expected on every startup after the first (column already
                # exists) - logged at debug so a genuinely broken migration
                # (e.g. bad ctype) is still discoverable without being noisy.
                _log.debug("ensure_schema: could not add %s.%s (%s): %s", EVENTS_TABLE, col, ctype, e)
        self.dbm.create_table(EVENT_DB,ALERTS_TABLE,columns=ALERT_COLUMNS,
                              indexes=[("instrument","created_at"),("status",)])
        # Safe migration for dual-pattern alert fields.
        conn=self.dbm.open_database(EVENT_DB)
        for col,ctype in (("current_snapshot_uid","TEXT"),("matched_event_snapshot_uids","TEXT"),
                          ("alert_type","TEXT"),("immediate_similarity","REAL"),
                          ("sequential_similarity","REAL"),("confirmation_status","TEXT"),
                          ("liquidity_ok","INTEGER"),("liquidity_reason","TEXT"),
                          ("quoted_spread_pct","REAL"),("current_atm_iv","REAL"),
                          ("event_atm_iv","REAL"),("iv_regime_factor","REAL"),
                          ("horizon","TEXT"),("position_status","TEXT"),("thesis_status","TEXT"),
                          ("entry_timestamp","TEXT"),("exit_timestamp","TEXT"),("management_note","TEXT"),
                          ("entry_price","REAL"),("stop_loss_price","REAL"),
                          ("sl_buffer_points","REAL"),("sl_buffer_pct","REAL"),
                          ("target_price","REAL"),("target_points","REAL"),
                          ("target_pct","REAL"),("risk_points","REAL"),
                          ("reward_points","REAL"),("risk_reward_ratio","REAL"),
                          ("entry_method","TEXT"),("sl_method","TEXT"),
                          ("target_method","TEXT"),("trade_candidate_json","TEXT"),
                          ("historical_top_ce_json","TEXT"),("historical_top_pe_json","TEXT"),
                          ("directional_top3_json","TEXT"),("counter_direction_top3_json","TEXT"),
                          ("directional_side","TEXT"),("counter_direction_side","TEXT"),
                          ("live_top3_source","TEXT"),("live_top3_start_snapshot_uid","TEXT"),("live_top3_end_snapshot_uid","TEXT"),
                          ("matched_expiries","TEXT"),("expiry_match_scores","TEXT"),
                          ("forensic_confidence","REAL"),("forensic_confidence_label","TEXT"),
                          ("expiry_confirmation_status","TEXT"),
                          ("matched_context_count","INTEGER"),("matched_contexts_json","TEXT"),
                          ("stage","INTEGER"),("stage_reason","TEXT"),
                          ("replay_run_id","TEXT"),
                          ("last_emitted_similarity","REAL"),("signal_state","TEXT"),
                          ("raw_forensic_confidence","REAL"),("learning_mode","TEXT"),("learning_adjustment_json","TEXT"),
                          ("lookback_start_timestamp","TEXT"),
                          ("match_engine","TEXT"),("forensic_match_pct","REAL"),
                          ("forensic_threshold_pct","REAL"),("fix8_match_pct","REAL"),
                          ("fix8_threshold_pct","REAL")):
            try:
                conn.execute(f'ALTER TABLE "{ALERTS_TABLE}" ADD COLUMN "{col}" {ctype}')
                conn.commit()
            except Exception as e:
                # Expected on every startup after the first (column already
                # exists) - logged at debug so a genuinely broken migration
                # (e.g. bad ctype) is still discoverable without being noisy.
                _log.debug("ensure_schema: could not add %s.%s (%s): %s", ALERTS_TABLE, col, ctype, e)
        self.dbm.create_table(EVENT_RAW_DB,EVENT_RAW_TABLE,columns=EVENT_RAW_COLUMNS,
                              indexes=[("event_id","market_timestamp"),("instrument","market_date")])
        # Additive migration for human-readable snapshot provenance.
        conn=self.dbm.open_database(EVENT_RAW_DB)
        try:
            conn.execute(f'ALTER TABLE "{EVENT_RAW_TABLE}" ADD COLUMN "snapshot_uid" TEXT')
            conn.commit()
        except Exception:
            pass
        self.dbm.create_table(EVENT_DB,"event_observations",columns=EVENT_OBSERVATION_COLUMNS,indexes=[("event_id","market_timestamp")])
        self._migrate_event_context_only()
        self.dbm.create_table(EVENT_DB,FORENSIC_CONTEXT_TABLE,columns=FORENSIC_CONTEXT_COLUMNS,indexes=[("instrument","event_timestamp"),("instrument","lookback_minutes")])
        self.dbm.create_table(EVENT_DB,FORENSIC_STAGE_TABLE,columns=FORENSIC_STAGE_COLUMNS,indexes=[("event_id","stage"),("event_id","lookback_minutes")])
        self.dbm.create_table(EVENT_DB,FORENSIC_MATCH_TABLE,columns=FORENSIC_MATCH_COLUMNS,indexes=[("market_timestamp","instrument"),("historical_event_id","stage")])
        self.dbm.create_table(EVENT_DB,EVENT_FEATURE_TABLE,columns=EVENT_FEATURE_COLUMNS,
                              indexes=[("event_id","snapshot_id")])
        # One immutable row per historical training backfeed step. This is the
        # auditable proof that Event training consumed snapshots sequentially.
        self.dbm.create_table(EVENT_DB,EVENT_TRAINING_TRACE_TABLE,
                              columns=EVENT_TRAINING_TRACE_COLUMNS,
                              indexes=[("event_id","position"),("event_id","market_timestamp")])
        self.dbm.create_table(EVENT_DB,EVENT_PATTERN_CONTEXT_TABLE,columns=EVENT_PATTERN_CONTEXT_COLUMNS,
                              indexes=[("event_id","lookback_minutes")])
        self.dbm.create_table(EVENT_DB,EVENT_PATTERN_RELATIONSHIP_TABLE,columns=EVENT_PATTERN_RELATIONSHIP_COLUMNS,
                              indexes=[("event_id","lookback_minutes"), ("context_start","context_end")])
        self.dbm.create_table(EVENT_DB,EVOLVING_PATTERN_TABLE,columns=EVOLVING_PATTERN_COLUMNS,
                              indexes=[("instrument","expiry","lookback_minutes"),("member_count",)])
        self.dbm.create_table(EVENT_DB,EVENT_EXPIRY_RELATIONSHIP_TABLE,columns=EVENT_EXPIRY_RELATIONSHIP_COLUMNS,
                              indexes=[("event_id","expiry","lookback_minutes"), ("expiry","context_start","context_end")])
        try:
            _evconn = self.dbm.open_database(EVENT_DB)
            _evconn.execute(f'ALTER TABLE "{EVENT_PATTERN_RELATIONSHIP_TABLE}" ADD COLUMN "signature_version" TEXT')
            _evconn.execute(f'UPDATE "{EVENT_PATTERN_RELATIONSHIP_TABLE}" SET "signature_version"=? WHERE "signature_version" IS NULL', (CANONICAL_SIGNATURE_VERSION,))
            _evconn.commit()
        except Exception:
            pass
        self.dbm.create_table(EVENT_DB,EVENT_MATCH_TABLE,columns=EVENT_MATCH_COLUMNS,
                              indexes=[("current_event_id","match_score"),("historical_event_id",)])
        self.dbm.create_table(EVENT_DB,EVENT_CORRELATION_TABLE,columns=EVENT_CORRELATION_COLUMNS,indexes=[("event_id","market_timestamp"),("event_id","option_type","option_strike")])
        # Additive migration for numeric alert-outcome telemetry.
        outcome_conn = self.dbm.open_database(EVENT_DB)
        for col, ctype in (
            ("user_entry_time","TEXT"),("user_entry_price","REAL"),
            ("user_sl_price","REAL"),("user_exit_time","TEXT"),
            ("user_exit_price","REAL"),("close_price","REAL"),
            ("close_time","TEXT"),("observation_end_time","TEXT"),
            ("low_after_entry","REAL"),
            ("low_after_entry_time","TEXT"),("high_after_entry","REAL"),
            ("high_after_entry_time","TEXT"),("time_entry_to_low_seconds","INTEGER"),
            ("time_entry_to_high_seconds","INTEGER"),("time_low_to_high_seconds","INTEGER"),
            ("time_entry_to_exit_seconds","INTEGER"),("mae_points","REAL"),
            ("mfe_points","REAL"),("mae_pct","REAL"),("mfe_pct","REAL"),
            ("realized_pnl_points","REAL"),("realized_pnl_pct","REAL"),
            ("risk_points_actual","REAL"),("r_multiple_actual","REAL"),
            ("sl_hit","INTEGER"),("sl_hit_time","TEXT"),
            ("sl_hit_then_favorable","INTEGER"),("direction_correct_after_entry","INTEGER"),
            ("user_feedback_score","REAL")
        ):
            try:
                outcome_conn.execute(
                    f'ALTER TABLE "alert_outcomes" ADD COLUMN "{col}" {ctype}'
                )
                outcome_conn.commit()
            except Exception as e:
                # Expected on every startup after the first (column already
                # exists) - logged at debug so a genuinely broken migration
                # (e.g. bad ctype) is still discoverable without being noisy.
                _log.debug("ensure_schema: could not add alert_outcomes.%s (%s): %s", col, ctype, e)
        self.dbm.create_table(
            EVENT_DB, "alert_outcomes",
            columns=ALERT_OUTCOME_COLUMNS,
            indexes=[
                ("alert_id","recorded_at"),
                ("event_id","recorded_at"),
                ("actual_move_start_time",),
                ("expiry","recorded_at")
            ]
        )
        self.dbm.create_table(EVENT_DB, FEEDBACK_TABLE, columns=FEEDBACK_COLUMNS,
                              indexes=[("alert_id","feedback_id"),("created_at",)])
        self.dbm.create_table(
            EVENT_DB, "learning_evidence",
            columns=LEARNING_EVIDENCE_COLUMNS,
            indexes=[
                ("source_type","source_id"),
                ("feature_name","updated_at")
            ]
        )
        self.dbm.create_table(
            EVENT_DB, "buyer_candidates",
            columns=BUYER_CANDIDATE_COLUMNS,
            indexes=[
                ("symbol","evaluated_at"),
                ("symbol","option_type","strike","expiry"),
                ("event_id","evaluated_at")
            ]
        )
        self.dbm.create_table(
            EVENT_DB, "pattern_templates",
            columns=PATTERN_TEMPLATE_COLUMNS,
            indexes=[("source_event_id",),("symbol","active")]
        )
        self.dbm.create_table(
            EVENT_DB, "pattern_matches",
            columns=PATTERN_MATCH_COLUMNS,
            indexes=[("template_id","matched_at"),("symbol","matched_at")]
        )
        self.dbm.create_table(
            EVENT_DB, "event_observations",
            columns=EVENT_OBSERVATION_COLUMNS,
            indexes=[("event_id","market_timestamp"),("event_id","symbol","expiry")]
        )
        self.dbm.create_table(
            EVENT_DB, "event_outcomes",
            columns=EVENT_OUTCOME_COLUMNS,
            indexes=[("event_id","evaluation_timestamp"),("instrument","expiry","option_type","strike")]
        )
        self.dbm.create_table(
            EVENT_DB, "candidate_discoveries",
            columns=CANDIDATE_DISCOVERY_COLUMNS,
            indexes=[("source_event_id","evaluation_timestamp"),("symbol","expiry","option_type","strike")]
        )
        self.dbm.create_table(EVENT_DB,"position_lifecycle",columns=POSITION_COLUMNS,
                              indexes=[("alert_id",), ("instrument","horizon","status"), ("event_id",)])
        self._migrate_legacy_event_context_db()

    def _headers_and_features(self,instrument,start,end,expiry=None):
        headers=self.raw.get_snapshots_in_range(instrument,start,end)
        if expiry:
            headers=[h for h in headers if str(h.get("expiry",""))==str(expiry)]
        if not headers: return [],[]
        # If expiry is unspecified, use the expiry with the most observations.
        if not expiry:
            counts={}
            for h in headers: counts[str(h.get("expiry",""))]=counts.get(str(h.get("expiry","")),0)+1
            chosen=max(counts,key=counts.get)
            headers=[h for h in headers if str(h.get("expiry",""))==chosen]
        features=[]
        for h in headers:
            strikes=self.raw.get_strikes_for_snapshot(instrument,h["snapshot_id"])
            features.append(snapshot_features(h,strikes))
        return headers,features

    def _time_normalize_features(self, headers, features, points=DEFAULT_RESAMPLE_POINTS):
        """Map irregular snapshots onto fixed relative-time bins."""
        if not headers or not features:
            return [], 0.0
        pairs=[]
        for h,f in zip(headers,features):
            t=_timestamp(h.get("market_timestamp_sort") or h.get("market_timestamp"))
            if t: pairs.append((t,f))
        if len(pairs)<2:
            return [], 0.0
        pairs.sort(key=lambda x:x[0])
        t0,t1=pairs[0][0],pairs[-1][0]
        span=max((t1-t0).total_seconds(),1.0)
        used=set(); selected=[]
        for j in range(points):
            target=t0 + timedelta(seconds=span*(j/(points-1))) if points>1 else t0
            candidates=sorted(
                ((abs((tp-target).total_seconds()),i,f) for i,(tp,f) in enumerate(pairs)
                 if i not in used), key=lambda x:x[0])
            if candidates:
                _,i,f=candidates[0]; used.add(i); selected.append((j,f))
            else:
                selected.append((j,None))
        return selected, sum(f is not None for _,f in selected)/float(points)

    @staticmethod
    def _transition_sequence(selected):
        valid=[(j,f) for j,f in selected if f is not None]
        if len(valid)<2: return []
        out=[]
        for (j0,a),(j1,b) in zip(valid,valid[1:]):
            tr=_transition(a,b)
            tr["time_bin_start"]=j0
            tr["time_bin_end"]=j1
            out.append(tr)
        return out


    def _forensic_multi_expiry_analysis(self, instrument, start, end):
        """Forensic comparison of every relevant expiry in a raw time window.

        Each expiry is analyzed independently first. Cross-expiry metrics are
        then calculated only between observations sharing the same timestamp.
        Raw contract identity is never collapsed into one synthetic chain.
        """
        headers=self.raw.get_snapshots_in_range(instrument,start,end)
        groups={}
        for h in headers:
            ex=str(h.get("expiry") or "").strip()
            if not ex:
                continue
            groups.setdefault(ex,[]).append(h)
        if not groups:
            return {"status":"NO_EXPIRY_DATA","expiry_count":0,"expiries":[]}

        expiry_states={}
        for ex,hs in groups.items():
            states=[]
            for h in sorted(hs,key=lambda x:_timestamp(x.get("market_timestamp_sort") or x.get("market_timestamp")) or datetime.max):
                rows=self.raw.get_strikes_for_snapshot(instrument,h["snapshot_id"])
                valid=[_num(r.get("strike")) for r in rows if _num(r.get("strike")) is not None]
                if not valid:
                    continue
                spot=_num(h.get("underlying_value"))
                atm=min(valid,key=lambda x:abs(x-spot)) if spot is not None else valid[len(valid)//2]
                atmrow=min(
                    [r for r in rows if _num(r.get("strike")) is not None],
                    key=lambda r:abs(_num(r.get("strike"))-atm)
                )
                def sidevals(side):
                    p=side.lower()
                    return {
                        "ltp":_num(atmrow.get(f"{p}_ltp")),
                        "oi":_num(atmrow.get(f"{p}_oi")),
                        "volume":_num(atmrow.get(f"{p}_volume")),
                        "iv":_num(atmrow.get(f"{p}_iv")),
                        "bid":_num(atmrow.get(f"{p}_bid")),
                        "ask":_num(atmrow.get(f"{p}_ask")),
                        "bid_qty":_num(atmrow.get(f"{p}_bid_qty")),
                        "ask_qty":_num(atmrow.get(f"{p}_ask_qty")),
                    }
                states.append({
                    "timestamp":h.get("market_timestamp_sort") or h.get("market_timestamp"),
                    "snapshot_uid":h.get("snapshot_uid"),
                    "expiry":ex,
                    "underlying":spot,
                    "atm_strike":atm,
                    "CE":sidevals("CE"),
                    "PE":sidevals("PE"),
                })
            expiry_states[ex]=states

        def transitions(states):
            out=[]
            for a,b in zip(states,states[1:]):
                out.append({
                    "timestamp":b["timestamp"],
                    "underlying_return_pct":self._safe_pct(b["underlying"],a["underlying"]),
                    "CE_ltp_pct":self._safe_pct(b["CE"]["ltp"],a["CE"]["ltp"]),
                    "PE_ltp_pct":self._safe_pct(b["PE"]["ltp"],a["PE"]["ltp"]),
                    "CE_oi_pct":self._safe_pct(b["CE"]["oi"],a["CE"]["oi"]),
                    "PE_oi_pct":self._safe_pct(b["PE"]["oi"],a["PE"]["oi"]),
                    "CE_volume_pct":self._safe_pct(b["CE"]["volume"],a["CE"]["volume"]),
                    "PE_volume_pct":self._safe_pct(b["PE"]["volume"],a["PE"]["volume"]),
                    "CE_iv_pct":self._safe_pct(b["CE"]["iv"],a["CE"]["iv"]),
                    "PE_iv_pct":self._safe_pct(b["PE"]["iv"],a["PE"]["iv"]),
                })
            return out

        per_expiry={}
        for ex,states in expiry_states.items():
            tr=transitions(states)
            per_expiry[ex]={
                "snapshot_count":len(states),
                "transitions":len(tr),
                "first_timestamp":states[0]["timestamp"] if states else None,
                "last_timestamp":states[-1]["timestamp"] if states else None,
                "features":tr,
            }

        # Same-time cross-expiry relativity. A and B retain their identities.
        by_ts={}
        for ex,states in expiry_states.items():
            for st in states:
                ts=str(st["timestamp"] or "")
                by_ts.setdefault(ts,{})[ex]=st

        exs=list(expiry_states)
        relative_pairs=[]
        for ai in range(len(exs)):
            for bi in range(ai+1,len(exs)):
                aex,bex=exs[ai],exs[bi]
                paired=[]
                for ts,items in by_ts.items():
                    if aex in items and bex in items:
                        a,b=items[aex],items[bex]
                        paired.append({
                            "timestamp":ts,
                            "underlying_delta_pct":self._safe_pct(a["underlying"],b["underlying"]),
                            "CE_ltp_delta_pct":self._safe_pct(a["CE"]["ltp"],b["CE"]["ltp"]),
                            "PE_ltp_delta_pct":self._safe_pct(a["PE"]["ltp"],b["PE"]["ltp"]),
                            "CE_oi_delta_pct":self._safe_pct(a["CE"]["oi"],b["CE"]["oi"]),
                            "PE_oi_delta_pct":self._safe_pct(a["PE"]["oi"],b["PE"]["oi"]),
                            "CE_iv_delta_pct":self._safe_pct(a["CE"]["iv"],b["CE"]["iv"]),
                            "PE_iv_delta_pct":self._safe_pct(a["PE"]["iv"],b["PE"]["iv"]),
                        })
                # Return correlations of each expiry's ATM premium changes.
                def seq(ex,side,key):
                    vals=[]
                    for tr in per_expiry[ex]["features"]:
                        v=tr.get(f"{side}_{key}_pct")
                        if v is not None: vals.append(v)
                    return vals
                relative_pairs.append({
                    "expiry_a":aex,
                    "expiry_b":bex,
                    "same_timestamp_points":len(paired),
                    "relative_observations":paired,
                    "CE_ltp_return_correlation":self._pearson(seq(aex,"CE","ltp"),seq(bex,"CE","ltp")),
                    "PE_ltp_return_correlation":self._pearson(seq(aex,"PE","ltp"),seq(bex,"PE","ltp")),
                    "CE_oi_return_correlation":self._pearson(seq(aex,"CE","oi"),seq(bex,"CE","oi")),
                    "PE_oi_return_correlation":self._pearson(seq(aex,"PE","oi"),seq(bex,"PE","oi")),
                })

        return {
            "status":"READY",
            "instrument":instrument,
            "expiry_count":len(exs),
            "expiries":exs,
            "per_expiry":per_expiry,
            "cross_expiry":relative_pairs,
            "principle":"All relevant expiries are independent first-class inputs; event expiry does not filter analysis."
        }

    def build_pattern(self,instrument,boundary,lookback_minutes=DEFAULT_LOOKBACK_MINUTES,expiry=None,
                      snapshot_start_uid=None,snapshot_end_uid=None):
        """Public pattern builder with forensic multi-expiry analysis.

        Backward-compatible single-expiry fields remain available. When no
        expiry filter is requested, all relevant expiries are analyzed and
        their relative behavior is attached to the pattern.
        """
        if snapshot_start_uid and snapshot_end_uid:
            st=self.raw.get_snapshot_by_uid(snapshot_start_uid)
            en=self.raw.get_snapshot_by_uid(snapshot_end_uid)
            start_ts=(st or {}).get("market_timestamp_sort") or (st or {}).get("market_timestamp")
            end_ts=(en or {}).get("market_timestamp_sort") or (en or {}).get("market_timestamp")
            if start_ts and end_ts:
                multi=self._forensic_multi_expiry_analysis(instrument,str(start_ts),str(end_ts))
        else:
            t=_timestamp(boundary)
            if t:
                start=(t-timedelta(minutes=int(lookback_minutes))).strftime("%Y-%m-%d %H:%M:%S")
                end=t.strftime("%Y-%m-%d %H:%M:%S")
                multi=self._forensic_multi_expiry_analysis(instrument,start,end)
            else:
                multi={"status":"INVALID_TIMESTAMP","expiry_count":0,"expiries":[]}

        # The selected event expiry remains the event identity. If no explicit
        # expiry was supplied, retain the previous behavior for legacy fields
        # while adding the full multi-expiry forensic layer.
        primary=expiry
        if primary is None and multi.get("expiries"):
            primary=multi["expiries"][0]
        base=self._build_pattern_single_expiry(
            instrument,boundary,lookback_minutes,primary,
            snapshot_start_uid=snapshot_start_uid,snapshot_end_uid=snapshot_end_uid
        )
        base["multi_expiry_analysis"]=multi
        base["analysis_expiries"]=multi.get("expiries",[])
        base["event_expiry"]=expiry
        base["forensic_analysis"]=True
        return base

    def _build_pattern_single_expiry(self,instrument,boundary,lookback_minutes=DEFAULT_LOOKBACK_MINUTES,expiry=None,
                      snapshot_start_uid=None,snapshot_end_uid=None):
        t=_timestamp(boundary)
        if t is None: raise ValueError(f"Invalid timestamp: {boundary}")
        snapshot_mode=bool(snapshot_start_uid and snapshot_end_uid)
        if snapshot_mode:
            headers=self.raw.get_snapshots_between_uids(instrument,snapshot_start_uid,snapshot_end_uid,expiry=expiry)
            features=[snapshot_features(h,self.raw.get_strikes_for_snapshot(instrument,h["snapshot_id"])) for h in headers]
            points=bins_for_snapshot_count(len(headers))
            selected,coverage=self._time_normalize_features(headers,features,points=points)
            boundary_header=self.raw.get_snapshot_by_uid(snapshot_end_uid)
            if boundary_header:
                t=_timestamp(boundary_header.get("market_timestamp_sort") or boundary_header.get("market_timestamp")) or t
        else:
            # Resample resolution adapts to this event's own time lookback.
            points=bins_for_lookback(lookback_minutes)
            start=(t-timedelta(minutes=int(lookback_minutes))).strftime("%Y-%m-%d %H:%M:%S")
            end=t.strftime("%Y-%m-%d %H:%M:%S")
            headers,features=self._headers_and_features(instrument,start,end,expiry)
            selected,coverage=self._time_normalize_features(headers,features,points=points)
        transitions=self._transition_sequence(selected)

        # Pattern 1 — IMMEDIATE: the single market snapshot at/nearest the
        # move-start boundary. It describes the option-chain configuration
        # "as of that moment", including ATM-relative CE/PE relationships.
        # IMMEDIATE PATTERN boundary rule:
        # use the last actual market observation AT OR BEFORE the recorded
        # move-start timestamp. Never use a post-start observation.
        immediate_header=(self.raw.get_snapshot_by_uid(snapshot_end_uid) if snapshot_mode else
                          self._latest_header_at_or_before(instrument,t,expiry))
        immediate=None
        if immediate_header:
            immediate_strikes=self.raw.get_strikes_for_snapshot(
                instrument, immediate_header["snapshot_id"]
            )
            immediate=snapshot_features(immediate_header,immediate_strikes)

        # Pattern 2 — SEQUENTIAL: what developed during the preceding
        # lookback window. Irregular snapshot counts are normalized into
        # fixed temporal positions (bin count adaptive -- see `points` above).
        sequential=normalize_pattern(transitions,coverage,points=points)
        joint_research=self._joint_research(transitions,immediate)

        return {
            "headers":headers,"transitions":transitions,
            "immediate":immediate,
            "sequential":sequential,
            "normalized":sequential,  # backward-compatible alias
            "points":len(features),"resampled_points":points,
            "data_coverage":coverage,
            "start":headers[0].get("market_timestamp") if headers else None,
            "end":headers[-1].get("market_timestamp") if headers else None,
            "boundary_timestamp": t.strftime("%Y-%m-%d %H:%M:%S"),
            "immediate_boundary_rule": "latest_market_observation_at_or_before_move_start",
            "strike_reference": "ATM_RELATIVE_DYNAMIC",
            "microstructure_features": [
                "bid","ask","bid_qty","ask_qty","spread","spread_pct","book_imbalance"
            ],
            "joint_research":joint_research,
        }

    def _latest_header_at_or_before(self,instrument,boundary,expiry=None):
        """Return the latest stored market observation at/before boundary.

        When expiry is not supplied by the event, select the expiry with the
        greatest number of observations in the same bounded pre-boundary
        window, matching the expiry-selection rule used by _headers_and_features
        and _mark_raw_window. This avoids querying the literal expiry value
        ``None`` and silently returning no snapshot.
        """
        t=_timestamp(boundary)
        if t is None:
            return None
        if expiry:
            headers=self.raw.get_snapshots_for_expiry(instrument,expiry,ascending=True)
        else:
            day_start=t.replace(hour=0,minute=0,second=0,microsecond=0)
            headers=self.raw.get_snapshots_in_range(
                instrument,
                day_start.strftime("%Y-%m-%d %H:%M:%S"),
                t.strftime("%Y-%m-%d %H:%M:%S"),
            )
            if not headers:
                return None
            counts={}
            for h in headers:
                key=str(h.get("expiry",""))
                counts[key]=counts.get(key,0)+1
            chosen=max(counts,key=counts.get)
            headers=[h for h in headers if str(h.get("expiry",""))==chosen]
        eligible=[]
        for h in headers:
            ht=_timestamp(h.get("market_timestamp_sort") or h.get("market_timestamp"))
            if ht is not None and ht <= t:
                eligible.append((ht,h))
        return max(eligible,key=lambda x:x[0])[1] if eligible else None

    def _nearest_header(self,instrument,timestamp,expiry=None):
        t=_timestamp(timestamp)
        if t is None: return None
        lo=(t-timedelta(minutes=2)).strftime("%Y-%m-%d %H:%M:%S")
        hi=(t+timedelta(minutes=2)).strftime("%Y-%m-%d %H:%M:%S")
        hs=self.raw.get_snapshots_in_range(instrument,lo,hi)
        if expiry: hs=[h for h in hs if str(h.get("expiry",""))==str(expiry)]
        if not hs: return None
        return min(hs,key=lambda h:abs((_timestamp(h.get("market_timestamp_sort") or h.get("market_timestamp"))-t).total_seconds()))

    def _option_returns(self,instrument,start_ts,end_ts,expiry=None):
        """Return option LTP returns using observations at/before both boundaries.

        Historical move recording must never pull an observation from after a
        user-supplied boundary. This is a labeling/research calculation, so
        the user's start/end timestamps remain authoritative.
        """
        a=self._latest_header_at_or_before(instrument,start_ts,expiry)
        b=self._latest_header_at_or_before(instrument,end_ts,expiry)
        if not a or not b:
            return {}
        ar={round(float(r["strike"]),4):r for r in self.raw.get_strikes_for_snapshot(instrument,a["snapshot_id"])}
        br={round(float(r["strike"]),4):r for r in self.raw.get_strikes_for_snapshot(instrument,b["snapshot_id"])}
        candidates=sorted(set(ar)&set(br))
        result={}
        for strike in candidates:
            for side in ("ce","pe"):
                s=_num(ar[strike].get(f"{side}_ltp")); e=_num(br[strike].get(f"{side}_ltp"))
                if s is not None and e is not None and s>0:
                    result[f"{side}:{strike}"]=(e-s)/s*100.0
        return result

    @staticmethod
    def _percentile_rank(value, values, higher_is_better=True):
        vals=[float(v) for v in values if v is not None and math.isfinite(float(v))]
        if value is None or not vals:
            return 0.0
        if len(vals)==1:
            return 1.0
        vals=sorted(vals)
        rank=sum(1 for v in vals if v <= value)/len(vals)
        return rank if higher_is_better else 1.0-rank

    @staticmethod
    def _quote_quality(row, side):
        prefix=str(side).lower()
        bid=_num(row.get(f"{prefix}_bid"))
        ask=_num(row.get(f"{prefix}_ask"))
        bid_qty=_num(row.get(f"{prefix}_bid_qty"))
        ask_qty=_num(row.get(f"{prefix}_ask_qty"))
        ltp=_num(row.get(f"{prefix}_ltp"))
        fields=[bid,ask,bid_qty,ask_qty,ltp]
        completeness=sum(v is not None for v in fields)/5.0
        spread_pct=None
        if bid is not None and ask is not None and ltp is not None and abs(ltp)>1e-12:
            spread_pct=max(0.0,(ask-bid)/abs(ltp))
        tightness=0.0 if spread_pct is None else max(0.0,1.0-min(spread_pct/0.10,1.0))
        return completeness, tightness, spread_pct

    def analyze_historical_move_options(
        self, instrument, move_start, move_end, lookback_minutes,
        expiry=None
    ):
        """Analyze the complete historical CE/PE chain for a confirmed move.

        This is intentionally separate from live matching. The user supplies
        the move boundaries and lookback; this method determines the strongest
        CE and strongest PE representation of that already-known move.

        Ranking is transparent and reproducible:
          60% option return percentile during the confirmed move
          15% volume-growth percentile
          10% absolute OI-change percentile
          10% quote-quality/tightness
           5% direction alignment with the underlying move

        CE and PE are ranked independently first. Best CE and Best PE are
        both retained; the actionable Best is constrained by underlying
        direction (UP -> CE, DOWN -> PE). The raw cross-side winner is also
        retained as forensic evidence. Up to three candidates per side are
        stored so the selection is auditable.
        """
        instrument=str(instrument).strip().upper()
        start_h=self._latest_header_at_or_before(instrument,move_start,expiry)
        if not start_h:
            return {"status":"INSUFFICIENT_DATA","reason":"No historical snapshot at/before move start."}
        chosen_expiry=expiry or start_h.get("expiry")
        end_h=self._latest_header_at_or_before(instrument,move_end,chosen_expiry)
        if not end_h:
            return {"status":"INSUFFICIENT_DATA","reason":"No historical snapshot at/before move end."}

        start_rows={round(float(r["strike"]),4):r for r in self.raw.get_strikes_for_snapshot(instrument,start_h["snapshot_id"])
                    if _num(r.get("strike")) is not None}
        end_rows={round(float(r["strike"]),4):r for r in self.raw.get_strikes_for_snapshot(instrument,end_h["snapshot_id"])
                  if _num(r.get("strike")) is not None}
        strikes=sorted(set(start_rows)&set(end_rows))
        if not strikes:
            return {"status":"INSUFFICIENT_DATA","reason":"No common strikes between move boundaries.",
                    "expiry":chosen_expiry}

        underlying_start=_num(start_h.get("underlying_value"))
        underlying_end=_num(end_h.get("underlying_value"))
        underlying_return=_pct(underlying_end,underlying_start)
        direction=("UP" if underlying_return is not None and underlying_return>0
                   else "DOWN" if underlying_return is not None and underlying_return<0
                   else "FLAT")

        candidates=[]
        for strike in strikes:
            for side in ("CE","PE"):
                p=side.lower()
                sr=start_rows[strike]; er=end_rows[strike]
                sltp=_num(sr.get(f"{p}_ltp")); eltp=_num(er.get(f"{p}_ltp"))
                if sltp is None or eltp is None or sltp<=0:
                    continue
                ret=(eltp-sltp)/sltp*100.0
                sv=_num(sr.get(f"{p}_volume")); ev=_num(er.get(f"{p}_volume"))
                so=_num(sr.get(f"{p}_oi")); eo=_num(er.get(f"{p}_oi"))
                vol_growth=((ev-sv)/abs(sv)*100.0) if sv is not None and ev is not None and abs(sv)>1e-12 else None
                oi_change=((eo-so)/abs(so)*100.0) if so is not None and eo is not None and abs(so)>1e-12 else None
                sq,st,ss=self._quote_quality(sr,side)
                eq,et,es=self._quote_quality(er,side)
                quote_quality=(sq+eq)/2.0
                quote_tightness=(st+et)/2.0
                # A move's directional side is informative, but both CE and PE
                # are still ranked independently. It never filters a side out.
                direction_alignment=1.0 if (
                    (direction=="UP" and side=="CE") or
                    (direction=="DOWN" and side=="PE")
                ) else 0.0
                candidates.append({
                    "side":side,"strike":strike,
                    "start_ltp":sltp,"end_ltp":eltp,"return_pct":ret,
                    "volume_start":sv,"volume_end":ev,"volume_growth_pct":vol_growth,
                    "oi_start":so,"oi_end":eo,"oi_change_pct":oi_change,
                    "start_spread_pct":ss,"end_spread_pct":es,
                    "quote_quality":quote_quality,"quote_tightness":quote_tightness,
                    "direction_alignment":direction_alignment,
                })

        if not candidates:
            return {"status":"INSUFFICIENT_DATA","reason":"No CE/PE candidates have valid LTP at both boundaries.",
                    "expiry":chosen_expiry}

        # Percentile pools are side-independent so CE/PE remain directly comparable.
        returns=[c["return_pct"] for c in candidates]
        vols=[c["volume_growth_pct"] for c in candidates if c["volume_growth_pct"] is not None]
        ois=[abs(c["oi_change_pct"]) for c in candidates if c["oi_change_pct"] is not None]

        for c in candidates:
            c["return_rank"]=self._percentile_rank(c["return_pct"],returns)
            c["volume_rank"]=self._percentile_rank(c["volume_growth_pct"],vols)
            c["oi_rank"]=self._percentile_rank(abs(c["oi_change_pct"]) if c["oi_change_pct"] is not None else None,ois)
            c["score"]=round(
                100.0*(
                    0.60*c["return_rank"]+
                    0.15*c["volume_rank"]+
                    0.10*c["oi_rank"]+
                    0.10*((c["quote_quality"]+c["quote_tightness"])/2.0)+
                    0.05*c["direction_alignment"]
                ),4
            )

        side_results={}
        side_top3={}
        for side in ("CE","PE"):
            pool=sorted([c for c in candidates if c["side"]==side],
                        key=lambda c:(c["score"],c["return_pct"]), reverse=True)
            if pool:
                side_results[side]=pool[0]
                side_top3[side]=pool[:3]

        if not side_results:
            return {"status":"INSUFFICIENT_DATA","reason":"No side-level candidate survived analysis.",
                    "expiry":chosen_expiry}

        directional_side=("CE" if direction=="UP" else "PE" if direction=="DOWN" else None)
        counter_side=("PE" if directional_side=="CE" else "CE" if directional_side=="PE" else None)
        directional_best=side_results.get(directional_side) if directional_side else None
        counter_best=side_results.get(counter_side) if counter_side else None
        raw_overall=max(side_results.values(),key=lambda c:(c["score"],c["return_pct"]))
        actionable_best=directional_best or raw_overall
        ranked=sorted(candidates,key=lambda c:(c["score"],c["return_pct"]),reverse=True)
        return {
            "status":"READY",
            "expiry":chosen_expiry,
            "start_observation":start_h.get("market_timestamp"),
            "end_observation":end_h.get("market_timestamp"),
            "underlying_start":underlying_start,
            "underlying_end":underlying_end,
            "underlying_return_pct":underlying_return,
            "direction":direction,
            "lookback_minutes":int(lookback_minutes),
            "best":actionable_best,
            "raw_overall_best":raw_overall,
            "best_ce":side_results.get("CE"),
            "best_pe":side_results.get("PE"),
            "top_ce":side_top3.get("CE",[]),
            "top_pe":side_top3.get("PE",[]),
            "directional_side":directional_side,
            "counter_direction_side":counter_side,
            "directional_best":directional_best,
            "counter_direction_best":counter_best,
            "candidate_count":len(candidates),
            "ranking_method":{
                "return_pct":0.60,
                "volume_growth_pct":0.15,
                "absolute_oi_change_pct":0.10,
                "quote_quality_and_tightness":0.10,
                "direction_alignment":0.05,
            },
            "candidates":ranked[:100],
        }

    def set_strike_prior(self, prior):
        """Install the learned (side, offset) -> score-bonus table (see strike_learning.py).
        ``prior`` may use the stored "CE|0" keys or tuple keys; an empty/None value clears it."""
        import strike_learning as _sl
        if not prior:
            self._strike_prior = {}
        elif all(isinstance(k, tuple) for k in prior):
            self._strike_prior = dict(prior)
        else:
            self._strike_prior = _sl.prior_lookup(prior)

    # ------------------------------------------------------------------ strike forensics (learned strike selection)
    def set_strike_model(self, model):
        self._strike_model = model if isinstance(model, dict) else {}
        self._apply_spot_rule((self._strike_model or {}).get("spot_rule"))

    @staticmethod
    def _apply_spot_rule(rule):
        """Relax (or restore) the early-entry 'spot must not oppose' check from what your option blasts looked like."""
        relax = bool((rule or {}).get("relax"))
        if relax:
            _ab.CFG["spot_oppose_sd"] = 99.0
        else:
            _ab.CFG["spot_oppose_sd"] = _AB_SPOT_OPPOSE_DEFAULT

    def _get_strike_model(self):
        m = self.__dict__.get("_strike_model")
        if m is None:
            try:
                m = _sf.load() or {}
            except Exception:
                m = {}
            self._strike_model = m
        return m

    def _chain_candidates(self, instrument, end_h, prev_h):
        """Tradable near-ATM candidate rows per side from one chain snapshot (``end_h``) and the snapshot before
        it (``prev_h``, for growth figures). Same universe and fields the live ranker uses. -> (rows, spot, step)"""
        end_list = self.raw.get_strikes_for_snapshot(instrument, end_h["snapshot_id"])
        prev_list = self.raw.get_strikes_for_snapshot(instrument, prev_h["snapshot_id"]) if prev_h else []
        end_rows = {round(float(r["strike"]), 4): r for r in end_list if _num(r.get("strike")) is not None}
        prev_rows = {round(float(r["strike"]), 4): r for r in prev_list if _num(r.get("strike")) is not None}
        spot = _num(end_h.get("underlying_value"))
        step = _strike_step(end_list)
        out = {"CE": [], "PE": []}
        for strike, er in end_rows.items():
            if spot is not None and step and abs((strike - spot) / step) > RECO_MAX_OFFSET_STEPS + 0.5:
                continue
            sr = prev_rows.get(strike) or {}
            for side in ("CE", "PE"):
                pr = side.lower()
                ltp = _num(er.get(f"{pr}_ltp"))
                if ltp is None or ltp <= 0:
                    continue
                if not _lf_quote_quality(_num(er.get(f"{pr}_bid")), _num(er.get(f"{pr}_ask")))[0]:
                    continue
                if not (((_num(er.get(f"{pr}_volume")) or 0) > 0) or ((_num(er.get(f"{pr}_oi")) or 0) > 0)):
                    continue
                sv, ev = _num(sr.get(f"{pr}_volume")), _num(er.get(f"{pr}_volume"))
                so, eo = _num(sr.get(f"{pr}_oi")), _num(er.get(f"{pr}_oi"))
                _q, _t, sp = self._quote_quality(er, side)
                out[side].append({
                    "side": side, "strike": strike, "ltp": ltp, "volume": ev, "oi": eo,
                    "delta": _num(er.get(f"{pr}_delta")), "theta": _num(er.get(f"{pr}_theta")), "iv": _num(er.get(f"{pr}_iv")),
                    "spread_pct": sp,
                    "volume_growth_pct": ((ev - sv) / abs(sv) * 100.0) if sv is not None and ev is not None and abs(sv) > 1e-12 else None,
                    "oi_change_pct": ((eo - so) / abs(so) * 100.0) if so is not None and eo is not None and abs(so) > 1e-12 else None,
                })
        anchor = (round(spot / step) * step) if (spot is not None and step) else None
        for side in out:
            _sf.featurize(out[side], side, anchor, step)
        return out, spot, step

    def build_strike_samples(self, alerts=None, trades=None, max_events=300):
        """Labelled strike samples for strike_forensics: events (paid vs other strikes, weighted by how their
        alerts did) and closed trades (good / bad). Reads only history; never touches live alert state."""
        alerts = alerts if alerts is not None else self.list_alerts(5000)
        # verdict trust per event, one pass over the alerts
        worked, failed = {}, {}
        for a in alerts:
            oc = str(a.get("outcome") or "").upper()
            if oc not in ("WORKED", "FAILED"):
                continue
            for eid in str(a.get("matched_event_ids") or "").split(","):
                eid = eid.strip()
                if eid:
                    d = worked if oc == "WORKED" else failed
                    d[eid] = d.get(eid, 0) + 1
        hdr_cache = {}
        def headers(inst, exp):
            k = (inst, exp)
            if k not in hdr_cache:
                hdr_cache[k] = self.raw.get_snapshots_for_expiry(inst, exp, ascending=True) if exp else []
            return hdr_cache[k]
        def prev_of(inst, exp, h):
            hs = headers(inst, exp)
            for i, x in enumerate(hs):
                if x.get("snapshot_id") == h.get("snapshot_id"):
                    return hs[i - 1] if i > 0 else None
            return None
        samples = []
        events = [e for e in self.list_events() if str(e.get("status") or "ACTIVE").upper() == "ACTIVE"][:max_events]
        for ev in events:
            try:
                inst, exp = ev.get("instrument"), ev.get("expiry")
                d = str(ev.get("direction") or "").upper()
                side = "CE" if d == "UP" else "PE" if d == "DOWN" else None
                if not side or not inst:
                    continue
                sh = self._latest_header_at_or_before(inst, ev.get("move_start"), exp)
                if not sh:
                    continue
                exp = exp or sh.get("expiry")
                eh = self._latest_header_at_or_before(inst, ev.get("move_end"), exp)
                if not eh or eh.get("snapshot_id") == sh.get("snapshot_id"):
                    continue
                cands, _spot, step_ = self._chain_candidates(inst, sh, prev_of(inst, exp, sh))
                end_rows = {round(float(r["strike"]), 4): r for r in self.raw.get_strikes_for_snapshot(inst, eh["snapshot_id"])
                            if _num(r.get("strike")) is not None}
                pr = side.lower()
                rows = []
                for c in cands[side]:
                    e = _num((end_rows.get(c["strike"]) or {}).get(f"{pr}_ltp"))
                    if e is None or c["ltp"] < _sf.CFG["min_premium"]:
                        continue
                    c["ret"] = (e - c["ltp"]) / c["ltp"] * 100.0
                    rows.append(c)
                if len(rows) < 4:
                    continue
                top = sorted(rows, key=lambda c: c["ret"], reverse=True)[:_sf.CFG["paid_top_n"]]
                paid = {id(c) for c in top if c["ret"] >= _sf.CFG["min_paid_return_pct"]}
                if not paid:
                    continue
                eid = str(ev.get("event_id"))
                w_ok, w_bad = worked.get(eid, 0), failed.get(eid, 0)
                trust = 0.5 + (w_ok + 1.0) / (w_ok + w_bad + 2.0)          # 0.5 .. 1.5; 1.0 when no verdicts yet
                # same-side NEIGHBOURS of a paid strike that did not pay are the most informative negatives (they
                # looked just as good); they count more than far-away strikes. Total "other" weight is unchanged.
                paid_k = [c["strike"] for c in rows if id(c) in paid]
                reach = _sf.CFG["neighbour_steps"] * (step_ or 0.0) + 1e-9
                boost = {id(c): (_sf.CFG["neighbour_boost"] if step_ and any(abs(c["strike"] - k) <= reach for k in paid_k) else 1.0)
                         for c in rows if id(c) not in paid}
                boost_sum = sum(boost.values()) or 1.0
                for c in rows:
                    is_paid = id(c) in paid
                    samples.append({"side": side, "group": f"E{int(ev.get('event_id') or 0):09d}", "f": c["f"],
                                    "label": 1 if is_paid else 0,
                                    "w": trust if is_paid else trust * len(paid) * boost[id(c)] / boost_sum,
                                    "strike": c["strike"], "ret": c["ret"]})
            except Exception:
                _log.warning("strike forensics skipped event %s", ev.get("event_id"), exc_info=True)
        # good / bad closed trades: features of the strike that was actually traded, at alert time
        by_id = {str(a.get("alert_id")): a for a in alerts}
        for aid, rec in (trades or {}).items():
            try:
                if str(rec.get("status")).upper() != "CLOSED":
                    continue
                pnl = _num(rec.get("pnl_pct"))
                a = by_id.get(str(aid))
                side = _sf_side(rec.get("side") or (a or {}).get("recommended_side"))
                k = _num(rec.get("strike") or (a or {}).get("recommended_strike"))
                if pnl is None or pnl == 0 or a is None or side is None or k is None:
                    continue
                if str(a.get("alert_type") or "").upper() == "FINGERPRINT" or str(a.get("match_engine") or "").upper() == "BLIND_TEST":
                    continue
                inst = a.get("instrument")
                h = self._latest_header_at_or_before(inst, a.get("market_timestamp") or a.get("created_at"), a.get("expiry"))
                if not h:
                    continue
                cands, _s, _st = self._chain_candidates(inst, h, prev_of(inst, a.get("expiry") or h.get("expiry"), h))
                row = next((c for c in cands[side] if abs(c["strike"] - k) < 1e-6), None)
                if row is None:
                    continue
                samples.append({"side": side, "group": f"T{aid}", "f": row["f"], "label": 1 if pnl > 0 else 0,
                                "w": 1.0, "strike": k, "ret": pnl})
            except Exception:
                _log.warning("strike forensics skipped trade %s", aid, exc_info=True)
        return samples

    def build_strike_model(self, alerts=None, trades=None, save=True):
        """Rebuild the learned strike model from every event, verdict and closed trade, install it, and save it."""
        model = _sf.build(self.build_strike_samples(alerts, trades))
        model["built_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        try:
            model["spot_rule"] = _gs.learn_spot_rule(self._option_event_spot_leans())
        except Exception:
            _log.warning("spot rule learning skipped", exc_info=True)
        self.set_strike_model(model)
        if save:
            try:
                _sf.save(model)
            except OSError:
                _log.warning("could not save strike model", exc_info=True)
        return model

    # ------------------------------------------------------------------ daily top-gainer scan (option-led events)
    def _option_event_spot_leans(self):
        """Pre-start spot lean (% in the option's direction) of every active OPTION event, from stored snapshots."""
        lb = int(_gs.CFG["spot_lookback"])
        leans = []
        for ev in self.list_events():
            try:
                if str(ev.get("event_source") or "").upper() != "OPTION" or str(ev.get("status") or "ACTIVE").upper() == "ERROR":
                    continue
                side = str(ev.get("option_type") or "").upper()
                inst, exp = ev.get("instrument"), ev.get("expiry")
                if side not in ("CE", "PE") or not inst or not exp:
                    continue
                hs = self.raw.get_snapshots_for_expiry(inst, exp, ascending=True)
                ms = str(ev.get("move_start") or "")[:19]
                idx = [i for i, h in enumerate(hs) if str(h.get("market_timestamp_sort") or "")[:19] <= ms]
                if not idx or idx[-1] - lb < 0:
                    continue
                b = idx[-1]
                s0, s1 = _num(hs[b - lb].get("underlying_value")), _num(hs[b].get("underlying_value"))
                if not s0 or s1 is None:
                    continue
                leans.append((s1 - s0) / s0 * 100.0 * (1.0 if side == "CE" else -1.0))
            except Exception:
                _log.warning("spot lean skipped for event %s", ev.get("event_id"), exc_info=True)
        return leans

    def scan_option_gainers(self, instrument, expiry, trading_date, cfg=None):
        """Top tradable option gainers (and their same-side losers) of one day from the stored snapshots.
        -> {"CE": [...], "PE": [...], "snapshots": n}; each gainer carries start/peak timestamps ready to record."""
        headers = self.raw.get_snapshots_for_expiry(instrument, expiry, trading_date=trading_date, ascending=True)
        snaps = []
        for h in headers:
            rows = {}
            for r in self.raw.get_strikes_for_snapshot(instrument, h["snapshot_id"]):
                k = _num(r.get("strike"))
                if k is None:
                    continue
                rows[float(k)] = {sd.lower(): {"ltp": _num(r.get(f"{sd.lower()}_ltp")), "bid": _num(r.get(f"{sd.lower()}_bid")),
                                               "ask": _num(r.get(f"{sd.lower()}_ask")), "volume": _num(r.get(f"{sd.lower()}_volume"))}
                                  for sd in ("CE", "PE")}
            snaps.append({"ts": str(h.get("market_timestamp_sort") or h.get("market_timestamp") or "")[:19],
                          "spot": _num(h.get("underlying_value")), "rows": rows})
        out = _gs.scan_day(snaps, cfg) if len(snaps) >= 3 else {"CE": [], "PE": []}
        out["snapshots"] = len(snaps)
        return out

    def record_gainer_event(self, instrument, expiry, cand):
        """Record one scanned gainer as an OPTION event (start = catchable start, end = peak). -> event_id, or None
        when this strike/side/day is already recorded."""
        side, strike = str(cand["side"]).upper(), float(cand["strike"])
        day = str(cand["start_ts"])[:10]
        for ev in self.list_events():
            if (str(ev.get("event_source") or "").upper() == "OPTION" and str(ev.get("instrument") or "").upper() == str(instrument).upper()
                    and str(ev.get("option_type") or "").upper() == side and _num(ev.get("option_strike")) == strike
                    and str(ev.get("market_date") or "")[:10] == day and str(ev.get("expiry") or "") == str(expiry or "")):
                return None
        note = (f"top-gainer scan: Rs {cand['low']:.1f} -> Rs {cand['peak']:.1f} ({cand['multiple']:.1f}x from the low, "
                f"{cand['catch_multiple']:.1f}x from the catchable start Rs {cand['start']:.1f})")
        return self.record_event(instrument, cand["start_ts"], cand["peak_ts"], expiry=expiry, event_source="OPTION",
                                 option_type=side, option_strike=strike, tags="GAINER5X" if cand.get("is_blast") else "TOPGAINER",
                                 notes=note)

    def _hist_strike_prior(self, matches, side, step, apply_learning=True):
        """{ATM offset: 0-100} - which strikes paid in the matched events, weighted by match similarity
        and by how those events have been verdict-scored. Empty when no event carries strike data."""
        if side not in ("CE", "PE") or not matches or not step:
            return {}
        acc, wsum = {}, 0.0
        for m in matches:
            ev = m.get("event") or {}
            try:
                oa = _safe_json_loads(ev.get("option_analysis_json") or "{}")
            except Exception:
                continue
            if not isinstance(oa, dict):
                continue
            base = _num(oa.get("underlying_start"))
            tops = oa.get("top_ce" if side == "CE" else "top_pe") or []
            if base is None or not tops:
                continue
            w = max(1e-6, float(m.get("similarity") or 0.0))
            sr = (m.get("learning") or {}).get("shrunk_success_rate")
            if sr is not None:
                w *= 1.0 - min(1.0, max(0.0, 0.5 - sr))
            if apply_learning:
                w *= float(m.get("learning_multiplier") or 1.0)
            per = {}
            for c in tops:
                k, sc = _num(c.get("strike")), _num(c.get("score"))
                if k is None or sc is None:
                    continue
                o = int(round((k - round(base / step) * step) / step))
                per[o] = max(per.get(o, 0.0), sc)
                for n in (o - 1, o + 1):
                    per[n] = max(per.get(n, 0.0), sc * HIST_NEIGHBOUR_CREDIT)
            if not per:
                continue
            wsum += w
            for o, v in per.items():
                acc[o] = acc.get(o, 0.0) + w * v
        return {o: v / wsum for o, v in acc.items()} if wsum > 0 else {}

    def rank_live_option_candidates(self, instrument, expiry, current_header, direction, prefer=None, hist_prior=None, atm_anchor=None):
        """Rank the current live option chain for a matched event.

        This is intentionally separate from historical event identity and from
        ``analyze_historical_move_options``.  A matched event supplies the
        direction; the live chain supplies the contracts.  Metrics are computed
        from the latest two complete snapshots so return/volume/OI changes are
        current rather than copied from the historical event.
        """
        if not current_header:
            return {"status":"INSUFFICIENT_DATA","top_ce":[],"top_pe":[]}
        current_ts=_timestamp(current_header.get("market_timestamp_sort") or current_header.get("market_timestamp"))
        if current_ts is None:
            return {"status":"INSUFFICIENT_DATA","top_ce":[],"top_pe":[]}
        headers=self.raw.get_snapshots_for_expiry(instrument, expiry, ascending=True) if expiry else []
        eligible=[]
        for h in headers:
            ht=_timestamp(h.get("market_timestamp_sort") or h.get("market_timestamp"))
            if ht is not None and ht <= current_ts:
                eligible.append((ht,h))
        if not eligible:
            return {"status":"INSUFFICIENT_DATA","top_ce":[],"top_pe":[]}
        eligible.sort(key=lambda x:x[0])
        end_h=eligible[-1][1]
        start_h=eligible[-2][1] if len(eligible) >= 2 else end_h
        start_rows={round(float(r["strike"]),4):r for r in self.raw.get_strikes_for_snapshot(instrument,start_h["snapshot_id"]) if _num(r.get("strike")) is not None}
        end_rows={round(float(r["strike"]),4):r for r in self.raw.get_strikes_for_snapshot(instrument,end_h["snapshot_id"]) if _num(r.get("strike")) is not None}
        strikes=sorted(set(start_rows)&set(end_rows))
        if not strikes:
            return {"status":"INSUFFICIENT_DATA","top_ce":[],"top_pe":[]}
        spot=_num(end_h.get("underlying_value"))
        step=_strike_step(self.raw.get_strikes_for_snapshot(instrument,end_h["snapshot_id"]))
        # The ranking universe is the FULL live chain -- there is no fixed
        # distance-from-ATM window. Deep-OTM noise (paise-level premiums whose
        # tick moves look like huge % returns) is kept out by what the live
        # data itself says about each contract instead: it must have a real
        # two-sided quote within the spread cap RIGHT NOW (liquidity_filter.
        # quote_quality), a positive start premium so the return is defined,
        # and must actually be trading (volume or OI present). A strike 10 or
        # 15 steps from ATM therefore qualifies whenever the market is truly
        # trading it, and a strike 2 steps away is excluded if it is not.
        rows=[]
        for strike in strikes:
            # Near-the-money window (see RECO_MAX_OFFSET_STEPS).
            if spot is not None and step and abs((strike-spot)/step) > RECO_MAX_OFFSET_STEPS + 0.5:
                continue
            for side in ("CE","PE"):
                pr=side.lower(); sr=start_rows[strike]; er=end_rows[strike]
                sltp=_num(sr.get(f"{pr}_ltp")); eltp=_num(er.get(f"{pr}_ltp"))
                if eltp is None or eltp <= 0:
                    continue
                # Tradability from live data (see universe comment above).
                _liq,_spr,_why=_lf_quote_quality(_num(er.get(f"{pr}_bid")),_num(er.get(f"{pr}_ask")))
                if not _liq:
                    continue
                if sltp is None or sltp <= 0:
                    continue
                _traded=((_num(er.get(f"{pr}_volume")) or 0) > 0) or ((_num(er.get(f"{pr}_oi")) or 0) > 0)
                if not _traded:
                    continue
                ret=((eltp-sltp)/sltp*100.0)
                sv=_num(sr.get(f"{pr}_volume")); ev=_num(er.get(f"{pr}_volume"))
                so=_num(sr.get(f"{pr}_oi")); eo=_num(er.get(f"{pr}_oi"))
                vg=((ev-sv)/abs(sv)*100.0) if sv is not None and ev is not None and abs(sv)>1e-12 else None
                oc=((eo-so)/abs(so)*100.0) if so is not None and eo is not None and abs(so)>1e-12 else None
                q,t,sp=self._quote_quality(er,side)
                align=1.0 if ((str(direction).upper() in ("UP","BULL","BULLISH") and side=="CE") or (str(direction).upper() in ("DOWN","BEAR","BEARISH") and side=="PE")) else 0.0
                rows.append({"side":side,"strike":strike,"ltp":eltp,"return_pct":ret,"volume":ev,"oi":eo,"delta":_num(er.get(f"{pr}_delta")),"theta":_num(er.get(f"{pr}_theta")),"iv":_num(er.get(f"{pr}_iv")),"volume_growth_pct":vg,"oi_change_pct":oc,"quote_quality":q,"quote_tightness":t,"spread_pct":sp,"direction_alignment":align,"relative_strike_offset":round((strike-spot)/step,2) if spot is not None and step else None})
        if not rows:
            return {"status":"INSUFFICIENT_DATA","top_ce":[],"top_pe":[]}
        returns=[r["return_pct"] for r in rows if r["return_pct"] is not None]
        vols=[r["volume_growth_pct"] for r in rows if r["volume_growth_pct"] is not None]
        ois=[abs(r["oi_change_pct"]) for r in rows if r["oi_change_pct"] is not None]
        W=RECO_WEIGHTS
        _anchor_f=atm_anchor if atm_anchor is not None else ((round(spot/step)*step) if (spot is not None and step) else None)
        _model=self._get_strike_model()
        for side_name in ("CE","PE"):
            side_rows=[r for r in rows if r["side"]==side_name]
            _sf.featurize(side_rows,side_name,_anchor_f,step)
            _ms=((_model or {}).get("sides") or {}).get(side_name) or {}
            _model_side=_ms if _ms.get("status")=="READY" else None
            vol_lv=[r["volume"] for r in side_rows if r["volume"] is not None]
            oi_lv=[r["oi"] for r in side_rows if r["oi"] is not None]
            for r in side_rows:
                # Delta: stored/model delta when present, else a moneyness proxy
                # from the strike's distance to spot (steps OTM -> lower delta).
                d=abs(r["delta"]) if r["delta"] is not None else None
                if d is None:
                    off=r.get("relative_strike_offset")
                    if off is not None:
                        otm=off if side_name=="CE" else -off
                        d=min(0.95,max(0.05,0.50-0.12*otm))
                r["abs_delta"]=None if d is None else round(d,4)
                delta_fit=(max(0.0,1.0-abs(d-RECO_TARGET_DELTA)/RECO_DELTA_TOLERANCE) if d is not None else 0.0)
                # Theta burden: daily decay as a share of premium (lower is better).
                th=r.get("theta"); lt=r.get("ltp")
                theta_ok=(max(0.0,1.0-min(abs(th)/lt/0.10,1.0)) if th is not None and lt else 0.5)
                rr=self._percentile_rank(r["return_pct"],returns) if returns else 0.0
                vg=self._percentile_rank(r["volume_growth_pct"],vols) if vols else 0.0
                oc=self._percentile_rank(abs(r["oi_change_pct"]) if r["oi_change_pct"] is not None else None,ois) if ois else 0.0
                vd=self._percentile_rank(r["volume"],vol_lv) if vol_lv else 0.0
                od=self._percentile_rank(r["oi"],oi_lv) if oi_lv else 0.0
                comps={"delta_fit":delta_fit,"spread_tightness":r["quote_tightness"],
                       "quote_completeness":r["quote_quality"],"volume_depth":vd,"oi_depth":od,
                       "volume_growth":vg,"oi_change":oc,"direction_alignment":r["direction_alignment"],
                       "theta_burden":theta_ok,"return_pct":rr}
                r["delta_fit"]=round(delta_fit,4)
                r["score"]=round(100.0*sum(W[k]*comps[k] for k in W),4)
                _hp=(hist_prior or {}).get(side_name)
                _o=((r["strike"]-atm_anchor)/step) if (atm_anchor is not None and step) else r.get("relative_strike_offset")
                r["live_score"]=r["score"]
                parts=[(STRIKE_BLEND["live"],r["live_score"])]
                if _hp:
                    # offset from the STABLE ATM anchor (not raw spot) so the choice cannot flap at a midpoint
                    r["hist_score"]=round(float(_hp.get(int(round(_o)),0.0)) if _o is not None else 0.0,4)
                    parts.append((STRIKE_BLEND["hist"],r["hist_score"]))
                if _model_side is not None:
                    r["model_score"]=_sf.score(_model_side,r.get("f"))
                    if r["model_score"] is not None:
                        r["model_score"]=round(r["model_score"],4)
                        parts.append((STRIKE_BLEND["model"],r["model_score"]))
                if len(parts)>1:
                    _wsum=sum(w for w,_ in parts)
                    r["score"]=round(sum(w*v for w,v in parts)/_wsum,4)
                # Learned from YOUR closed trades (strike_learning.py): a small, capped bonus/penalty
                # per (side, ATM offset) that only breaks close calls. 0 until enough trades exist.
                _off=r.get("relative_strike_offset")
                _bonus=(self.__dict__.get("_strike_prior") or {}).get((side_name,int(round(_off)))) if _off is not None else None
                if _bonus:
                    r["strike_prior_bonus"]=round(float(_bonus),3)
                    r["score"]=round(r["score"]+float(_bonus),4)
        _ranked={side:sorted((r for r in rows if r["side"]==side),key=lambda r:(r["score"],r["return_pct"] if r["return_pct"] is not None else float("-inf")),reverse=True) for side in ("CE","PE")}
        top={side:_ranked[side][:3] for side in ("CE","PE")}
        # Recommended strike per side = the live-chain winner. If the caller
        # passes the strike it recommended last time (`prefer`), keep it unless
        # the new winner beats it by more than the hysteresis margin, so a
        # one-tick score wobble between two adjacent strikes cannot mint a new
        # alert each poll (recommended_strike is part of alert identity).
        recommended={}
        for side in ("CE","PE"):
            lst=_ranked[side]
            if not lst:
                continue
            pick=lst[0]
            pv=_num((prefer or {}).get(side))
            if pv is not None:
                prev=next((r for r in lst if abs(r["strike"]-pv)<1e-6),None)
                if prev is not None and (pick["score"]-prev["score"])<=RECO_HYSTERESIS_SCORE:
                    pick=prev
            recommended[side]=pick
        return {"status":"READY","start_snapshot_uid":start_h.get("snapshot_uid"),"end_snapshot_uid":end_h.get("snapshot_uid"),"start_observation":start_h.get("market_timestamp"),"end_observation":end_h.get("market_timestamp"),"top_ce":top["CE"],"top_pe":top["PE"],"recommended":recommended,"candidate_count":len(rows),"ranking_method":dict(RECO_WEIGHTS),"universe":f"NEAR_ATM_PLUS_MINUS_{RECO_MAX_OFFSET_STEPS}_STEPS_TRADABLE_ONLY","source":"CURRENT_LIVE_CHAIN"}

    @staticmethod
    def _joint_research(transitions, immediate):
        """Research the full CE+PE chain and calculate informational coupling.

        Independent CE/PE precursor ranking is retained.  In addition, CE↔PE
        co-movement is measured across matched ATM-relative offsets, using the
        same feature-change field over the same transition bins.
        """
        scores={}
        signed={}
        counts={}

        for tr in transitions or []:
            for off,vals in (tr.get("strikes") or {}).items():
                for key,value in vals.items():
                    if not isinstance(value,(int,float)) or not math.isfinite(float(value)):
                        continue
                    if key.endswith("_pct") or key.endswith("_z") or key.endswith("_ratio") or key.endswith("_vs_atm"):
                        raw=float(value); mag=abs(raw)
                        if mag<=1e-9: continue
                        full=f"{off}:{key}"
                        scores[full]=scores.get(full,0.0)+mag
                        signed[full]=signed.get(full,0.0)+raw
                        counts[full]=counts.get(full,0)+1

        ranked=sorted(scores,key=lambda k:(counts[k],scores[k]),reverse=True)[:20]
        candidates=[]
        for k in ranked:
            off,key=k.split(":",1)
            side="CE" if key.startswith("ce_") else ("PE" if key.startswith("pe_") else "GLOBAL")
            candidates.append({
                "relative_strike":off,"side":side,"feature":key,
                "occurrences":counts[k],"strength":round(scores[k],6),
                "direction":"UP" if signed[k]>=0 else "DOWN"
            })

        ce_strength=sum(x["strength"] for x in candidates if x["side"]=="CE")
        pe_strength=sum(x["strength"] for x in candidates if x["side"]=="PE")
        if ce_strength>0 and pe_strength>0:
            scope="CE_PE_COMBINED"
        elif ce_strength>0:
            scope="CE_ONLY"
        elif pe_strength>0:
            scope="PE_ONLY"
        else:
            scope="INSUFFICIENT"

        # CE↔PE co-movement score:
        # same ATM-relative offset + same feature + same transition bins.
        pair_scores=[]
        pair_details=[]
        offsets=set()
        for tr in transitions or []:
            offsets.update((tr.get("strikes") or {}).keys())

        for off in offsets:
            bases=set()
            for tr in transitions or []:
                vals=tr.get("strikes",{}).get(off,{})
                for key in vals:
                    if key.startswith("ce_") and key.endswith("_pct"):
                        bases.add(key[3:])

            for base in sorted(bases):
                ce_key=f"ce_{base}"; pe_key=f"pe_{base}"
                ce_series=[]; pe_series=[]
                for tr in transitions or []:
                    vals=tr.get("strikes",{}).get(off,{})
                    x=vals.get(ce_key); y=vals.get(pe_key)
                    if (isinstance(x,(int,float)) and math.isfinite(float(x))
                        and isinstance(y,(int,float)) and math.isfinite(float(y))):
                        ce_series.append(float(x)); pe_series.append(float(y))

                n=len(ce_series)
                if n<2: continue

                mx=sum(ce_series)/n; my=sum(pe_series)/n
                dx=[x-mx for x in ce_series]; dy=[y-my for y in pe_series]
                den=math.sqrt(sum(x*x for x in dx)*sum(y*y for y in dy))
                corr=(sum(x*y for x,y in zip(dx,dy))/den) if den>1e-12 else None
                corr_score=(corr+1.0)/2.0 if corr is not None else None

                dirs=[1.0 if (x>0)==(y>0) else 0.0
                      for x,y in zip(ce_series,pe_series)
                      if abs(x)>1e-12 and abs(y)>1e-12]
                direction_score=sum(dirs)/len(dirs) if dirs else 0.0
                score=direction_score if corr_score is None else (
                    0.70*corr_score + 0.30*direction_score
                )
                score=max(0.0,min(1.0,score))
                pair_scores.append(score)
                pair_details.append({
                    "relative_strike":off,"feature":base,"observations":n,
                    "correlation":round(corr,6) if corr is not None else None,
                    "directional_agreement":round(direction_score,6),
                    "score":round(score,6)
                })

        co_movement_score=(sum(pair_scores)/len(pair_scores)) if pair_scores else 0.0
        co_movement_score=max(0.0,min(1.0,co_movement_score))

        # Preserve the original broad scope. Add a tighter informational label.
        coupling_classification=(
            "CE_PE_COUPLED" if scope=="CE_PE_COMBINED" and co_movement_score>=0.75
            else scope
        )

        if pair_details:
            best=max(pair_details,key=lambda x:x["score"])
            candidates.append({
                "relative_strike":best["relative_strike"],
                "side":"CE↔PE",
                "feature":best["feature"],
                "occurrences":best["observations"],
                "strength":best["score"],
                "direction":"CO_MOVED",
                "co_movement_score":round(co_movement_score,6)
            })

        candidates=sorted(
            candidates,
            key=lambda x:(1 if x.get("side")=="CE↔PE" else 0,x.get("strength",0.0)),
            reverse=True
        )[:21]

        return {
            "scope":scope,
            "research_scope":coupling_classification,
            "coupling_classification":coupling_classification,
            "co_movement_score":round(co_movement_score,6),
            "co_movement_pairs":pair_details[:20],
            "ce_strength":round(ce_strength,6),
            "pe_strength":round(pe_strength,6),
            "top_precursors":candidates,
            "research_basis":"FULL_CHAIN_CE_PE_ATM_RELATIVE",
            "co_movement_method":"same_ATM_relative_offset_same_feature_time_series; 70pct_correlation_30pct_direction",
            "co_movement_informational_only":True,
            "uses_immediate_snapshot":bool(immediate),
            "uses_sequential_transitions":bool(transitions)
        }

    @staticmethod
    def _dominant_behaviour(transitions):
        scores=[]
        for m in METRICS:
            vals=[abs(float(t.get(m,0.0))) for t in transitions]
            scores.append((sum(vals)/len(vals) if vals else 0.0,m))
        scores.sort(reverse=True)
        return [{"metric":m,"mean_abs_relative_change":round(v,4)} for v,m in scores[:8] if v>0]

    @staticmethod
    def _classify_event_window(move_start, move_end, event_type="AUTO", horizon=None, entry_cutoff_minutes=None):
        """Classify an Event horizon from explicit dates/times without using future market data.

        AUTO is temporal classification only: same session -> INTRADAY;
        next-session boundary -> BTST; multiple calendar/session span -> SWING.
        The stored timestamps remain authoritative.
        """
        from datetime import datetime as _dt, timedelta as _td
        s=_dt.fromisoformat(str(move_start).strip())
        e=_dt.fromisoformat(str(move_end).strip()) if move_end else s
        requested=str(event_type or "AUTO").upper()
        if requested=="AUTO":
            days=(e.date()-s.date()).days
            if days==0: et="INTRADAY"
            elif days==1: et="BTST"
            else: et="SWING"
        else: et=requested
        hz=str(horizon or et).upper()
        cutoff=None
        if et=="BTST" and entry_cutoff_minutes is not None:
            # The caller should provide the actual market-close boundary separately in a future
            # session-calendar integration. For now, if the event ends next session, keep the
            # explicit cutoff only when it can be derived from a same-day close timestamp.
            cutoff=None
        return et,hz,cutoff

    @staticmethod
    def _normalize_lookback_contexts(primary, contexts=None):
        """Return a deterministic, positive, de-duplicated list of event-owned lookbacks.

        The first value remains the legacy ``lookback_minutes`` for backward
        compatibility. Additional values are independent research contexts.
        A global lookback is never inferred during historical matching.
        """
        vals=[]
        raw=[]
        if contexts is not None:
            raw = contexts if isinstance(contexts,(list,tuple)) else [contexts]
        if primary is not None:
            raw = [primary] + raw
        for x in raw:
            try:
                v=int(float(x))
                if v>0 and v<=1440 and v not in vals:
                    vals.append(v)
            except Exception as e:
                _log.debug("_normalize_lookback_contexts: skipping non-numeric lookback value %r: %s", x, e)
                continue
        return vals or [DEFAULT_LOOKBACK_MINUTES]

    @staticmethod
    def auto_lookback_contexts(max_minutes, snapshot_minutes=None, nested=False):
        """Build event-owned research contexts.

        ``nested=True`` is the production Event-Recorder mode: derive the
        canonical intraday nested ladder 5/10/15 minutes, capped by the
        user's selected maximum, and always include that maximum. Snapshot
        timestamps remain authoritative for the actual data available inside
        each window. The intelligence engine never assumes a fixed snapshot
        count.

        ``nested=False`` preserves the legacy observed-boundary behaviour for
        older programmatic callers/tests.
        """
        try:
            maximum=float(max_minutes)
        except Exception:
            raise ValueError("Lookback must be numeric")
        if maximum <= 0:
            raise ValueError("Lookback must be greater than zero")

        vals=[]
        if nested:
            # Canonical intraday nested analysis. These are analysis views,
            # not separate recordings. The continuous raw timeline remains
            # the source of truth.
            for v in (5, 10, 15):
                if v <= maximum:
                    vals.append(float(v))
        elif snapshot_minutes:
            for x in snapshot_minutes:
                try:
                    v=float(x)
                    if 0 < v <= maximum:
                        vals.append(v)
                except Exception:
                    continue

        # Always preserve the exact user-selected maximum boundary.
        vals.append(maximum)

        out=[]
        for v in sorted(vals):
            if float(v).is_integer():
                v=int(v)
            if v not in out:
                out.append(v)
        return out

    @staticmethod
    def _event_lookback_contexts(event):
        """Read an Event's own lookback contexts with legacy fallback."""
        raw=event.get("lookback_contexts_json")
        if raw:
            try:
                vals=_safe_json_loads(raw) if isinstance(raw,str) else raw
                vals=QuantlenseEngine._normalize_lookback_contexts(event.get("lookback_minutes"), vals)
                return vals
            except Exception as e:
                _log.warning(
                    "_event_lookback_contexts: malformed lookback_contexts_json for event_id=%s, "
                    "falling back to legacy lookback_minutes: %s",
                    event.get("event_id"), e
                )
        return QuantlenseEngine._normalize_lookback_contexts(event.get("lookback_minutes"))

    def _derive_event_directional_extremes(self, instrument, move_start, move_end=None, expiry=None):
        """Derive move direction and directional reference from observed underlying data.

        Bullish events use the LOW observed after move_start; bearish events use the
        HIGH observed after move_start. These are derived by the engine, never entered
        manually by the user.
        """
        if not move_end:
            return {"start_price": None, "end_price": None, "direction": "UNKNOWN",
                    "low_after_start": None, "low_after_start_time": None,
                    "high_after_start": None, "high_after_start_time": None,
                    "directional_reference_price": None, "directional_reference_time": None}
        headers=self.raw.get_snapshots_in_range(str(instrument).upper(), str(move_start), str(move_end))
        if expiry:
            headers=[h for h in headers if str(h.get("expiry",""))==str(expiry)]
        elif headers:
            counts={}
            for h in headers:
                key=str(h.get("expiry", ""))
                counts[key]=counts.get(key,0)+1
            chosen=max(counts,key=counts.get) if counts else ""
            headers=[h for h in headers if str(h.get("expiry",""))==chosen]
        if not headers:
            return {"start_price": None, "end_price": None, "direction": "UNKNOWN",
                    "low_after_start": None, "low_after_start_time": None,
                    "high_after_start": None, "high_after_start_time": None,
                    "directional_reference_price": None, "directional_reference_time": None}
        points=[]
        for h in headers:
            px=_num(h.get("underlying_value"))
            if px is None: px=_num(h.get("underlying_ltp"))
            if px is None: px=_num(h.get("spot"))
            if px is None: continue
            ts=str(h.get("market_timestamp_sort") or h.get("market_timestamp") or "")
            points.append((ts,px))
        if not points:
            return {"start_price": None, "end_price": None, "direction": "UNKNOWN",
                    "low_after_start": None, "low_after_start_time": None,
                    "high_after_start": None, "high_after_start_time": None,
                    "directional_reference_price": None, "directional_reference_time": None}
        points.sort(key=lambda x:x[0])

        # Underlying quality gate ------------------------------------------------
        # The event statistics must be computed from the underlying/spot series,
        # never from an option-chain value.  A single corrupted imported header
        # can otherwise create an impossible extreme (for example NIFTY ~24,000
        # with one accidental 57,678 observation).  Use a robust median cluster
        # check for index instruments; legitimate event movement remains intact,
        # while an isolated multi-fold value is excluded from HIGH/LOW/DIRECTION.
        inst=str(instrument or "").upper()
        if len(points) >= 3 and inst in {"NIFTY","BANKNIFTY","FINNIFTY","MIDCPNIFTY","SENSEX"}:
            vals=sorted(v for _,v in points)
            med=vals[len(vals)//2] if len(vals)%2 else (vals[len(vals)//2-1]+vals[len(vals)//2])/2.0
            if med > 0:
                filtered=[pt for pt in points if 0.80 <= pt[1]/med <= 1.20]
                # Only apply the filter when it leaves a usable event series.
                if len(filtered) >= max(2, int(len(points)*0.5)):
                    points=filtered

        sp=points[0][1]; ep=points[-1][1]
        direction="UP" if ep>sp else ("DOWN" if ep<sp else "UNKNOWN")
        low=min(points,key=lambda x:x[1]); high=max(points,key=lambda x:x[1])
        ref=low if direction=="UP" else high if direction=="DOWN" else (None,None)
        return {"start_price":sp,"end_price":ep,"direction":direction,
                "low_after_start":low[1],"low_after_start_time":low[0],
                "high_after_start":high[1],"high_after_start_time":high[0],
                "directional_reference_price":ref[1],"directional_reference_time":ref[0]}

    def _derive_option_event_extremes(self, instrument, option_type, strike, move_start, move_end=None, expiry=None):
        """Same result shape as _derive_event_directional_extremes, but measured on ONE option's
        own premium (the CE/PE LTP at ``strike``) instead of the spot price.

        Direction is the market direction the premium move represents:
          CE premium up -> UP,   CE premium down -> DOWN
          PE premium up -> DOWN, PE premium down -> UP
        The directional reference is the low (premium rose) or high (premium fell) of the window,
        mirroring how the spot version picks low-after-start for UP / high for DOWN.
        """
        empty={"start_price":None,"end_price":None,"direction":"UNKNOWN",
               "low_after_start":None,"low_after_start_time":None,
               "high_after_start":None,"high_after_start_time":None,
               "directional_reference_price":None,"directional_reference_time":None}
        side=str(option_type or "").upper()
        k=_num(strike)
        if not move_end or side not in ("CE","PE") or k is None:
            return empty
        col="ce_ltp" if side=="CE" else "pe_ltp"
        headers=self.raw.get_snapshots_in_range(str(instrument).upper(),str(move_start),str(move_end))
        if expiry:
            headers=[h for h in headers if str(h.get("expiry",""))==str(expiry)]
        elif headers:
            counts={}
            for h in headers:
                key=str(h.get("expiry",""))
                counts[key]=counts.get(key,0)+1
            chosen=max(counts,key=counts.get) if counts else ""
            headers=[h for h in headers if str(h.get("expiry",""))==chosen]
        points=[]
        for h in headers:
            try:
                rows=self.raw.get_strikes_for_snapshot(str(instrument).upper(),h["snapshot_id"])
            except Exception:
                continue
            row=next((r for r in rows if _num(r.get("strike")) is not None and abs(_num(r.get("strike"))-k)<1e-6),None)
            px=_num(row.get(col)) if row else None
            if px is None or px<=0:
                continue
            points.append((str(h.get("market_timestamp_sort") or h.get("market_timestamp") or ""),px))
        if not points:
            return empty
        points.sort(key=lambda x:x[0])
        sp=points[0][1]; ep=points[-1][1]
        low=min(points,key=lambda x:x[1]); high=max(points,key=lambda x:x[1])
        if ep==sp:
            direction="UNKNOWN"; ref=(None,None)
        else:
            rose=ep>sp
            direction=("UP" if rose else "DOWN") if side=="CE" else ("DOWN" if rose else "UP")
            ref=low if rose else high
        return {"start_price":sp,"end_price":ep,"direction":direction,
                "low_after_start":low[1],"low_after_start_time":low[0],
                "high_after_start":high[1],"high_after_start_time":high[0],
                "directional_reference_price":ref[1],"directional_reference_time":ref[0]}

    def _derive_event_extremes_by_source(self, instrument, move_start, move_end, expiry,
                                         event_source="SPOT", option_type=None, option_strike=None):
        """SPOT events: exactly the original spot derivation. OPTION events: the option's premium."""
        if str(event_source or "SPOT").upper()=="OPTION":
            return self._derive_option_event_extremes(instrument,option_type,option_strike,move_start,move_end,expiry)
        return self._derive_event_directional_extremes(instrument,move_start,move_end,expiry)

    def _event_lookback_snapshot_metadata(self, instrument, move_start, lookback_minutes, expiry=None, start_uid=None):
        """Return actual timestamp-derived metadata for the Event's pre-start history.

        This is deliberately based on stored timestamps, never on a fixed snapshot
        count.  It is used for UI provenance, nested context reporting, and ground
        tests.  The historical matcher remains free to use its own adaptive
        resampling over the same evidence.
        """
        inst = str(instrument or "").upper()
        start_ts = str(move_start or "")[:19]
        try:
            start_dt = datetime.fromisoformat(start_ts)
        except Exception:
            return {"count": None, "first_uid": None, "last_uid": None, "contexts": []}
        max_lb = max(0.0, float(lookback_minutes or 0))
        window_start = (start_dt - timedelta(minutes=max_lb)).strftime("%Y-%m-%d %H:%M:%S")
        headers = self.raw.get_snapshots_in_range(inst, window_start, start_ts)
        if expiry:
            headers = [h for h in headers if str(h.get("expiry") or "").strip() == str(expiry).strip()]
        headers = sorted(headers, key=lambda h: str(h.get("market_timestamp_sort") or h.get("market_timestamp") or ""))
        contexts = []
        for minutes in self.auto_lookback_contexts(max_lb, [], nested=True):
            ctx_start = start_dt - timedelta(minutes=float(minutes))
            ctx = [h for h in headers if ctx_start <= (_timestamp(h.get("market_timestamp_sort") or h.get("market_timestamp")) or datetime.min) <= start_dt]
            contexts.append({
                "minutes": float(minutes),
                "start": ctx_start.strftime("%Y-%m-%d %H:%M:%S"),
                "end": start_ts,
                "snapshot_count": len(ctx),
                "first_snapshot_uid": (ctx[0].get("snapshot_uid") if ctx else None),
                "last_snapshot_uid": (ctx[-1].get("snapshot_uid") if ctx else None),
                "first_timestamp": (ctx[0].get("market_timestamp_sort") or ctx[0].get("market_timestamp") if ctx else None),
                "last_timestamp": (ctx[-1].get("market_timestamp_sort") or ctx[-1].get("market_timestamp") if ctx else None),
            })
        return {
            "count": len(headers),
            "first_uid": headers[0].get("snapshot_uid") if headers else None,
            "last_uid": headers[-1].get("snapshot_uid") if headers else None,
            "first_timestamp": (headers[0].get("market_timestamp_sort") or headers[0].get("market_timestamp")) if headers else None,
            "last_timestamp": (headers[-1].get("market_timestamp_sort") or headers[-1].get("market_timestamp")) if headers else None,
            "contexts": contexts,
        }

    def record_event(self,instrument,move_start,move_end=None,mode="",expiry=None,
                     start_price=None,end_price=None,lookback_minutes=DEFAULT_LOOKBACK_MINUTES,
                     notes="",tags="",event_type="AUTO",horizon=None,entry_cutoff_minutes=None,
                     event_source="SPOT",option_type=None,option_strike=None,
                     underlying_instrument=None,lookback_contexts=None,lookback_mode="TIME",
                     lookback_start_snapshot_uid=None,event_snapshot_uid=None,event_start_snapshot_uid=None,
                     lookback_end_snapshot_uid=None,auto_lookback=True,progress_callback=None):
        """Record the user's observation first; pattern extraction is secondary.

        An event is valid even when M2.1 is empty. If the required raw
        snapshots already exist, process_event() immediately marks/copies
        them into the permanent event_raw.db event timeline and builds the pattern.
        """
        with self._lock:
            instrument=str(instrument).strip().upper()
            event_source=str(event_source or "SPOT").strip().upper()
            if event_source not in ("SPOT","OPTION"):
                raise ValueError("event_source must be SPOT or OPTION")
            if event_source=="OPTION":
                option_type=str(option_type or "").strip().upper()
                if option_type not in ("CE","PE"):
                    raise ValueError("An OPTION event needs option_type CE or PE")
                if _num(option_strike) is None or _num(option_strike)<=0:
                    raise ValueError("An OPTION event needs a valid option strike")
            lookback_mode=str(lookback_mode or "TIME").strip().upper()
            if lookback_mode not in ("TIME","SNAPSHOT","SNAPSHOT_RANGE"):
                raise ValueError("lookback_mode must be TIME or SNAPSHOT_RANGE")
            if lookback_mode in ("SNAPSHOT","SNAPSHOT_RANGE"):
                # Backward compatibility for older callers/databases that
                # only supplied the historical range endpoint. New UI always
                # supplies the dedicated Event Starting Point Snapshot.
                legacy_snapshot_range = not bool(event_start_snapshot_uid)
                if legacy_snapshot_range:
                    event_start_snapshot_uid = lookback_end_snapshot_uid or event_snapshot_uid
                if not event_snapshot_uid:
                    raise ValueError("Event Ending Snapshot ID is required for snapshot lookback mode")
                event_snap=self.raw.get_snapshot_by_uid(event_snapshot_uid)
                if not event_snap:
                    raise ValueError(f"Event Ending Snapshot ID not found: {event_snapshot_uid}")
                if str(event_snap.get("symbol")).upper()!=instrument:
                    raise ValueError("Event Ending Snapshot symbol does not match event symbol")
                if not event_start_snapshot_uid:
                    raise ValueError("Event Starting Point Snapshot ID is required for snapshot lookback mode")
                event_start_snap=self.raw.get_snapshot_by_uid(event_start_snapshot_uid)
                if not event_start_snap:
                    raise ValueError(f"Event Starting Point Snapshot ID not found: {event_start_snapshot_uid}")
                if str(event_start_snap.get("symbol")).upper()!=instrument:
                    raise ValueError("Event Starting Point Snapshot symbol does not match event symbol")
                if not lookback_start_snapshot_uid:
                    raise ValueError("Lookback Start Snapshot ID is required for snapshot lookback mode")
                start_snap=self.raw.get_snapshot_by_uid(lookback_start_snapshot_uid)
                if not start_snap:
                    raise ValueError(f"Lookback Start Snapshot ID not found: {lookback_start_snapshot_uid}")
                if str(start_snap.get("symbol")).upper()!=instrument:
                    raise ValueError("Lookback Start Snapshot symbol does not match event symbol")
                st=str(start_snap.get("market_timestamp_sort") or "")
                es=str(event_start_snap.get("market_timestamp_sort") or "")
                ee=str(event_snap.get("market_timestamp_sort") or "")
                if st > es:
                    raise ValueError("Lookback Snapshot must be at or before Event Starting Point Snapshot")
                if ee <= es and not legacy_snapshot_range:
                    raise ValueError("Event Ending Snapshot must be later than Event Starting Point Snapshot")
                if not expiry:
                    expiry=event_snap.get("expiry")
                # Event end remains the user-defined move boundary. The snapshot
                # range used for historical context stops at the Event Starting
                # Point Snapshot, never at the Event Ending Snapshot.
                me=ee
                lookback_end_snapshot_uid=event_start_snapshot_uid
            else:
                lookback_start_snapshot_uid=None; event_snapshot_uid=None; event_start_snapshot_uid=None; lookback_end_snapshot_uid=None
            ms=str(move_start).strip()
            me=str(move_end or "").strip() if lookback_mode=="TIME" else me
            now=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            sp=_num(start_price); ep=_num(end_price)
            derived=self._derive_event_extremes_by_source(instrument,ms,me,expiry,event_source,option_type,option_strike) if sp is None or ep is None else {
                "start_price":sp,"end_price":ep,
                "direction":"UP" if ep>sp else ("DOWN" if ep<sp else "UNKNOWN"),
                "low_after_start":None,"low_after_start_time":None,
                "high_after_start":None,"high_after_start_time":None,
                "directional_reference_price":None,"directional_reference_time":None}
            sp=derived["start_price"]; ep=derived["end_price"]
            event_type,horizon,cutoff_ts=self._classify_event_window(ms,me,event_type,horizon,entry_cutoff_minutes)
            direction=derived["direction"]
            # Automatic multi-context generation is part of Event Creation.
            # The caller may still pass explicit contexts for legacy/programmatic
            # imports, but the normal Event Creation path always discovers
            # event-owned lookback boundaries from the stored NSE observations.
            if auto_lookback:
                snapshot_minutes=[]
                # Auto-context discovery is boundary-driven for BOTH modes.
                # TIME mode discovers contexts from the actual stored snapshot
                # timestamps in [move_start-lookback, move_start]; snapshot
                # mode uses the explicitly selected snapshot range.
                try:
                    if lookback_mode in ("SNAPSHOT","SNAPSHOT_RANGE") and lookback_start_snapshot_uid and event_start_snapshot_uid:
                        rows=self.raw.get_snapshots_between_uids(
                            instrument,lookback_start_snapshot_uid,event_start_snapshot_uid,expiry=None
                        )
                        start_row=self.raw.get_snapshot_by_uid(event_start_snapshot_uid)
                        start_ts=str((start_row or {}).get("market_timestamp_sort") or (start_row or {}).get("market_timestamp") or "")
                    else:
                        start_dt=datetime.fromisoformat(str(ms)[:19])
                        start_dt=start_dt-timedelta(minutes=float(lookback_minutes))
                        rows=self.raw.get_snapshots_in_range(
                            instrument,
                            start_dt.strftime("%Y-%m-%d %H:%M:%S"),
                            ms,
                        )
                        start_ts=str(ms)
                    if rows and start_ts:
                        a=datetime.fromisoformat(start_ts[:19])
                        seen=set()
                        for r in rows:
                            ts=str(r.get("market_timestamp_sort") or r.get("market_timestamp") or "")
                            try:
                                b=datetime.fromisoformat(ts[:19])
                                mins=(a-b).total_seconds()/60.0
                                # A context boundary must be strictly before the
                                # Event Starting Point. Duplicate timestamps are
                                # collapsed; no artificial time grid is imposed.
                                key=round(mins,6)
                                if mins>0 and mins<=float(lookback_minutes) and key not in seen:
                                    seen.add(key)
                                    snapshot_minutes.append(mins)
                            except Exception:
                                continue
                except Exception as ex:
                    _log.warning("auto lookback context discovery failed for instrument=%s move_start=%s: %s", instrument, ms, ex)
                contexts=self.auto_lookback_contexts(lookback_minutes,snapshot_minutes,nested=True)
            else:
                contexts = self._normalize_lookback_contexts(lookback_minutes, lookback_contexts)
            # Always resolve/display the actual pre-start snapshot evidence.  The
            # old implementation only populated this for explicit snapshot mode,
            # which is why the Event dialog could show a blank count even though
            # the raw DB contained dozens of observations.
            lookback_meta = self._event_lookback_snapshot_metadata(
                instrument, ms, lookback_minutes, expiry=expiry,
            )
            if lookback_mode in ("SNAPSHOT","SNAPSHOT_RANGE"):
                exact_rows = self.raw.get_snapshots_between_uids(
                    instrument, lookback_start_snapshot_uid, event_start_snapshot_uid, expiry=expiry
                )
                resolved_snapshot_count = len(exact_rows)
                if resolved_snapshot_count <= 0:
                    raise ValueError("No stored snapshots exist in the selected Snapshot ID range")
                # The exact selected boundary is authoritative in snapshot mode.
                lookback_meta["count"] = resolved_snapshot_count
                if exact_rows:
                    exact_rows = sorted(exact_rows, key=lambda h: str(h.get("market_timestamp_sort") or h.get("market_timestamp") or ""))
                    lookback_meta["first_uid"] = exact_rows[0].get("snapshot_uid")
                    lookback_meta["last_uid"] = exact_rows[-1].get("snapshot_uid")
            else:
                resolved_snapshot_count = lookback_meta.get("count")
                # TIME-mode Events still preserve the exact raw snapshot
                # provenance that was actually available.  These IDs are
                # metadata only in TIME mode; they do not change the duration
                # semantics or force SNAPSHOT_RANGE replay.  This makes the
                # Event reproducible and fixes the old blank Event/Lookback
                # Snapshot fields.
                if not lookback_start_snapshot_uid:
                    lookback_start_snapshot_uid = lookback_meta.get("first_uid")
                if not event_start_snapshot_uid:
                    try:
                        start_rows = self.raw.get_nearest_snapshots(
                            instrument, ms[:10], ms[11:19], limit=1,
                            expiry=(expiry or None),
                        )
                        if start_rows:
                            event_start_snapshot_uid = start_rows[0].get("snapshot_uid")
                    except Exception:
                        event_start_snapshot_uid = None
                if not event_snapshot_uid and me:
                    try:
                        end_rows = self.raw.get_nearest_snapshots(
                            instrument, me[:10], me[11:19], limit=1,
                            expiry=(expiry or None),
                        )
                        if end_rows:
                            event_snapshot_uid = end_rows[0].get("snapshot_uid")
                    except Exception:
                        event_snapshot_uid = None
                if not lookback_end_snapshot_uid:
                    lookback_end_snapshot_uid = event_start_snapshot_uid
            row={
                "instrument":instrument,"mode":mode,"event_type":event_type,"horizon":horizon,
                "entry_cutoff_minutes":int(entry_cutoff_minutes) if entry_cutoff_minutes is not None else None,
                "entry_cutoff_timestamp":cutoff_ts,"expiry":expiry,
                "market_date":ms[:10],"move_start":ms,"move_end":me,
                "start_price":sp,"end_price":ep,"direction":direction,
                "low_after_start":derived.get("low_after_start"),
                "low_after_start_time":derived.get("low_after_start_time"),
                "high_after_start":derived.get("high_after_start"),
                "high_after_start_time":derived.get("high_after_start_time"),
                "directional_reference_price":derived.get("directional_reference_price"),
                "directional_reference_time":derived.get("directional_reference_time"),
                # Preserve the user's selected maximum lookback as the event
                # primary boundary. The generated context collection may contain
                # many shorter observed boundaries, but must never replace the
                # event's requested maximum context.
                "lookback_minutes":int(float(lookback_minutes)),
                "lookback_contexts_json":_safe_json(contexts),
                "lookback_mode":lookback_mode,
                "lookback_start_snapshot_uid":lookback_start_snapshot_uid,
                "event_snapshot_uid":event_snapshot_uid,
                "event_start_snapshot_uid":event_start_snapshot_uid,
                "lookback_end_snapshot_uid":lookback_end_snapshot_uid,
                "lookback_snapshot_count":resolved_snapshot_count,
                "pre_start_pattern":"{}","pre_end_pattern":"{}",
                "pre_start_trajectory":"[]","pre_end_trajectory":"[]",
                "pattern_summary":_safe_json({
                    "status":"PENDING","reason":"Awaiting M2.1 raw data",
                    "lookback_snapshot_metadata":lookback_meta,
                }),
                "ce_best_return":None,"ce_best_strike":None,
                "pe_best_return":None,"pe_best_strike":None,
                "reference_option":(
                    f"{option_strike}{str(option_type).upper()}"
                    if option_strike is not None and option_type else None
                ),
                "event_source":str(event_source or "SPOT").upper(),
                "underlying_instrument":str(underlying_instrument or instrument).strip().upper(),
                "option_type":str(option_type or "").upper() or None,
                "option_strike":_num(option_strike),
                "status":"PENDING",
                "notes":notes,"tags":tags,"created_at":now,"updated_at":now,
            }
            eid=self.dbm.insert_record(EVENT_DB,EVENTS_TABLE,row)
            # FIX 1: freeze the exact historical raw evidence immediately,
            # before any derived/event processing.  Event Creation must leave
            # a self-contained event_raw.db archive that survives removal of
            # market_raw.db.  This applies to BOTH TIME and SNAPSHOT modes.
            # process_event() may refresh/extend the archive later, but the
            # first creation must never depend on a later raw-db lookup.
            if progress_callback:
                progress_callback("FREEZING_RAW", 10, 100, {"event_id": eid})
            try:
                frozen_count = self._freeze_event_timeline(eid, self.get_event(eid) or row)
                _log.info(
                    "event creator: frozen raw evidence event_id=%s snapshots=%s",
                    eid, frozen_count,
                )
            except Exception as exc:
                _log.exception(
                    "event creator: raw evidence freeze failed event_id=%s", eid
                )
                try:
                    self.update_event(eid, {
                        "status": "ERROR",
                        "pattern_summary": _safe_json({
                            "status": "ERROR",
                            "reason": "event_raw_freeze_failed",
                            "error_type": type(exc).__name__,
                            "error": str(exc),
                        }),
                        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    })
                except Exception:
                    _log.exception(
                        "event creator: failed to persist freeze error event_id=%s", eid
                    )
                return eid
            # Never fail the user's event record because market data is absent
            # -- but a genuine bug in process_event should not vanish silently
            # either. Log it distinctly from the expected "not enough raw
            # snapshots yet" case (which process_event itself handles by
            # returning status=PENDING, not by raising).
            if progress_callback:
                progress_callback("PROCESSING_EVENT", 20, 100, {"event_id": eid})
            try:
                result = self.process_event(eid, progress_callback=progress_callback)
                # A frozen event with enough primary snapshots is processable.
                # Retry once if the first pass reported PENDING; this covers a
                # transient/raw-query race without changing the meaning of
                # genuine insufficient-data events.
                if str((result or {}).get("status") or "").upper() == "PENDING":
                    frozen = self.dbm.get_records(
                        EVENT_RAW_DB, EVENT_RAW_TABLE,
                        where={"event_id": int(eid), "role": "EVENT_TIMELINE"},
                        order_by="market_timestamp", ascending=True,
                    )
                    primary = [
                        r for r in frozen
                        if str(r.get("instrument") or "").upper() == symbol
                        and (not expiry or str(r.get("expiry") or "") == str(expiry))
                    ]
                    if len(primary) >= 2:
                        _log.warning(
                            "event creator: retrying event_id=%s from frozen timeline; "
                            "primary snapshots=%s", eid, len(primary)
                        )
                        result = self.process_event(eid, progress_callback=progress_callback)
            except Exception as exc:
                _log.exception(
                    "process_event failed for event_id=%s during record_event; "
                    "marking ERROR rather than masking failure as PENDING", eid
                )
                try:
                    self.update_event(eid, {
                        "status": "ERROR",
                        "pattern_summary": _safe_json({
                            "status": "ERROR",
                            "reason": "process_event_failed",
                            "error_type": type(exc).__name__,
                            "error": str(exc),
                            "event_id": eid,
                        }),
                        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    })
                except Exception:
                    _log.exception(
                        "record_event: failed to persist processing error for event_id=%s", eid
                    )
            if progress_callback:
                progress_callback("COMPLETE", 100, 100, {"event_id": eid})
            return eid

    @staticmethod
    def _event_chain_delta(prev_strikes, cur_strikes):
        """Compact deterministic delta for an option-chain state."""
        def norm(rows):
            out={}
            for r in rows or []:
                if not isinstance(r, dict): continue
                k=r.get("strike")
                if k is None: continue
                try: key=str(float(k))
                except Exception: key=str(k)
                out[key]={str(a):r.get(a) for a in sorted(r.keys()) if a not in ("id","snapshot_id")}
            return out
        a,b=norm(prev_strikes),norm(cur_strikes)
        upserts={k:v for k,v in b.items() if a.get(k)!=v}
        deletes=[k for k in a if k not in b]
        return {"upserts":upserts,"deletes":deletes}

    def _event_raw_reconstruct_rows(self, rows):
        """Reconstruct full chain state from Event Raw FULL + DELTA rows."""
        rows=sorted(rows or [], key=lambda r: (_timestamp(r.get("market_timestamp")) or datetime.max, int(r.get("mark_id") or 0)))
        state_by_expiry={}
        payload_by_expiry={}
        out=[]
        for r in rows:
            expiry=str(r.get("expiry") or "").strip()
            state=state_by_expiry.setdefault(expiry,{})
            payload=payload_by_expiry.setdefault(expiry,{})
            kind=str(r.get("storage_kind") or "FULL").upper()
            if kind=="FULL":
                try: payload=json.loads(r.get("snapshot_json") or "{}")
                except Exception: payload={}
                try: state.clear(); state.update({
                    str(float(x.get("strike")) if x.get("strike") is not None else x.get("strike")):dict(x)
                    for x in (json.loads(r.get("strikes_json") or "[]") or []) if isinstance(x,dict)
                })
                except Exception:
                    state.clear()
                payload_by_expiry[expiry]=payload
            else:
                try: d=json.loads(r.get("delta_json") or "{}")
                except Exception: d={}
                for k in d.get("deletes",[]) or []: state.pop(str(k),None)
                for k,v in (d.get("upserts") or {}).items(): state[str(k)]=dict(v)
                if d.get("underlying_value") is not None:
                    r["underlying_value"]=d.get("underlying_value")
            rr=dict(r)
            rr["base_snapshot_uid"]=r.get("base_snapshot_uid")
            rr["snapshot_json"]=_safe_json(payload_by_expiry.get(expiry,{}))
            rr["strikes_json"]=_safe_json(list(state.values()))
            rr["reconstructed"]=True
            out.append(rr)
        return out

    def _freeze_event_timeline(self, event_id, event_row):
        """Freeze the event-specific raw context into event_raw.db.

        event_raw.db is the event raw-evidence archive. It intentionally
        preserves the raw snapshot + strike payload for the event-specific
        lookback through event end. event_context.db never stores this raw
        payload; it stores only the precomputed forensic interpretation.
        """
        instrument = str(event_row.get("instrument") or "").upper()
        start = _timestamp(event_row.get("move_start"))
        end = _timestamp(event_row.get("move_end") or event_row.get("move_start"))
        if not instrument or not start or not end:
            return 0

        contexts = self._event_lookback_contexts(event_row)
        lookback = int(contexts[0]) if contexts else DEFAULT_LOOKBACK_MINUTES
        snapshot_mode = str(event_row.get("lookback_mode") or "TIME").upper() in ("SNAPSHOT","SNAPSHOT_RANGE")
        if snapshot_mode and event_row.get("lookback_start_snapshot_uid"):
            lb_snap=self.raw.get_snapshot_by_uid(event_row.get("lookback_start_snapshot_uid"))
            end_uid=(event_row.get("event_snapshot_uid") or event_row.get("event_end_snapshot_uid"))
            end_snap=self.raw.get_snapshot_by_uid(end_uid) if end_uid else None
            lb_ts=(lb_snap or {}).get("market_timestamp_sort") or (lb_snap or {}).get("market_timestamp")
            end_ts=(end_snap or {}).get("market_timestamp_sort") or (end_snap or {}).get("market_timestamp")
            window_start=str(lb_ts or start)
            window_end=str(end_ts or end)
        else:
            window_start=(start-timedelta(minutes=lookback)).strftime("%Y-%m-%d %H:%M:%S")
            window_end=end.strftime("%Y-%m-%d %H:%M:%S")
        headers = self.raw.get_snapshots_in_range(instrument, window_start, window_end)
        if not headers:
            return 0

        # Select the two nearest expiry dates dynamically from what is
        # actually present in the captured raw window. No NIFTY assumption.
        def _expiry_key(value):
            text = str(value or "").strip()
            for fmt in ("%d-%b-%Y", "%d-%B-%Y", "%Y-%m-%d"):
                try:
                    return datetime.strptime(text, fmt)
                except ValueError:
                    pass
            return datetime.max

        available_expiries = sorted(
            {str(h.get("expiry") or "").strip() for h in headers if h.get("expiry")},
            key=_expiry_key,
        )
        if not available_expiries:
            return 0

        # Preserve the event's declared expiry as the primary evidence set,
        # then add the nearest later expiry as the confirmation/reference set.
        # If the event expiry is absent from the captured window, fall back to
        # the two nearest available expiries.  This prevents an unrelated
        # earlier expiry from silently replacing the user's event expiry.
        declared_expiry = str(event_row.get("expiry") or "").strip()
        expiries=[]
        if declared_expiry and declared_expiry in available_expiries:
            expiries.append(declared_expiry)
            dkey=_expiry_key(declared_expiry)
            later=[x for x in available_expiries if _expiry_key(x) > dkey]
            if later:
                expiries.append(later[0])
        else:
            expiries=available_expiries[:2]

        count = 0
        # Each expiry is its own chain state. A delta must NEVER be applied to
        # a different expiry's chain, even when two expiries share timestamps.
        state_by_expiry = {}
        ordered = sorted([h for h in headers if str(h.get("expiry") or "").strip() in expiries],
                         key=lambda x: _timestamp(x.get("market_timestamp_sort") or x.get("market_timestamp")) or datetime.max)
        per_expiry_index = {}
        forced_uids = {
            str(event_row.get("lookback_start_snapshot_uid") or "").strip(),
            str(event_row.get("event_start_snapshot_uid") or "").strip(),
            str(event_row.get("event_snapshot_uid") or event_row.get("event_end_snapshot_uid") or "").strip(),
        }
        for h in ordered:
            expiry = str(h.get("expiry") or "").strip()
            sid = int(h["snapshot_id"])
            mt = _timestamp(h.get("market_timestamp_sort") or h.get("market_timestamp"))
            relative_seconds = int((mt - start).total_seconds()) if mt else None
            existing = self.dbm.get_record(EVENT_RAW_DB, EVENT_RAW_TABLE,
                                           where={"event_id":int(event_id),"snapshot_id":sid,"role":"EVENT_TIMELINE"})
            if existing:
                continue
            strikes=self.raw.get_strikes_for_snapshot(instrument,sid)
            idx=per_expiry_index.get(expiry,0)
            prev=state_by_expiry.get(expiry, {"strikes":[],"uid":None,"base_uid":None})
            # Every 10th unique snapshot PER EXPIRY is a checkpoint. Explicit
            # event boundaries are always FULL regardless of checkpoint position.
            is_last = not any(
                str(x.get("expiry") or "").strip()==expiry and
                (_timestamp(x.get("market_timestamp_sort") or x.get("market_timestamp")) or datetime.max) > (mt or datetime.min)
                for x in ordered
            )
            is_full = idx % 10 == 0 or is_last or str(h.get("snapshot_uid") or "").strip() in forced_uids
            if is_full:
                storage_kind="FULL"; payload=_safe_json(h.get("raw_payload") or {})
                strikes_json=_safe_json(strikes); delta_json="{}"
                base_uid=h.get("snapshot_uid") or prev["base_uid"]
            else:
                storage_kind="DELTA"; payload="{}"; strikes_json="[]"
                d=self._event_chain_delta(prev["strikes"],strikes)
                d["underlying_value"]=h.get("underlying_value")
                delta_json=_safe_json(d)
                base_uid=prev["base_uid"]
            self.dbm.insert_record(EVENT_RAW_DB,EVENT_RAW_TABLE,{
                "event_id":int(event_id),"snapshot_id":sid,"snapshot_uid":h.get("snapshot_uid") or "",
                "instrument":instrument,"market_date":str(h.get("trading_date") or event_row.get("market_date") or ""),
                "expiry":expiry,"market_timestamp":str(h.get("market_timestamp") or ""),
                "underlying_value":h.get("underlying_value"),"fetch_timestamp":h.get("fetch_timestamp"),
                "role":"EVENT_TIMELINE","relative_seconds":relative_seconds,
                "created_at":datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "snapshot_json":payload,"strikes_json":strikes_json,
                "storage_kind":storage_kind,"previous_snapshot_uid":prev["uid"],
                "base_snapshot_uid":base_uid,"delta_json":delta_json,
            })
            state_by_expiry[expiry]={"strikes":strikes,"uid":h.get("snapshot_uid") or prev["uid"],
                                     "base_uid":base_uid}
            per_expiry_index[expiry]=idx+1
            count += 1
        return count

    def _mark_raw_window(self,event_id,role,instrument,boundary,lookback_minutes,expiry=None):
        t=_timestamp(boundary)
        if not t: return []
        start=(t-timedelta(minutes=int(lookback_minutes))).strftime("%Y-%m-%d %H:%M:%S")
        end=t.strftime("%Y-%m-%d %H:%M:%S")
        headers=self.raw.get_snapshots_in_range(instrument,start,end)
        if expiry:
            headers=[h for h in headers if str(h.get("expiry",""))==str(expiry)]
        if not headers: return []
        if not expiry:
            counts={}
            for h in headers:
                counts[str(h.get("expiry",""))]=counts.get(str(h.get("expiry","")),0)+1
            chosen=max(counts,key=counts.get)
            headers=[h for h in headers if str(h.get("expiry",""))==chosen]
        for idx,h in enumerate(headers):
            sid=int(h["snapshot_id"])
            mt=_timestamp(h.get("market_timestamp_sort") or h.get("market_timestamp"))
            rel=int((mt-t).total_seconds()) if mt else None
            existing=self.dbm.get_record(EVENT_RAW_DB,EVENT_RAW_TABLE,
                                          where={"event_id":int(event_id),"snapshot_id":sid,"role":role})
            if existing: continue
            self.dbm.insert_record(EVENT_RAW_DB,EVENT_RAW_TABLE,{
                "event_id":int(event_id),"snapshot_id":sid,"snapshot_uid":h.get("snapshot_uid") or "","instrument":instrument,
                "market_date":str(h.get("trading_date") or str(h.get("market_timestamp",""))[:10]),
                "expiry":h.get("expiry"),"market_timestamp":h.get("market_timestamp"),
                "role":role,"relative_seconds":rel,
                "created_at":datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "snapshot_json":_safe_json(h.get("raw_payload") or {}),
                "strikes_json":_safe_json(self.raw.get_strikes_for_snapshot(instrument, sid)),
            })
        return headers


    @staticmethod
    def _pearson(xs, ys):
        pairs=[(float(a),float(b)) for a,b in zip(xs,ys)
               if a is not None and b is not None]
        n=len(pairs)
        if n<3:
            return None
        ax=sum(a for a,_ in pairs)/n
        ay=sum(b for _,b in pairs)/n
        num=sum((a-ax)*(b-ay) for a,b in pairs)
        denx=sum((a-ax)**2 for a,_ in pairs)
        deny=sum((b-ay)**2 for _,b in pairs)
        den=(denx*deny)**0.5
        return round(num/den,6) if den else 0.0


    @staticmethod
    def _safe_pct(new, old):
        if new is None or old is None or abs(old) < 1e-12:
            return None
        return (new-old)/abs(old)*100.0

    @staticmethod
    def _median_abs(values):
        vals=sorted(abs(float(v)) for v in values if v is not None and math.isfinite(float(v)))
        if not vals:
            return 0.0
        return vals[len(vals)//2]

    @staticmethod
    def _compute_behavior_onset(activity):
        """FIX 4: onset must never silently collapse to a bare `None`.

        Returns (onset_index, not_derived_reason, baseline, threshold).
        onset_index is not None XOR not_derived_reason is not None --
        exactly one of DERIVED (an index) or NOT_DERIVED (a labeled
        reason) is always produced, never a bare unlabeled None.

        Reasons for NOT_DERIVED:
          insufficient_transitions -- fewer than 2 transitions exist;
              there's nothing to compare a "before" against.
          no_activity -- every transition has zero behavioral activity;
              there is genuinely no behaviour to find an onset of.
          no_persistent_threshold_crossing -- activity exists and varies,
              but no transition sustained a rise above the robust
              baseline threshold (an isolated blip does not count as
              onset unless it is also the final transition).
        """
        if len(activity)<2:
            return None,"insufficient_transitions",0.0,0.0
        if not any(x>0 for x in activity):
            baseline_vals=activity[:max(1,min(5,len(activity)))]
            base=statistics.median(baseline_vals) if baseline_vals else 0.0
            return None,"no_activity",round(base,6),round(base,6)
        baseline_vals=activity[:max(1,min(5,len(activity)))]
        base=statistics.median(baseline_vals) if baseline_vals else 0.0
        deviations=[abs(x-base) for x in activity]
        dev_scale=QuantlenseEngine._median_abs(deviations) or 1.0
        threshold=base+2.0*dev_scale
        onset_index=None
        for i,x in enumerate(activity):
            if x>=threshold and (i+1<len(activity) and activity[i+1]>=threshold or i==len(activity)-1):
                onset_index=i
                break
        reason=None if onset_index is not None else "no_persistent_threshold_crossing"
        return onset_index,reason,base,threshold

    def _full_chain_behavioral_correlation(self,event_id,event,role="PRE_START"):
        """D1 behavioral event engine.

        Builds a time x relative-strike matrix from the complete CE/PE chain,
        normalizes feature changes by robust event-local scale, detects
        behavioral onset/change-points, extracts cross-strike propagation and
        CE/PE relationships, and produces an ordered sequence signature.

        Raw absolute strikes are retained in each observation. Relative offsets
        are the learning identity used for matching.
        """
        marks=self.dbm.get_records(
            EVENT_RAW_DB,EVENT_RAW_TABLE,
            where={"event_id":int(event_id),"role":role},
            order_by="relative_seconds"
        )
        if not marks:
            return {"status":"INSUFFICIENT_DATA","points":0,"role":role,
                    "behavior_onset":{"status":"NOT_DERIVED","reason":"insufficient_transitions",
                                       "transition_index":None,"relative_seconds":None,
                                       "threshold":None,"baseline":None}}

        observations=[]
        for mark in marks:
            sid=mark.get("snapshot_id")
            try:
                raw_header=self.raw.get_snapshot_by_uid(mark.get("snapshot_uid")) if mark.get("snapshot_uid") else None
                if not raw_header and sid is not None:
                    raw_header=self.raw.get_snapshot_by_id(int(sid))
                strikes=self.raw.get_strikes_for_snapshot(mark.get("instrument"), int(sid)) if sid is not None else []
            except Exception:
                raw_header, strikes = None, []
            if not raw_header or not strikes:
                continue
            spot=_num(raw_header.get("underlying_value"))
            rows=[r for r in strikes if _num(r.get("strike")) is not None]
            valid=sorted({_num(r.get("strike")) for r in rows})
            if not valid: continue

            step=_strike_step(rows)
            if not step or step<=0:
                diffs=[valid[i+1]-valid[i] for i in range(len(valid)-1) if valid[i+1]>valid[i]]
                step=statistics.median(diffs) if diffs else None
            if not step or step<=0: continue

            atm=min(valid,key=lambda s:abs(s-spot)) if spot is not None else valid[len(valid)//2]
            chain={}
            for r in rows:
                strike=_num(r.get("strike"))
                offset=int(round((strike-atm)/step))
                for side in ("CE","PE"):
                    p=side.lower()
                    chain[f"{side}:{offset}"]={
                        "side":side,"offset":offset,"strike":strike,
                        "ltp":_num(r.get(f"{p}_ltp")),
                        "oi":_num(r.get(f"{p}_oi")),
                        "chg_oi":_num(r.get(f"{p}_chg_oi")),
                        "volume":_num(r.get(f"{p}_volume")),
                        "iv":_num(r.get(f"{p}_iv")),
                        "bid":_num(r.get(f"{p}_bid")),
                        "ask":_num(r.get(f"{p}_ask")),
                        "bid_qty":_num(r.get(f"{p}_bid_qty")),
                        "ask_qty":_num(r.get(f"{p}_ask_qty")),
                    }
            observations.append({
                "timestamp":mark.get("market_timestamp"),
                "relative_seconds":_num(mark.get("relative_seconds")),
                "underlying":spot,"atm_strike":atm,"strike_step":step,
                "chain":chain
            })

        if len(observations)<3:
            return {"status":"INSUFFICIENT_DATA","points":len(observations),"role":role,
                    "behavior_onset":{"status":"NOT_DERIVED","reason":"insufficient_transitions",
                                       "transition_index":None,"relative_seconds":None,
                                       "threshold":None,"baseline":None}}

        # Transition matrix: one row per timestamp transition and one column per
        # relative-strike/feature. Missing data stays missing; it is never shifted
        # against another timestamp.
        transitions=[]
        feature_names=("ltp_pct","oi_pct","volume_pct","iv_pct","spread_pct","book_imbalance")
        for i in range(1,len(observations)):
            prev,cur=observations[i-1],observations[i]
            under_ret=self._safe_pct(cur["underlying"],prev["underlying"])
            row={
                "timestamp":cur["timestamp"],
                "relative_seconds":cur["relative_seconds"],
                "underlying_return_pct":under_ret,
                "changes":{}
            }
            common=set(prev["chain"]) & set(cur["chain"])
            for key in common:
                a,b=prev["chain"][key],cur["chain"][key]
                ltp=self._safe_pct(b["ltp"],a["ltp"])
                oi=self._safe_pct(b["oi"],a["oi"])
                vol=self._safe_pct(b["volume"],a["volume"])
                iv=self._safe_pct(b["iv"],a["iv"])
                old_mid=(a["bid"]+a["ask"])/2 if a["bid"] is not None and a["ask"] is not None else None
                new_mid=(b["bid"]+b["ask"])/2 if b["bid"] is not None and b["ask"] is not None else None
                old_spread=(a["ask"]-a["bid"]) if a["bid"] is not None and a["ask"] is not None else None
                new_spread=(b["ask"]-b["bid"]) if b["bid"] is not None and b["ask"] is not None else None
                spread=self._safe_pct(new_spread,old_spread)
                imbalance=((b["bid_qty"]-b["ask_qty"])/(b["bid_qty"]+b["ask_qty"])*100
                           if b["bid_qty"] is not None and b["ask_qty"] is not None and
                              b["bid_qty"]+b["ask_qty"]>0 else None)
                side,off=key.split(":")
                row["changes"][key]={
                    "side":side,"offset":int(off),"strike":b["strike"],
                    "ltp_pct":ltp,"oi_pct":oi,"volume_pct":vol,"iv_pct":iv,
                    "spread_pct":spread,"book_imbalance":imbalance,
                    "direction":{
                        "ltp":1 if ltp is not None and ltp>0 else (-1 if ltp is not None and ltp<0 else 0),
                        "oi":1 if oi is not None and oi>0 else (-1 if oi is not None and oi<0 else 0),
                        "volume":1 if vol is not None and vol>0 else (-1 if vol is not None and vol<0 else 0)
                    }
                }
            transitions.append(row)

        # Robust normalization: each feature is scaled by its event-local median
        # absolute transition, avoiding raw-unit mixing.
        scales={}
        for feature in feature_names:
            vals=[]
            for tr in transitions:
                for c in tr["changes"].values():
                    vals.append(c.get(feature))
            mad=self._median_abs(vals)
            scales[feature]=mad if mad>1e-9 else 1.0

        # Normalize each cell and build a behavioral strength vector.
        for tr in transitions:
            for c in tr["changes"].values():
                normalized={}
                for feature in feature_names:
                    v=c.get(feature)
                    normalized[feature]=None if v is None else max(-8.0,min(8.0,v/scales[feature]))
                c["normalized"]=normalized
                available=[abs(v) for v in normalized.values() if v is not None]
                c["behavior_strength"]=round(sum(available)/len(available),4) if available else 0.0

        # Change-point/onset: compare each transition's chain-wide activity to the
        # earlier baseline. Onset is the first persistent transition above robust
        # baseline threshold.
        activity=[]
        for tr in transitions:
            vals=[c["behavior_strength"] for c in tr["changes"].values() if c["behavior_strength"]>0]
            activity.append(sum(vals)/len(vals) if vals else 0.0)
        onset_index,onset_not_derived_reason,base,threshold=self._compute_behavior_onset(activity)

        # Cross-strike propagation: detect strong transitions ordered by relative
        # strike. This identifies movement across the chain rather than merely
        # listing timestamp rows.
        events=[]
        for ti,tr in enumerate(transitions):
            for key,c in tr["changes"].items():
                if c["behavior_strength"]>=2.0:
                    events.append({
                        "transition_index":ti,
                        "relative_seconds":tr["relative_seconds"],
                        "timestamp":tr["timestamp"],
                        "side":c["side"],"offset":c["offset"],"strike":c["strike"],
                        "behavior_strength":c["behavior_strength"],
                        "features":c["normalized"],
                        "underlying_return_pct":tr["underlying_return_pct"]
                    })

        events.sort(key=lambda x:(x["relative_seconds"] if x["relative_seconds"] is not None else 0,
                                  -x["behavior_strength"]))

        propagation=[]
        for side in ("CE","PE"):
            side_events=[e for e in events if e["side"]==side]
            for a,b in zip(side_events,side_events[1:]):
                if a["offset"]!=b["offset"]:
                    dt=None
                    if a["relative_seconds"] is not None and b["relative_seconds"] is not None:
                        dt=b["relative_seconds"]-a["relative_seconds"]
                    propagation.append({
                        "side":side,
                        "from_offset":a["offset"],"to_offset":b["offset"],
                        "from_time":a["relative_seconds"],"to_time":b["relative_seconds"],
                        "time_gap_seconds":dt,
                        "direction":"toward_atm" if abs(b["offset"])<abs(a["offset"]) else "away_from_atm",
                        "strength":round((a["behavior_strength"]+b["behavior_strength"])/2,4)
                    })
        propagation.sort(key=lambda x:(x["time_gap_seconds"] if x["time_gap_seconds"] is not None else 10**12,
                                       -x["strength"]))

        # CE↔PE same-relative-strike correlations are correctly timestamp aligned.
        def aligned_feature(side_a,side_b,offset,feature):
            xs=[]; ys=[]
            for tr in transitions:
                a=tr["changes"].get(f"{side_a}:{offset}")
                b=tr["changes"].get(f"{side_b}:{offset}")
                if a and b and a.get(feature) is not None and b.get(feature) is not None:
                    xs.append(a[feature]); ys.append(b[feature])
            return xs,ys

        ce_pe=[]
        for off in sorted({c["offset"] for tr in transitions for c in tr["changes"].values()}):
            for feature in feature_names:
                xs,ys=aligned_feature("CE","PE",off,feature)
                if len(xs)>=3:
                    corr=self._pearson(xs,ys)
                    if corr is not None:
                        ce_pe.append({"offset":off,"feature":feature,"pearson":corr,"observations":len(xs)})
        ce_pe.sort(key=lambda x:abs(x["pearson"]),reverse=True)

        # Option ↔ underlying correlation with correct timestamp alignment.
        option_under=[]
        for key in sorted({k for tr in transitions for k in tr["changes"]}):
            side,off=key.split(":")
            for feature in feature_names:
                xs=[]; ys=[]
                for tr in transitions:
                    c=tr["changes"].get(key)
                    y=tr.get("underlying_return_pct")
                    if c and c.get(feature) is not None and y is not None:
                        xs.append(c[feature]); ys.append(y)
                if len(xs)>=3:
                    corr=self._pearson(xs,ys)
                    if corr is not None:
                        option_under.append({
                            "side":side,"offset":int(off),"feature":feature,
                            "pearson":corr,"observations":len(xs)
                        })
        option_under.sort(key=lambda x:abs(x["pearson"]),reverse=True)

        # Sequence signature: compact, deterministic representation of strongest
        # changes with relative strike and temporal order.
        sequence=[]
        for e in events[:100]:
            sequence.append({
                "t":e["relative_seconds"],
                "side":e["side"],"offset":e["offset"],
                "strength":e["behavior_strength"],
                "features":e["features"],
                "underlying_return_pct":e["underlying_return_pct"]
            })

        # Option Events get a guaranteed target-centric local context in
        # addition to the whole-chain representation. The whole chain remains
        # the source of truth; +/-6 strike positions around the selected
        # contract are the high-priority local lens used for matching context.
        target_context = {"enabled": False, "window_strikes": 6, "target_strike": None, "sequence": [], "event_count": 0}
        if str(event.get("event_source") or "SPOT").upper() == "OPTION":
            target_strike = _num(event.get("option_strike"))
            if target_strike is not None:
                local=[]
                for tr in transitions:
                    # At each timestamp, map the selected absolute strike into
                    # that observation's ATM-relative coordinate.
                    if not observations:
                        continue
                    obs = next((o for o in observations if o.get("timestamp") == tr.get("timestamp")), None)
                    if not obs:
                        continue
                    step = _num(obs.get("strike_step"))
                    atm = _num(obs.get("atm_strike"))
                    if not step or not atm:
                        continue
                    target_offset = int(round((target_strike - atm) / step))
                    for key,c in tr.get("changes",{}).items():
                        if abs(int(c.get("offset",0)) - target_offset) <= 6:
                            local.append({
                                "t": tr.get("relative_seconds"),
                                "side": c.get("side"),
                                "relative_to_target": int(c.get("offset",0)) - target_offset,
                                "strength": c.get("behavior_strength"),
                                "features": c.get("normalized"),
                                "underlying_return_pct": tr.get("underlying_return_pct"),
                            })
                target_context = {
                    "enabled": True, "window_strikes": 6, "target_strike": target_strike,
                    "sequence": local[:100], "event_count": len(local),
                    "identity": "TARGET_OPTION_PLUS_MINUS_6_STRIKES",
                }

        return {
            "status":"READY",
            "role":role,
            "full_chain":True,
            "points":len(observations),
            "transition_count":len(transitions),
            "relative_strike_basis":"ATM_AT_EACH_OBSERVATION",
            "feature_scales":{k:round(v,6) for k,v in scales.items()},
            "behavior_onset":{
                "status":"DERIVED" if onset_index is not None else "NOT_DERIVED",
                "reason":onset_not_derived_reason,
                "transition_index":onset_index,
                "relative_seconds":transitions[onset_index]["relative_seconds"] if onset_index is not None else None,
                "threshold":round(threshold,6),
                "baseline":round(base,6)
            },
            "top_cross_strike_propagation":propagation[:100],
            "top_option_underlying_correlations":option_under[:100],
            "top_ce_pe_correlations":ce_pe[:100],
            "sequence":sequence,
            "target_option_context":target_context,
            # FIX 3: the lists above are capped at 100 items to bound the
            # signature used by the D2 matcher -- that cap is intentional
            # and must not change (match scoring depends on it). But a
            # capped list length is NOT a meaningful count to show a human:
            # "100" only ever means "at least 100", never "exactly 100".
            # These are the true, uncapped counts of what each list
            # actually represents:
            #   sequence_event_count: number of individual (transition,
            #       strike, side) cells whose normalized behavior_strength
            #       reached the >=2.0 threshold. Each is a single numeric
            #       comparison between two consecutive snapshots, not a
            #       modeled multi-step behavioural chain.
            #   cross_strike_link_count: number of consecutive same-side
            #       strong-event PAIRS (by sorted time, then strike) whose
            #       strike offsets differ. Consecutive here means adjacent
            #       in the sorted list of strong events, not necessarily
            #       adjacent in time or strike distance -- two paired
            #       events can be far apart in relative_seconds if fewer
            #       than 100 strong events occurred between them.
            "sequence_event_count":len(events),
            "cross_strike_link_count":len(propagation),
            "relative_offsets":sorted(
                {c["offset"] for tr in transitions for c in tr["changes"].values()}
            ),
            "observations":[
                {"timestamp":o["timestamp"],"relative_seconds":o["relative_seconds"],
                 "underlying":o["underlying"],"atm_strike":o["atm_strike"],
                 "strike_step":o["strike_step"],"strike_count":len(o["chain"])}
                for o in observations
            ]
        }



    def _correlate_option_event(self,event_id,event,headers,lookback_role="PRE_START"):
        """Correlate a user-created option event with its underlying spot state.

        The event is stored against the underlying instrument because raw
        snapshots are keyed by underlying symbol + expiry. The selected
        strike/CE/PE is then extracted from each exact raw snapshot. This
        preserves the distinction between:
          - spot/underlying event
          - option event
          - full-chain context around that option

        No invented score is produced here; only observed values and simple
        timestamp/relative-change relationships are stored.
        """
        source=str(event.get("event_source") or "SPOT").upper()
        if source != "OPTION":
            return {"status":"NOT_APPLICABLE","points":0}

        opt_type=str(event.get("option_type") or "").upper()
        strike=_num(event.get("option_strike"))
        if opt_type not in ("CE","PE") or strike is None:
            return {"status":"INSUFFICIENT_REFERENCE","points":0}

        marked=self.dbm.get_records(
            EVENT_RAW_DB,EVENT_RAW_TABLE,
            where={"event_id":int(event_id),"role":lookback_role},
            order_by="relative_seconds"
        )
        rows=[]
        for mark in marked:
            try:
                sid=mark.get("snapshot_id")
                raw_header=self.raw.get_snapshot_by_uid(mark.get("snapshot_uid")) if mark.get("snapshot_uid") else None
                if not raw_header and sid is not None:
                    raw_header=self.raw.get_snapshot_by_id(int(sid))
                strikes=self.raw.get_strikes_for_snapshot(mark.get("instrument"), int(sid)) if sid is not None else []
            except Exception as e:
                _log.warning("correlation build: raw snapshot unavailable for event_id=%s snapshot_id=%s: %s", event_id, mark.get("snapshot_id"), e)
                raw_header, strikes = None, []
            if not raw_header:
                continue
            selected=None
            for r in strikes:
                rs=_num(r.get("strike"))
                if rs is None or abs(rs-strike)>1e-6:
                    continue
                selected=r
                break
            if selected is None:
                continue

            prefix="ce" if opt_type=="CE" else "pe"
            def v(name):
                return _num(selected.get(f"{prefix}_{name}",
                    selected.get(f"{prefix.upper()}_{name.upper()}")))
            rows.append({
                "market_timestamp":mark.get("market_timestamp"),
                "relative_seconds":mark.get("relative_seconds"),
                "underlying_price":_num(raw_header.get("underlying_value")),
                "option_type":opt_type,
                "option_strike":strike,
                "option_ltp":v("ltp"),
                "option_oi":v("oi"),
                "option_chg_oi":v("chg_oi"),
                "option_volume":v("volume"),
                "option_iv":v("iv"),
            })

        # Idempotently rebuild only this event's correlation marks.
        existing=self.dbm.get_records(EVENT_DB,EVENT_CORRELATION_TABLE,
                                       where={"event_id":int(event_id)})
        for ex in existing:
            try:
                self.dbm.delete_record(EVENT_DB,EVENT_CORRELATION_TABLE,
                                        {"correlation_id":ex["correlation_id"]})
            except Exception as e:
                _log.warning(
                    "correlation build: failed to delete stale correlation_id=%s for event_id=%s: %s",
                    ex.get("correlation_id"), event_id, e
                )

        for r in rows:
            payload=dict(r)
            self.dbm.insert_record(EVENT_DB,EVENT_CORRELATION_TABLE,{
                "event_id":int(event_id),
                "market_timestamp":r.get("market_timestamp"),
                "underlying_price":r.get("underlying_price"),
                "option_type":opt_type,
                "option_strike":strike,
                "option_ltp":r.get("option_ltp"),
                "option_oi":r.get("option_oi"),
                "option_chg_oi":r.get("option_chg_oi"),
                "option_volume":r.get("option_volume"),
                "option_iv":r.get("option_iv"),
                "relative_seconds":r.get("relative_seconds"),
                "correlation_json":_safe_json(payload),
                "created_at":datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            })

        return {
            "status":"READY" if rows else "INSUFFICIENT_REFERENCE",
            "points":len(rows),
            "source":"OPTION",
            "option_type":opt_type,
            "option_strike":strike,
        }

    def record_event_observation(
        self, event_id, market_timestamp, symbol, expiry=None,
        underlying_price=None, snapshot=None, relative_seconds=None,
        role="EVENT"
    ):
        """Persist a complete observed Event state for future research."""
        snapshot_uid = snapshot.get("snapshot_uid") if isinstance(snapshot, dict) else None
        return self.dbm.insert_record(
            EVENT_DB, "event_observations", {
                "event_id": int(event_id),
                "market_timestamp": str(market_timestamp),
                "symbol": str(symbol).upper(),
                "expiry": expiry,
                "underlying_price": _num(underlying_price),
                "snapshot_uid": snapshot_uid,
                "relative_seconds": _num(relative_seconds),
                "role": role,
                "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }
        )

    def record_event_outcome(
        self, event_id, instrument, evaluation_timestamp,
        expiry=None, option_type=None, strike=None,
        favorable_excursion=None, adverse_excursion=None,
        outcome_return=None, thesis_valid=None,
        outcome_label=None, outcome=None
    ):
        """Persist measured post-event outcome evidence."""
        return self.dbm.insert_record(
            EVENT_DB, "event_outcomes", {
                "event_id": int(event_id),
                "instrument": str(instrument).upper(),
                "expiry": expiry,
                "option_type": str(option_type or "").upper() or None,
                "strike": _num(strike),
                "evaluation_timestamp": str(evaluation_timestamp),
                "favorable_excursion": _num(favorable_excursion),
                "adverse_excursion": _num(adverse_excursion),
                "outcome_return": _num(outcome_return),
                "thesis_valid": (
                    None if thesis_valid is None else int(bool(thesis_valid))
                ),
                "outcome_label": outcome_label,
                "outcome_json": _safe_json(outcome if isinstance(outcome, dict) else {}),
                "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }
        )

    def create_day1_pattern_template(
        self, event_id, template_name=None, active=True
    ):
        """Freeze a user-recorded Event as a live Day-1 detection template.

        A template can be matched immediately. Historical sample count is
        deliberately separate and starts at zero/whatever evidence already
        exists; it never blocks first-day detection.
        """
        events = self.dbm.get_records(
            EVENT_DB, EVENTS_TABLE, where={"event_id": int(event_id)}
        )
        if not events:
            return None

        event = events[0]
        source = str(event.get("event_source") or "SPOT").upper()
        name = template_name or f"Event Pattern #{int(event_id)}"

        template = {
            "source_event_id": int(event_id),
            "template_name": name,
            "symbol": str(
                event.get("underlying_instrument") or
                event.get("instrument") or ""
            ).upper(),
            "event_source": source,
            "expiry": event.get("expiry"),
            "option_type": (
                str(event.get("option_type") or "").upper() or None
            ),
            "option_strike": _num(event.get("option_strike")),
            "template_json": _safe_json({
                "event_id": int(event_id),
                "event_source": source,
                "instrument": event.get("instrument"),
                "underlying_instrument": event.get("underlying_instrument"),
                "expiry": event.get("expiry"),
                "option_type": event.get("option_type"),
                "option_strike": event.get("option_strike"),
                "move_start": event.get("move_start"),
                "move_end": event.get("move_end"),
                "event_type": event.get("event_type"),
                "tags": event.get("tags"),
                "notes": event.get("notes"),
            }),
            "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "active": 1 if active else 0,
        }
        return self.dbm.insert_record(
            EVENT_DB, "pattern_templates", template
        )

    def match_day1_pattern(
        self, template_id, current_state, ce_candidate=None,
        pe_candidate=None, matched_at=None
    ):
        """Match a live market state against a user-created pattern.

        This is available immediately after template creation. It does not
        require historical samples. Historical evidence is attached later.
        """
        templates = self.dbm.get_records(
            EVENT_DB, "pattern_templates",
            where={"template_id": int(template_id), "active": 1}
        )
        if not templates:
            return None

        t = templates[0]
        state = current_state if isinstance(current_state, dict) else {}

        # Conservative first-day match: require the same underlying and the
        # same source context. Detailed feature/similarity matching remains
        # replaceable by the later validated matcher.
        symbol = str(state.get("symbol") or "").upper()
        if symbol and symbol != str(t.get("symbol") or "").upper():
            return None

        now = matched_at or datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        historical = self.dbm.get_records(
            EVENT_DB, "event_outcomes",
            where={"event_id": int(t["source_event_id"])}
        )

        match = {
            "template_id": int(template_id),
            "matched_at": now,
            "symbol": symbol or str(t.get("symbol") or "").upper(),
            "match_json": _safe_json({
                "template": t,
                "current_state": state,
                "match_mode": "DAY1_TEMPLATE",
            }),
            "ce_candidate": ce_candidate,
            "pe_candidate": pe_candidate,
            "evidence_level": (
                "HISTORICAL" if historical else "DAY1"
            ),
            "historical_sample_count": len(historical),
            "created_at": now,
        }
        return self.dbm.insert_record(
            EVENT_DB, "pattern_matches", match
        )

    def enrich_alert_with_applied_learning(
        self, alert, min_samples=5
    ):
        """Apply completed numerical evidence to a future alert.

        The learned evidence changes derived research fields (especially
        empirical SL/target/timing context), while preserving the original
        alert and never changing source code or placing orders.
        """
        if not alert:
            return alert

        context=self.apply_continuous_learning(
            instrument=alert.get("instrument"),
            expiry=alert.get("expiry"),
            option_type=alert.get("recommended_side"),
            strike=alert.get("recommended_strike"),
            min_samples=min_samples,
        )
        alert=dict(alert)
        alert["learning_state"]=context["learning_state"]
        alert["learning_sample_count"]=context["raw_sample_count"]
        alert["applied_learning_metrics"]=context["metrics"]
        alert["learning_applied"]=True

        fm=context["mature_metrics"].get("favorable_move_pct",{})
        am=context["mature_metrics"].get("adverse_move_pct",{})
        entry=_num(alert.get("entry_price"))
        if entry is not None and (fm or am):
            levels=self.build_buyer_trade_levels(
                option_type=alert.get("recommended_side"),
                entry_price=entry,
                empirical_adverse_pct=am.get("median") if am else None,
                empirical_favorable_pct=fm.get("median") if fm else None,
            )
            for key in (
                "stop_loss_price","sl_buffer_points","sl_buffer_pct",
                "target_price","target_points","target_pct",
                "risk_points","reward_points","risk_reward_ratio",
                "sl_method","target_method"
            ):
                if levels.get(key) is not None:
                    alert[key]=levels[key]
            alert["entry_method"]=alert.get(
                "entry_method","ALERT_PRICE_OR_USER_ENTRY"
            )
            alert["level_evidence_sample_count"]=max(
                am.get("sample_count",0) if am else 0,
                fm.get("sample_count",0) if fm else 0,
            )

        # Timing evidence is explicitly exposed so the UI/research layer can
        # learn "when" a move tends to develop, not only how far it moves.
        for key in ("time_to_move_seconds","time_entry_to_low_seconds",
                    "time_entry_to_high_seconds"):
            m=context["mature_metrics"].get(key)
            if m:
                alert[f"learned_{key}_median"]=m["median"]

        return alert

    def calculate_option_greeks(
        self, instrument, option_type, spot, strike, implied_volatility,
        expiry, market_timestamp, bid=None, ask=None, ltp=None,
        risk_free_rate=DEFAULT_RISK_FREE_RATE,
        dividend_yield=DEFAULT_DIVIDEND_YIELD,
    ):
        """Quality-gated Greeks: invalid inputs return no Greek."""
        quality = validate_option_inputs(
            instrument=instrument, underlying=spot, strike=strike,
            implied_volatility=implied_volatility, expiry=expiry,
            market_timestamp=market_timestamp, bid=bid, ask=ask, ltp=ltp,
        )
        if not quality["greek_ready"]:
            return {
                "greeks_ready": False,
                "quality_gate": quality,
                "reason": "DATA_QUALITY_GATE_FAILED",
            }
        result = black_scholes_greeks(
            instrument=instrument, option_type=option_type,
            spot=quality["underlying"], strike=quality["strike"],
            implied_volatility=quality["iv"], expiry=expiry,
            market_timestamp=market_timestamp,
            risk_free_rate=risk_free_rate,
            dividend_yield=dividend_yield,
        )
        result["quality_gate"] = quality
        return result

    def build_buyer_trade_levels(
        self, option_type=None, alert_price=None,
        empirical_adverse_pct=None, empirical_favorable_pct=None,
        buffer_points=None, target_points=None,
        entry_price=None
    ):
        """Build explicit buyer entry/SL/target research levels.

        Levels are research outputs. The system never treats them as guaranteed
        prices or automatic orders.
        """
        def n(v):
            try:
                return None if v is None or v == "" else float(v)
            except (TypeError, ValueError):
                return None

        base = n(entry_price)
        if base is None:
            base = n(alert_price)
        if base is None or base <= 0:
            return {
                "entry_price": None,
                "stop_loss_price": None,
                "target_price": None,
                "status": "INSUFFICIENT_ENTRY_PRICE",
            }

        adverse = n(empirical_adverse_pct)
        favorable = n(empirical_favorable_pct)
        bpoints = n(buffer_points)
        tpoints = n(target_points)

        # Convert empirical adverse/favorable observations into price levels.
        # For buyer positions, adverse movement is below entry and favorable
        # movement is above entry.
        if bpoints is None and adverse is not None:
            bpoints = abs(base * adverse / 100.0)
        if tpoints is None and favorable is not None:
            tpoints = abs(base * favorable / 100.0)

        sl = base - bpoints if bpoints is not None else None
        target = base + tpoints if tpoints is not None else None

        risk = (base - sl) if sl is not None else None
        reward = (target - base) if target is not None else None
        rr = (reward / risk) if risk and risk > 0 and reward is not None else None

        return {
            "option_type": str(option_type or "").upper() or None,
            "entry_price": base,
            "stop_loss_price": sl,
            "sl_buffer_points": bpoints,
            "sl_buffer_pct": (
                (bpoints / base) * 100.0 if bpoints is not None else None
            ),
            "target_price": target,
            "target_points": tpoints,
            "target_pct": (
                (tpoints / base) * 100.0 if tpoints is not None else None
            ),
            "risk_points": risk,
            "reward_points": reward,
            "risk_reward_ratio": rr,
            "entry_method": "ALERT_PRICE_OR_USER_ENTRY",
            "sl_method": "EMPIRICAL_ADVERSE_EXCURSION",
            "target_method": "EMPIRICAL_FAVORABLE_EXCURSION",
            "status": "EMPIRICAL_RESEARCH_ONLY",
        }

    def _ensure_continuous_learning_state(self):
        """Create the auditable adaptive state table if it does not exist."""
        self.dbm.create_table(
            EVENT_DB,
            CONTINUOUS_LEARNING_TABLE,
            {
                "state_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
                "context_key": "TEXT NOT NULL",
                "metric_key": "TEXT NOT NULL",
                "sample_count": "INTEGER DEFAULT 0",
                "value_sum": "REAL DEFAULT 0",
                "value_mean": "REAL",
                "value_m2": "REAL DEFAULT 0",
                "last_value": "REAL",
                "last_updated": "TEXT",
                "source": "TEXT",
            },
            indexes=[["context_key", "metric_key"]],
        )

    def _learning_context_key(
        self, instrument, expiry=None, option_type=None, strike=None,
        pattern_key=None
    ):
        # Canonicalize numeric strike so 25000 and 25000.0 refer to the
        # same learned context.
        s = _num(strike)
        strike_key = "" if s is None else f"{s:.8f}".rstrip("0").rstrip(".")
        return "|".join([
            str(instrument or "").upper(),
            str(expiry or ""),
            str(option_type or "").upper(),
            strike_key,
            str(pattern_key or ""),
        ])

    def apply_continuous_learning(
        self, instrument, expiry=None, option_type=None, strike=None,
        pattern_key=None, min_samples=5
    ):
        """Rebuild auditable learning aggregates from immutable outcomes.

        Rebuilding from all completed outcomes prevents double-counting when
        the learning loop is invoked repeatedly. Only completed historical
        outcomes are eligible; no open/current alert is used as its own evidence.
        """
        self._ensure_continuous_learning_state()
        rows=self.dbm.get_records(EVENT_DB, "alert_outcomes")
        relevant=[]
        for r in rows:
            aid=r.get("alert_id")
            if aid is None:
                continue
            a=self.dbm.get_record(EVENT_DB, ALERTS_TABLE, {"alert_id":int(aid)})
            if not a:
                continue
            if str(a.get("instrument") or "").upper()!=str(instrument or "").upper():
                continue
            if expiry is not None and str(a.get("expiry") or "")!=str(expiry):
                continue
            side=str(a.get("recommended_side") or "").upper()
            if option_type is not None and side!=str(option_type).upper():
                continue
            if strike is not None:
                try:
                    if a.get("recommended_strike") is None or abs(
                        float(a["recommended_strike"])-float(strike)
                    )>1e-6:
                        continue
                except (TypeError,ValueError):
                    continue
            # Completed outcome evidence only. A recorded outcome must have
            # a persisted timestamp and at least one measured market fact.
            if not r.get("recorded_at"):
                continue
            if all(r.get(k) is None for k in (
                "favorable_move_pct","adverse_move_pct",
                "potential_move_pct","observed_range_pct",
                "time_to_move_seconds"
            )):
                continue
            relevant.append(r)

        context_key=self._learning_context_key(
            instrument, expiry, option_type, strike, pattern_key
        )

        metric_map={
            "favorable_move_pct":"favorable_move_pct",
            "adverse_move_pct":"adverse_move_pct",
            "potential_move_pct":"potential_move_pct",
            "observed_range_pct":"observed_range_pct",
            "time_to_move_seconds":"time_to_move_seconds",
            "time_entry_to_low_seconds":"time_entry_to_low_seconds",
            "time_entry_to_high_seconds":"time_entry_to_high_seconds",
            "mae_points":"mae_points",
            "mfe_points":"mfe_points",
            "mae_pct":"mae_pct",
            "mfe_pct":"mfe_pct",
            "realized_pnl_points":"realized_pnl_points",
            "realized_pnl_pct":"realized_pnl_pct",
            "r_multiple_actual":"r_multiple_actual",
        }

        def vals_for(key):
            vals=[]
            for r in relevant:
                try:
                    v=r.get(key)
                    if v is not None:
                        vals.append(float(v))
                except (TypeError,ValueError):
                    pass
            return vals

        def median(values):
            if not values:
                return None
            s=sorted(values)
            n=len(s)
            return s[n//2] if n%2 else (s[n//2-1]+s[n//2])/2.0

        metrics={}
        for metric_key,source_key in metric_map.items():
            vals=vals_for(source_key)
            if vals:
                metrics[metric_key]={
                    "sample_count":len(vals),
                    "mean":sum(vals)/len(vals),
                    "median":median(vals),
                    "last":vals[-1],
                    "min":min(vals),
                    "max":max(vals),
                }

        now=datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        # Replace derived state for this context with a deterministic aggregate
        # so repeated calls never double-count the same evidence.
        existing_rows=self.dbm.get_records(
            EVENT_DB, CONTINUOUS_LEARNING_TABLE,
            {"context_key":context_key}
        )
        existing_by_metric={r.get("metric_key"):r for r in existing_rows}
        for metric_key,m in metrics.items():
            data={
                "context_key":context_key,
                "metric_key":metric_key,
                "sample_count":m["sample_count"],
                "value_sum":m["mean"]*m["sample_count"],
                "value_mean":m["mean"],
                "last_value":m["last"],
                "last_updated":now,
                "source":"ALERT_OUTCOME_REBUILD",
            }
            existing=existing_by_metric.get(metric_key)
            if existing:
                self.dbm.update_record(
                    EVENT_DB, CONTINUOUS_LEARNING_TABLE, data,
                    {"state_id":existing["state_id"]}
                )
            else:
                self.dbm.insert_record(EVENT_DB, CONTINUOUS_LEARNING_TABLE,data)

        mature={k:v for k,v in metrics.items()
                if v["sample_count"]>=int(min_samples)}
        return {
            "context_key":context_key,
            "raw_sample_count":len(relevant),
            "metrics":metrics,
            "mature_metrics":mature,
            "learning_state":"MATURE" if mature else "LEARNING",
            "applied_to_future_research":True,
        }

    def get_applied_learning_context(
        self, instrument, expiry=None, option_type=None, strike=None,
        pattern_key=None
    ):
        self._ensure_continuous_learning_state()
        context_key=self._learning_context_key(
            instrument, expiry, option_type, strike, pattern_key
        )
        return self.dbm.get_records(
            EVENT_DB, CONTINUOUS_LEARNING_TABLE,
            {"context_key":context_key}
        )

    def record_alert_outcome(
        self, alert_id=None, event_id=None, actual_move_start_time=None,
        low_after_alert=None, high_after_alert=None,
        move_start_price=None, move_direction=None,
        alert_price=None, expiry=None, ce_observation=None,
        pe_observation=None, notes="", user_label=None,
        user_entry_time=None, user_entry_price=None, user_sl_price=None,
        user_exit_time=None, user_exit_price=None,
        close_price=None, close_time=None, observation_end_time=None,
        post_entry_series=None, user_feedback_score=None
    ):
        """Record numerical post-alert market/trade telemetry.

        The alert, user execution and market path remain separate facts.
        `post_entry_series` is a list of {'timestamp': ..., 'price': ...}
        observations. When supplied, QLV automatically finds the low/high
        price and their timestamps, SL-hit time, MFE/MAE and timing metrics.
        """
        def n(v):
            try:
                return None if v is None or v == "" else float(v)
            except (TypeError, ValueError):
                return None

        def ts(v):
            return _timestamp(v) if v else None

        def secs(a,b):
            ta,tb=ts(a),ts(b)
            return int((tb-ta).total_seconds()) if ta and tb else None

        alert=None
        if alert_id is not None:
            alert=self.dbm.get_record(EVENT_DB,ALERTS_TABLE,{"alert_id":int(alert_id)})

        if alert:
            expiry=expiry if expiry is not None else alert.get("expiry")
            move_direction=move_direction if move_direction is not None else alert.get("recommended_side")
            if event_id is None:
                ids=[x.strip() for x in str(alert.get("matched_event_ids") or "").split(",") if x.strip()]
                if len(ids)==1:
                    try:event_id=int(ids[0])
                    except ValueError:pass
            alert_price=alert_price if alert_price is not None else alert.get("current_price")
            if user_entry_price is None:
                user_entry_price=alert.get("entry_price")

        entry_price=n(user_entry_price)
        if entry_price is None: entry_price=n(move_start_price)
        if entry_price is None: entry_price=n(alert_price)
        entry_time=user_entry_time
        if entry_time is None and alert:
            entry_time=alert.get("entry_timestamp")
        if entry_time is None:
            entry_time=actual_move_start_time or (alert.get("created_at") if alert else None)

        # If the caller did not supply a series, reconstruct the selected
        # CE/PE premium path from the permanent raw snapshots. This is the
        # normal production path: the user supplies entry/exit facts; QLV
        # supplies the market path.
        if not post_entry_series and alert and entry_time:
            obs_end = (
                observation_end_time or close_time or user_exit_time
                or actual_move_start_time
            )
            side = str(alert.get("recommended_side") or "").upper()
            strike = _num(alert.get("recommended_strike"))
            instrument = str(alert.get("instrument") or "").upper()
            raw_expiry = expiry or alert.get("expiry")
            if obs_end and side in ("CE","PE") and strike is not None and instrument and raw_expiry:
                try:
                    headers = self.raw.get_snapshots_in_range(
                        instrument, entry_time, obs_end
                    )
                    reconstructed=[]
                    for h in headers:
                        if str(h.get("expiry") or "") != str(raw_expiry):
                            continue
                        rows=self.raw.get_strikes_for_snapshot(
                            instrument, h["snapshot_id"]
                        )
                        best=min(
                            rows,
                            key=lambda r: abs((_num(r.get("strike")) or 0)-strike),
                            default=None
                        )
                        if best is None:
                            continue
                        price=_num(best.get("ce_ltp" if side=="CE" else "pe_ltp"))
                        if price is not None:
                            reconstructed.append({
                                "timestamp": h.get("market_timestamp_sort") or h.get("market_timestamp"),
                                "price": price
                            })
                    post_entry_series=reconstructed
                except Exception as exc:
                    # NOTE: this previously referenced an undefined `logger`
                    # name (only the module-level `_log` exists in this
                    # file), so the intended warning silently raised its own
                    # NameError instead of logging - the exact bug class
                    # described in the v15.1.2 forensic report. Fixed here.
                    _log.warning(
                        "Could not reconstruct post-entry option path for alert %s: %s",
                        alert_id, exc
                    )

        series=[]
        for item in (post_entry_series or []):
            if not isinstance(item,dict): continue
            p=n(item.get("price",item.get("option_price",item.get("ltp"))))
            tt=item.get("timestamp") or item.get("market_timestamp") or item.get("time")
            if p is None or not tt: continue
            series.append((ts(tt),p,str(tt)))
        series=[x for x in series if x[0] is not None]
        series.sort(key=lambda x:x[0])

        low=n(low_after_alert); high=n(high_after_alert)
        low_time=None; high_time=None
        if series:
            low_item=min(series,key=lambda x:x[1])
            high_item=max(series,key=lambda x:x[1])
            low,low_time=low_item[1],low_item[2]
            high,high_time=high_item[1],high_item[2]

        if close_price is None and series:
            close_price=series[-1][1]
            close_time=series[-1][2]
        close_price=n(close_price)
        if close_time is None and series: close_time=series[-1][2]

        # If explicit low/high timestamps were supplied in the future-facing
        # API, preserve them; otherwise derive from the stored series.
        if low_time is None and low is not None and series:
            matches=[x for x in series if abs(x[1]-low)<1e-12]
            if matches: low_time=matches[0][2]
        if high_time is None and high is not None and series:
            matches=[x for x in series if abs(x[1]-high)<1e-12]
            if matches: high_time=matches[0][2]

        # For a buyer, both CE and PE are long premium positions: positive
        # option-price movement is favorable irrespective of option type.
        favorable=adverse=None
        mae_points=mfe_points=None
        if entry_price and entry_price>0:
            if series:
                changes=[(p-entry_price)/entry_price*100.0 for _,p,_ in series]
                favorable=max(changes) if changes else None
                adverse=min(changes) if changes else None
                mfe_points=(max(p for _,p,_ in series)-entry_price) if series else None
                mae_points=(min(p for _,p,_ in series)-entry_price) if series else None
            else:
                if high is not None: favorable=(high-entry_price)/entry_price*100.0
                if low is not None: adverse=(low-entry_price)/entry_price*100.0
                if high is not None: mfe_points=high-entry_price
                if low is not None: mae_points=low-entry_price

        realized=None; realized_pct=None; risk_actual=None; r_mult=None
        if close_price is not None and entry_price:
            realized=close_price-entry_price
            realized_pct=realized/entry_price*100.0
        if user_sl_price is not None and entry_price:
            risk_actual=entry_price-n(user_sl_price)
            if risk_actual>0 and realized is not None:
                r_mult=realized/risk_actual

        sl_hit=0; sl_hit_time=None
        sl=n(user_sl_price)
        if sl is not None and series:
            for tt,p,rawtt in series:
                if p <= sl:
                    sl_hit=1; sl_hit_time=rawtt; break
        elif sl is not None and low is not None:
            sl_hit=1 if low <= sl else 0
            sl_hit_time=low_time if sl_hit else None

        # Did the market later make a favorable move after an SL touch?
        sl_hit_then_favorable=0
        if sl_hit and series and entry_price:
            hit_dt=ts(sl_hit_time)
            if hit_dt:
                later=[p for tt,p,_ in series if tt>hit_dt]
                if later and max(later)>entry_price:
                    sl_hit_then_favorable=1

        direction_correct=None
        if entry_price and close_price is not None:
            direction_correct=1 if close_price>entry_price else 0 if close_price<entry_price else None

        actual_move_time=actual_move_start_time
        if actual_move_time is None and series and entry_time:
            # First observation that moves beyond the entry price by a
            # measurable tick; exact tolerance is intentionally zero here.
            et=ts(entry_time)
            if et:
                for tt,p,_ in series:
                    if tt>=et and p!=entry_price:
                        actual_move_time=str(tt); break

        alert_time = alert.get("created_at") if alert else None
        alert_to_move_seconds = secs(alert_time, actual_move_time)
        entry_to_move_seconds = secs(entry_time, actual_move_time)
        time_to_move = alert_to_move_seconds
        t_low=secs(entry_time,low_time)
        t_high=secs(entry_time,high_time)
        t_lh=secs(low_time,high_time)
        t_exit=secs(entry_time,user_exit_time)

        observed_range=((high-low)/entry_price*100.0) if entry_price and high is not None and low is not None else None
        potential=favorable
        direction=str(move_direction or "").upper()

        # Numeric outcome score is market-fact based. It is not a word label.
        # 100 = favorable close, 0 = adverse close, 50 = flat/unknown.
        if realized_pct is None:
            outcome_score=50.0
        else:
            outcome_score=max(0.0,min(100.0,50.0+realized_pct*5.0))

        payload={
            "alert_time":alert.get("created_at") if alert else None,
            "user_entry_time":entry_time,
            "user_entry_price":entry_price,
            "user_sl_price":sl,
            "user_exit_time":user_exit_time,
            "user_exit_price":n(user_exit_price),
            "close_time":close_time,
            "close_price":close_price,
            "low_after_entry":low,"low_after_entry_time":low_time,
            "high_after_entry":high,"high_after_entry_time":high_time,
            "mfe_points":mfe_points,"mae_points":mae_points,
            "mfe_pct":favorable,"mae_pct":adverse,
            "alert_to_move_start_seconds":alert_to_move_seconds,
            "entry_to_move_start_seconds":entry_to_move_seconds,
            "alert_to_move_start_seconds":alert_to_move_seconds,
            "entry_to_move_start_seconds":entry_to_move_seconds,
            "time_entry_to_low_seconds":t_low,
            "time_entry_to_high_seconds":t_high,
            "time_low_to_high_seconds":t_lh,
            "time_entry_to_exit_seconds":t_exit,
            "realized_pnl_points":realized,"realized_pnl_pct":realized_pct,
            "risk_points_actual":risk_actual,"r_multiple_actual":r_mult,
            "sl_hit":sl_hit,"sl_hit_time":sl_hit_time,
            "sl_hit_then_favorable":sl_hit_then_favorable,
            "direction_correct_after_entry":direction_correct,
            "outcome_score":outcome_score,
            "user_feedback_score":n(user_feedback_score),
            "series_points":len(series),
            "observation_end_time": observation_end_time or close_time or user_exit_time or actual_move_start_time,
        }

        row={
            "alert_id":int(alert_id) if alert_id is not None else None,
            "event_id":int(event_id) if event_id is not None else None,
            "recorded_at":datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "actual_move_start_time":actual_move_time,
            "low_after_alert":low,"high_after_alert":high,
            "move_start_price":entry_price,"move_direction":direction or None,
            "time_to_move_seconds":time_to_move,
            "alert_to_move_start_seconds":alert_to_move_seconds,
            "entry_to_move_start_seconds":entry_to_move_seconds,
            "favorable_move_pct":favorable,"adverse_move_pct":adverse,
            "potential_move_pct":potential,"observed_range_pct":observed_range,
            "user_entry_time":entry_time,"user_entry_price":entry_price,
            "user_sl_price":sl,"user_exit_time":user_exit_time,
            "user_exit_price":n(user_exit_price),"close_price":close_price,
            "close_time":close_time,
            "observation_end_time":observation_end_time or close_time or user_exit_time or actual_move_start_time,
            "low_after_entry":low,
            "low_after_entry_time":low_time,"high_after_entry":high,
            "high_after_entry_time":high_time,
            "time_entry_to_low_seconds":t_low,
            "time_entry_to_high_seconds":t_high,
            "time_low_to_high_seconds":t_lh,
            "time_entry_to_exit_seconds":t_exit,
            "mae_points":mae_points,"mfe_points":mfe_points,
            "mae_pct":adverse,"mfe_pct":favorable,
            "realized_pnl_points":realized,"realized_pnl_pct":realized_pct,
            "risk_points_actual":risk_actual,"r_multiple_actual":r_mult,
            "sl_hit":sl_hit,"sl_hit_time":sl_hit_time,
            "sl_hit_then_favorable":sl_hit_then_favorable,
            "direction_correct_after_entry":direction_correct,
            "user_feedback_score":n(user_feedback_score),
            "ce_observation":ce_observation,"pe_observation":pe_observation,
            "expiry":expiry,"notes":notes,"user_label":user_label,
            "outcome_json":_safe_json(payload),
            "created_at":datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
        result=self.dbm.insert_record(EVENT_DB,"alert_outcomes",row)

        # Preserve the original alert proposal; actual execution is recorded
        # separately in alert_outcomes.
        if alert_id is not None:
            self.dbm.update_record(EVENT_DB,ALERTS_TABLE,{
                "entry_timestamp":entry_time,
                "exit_timestamp":user_exit_time,
                "position_status":"CLOSED" if user_exit_time else "NOT_OPEN",
            },{"alert_id":int(alert_id)})

        symbol=str((alert or {}).get("instrument") or "").upper()
        side=str((alert or {}).get("recommended_side") or direction or "").upper()
        strike=(alert or {}).get("recommended_strike")
        context_prefix="|".join([
            symbol or "UNKNOWN",str(expiry or (alert or {}).get("expiry") or ""),
            side,str(strike or "")
        ])
        self._update_learning_evidence(
            source_type="ALERT_OUTCOME",source_id=None,
            measurements={
                f"{context_prefix}|mfe_pct":favorable,
                f"{context_prefix}|mae_pct":adverse,
                f"{context_prefix}|time_to_low_seconds":t_low,
                f"{context_prefix}|time_to_high_seconds":t_high,
                f"{context_prefix}|time_low_to_high_seconds":t_lh,
                f"{context_prefix}|realized_pnl_pct":realized_pct,
                f"{context_prefix}|r_multiple":r_mult,
                f"{context_prefix}|sl_hit":float(sl_hit),
                f"{context_prefix}|sl_hit_then_favorable":float(sl_hit_then_favorable),
                f"{context_prefix}|outcome_score":outcome_score,
            })
        try:
            # Rebuild the learned context immediately from immutable completed
            # outcomes.  Use the actual alert contract fields; the previous
            # implementation referenced undefined candidate_type/
            # candidate_strike names, which caused this automatic application
            # step to fail silently inside the protective exception block.
            self.apply_continuous_learning(
                instrument=symbol,
                expiry=expiry or (alert or {}).get("expiry"),
                option_type=side,
                strike=strike,
            )
        except Exception as e:
            # Outcome persistence must never fail because adaptive aggregation
            # is unavailable. The raw outcome remains the source of truth.
            # This is exactly the exception class that caused the v15.1.1
            # incident (a NameError in this call was previously swallowed
            # here with no log line) - now logged so a future regression of
            # this kind is discoverable instead of silently never running.
            _log.exception(
                "apply_continuous_learning failed after recording outcome "
                "(instrument=%s, side=%s, strike=%s) - learning state NOT rebuilt: %s",
                symbol, side, strike, e
            )

        return result

    def _update_learning_evidence(self, source_type, source_id, measurements):
        """Update transparent aggregate evidence from user outcomes.

        This is an evidence accumulator, not self-modifying code. It changes
        learned statistics/data, while strategy logic remains versioned and
        auditable.
        """
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        for feature_name, value in (measurements or {}).items():
            if value is None:
                continue

            rows = self.dbm.get_records(
                EVENT_DB, "learning_evidence",
                where={
                    "source_type": str(source_type),
                    "source_id": int(source_id) if source_id is not None else None,
                    "feature_name": str(feature_name),
                },
            )

            values = []
            if rows:
                try:
                    existing = rows[0].get("mean_value")
                    count = int(rows[0].get("sample_count") or 0)
                    if existing is not None and count > 0:
                        # Store aggregate only; do not pretend this is exact
                        # distribution reconstruction.
                        values = [float(existing)]
                    else:
                        count = 0
                except (TypeError, ValueError):
                    count = 0
            else:
                count = 0

            new_count = count + 1
            previous_mean = values[0] if values else 0.0
            new_mean = ((previous_mean * count) + float(value)) / new_count

            if rows:
                old_min = rows[0].get("min_value")
                old_max = rows[0].get("max_value")
                self.dbm.update_record(
                    EVENT_DB, "learning_evidence",
                    {
                        "sample_count": new_count,
                        "mean_value": new_mean,
                        "min_value": (
                            min(float(old_min), float(value))
                            if old_min is not None else float(value)
                        ),
                        "max_value": (
                            max(float(old_max), float(value))
                            if old_max is not None else float(value)
                        ),
                        "updated_at": now,
                    },
                    {"evidence_id": rows[0]["evidence_id"]},
                )
            else:
                self.dbm.insert_record(
                    EVENT_DB, "learning_evidence",
                    {
                        "source_type": str(source_type),
                        "source_id": (
                            int(source_id) if source_id is not None else None
                        ),
                        "feature_name": str(feature_name),
                        "feature_value": float(value),
                        "sample_count": 1,
                        "mean_value": float(value),
                        "median_value": float(value),
                        "min_value": float(value),
                        "max_value": float(value),
                        "updated_at": now,
                    },
                )

        return True

    def classify_alert_outcome(
        self, alert_price=None, low_after_alert=None,
        high_after_alert=None, move_start_time=None,
        alert_time=None, direction=None
    ):
        """Classify observed post-alert behaviour for research.

        This produces descriptive labels only. It does not turn an outcome
        into an automatic trading rule.
        """
        def n(v):
            try:
                return None if v is None or v == "" else float(v)
            except (TypeError, ValueError):
                return None

        price = n(alert_price)
        low = n(low_after_alert)
        high = n(high_after_alert)
        direction = str(direction or "").upper()

        favorable = None
        adverse = None
        if price and price != 0:
            up = ((high - price) / price * 100.0) if high is not None else None
            down = ((low - price) / price * 100.0) if low is not None else None

            if direction in ("LONG", "CE", "BUY_CE"):
                favorable = up
                adverse = down
            elif direction in ("SHORT", "PE", "BUY_PE"):
                favorable = abs(down) if down is not None else None
                adverse = up
            else:
                favorable = max(
                    [x for x in (up, abs(down) if down is not None else None)
                     if x is not None],
                    default=None
                )
                adverse = min(
                    [x for x in (up, down) if x is not None],
                    default=None
                )

        if favorable is None:
            outcome_state = "UNRESOLVED"
        elif favorable > 0 and adverse is not None and adverse < 0:
            outcome_state = "MIXED"
        elif favorable > 0:
            outcome_state = "FAVORABLE"
        else:
            outcome_state = "FLAT_OR_ADVERSE"

        return {
            "outcome_state": outcome_state,
            "favorable_move_pct": favorable,
            "adverse_move_pct": adverse,
            "move_start_time": move_start_time,
            "alert_time": alert_time,
            "direction": direction or None,
        }

    def derive_buyer_risk_targets(
        self, option_type=None, alert_price=None, historical_outcomes=None,
        buffer_quantile_note="empirical", symbol=None, expiry=None, strike=None
    ):
        """Return empirical buffer/target inputs for a selected context."""
        rows = historical_outcomes
        if rows is None:
            rows = self.dbm.get_records(EVENT_DB, "alert_outcomes")

        filtered = []
        for r in rows:
            alert_row = None
            aid = r.get("alert_id")
            if aid is not None:
                alert_row = self.dbm.get_record(
                    EVENT_DB, ALERTS_TABLE, {"alert_id": int(aid)}
                )
            rsymbol = str((alert_row or {}).get("instrument") or "").upper()
            rexpiry = (alert_row or {}).get("expiry") or r.get("expiry")
            rside = str(
                (alert_row or {}).get("recommended_side") or
                r.get("move_direction") or ""
            ).upper()
            rstrike = (alert_row or {}).get("recommended_strike")

            if symbol and rsymbol != str(symbol).upper():
                continue
            if expiry and str(rexpiry) != str(expiry):
                continue
            if option_type and rside != str(option_type).upper():
                continue
            if strike is not None:
                try:
                    if rstrike is None or abs(float(rstrike) - float(strike)) > 1e-6:
                        continue
                except (TypeError, ValueError):
                    continue
            filtered.append(r)

        favorable, adverse, potential = [], [], []
        for r in filtered:
            for collection, key in (
                (favorable, "favorable_move_pct"),
                (adverse, "adverse_move_pct"),
                (potential, "potential_move_pct"),
            ):
                try:
                    if r.get(key) is not None:
                        collection.append(float(r[key]))
                except (TypeError, ValueError):
                    pass

        def median(values):
            if not values:
                return None
            s = sorted(values)
            return s[len(s) // 2]

        return {
            "option_type": str(option_type or "").upper() or None,
            "symbol": str(symbol or "").upper() or None,
            "expiry": expiry,
            "strike": _num(strike),
            "alert_price": _num(alert_price),
            "observed_favorable_median_pct": median(favorable),
            "observed_adverse_median_pct": median(adverse),
            "observed_potential_median_pct": median(potential),
            "sample_count": len(filtered),
            "method": buffer_quantile_note,
            "status": "EMPIRICAL_RESEARCH_ONLY",
        }

    def evaluate_option_buyer_candidate(
        self, event_id, symbol, option_type, strike, expiry,
        current_state=None, historical_sample_count=0,
        evidence_level="DAY1"
    ):
        """Create an option-buyer-oriented candidate without pretending to
        predict price.

        The raw/research layers stay market-neutral. This method translates
        observed evidence into a buyer decision-support state.
        """
        state = current_state if isinstance(current_state, dict) else {}

        def num(name):
            try:
                value = state.get(name)
                return None if value is None else float(value)
            except (TypeError, ValueError):
                return None

        ltp = num("ltp")
        volume = num("volume")
        oi = num("open_interest")
        chgoi = num("change_in_oi")
        iv = num("iv")
        underlying_move = num("underlying_change_pct")

        responsiveness = "UNKNOWN"
        if ltp is not None and underlying_move is not None:
            if abs(underlying_move) > 0:
                responsiveness = "RESPONDING"
            else:
                responsiveness = "NOT_CONFIRMED"

        liquidity = "UNKNOWN"
        if volume is not None:
            liquidity = "ACTIVE" if volume > 0 else "THIN"

        iv_state = "UNKNOWN" if iv is None else "OBSERVED"

        if underlying_move is None:
            timing = "WAIT"
        elif abs(underlying_move) < 0.05:
            timing = "DEVELOPING"
        else:
            timing = "ACTIVE"

        direction = (
            "CE" if str(option_type).upper() == "CE"
            else "PE" if str(option_type).upper() == "PE"
            else None
        )

        evidence = {
            "ltp": ltp,
            "volume": volume,
            "open_interest": oi,
            "change_in_oi": chgoi,
            "iv": iv,
            "underlying_change_pct": underlying_move,
            "responsiveness": responsiveness,
            "liquidity": liquidity,
            "iv_state": iv_state,
            "timing": timing,
        }

        row = {
            "event_id": int(event_id) if event_id is not None else None,
            "evaluated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "symbol": str(symbol).upper(),
            "direction": direction,
            "option_type": direction,
            "strike": _num(strike),
            "expiry": expiry,
            "buyer_state": "WATCH",
            "timing_state": timing,
            "liquidity_state": liquidity,
            "iv_state": iv_state,
            "responsiveness_state": responsiveness,
            "evidence_level": evidence_level,
            "historical_sample_count": int(historical_sample_count or 0),
            "invalidation_note": (
                "Invalidate when the recorded event thesis no longer holds."
            ),
            "evidence_json": _safe_json(evidence),
            "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }

        return self.dbm.insert_record(
            EVENT_DB, "buyer_candidates", row
        )

    def build_buyer_alert_payload(
        self, symbol, ce_candidate=None, pe_candidate=None,
        primary_side=None, evidence_level="DAY1",
        historical_sample_count=0, event_id=None
    ):
        """Build an alert that always exposes CE and PE fields.

        Missing evidence remains explicitly unavailable; no strike is
        fabricated to complete the alert.
        """
        return {
            "alert_type": "OPTION_BUYER",
            "event_id": event_id,
            "symbol": str(symbol).upper(),
            "primary_side": (
                str(primary_side).upper() if primary_side else None
            ),
            "ce_to_watch": ce_candidate,
            "pe_to_watch": pe_candidate,
            "evidence_level": evidence_level,
            "historical_sample_count": int(historical_sample_count or 0),
            "buyer_state": "WATCH",
            "message": (
                "Day-1 buyer observation" if evidence_level == "DAY1"
                else "Historical buyer evidence"
            ),
        }

    def get_live_pattern_alert_payload(self, match_id):
        """Return an alert-ready payload that always exposes CE and PE."""
        rows = self.dbm.get_records(
            EVENT_DB, "pattern_matches",
            where={"match_id": int(match_id)}
        )
        if not rows:
            return None
        m = rows[0]
        return {
            "alert_type": "PATTERN_MATCH",
            "symbol": m.get("symbol"),
            "ce_to_watch": m.get("ce_candidate"),
            "pe_to_watch": m.get("pe_candidate"),
            "evidence_level": m.get("evidence_level") or "DAY1",
            "historical_sample_count": int(
                m.get("historical_sample_count") or 0
            ),
            "message": (
                "Day-1 pattern match" if
                (m.get("evidence_level") or "DAY1") == "DAY1"
                else "Historical pattern match"
            ),
        }

    def measure_event_outcome_window(
        self, event_id, instrument, start_timestamp, evaluation_timestamp,
        expiry=None, option_type=None, strike=None,
        entry_price=None, underlying_start=None, underlying_end=None,
        option_price_end=None, lookback=None
    ):
        """Measure a historical Event outcome without creating a prediction.

        The result stores measurable outcome evidence:
        favorable excursion, adverse excursion, return/change, thesis validity,
        and the time horizon. The method is deliberately deterministic and
        uses supplied observations rather than inventing a probability.
        """
        def _safe_num(v):
            try:
                return float(v)
            except (TypeError, ValueError):
                return None

        ep = _safe_num(entry_price)
        op = _safe_num(option_price_end)
        us = _safe_num(underlying_start)
        ue = _safe_num(underlying_end)

        option_change = None
        if ep is not None and op is not None and ep != 0:
            option_change = (op - ep) / ep * 100.0

        underlying_change = None
        if us is not None and ue is not None and us != 0:
            underlying_change = (ue - us) / us * 100.0

        # When a time-series lookback is supplied, derive MFE/MAE from the
        # observed option prices. Otherwise leave excursion fields unavailable.
        favorable = None
        adverse = None
        series = lookback if isinstance(lookback, (list, tuple)) else []
        prices = []
        for item in series:
            if isinstance(item, dict):
                p = _safe_num(item.get("option_price", item.get("ltp")))
            else:
                p = _safe_num(item)
            if p is not None:
                prices.append(p)

        if ep is not None and prices:
            changes = [((p - ep) / ep) * 100.0 for p in prices if ep != 0]
            if changes:
                favorable = max(changes)
                adverse = min(changes)

        # A thesis is "valid" only when the observed option endpoint moved in
        # the same direction as the initial option observation. This is a
        # measurement rule, not a trading recommendation.
        thesis_valid = None
        outcome_label = "UNRESOLVED"
        if option_change is not None:
            thesis_valid = 1 if option_change > 0 else 0
            outcome_label = (
                "FAVORABLE" if option_change > 0
                else "ADVERSE" if option_change < 0
                else "FLAT"
            )

        outcome = {
            "start_timestamp": start_timestamp,
            "evaluation_timestamp": evaluation_timestamp,
            "option_change_pct": option_change,
            "underlying_change_pct": underlying_change,
            "lookback_points": len(prices),
        }

        self.record_event_outcome(
            event_id=event_id,
            instrument=instrument,
            evaluation_timestamp=evaluation_timestamp,
            expiry=expiry,
            option_type=option_type,
            strike=strike,
            favorable_excursion=favorable,
            adverse_excursion=adverse,
            outcome_return=option_change,
            thesis_valid=thesis_valid,
            outcome_label=outcome_label,
            outcome=outcome,
        )

        return {
            "event_id": int(event_id),
            "instrument": str(instrument).upper(),
            "option_change_pct": option_change,
            "underlying_change_pct": underlying_change,
            "favorable_excursion": favorable,
            "adverse_excursion": adverse,
            "thesis_valid": thesis_valid,
            "outcome_label": outcome_label,
        }

    def build_event_evidence_summary(self, event_ids=None, min_samples=1):
        """Aggregate measured outcomes into transparent historical evidence.

        This is intentionally not a probability model. It produces sample
        counts and measured outcome statistics that a later ranking engine can
        use after validation.
        """
        where = {}
        if event_ids:
            # Event IDs are filtered in Python to avoid constructing dynamic SQL.
            rows = []
            wanted = {int(x) for x in event_ids}
            all_rows = self.dbm.get_records(EVENT_DB, "event_outcomes")
            rows = [r for r in all_rows if int(r.get("event_id", -1)) in wanted]
        else:
            rows = self.dbm.get_records(EVENT_DB, "event_outcomes")

        groups = {}
        for r in rows:
            key = (
                str(r.get("instrument") or "").upper(),
                r.get("expiry"),
                str(r.get("option_type") or "").upper() or None,
                r.get("strike"),
            )
            groups.setdefault(key, []).append(r)

        evidence = []
        for key, group in groups.items():
            if len(group) < int(min_samples):
                continue

            returns = []
            mfe = []
            mae = []
            labels = []
            for r in group:
                for target, value in (
                    (returns, r.get("outcome_return")),
                    (mfe, r.get("favorable_excursion")),
                    (mae, r.get("adverse_excursion")),
                ):
                    try:
                        if value is not None:
                            target.append(float(value))
                    except (TypeError, ValueError):
                        pass
                if r.get("outcome_label"):
                    labels.append(str(r["outcome_label"]).upper())

            favorable_count = sum(
                1 for x in labels if x in ("FAVORABLE", "SUCCESS", "CONTINUED")
            )
            ci = wilson_interval(favorable_count, len(labels)) if labels else {
                "rate": None, "lower": None, "upper": None, "half_width": None
            }
            stage = evidence_stage(
                sample_count=len(labels),
                half_width=ci["half_width"],
            )
            evidence.append({
                "instrument": key[0],
                "expiry": key[1],
                "option_type": key[2],
                "strike": key[3],
                "sample_count": len(group),
                "rate_sample_count": len(labels),
                "favorable_count": favorable_count,
                "favorable_rate_observed": ci["rate"],
                "favorable_rate_ci_lower": ci["lower"],
                "favorable_rate_ci_upper": ci["upper"],
                "favorable_rate_ci_half_width": ci["half_width"],
                "evidence_stage": stage,
                "mean_outcome_return": (
                    sum(returns) / len(returns) if returns else None
                ),
                "median_outcome_return": (
                    sorted(returns)[len(returns)//2] if returns else None
                ),
                "mean_favorable_excursion": (
                    sum(mfe) / len(mfe) if mfe else None
                ),
                "mean_adverse_excursion": (
                    sum(mae) / len(mae) if mae else None
                ),
            })
        return evidence

    def rank_option_candidates(self, evidence_rows, minimum_sample=None):
        """Rank candidates using CI-qualified evidence instead of raw rate.

        `minimum_sample` is retained only for backwards compatibility. The
        actual maturity gate is Wilson CI width: SUPPORTED <= 15 percentage
        points; MATURE <= 8 percentage points.
        """
        eligible = []
        for row in evidence_rows:
            n = int(row.get("rate_sample_count") or row.get("sample_count") or 0)
            half = row.get("favorable_rate_ci_half_width")
            stage = str(row.get("evidence_stage") or "OBSERVED").upper()

            # No fixed n=3/n=5 claim. A candidate may be displayed as learning,
            # but it does not enter the actionable evidence ranking until the
            # observed favorable-rate interval is reasonably precise.
            if half is None or stage not in ("SUPPORTED", "MATURE"):
                continue

            rate = row.get("favorable_rate_observed")
            mean_ret = row.get("mean_outcome_return")
            rate_key = float(rate) if rate is not None else -1.0
            # Prefer the lower CI bound over the raw rate so uncertainty is
            # explicitly penalized.
            lower_key = float(row.get("favorable_rate_ci_lower") or 0.0)
            ret_key = float(mean_ret) if mean_ret is not None else float("-inf")

            item = dict(row)
            item["ranking_basis"] = {
                "minimum_sample_legacy": minimum_sample,
                "favorable_rate_observed": rate,
                "favorable_rate_ci_lower": row.get("favorable_rate_ci_lower"),
                "favorable_rate_ci_upper": row.get("favorable_rate_ci_upper"),
                "favorable_rate_ci_half_width": half,
                "evidence_stage": stage,
                "mean_outcome_return": mean_ret,
                "sample_count": n,
                "rate_sample_count": row.get("rate_sample_count", n),
            }
            eligible.append((lower_key, rate_key, ret_key, n, item))

        eligible.sort(key=lambda x: (x[0], x[1], x[2], x[3]), reverse=True)
        return [x[4] for x in eligible]

    def generate_option_candidates_from_event(
        self, event_id, evaluation_timestamp=None, min_matches=1
    ):
        """Discover option candidates from recorded historical Event outcomes.

        This is deliberately evidence-first. Candidates are generated from
        observed historical outcomes and returned with their evidence count.
        No probability, confidence, or professional-looking score is invented.
        """
        event = self.dbm.get_records(
            EVENT_DB, EVENTS_TABLE, where={"event_id": int(event_id)}
        )
        if not event:
            return []

        outcomes = self.dbm.get_records(
            EVENT_DB, "event_outcomes",
            where={"event_id": int(event_id)}
        )

        # Candidate contracts observed in the Event's outcome records.
        grouped = {}
        for row in outcomes:
            key = (
                row.get("instrument"),
                row.get("expiry"),
                row.get("option_type"),
                row.get("strike"),
            )
            grouped.setdefault(key, []).append(row)

        results = []
        now = evaluation_timestamp or datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        for key, rows in grouped.items():
            if len(rows) < int(min_matches):
                continue
            evidence = {
                "historical_outcomes": len(rows),
                "positive_labels": sum(
                    1 for r in rows
                    if str(r.get("outcome_label") or "").upper()
                    in ("SUCCESS", "CONTINUED", "FAVORABLE")
                ),
                "outcome_labels": [
                    r.get("outcome_label") for r in rows
                    if r.get("outcome_label")
                ],
            }
            row = {
                "source_event_id": int(event_id),
                "evaluation_timestamp": now,
                "symbol": key[0],
                "expiry": key[1],
                "option_type": key[2],
                "strike": _num(key[3]),
                "match_count": len(rows),
                "evidence_json": _safe_json(evidence),
                "status": "WATCH",
                "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }
            self.dbm.insert_record(EVENT_DB, "candidate_discoveries", row)
            results.append(row)

        return results

    @staticmethod
    def _divide_contexts_into_stages(context_patterns):
        """Map the event-owned context ladder into explicit Stage 1/2/3 views.

        Stage 1 = shortest/closest context; Stage 2 = middle context;
        Stage 3 = longest/full context. The FULL context remains the complete
        set of generated contexts. With fewer than three contexts, the nearest
        available context is reused rather than inventing data.
        """
        items=sorted([(float(lb),cp) for lb,cp in (context_patterns or []) if isinstance(cp,dict)], key=lambda x:x[0])
        if not items: return {1:[],2:[],3:[]}
        n=len(items)
        if n==1: return {1:items,2:items,3:items}
        if n==2: return {1:[items[0]],2:[items[1]],3:[items[1]]}
        return {1:[items[0]],2:[items[n//2]],3:[items[-1]]}

    def _store_forensic_stages(self,event_id,event_row,context_patterns,
                               immediate_relative_state,multi_expiry_analysis,
                               option_analysis,option_correlation,full_chain_correlation,
                               derived,summary):
        """Persist the explicit Stage 1/2/3 views derived from the frozen contexts."""
        now=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        stages=self._divide_contexts_into_stages(context_patterns)
        conn=self.dbm.open_database(EVENT_DB)
        conn.execute(f'DELETE FROM "{FORENSIC_STAGE_TABLE}" WHERE event_id=?',(int(event_id),))
        for stage in (1,2,3):
            items=stages[stage]
            lookbacks=[x for x,_ in items]
            representative=items[0][1] if items else {}
            stage_context={
                "stage":stage,
                "stage_label":("EARLY" if stage==1 else "DEVELOPING" if stage==2 else "FULL"),
                "lookback_contexts":[{"lookback_minutes":lb,"pattern":cp} for lb,cp in items],
                "representative_lookback_minutes":(lookbacks[0] if lookbacks else None),
                "immediate":representative.get("immediate",{}),
                "sequential":representative.get("sequential",{}),
                "data_coverage":representative.get("data_coverage",0.0),
                "multi_expiry_analysis":multi_expiry_analysis or {},
                "option_analysis":option_analysis or {},
                "relationships":{
                    "option_correlation":option_correlation or {},
                    "full_chain_behavioral_correlation":full_chain_correlation or {},
                    "joint_research":representative.get("joint_research",{}),
                },
                "event_evolution":{"directional_extremes":derived or {},"summary":summary or {}},
                "immediate_relative_state":immediate_relative_state or {},
            }
            conn.execute(f'''INSERT INTO "{FORENSIC_STAGE_TABLE}"
                (event_id,stage,stage_label,lookback_minutes,context_count,context_lookbacks_json,stage_context_json,created_at,updated_at)
                VALUES (?,?,?,?,?,?,?,?,?)''',
                (int(event_id),stage,stage_context["stage_label"],
                 float(lookbacks[0] if lookbacks else self._event_lookback_contexts(event_row)[0]),
                 len(items),_safe_json(lookbacks),_safe_json(stage_context),now,now))
        conn.commit()
        return stages

    def _store_forensic_event_context(self,event_id,event_row,*,p1,p2,context_patterns,
                                      immediate_relative_state,multi_expiry_analysis,option_analysis,
                                      option_correlation,full_chain_correlation,derived,summary):
        """Freeze the complete derived event context for fast matching."""
        now=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        lb=float(self._event_lookback_contexts(event_row)[0])
        js=lambda v:_safe_json(v if v is not None else {})
        identity={k:event_row.get(k) for k in
                  ("event_id","instrument","event_type","direction","move_start","move_end",
                   "start_price","end_price","event_source","underlying_instrument","expiry",
                   "option_type","option_strike")}
        sequential={"pre_start":(p1 or {}).get("sequential",{}),"pre_end":(p2 or {}).get("sequential",{}),
                    "transitions_pre_start":(p1 or {}).get("transitions",[]),
                    "transitions_pre_end":(p2 or {}).get("transitions",[]),
                    "coverage_pre_start":(p1 or {}).get("data_coverage",0.0),
                    "coverage_pre_end":(p2 or {}).get("data_coverage",0.0)}
        relationships={"option_correlation":option_correlation or {},
                       "pattern_relationships":self.dbm.get_records(EVENT_DB,EVENT_PATTERN_RELATIONSHIP_TABLE,where={"event_id":int(event_id)},order_by="lookback_minutes",ascending=True),
                       "full_chain_behavioral_correlation":full_chain_correlation or {},
                       "joint_research_pre_start":(p1 or {}).get("joint_research",{}),
                       "context_patterns":[{"lookback_minutes":float(x),"pattern":cp} for x,cp in context_patterns]}
        evolution={"pre_start":(p1 or {}).get("immediate",{}),"pre_end":(p2 or {}).get("immediate",{}) if p2 else {},
                   "directional_extremes":derived or {},"summary":summary or {}}
        matching={"immediate":(p1 or {}).get("immediate",{}),"sequential":(p1 or {}).get("sequential",{}),
                  "data_coverage":(p1 or {}).get("data_coverage",0.0),
                  "lookback_contexts":[float(x) for x,_ in context_patterns],
                  "immediate_relative_state":immediate_relative_state or {}}
        c=self.dbm.open_database(EVENT_DB)
        c.execute("""INSERT INTO forensic_event_contexts
            (event_id,context_version,instrument,event_timestamp,lookback_minutes,lookback_mode,context_start,context_end,
             identity_json,immediate_context_json,sequential_context_json,relationship_context_json,multi_expiry_context_json,
             option_context_json,event_evolution_json,matching_context_json,raw_context_start_uid,raw_context_end_uid,created_at,updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(event_id) DO UPDATE SET
            context_version=excluded.context_version,instrument=excluded.instrument,event_timestamp=excluded.event_timestamp,
            lookback_minutes=excluded.lookback_minutes,lookback_mode=excluded.lookback_mode,context_start=excluded.context_start,
            context_end=excluded.context_end,identity_json=excluded.identity_json,immediate_context_json=excluded.immediate_context_json,
            sequential_context_json=excluded.sequential_context_json,relationship_context_json=excluded.relationship_context_json,
            multi_expiry_context_json=excluded.multi_expiry_context_json,option_context_json=excluded.option_context_json,
            event_evolution_json=excluded.event_evolution_json,matching_context_json=excluded.matching_context_json,
            raw_context_start_uid=excluded.raw_context_start_uid,raw_context_end_uid=excluded.raw_context_end_uid,updated_at=excluded.updated_at""",
            (int(event_id),1,str(event_row.get("instrument") or ""),str(event_row.get("move_start") or ""),lb,
             str(event_row.get("lookback_mode") or "TIME"),str((p1 or {}).get("start") or event_row.get("move_start") or ""),
             str((p2 or {}).get("end") if p2 else event_row.get("move_end") or ""),js(identity),
             js((p1 or {}).get("immediate",{})),js(sequential),js(relationships),js(multi_expiry_analysis),
             js(option_analysis),js(evolution),js(matching),event_row.get("lookback_start_snapshot_uid"),
             event_row.get("event_snapshot_uid"),now,now))
        c.commit()

    def _build_event_pattern_relationships(self, event_id, event_row, context_patterns, chosen_expiry, sequential_training=None):
        """Persist the canonical sequential-learning relationship for each lookback."""
        instrument=str(event_row.get("instrument") or "").upper()
        trading_date=str(event_row.get("market_date") or str(event_row.get("move_start") or "")[:10])
        event_end=str(event_row.get("move_start") or "")
        if not instrument or not trading_date or not chosen_expiry or not event_end:
            return []
        conn=self.dbm.open_database(EVENT_DB)
        conn.execute(f'DELETE FROM "{EVENT_PATTERN_RELATIONSHIP_TABLE}" WHERE event_id=?',(int(event_id),))
        results=[]
        learned=list((sequential_training or {}).get("learned_behaviours") or [])
        for lb, cp in (context_patterns or []):
            try: minutes=float(lb)
            except Exception: continue
            try:
                start_dt=(datetime.fromisoformat(event_end.replace("Z", "+00:00"))-timedelta(minutes=minutes)).strftime("%Y-%m-%d %H:%M:%S")
            except Exception:
                start_dt=str(cp.get("start") or "")
            end_dt=event_end
            if learned:
                selected=[b for b in learned if str(b.get("start_timestamp") or "") >= start_dt and str(b.get("end_timestamp") or "") <= end_dt]
                seqs=[int(b.get("behaviour_sequence") or 0) for b in selected]
                if seqs and any(b != a+1 for a,b in zip(seqs,seqs[1:])):
                    selected=[]
                sigs=[{"behaviour_sequence":int(b.get("behaviour_sequence") or 0), "behaviour_id":None,
                       "signature":b.get("signature") or {}, "transition_signature":b.get("transition_signature") or {}} for b in selected]
                # Data-Pattern-level signatures (finer grain than behaviours,
                # matched by the same [start_dt, end_dt] window) so the
                # matcher can still produce an early stage-1 EARLY_DATA_PATTERN
                # match for trained Events, not only a full-sequence match.
                learned_patterns=list((sequential_training or {}).get("learned_patterns") or [])
                selected_patterns=[p for p in learned_patterns
                                    if str(p.get("start_timestamp") or "") >= start_dt and str(p.get("end_timestamp") or "") <= end_dt]
                pattern_sigs=[{"pattern_sequence":int(p.get("pattern_sequence") or 0),
                               "signature":p.get("signature") or {}} for p in selected_patterns]
                source_name="sequential_event_trainer"
                behaviour_ids=[]
            else:
                behaviours=self.dbm.get_records("forensic_relationship","sequential_behaviours",
                    where={"symbol":instrument,"expiry":str(chosen_expiry),"trading_date":trading_date},
                    order_by="behaviour_sequence",ascending=True)
                selected=[b for b in behaviours if str(b.get("start_timestamp") or "") >= start_dt and str(b.get("end_timestamp") or "") <= end_dt]
                seqs=[int(b["behaviour_sequence"]) for b in selected]
                if seqs and any(b != a+1 for a,b in zip(seqs,seqs[1:])):
                    selected=[]
                sigs=[]
                for b in selected:
                    try: sig=_safe_json_loads(b.get("behaviour_signature_json") or "{}")
                    except Exception: sig={}
                    sigs.append({"behaviour_sequence":int(b["behaviour_sequence"]),"behaviour_id":int(b["behaviour_id"]),"signature":sig})
                source_name="forensic_relationship.sequential_behaviours"
                behaviour_ids=[int(b["behaviour_id"]) for b in selected]
                pattern_sigs=[]
            rel={"event_id":int(event_id),"lookback_minutes":minutes,"context_start":start_dt,"context_end":end_dt,
                 "behaviour_count":len(sigs),"behaviours":sigs,"patterns":pattern_sigs,"relative_only":True,
                 "source":source_name,"partial_boundaries_excluded":True,"signature_version":CANONICAL_SIGNATURE_VERSION}
            conn.execute(f'INSERT INTO "{EVENT_PATTERN_RELATIONSHIP_TABLE}" (event_id,lookback_minutes,context_start,context_end,behaviour_count,behaviour_ids_json,behaviour_sequences_json,relationship_signature_json,signature_version,source_chain_ids_json,created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)',
                (int(event_id),minutes,start_dt,end_dt,len(sigs),_safe_json(behaviour_ids),_safe_json(seqs),_safe_json(rel),CANONICAL_SIGNATURE_VERSION,_safe_json([]),datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
            results.append(rel)
        conn.commit()
        return results

    def _persist_canonical_learned_relationships(self, event_id, relationships, event_row, expiry=None):
        """Persist reusable Event learning in the single canonical forensic library.

        `expiry` should be the already-resolved `chosen_expiry` used to build
        `relationships` in the first place. The Event row's own `expiry`
        column is only a fallback: it can still be blank at this point in
        process_event() even though it is patched onto the row later, which
        previously made this method silently persist nothing.
        """
        if not relationships:
            return 0
        instrument=str(event_row.get("instrument") or "").upper()
        expiry=str(expiry or event_row.get("expiry") or "")
        event_id=int(event_id or 0)
        if not instrument or not expiry or not event_id:
            return 0
        conn=self.dbm.open_database("forensic_relationship")
        conn.execute('DELETE FROM "learned_event_relationships" WHERE event_id=?',(event_id,))
        now=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        count=0
        for rel in relationships:
            if not rel or int(rel.get("behaviour_count") or 0) <= 0:
                continue
            conn.execute("""INSERT INTO "learned_event_relationships"
                (event_id,symbol,expiry,lookback_minutes,context_start,context_end,behaviour_count,relationship_signature_json,signature_version,source,created_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?)""",(
                    event_id,instrument,expiry,float(rel.get("lookback_minutes") or 0),
                    rel.get("context_start"),rel.get("context_end"),int(rel.get("behaviour_count") or 0),
                    _safe_json(rel),CANONICAL_SIGNATURE_VERSION,"EVENT_SEQUENTIAL_TRAINING",now))
            count += 1
        conn.commit()
        return count

    def _update_evolving_pattern_memory(self, event_id, event_row, relationships):
        """Add this Event to a reusable many-to-many evolving pattern cluster.

        Clustering is advisory memory only: canonical live matching still runs
        unchanged. A single Event can contribute to multiple lookback clusters,
        and one cluster can contain many Events.
        """
        instrument = str(event_row.get("instrument") or "").upper()
        expiry = str(event_row.get("expiry") or "")
        if not instrument or not expiry:
            return []
        out = []
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        for rel in relationships or []:
            try:
                lb = float(rel.get("lookback_minutes") or 0)
            except (TypeError, ValueError):
                continue
            if lb <= 0:
                continue
            incoming = _build_evolving_signature(rel)
            rows = self.dbm.get_records(EVENT_DB, EVOLVING_PATTERN_TABLE,
                where={"instrument": instrument, "expiry": expiry, "lookback_minutes": lb},
                order_by="member_count", ascending=False)
            chosen = None
            best_score = 0.0
            for row in rows:
                try:
                    rep = _safe_json_loads(row.get("representative_signature_json") or "{}")
                except Exception:
                    rep = {}
                score = _evolving_similarity(incoming, rep)
                if score > best_score:
                    best_score = score
                    chosen = row
            if chosen is None or best_score < DEFAULT_CLUSTER_THRESHOLD:
                member_ids = [int(event_id)]
                direction = str(event_row.get("direction") or "OTHER").upper()
                up = 1 if direction == "UP" else 0
                down = 1 if direction == "DOWN" else 0
                other = 1 - up - down
                self.dbm.insert_record(EVENT_DB, EVOLVING_PATTERN_TABLE, {
                    "instrument": instrument, "expiry": expiry, "lookback_minutes": lb,
                    "representative_signature_json": _safe_json(incoming),
                    "member_event_ids_json": _safe_json(member_ids), "member_count": 1,
                    "up_count": up, "down_count": down, "other_count": other,
                    "last_event_id": int(event_id), "last_event_timestamp": str(event_row.get("move_start") or ""),
                    "created_at": now, "updated_at": now,
                })
                out.append({"memory_id": "new", "similarity": 1.0, "member_count": 1})
                continue
            ids = [int(x) for x in _safe_json_loads(chosen.get("member_event_ids_json"), []) if str(x).isdigit()]
            if int(event_id) not in ids:
                ids.append(int(event_id))
            old_count = int(chosen.get("member_count") or len(ids) - 1)
            rep = _safe_json_loads(chosen.get("representative_signature_json"), {})
            merged = _merge_evolving_representative(rep, incoming, old_count)
            direction = str(event_row.get("direction") or "OTHER").upper()
            up = int(chosen.get("up_count") or 0) + (1 if direction == "UP" else 0)
            down = int(chosen.get("down_count") or 0) + (1 if direction == "DOWN" else 0)
            other = int(chosen.get("other_count") or 0) + (1 if direction not in ("UP", "DOWN") else 0)
            self.dbm.update_record(EVENT_DB, EVOLVING_PATTERN_TABLE, {
                "representative_signature_json": _safe_json(merged),
                "member_event_ids_json": _safe_json(ids), "member_count": len(ids),
                "up_count": up, "down_count": down, "other_count": other,
                "last_event_id": int(event_id), "last_event_timestamp": str(event_row.get("move_start") or ""),
                "updated_at": now,
            }, {"memory_id": int(chosen["memory_id"])})
            out.append({"memory_id": int(chosen["memory_id"]), "similarity": best_score, "member_count": len(ids)})
        return out

    def _build_event_expiry_relationships(self, event_id, event_row, context_patterns, expiries):
        """Persist secondary-expiry behaviour chains for cross-expiry confirmation.
        DTE is deliberately not part of this confirmation layer.
        """
        instrument=str(event_row.get("instrument") or "").upper()
        trading_date=str(event_row.get("market_date") or str(event_row.get("move_start") or "")[:10])
        event_end=str(event_row.get("move_start") or "")
        if not instrument or not trading_date or not event_end:
            return []
        conn=self.dbm.open_database(EVENT_DB)
        conn.execute(f'DELETE FROM "{EVENT_EXPIRY_RELATIONSHIP_TABLE}" WHERE event_id=?',(int(event_id),))
        results=[]
        for expiry in expiries or []:
            expiry=str(expiry or "").strip()
            if not expiry: continue
            for lb, cp in (context_patterns or []):
                try: minutes=float(lb)
                except Exception: continue
                try: start_dt=(datetime.fromisoformat(event_end.replace("Z", "+00:00"))-timedelta(minutes=minutes)).strftime("%Y-%m-%d %H:%M:%S")
                except Exception: start_dt=str(cp.get("start") or "")
                end_dt=event_end
                behaviours=self.dbm.get_records("forensic_relationship","sequential_behaviours", where={"symbol":instrument,"expiry":expiry,"trading_date":trading_date}, order_by="behaviour_sequence",ascending=True)
                selected=[b for b in behaviours if str(b.get("start_timestamp") or "") >= start_dt and str(b.get("end_timestamp") or "") <= end_dt]
                seqs=[int(b["behaviour_sequence"]) for b in selected]
                if seqs and any(b != a+1 for a,b in zip(seqs,seqs[1:])): selected=[]
                sigs=[]
                for b in selected:
                    try: sig=_safe_json_loads(b.get("behaviour_signature_json") or "{}")
                    except Exception: sig={}
                    sigs.append({"behaviour_sequence":int(b["behaviour_sequence"]),"behaviour_id":int(b["behaviour_id"]),"signature":sig})
                rel={"event_id":int(event_id),"expiry":expiry,"lookback_minutes":minutes,"context_start":start_dt,"context_end":end_dt,"behaviour_count":len(selected),"behaviours":sigs,"relative_only":True,"source":"forensic_relationship.sequential_behaviours","partial_boundaries_excluded":True,"signature_version":CANONICAL_SIGNATURE_VERSION}
                conn.execute(f'INSERT INTO "{EVENT_EXPIRY_RELATIONSHIP_TABLE}" (event_id,expiry,lookback_minutes,context_start,context_end,behaviour_count,behaviour_ids_json,behaviour_sequences_json,relationship_signature_json,signature_version,created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)',(int(event_id),expiry,minutes,start_dt,end_dt,len(selected),_safe_json([int(b["behaviour_id"]) for b in selected]),_safe_json(seqs),_safe_json(rel),CANONICAL_SIGNATURE_VERSION,datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
                results.append(rel)
        conn.commit()
        return results

    def process_event(self,event_id,progress_callback=None):
        """Attach available raw M2.1 data to an event and derive its pattern.
        Safe to call repeatedly as more raw data arrives.

        FIX: this is a public entry point in its own right (called directly
        by process_pending_events(), not just from inside record_event()'s
        already-locked block), and it does a large amount of raw-SQL EVENT_DB
        writing (forensic stage/context persistence, event-pattern and
        event-expiry relationship building, canonical-relationship
        persistence, evolving-pattern-memory updates) that bypassed the
        per-database lock those raw writes should have been holding. Two
        overlapping calls -- e.g. process_pending_events() running while a
        live tick's evaluate_realtime()/record_event() touches the same
        connection -- could interleave commits/rollbacks on the same
        sqlite3.Connection and corrupt its transaction state. Routing every
        call through self._lock (an RLock, so record_event()'s own call
        here -- already inside self._lock -- re-enters safely) closes that
        gap without changing any of the method's actual behaviour.
        """
        with self._lock:
            return self._process_event_impl(event_id, progress_callback=progress_callback)

    def _process_event_impl(self,event_id,progress_callback=None):
        # Keep JSON availability local to this critical path; this avoids a
        # frozen-build/global-import regression from aborting event analysis.
        import json as _json_runtime
        e=self.get_event(event_id)
        if not e: raise ValueError(f"Event {event_id} not found")
        instrument=str(e["instrument"]).upper()
        expiry=e.get("expiry") or None
        lookbacks=self._event_lookback_contexts(e)
        lookback=int(lookbacks[0])
        snapshot_mode=str(e.get("lookback_mode") or "TIME").upper() in ("SNAPSHOT","SNAPSHOT_RANGE")
        # Event creation freezes a self-contained EVENT_TIMELINE. Treat that
        # frozen evidence as the authoritative availability source before
        # re-querying market_raw.db. This prevents a second/identical event from
        # becoming PENDING merely because the live raw query/dedup layer returns
        # a different view of already-frozen snapshots.
        try:
            frozen = self.dbm.get_records(
                EVENT_RAW_DB, EVENT_RAW_TABLE,
                where={"event_id": int(event_id), "role": "EVENT_TIMELINE"},
                order_by="market_timestamp", ascending=True,
            )
        except Exception:
            frozen = []
        # `starts` must exist on every path: when the frozen timeline has <2
        # rows (or snapshot-mode UIDs are missing) the else-branch below used
        # to read it before assignment -> UnboundLocalError.
        starts = []
        if not snapshot_mode and len(frozen) >= 2:
            primary = [r for r in frozen
                       if str(r.get("instrument") or "").upper() == instrument
                       and (not expiry or str(r.get("expiry") or "") == str(expiry))]
            if len(primary) >= 2:
                starts = primary
            else:
                starts = frozen
        elif snapshot_mode and e.get("lookback_start_snapshot_uid") and e.get("event_snapshot_uid"):
            # Research availability is expiry-neutral: retain every relevant
            # expiry in the selected snapshot range. The event's own expiry is
            # still preserved separately as event identity.
            range_headers=self.raw.get_snapshots_between_uids(
                instrument,e.get("lookback_start_snapshot_uid"),
                e.get("event_start_snapshot_uid") or e.get("event_snapshot_uid"),
                expiry=None
            )
            starts=[]
            for h in range_headers:
                sid=int(h["snapshot_id"])
                starts.append(self._mark_raw_window(event_id,"PRE_START",instrument,h.get("market_timestamp_sort") or h.get("market_timestamp"),0,expiry) if False else h)
            # Permanent event_raw freeze below records the exact range; do not
            # duplicate it here. `starts` is used only as availability gate.
        else:
            # If a frozen timeline was not sufficient, refresh from raw M2.1.
            # Storage deduplication must never prevent event processing.
            if len(starts) < 2:
                starts=self._mark_raw_window(event_id,"PRE_START",instrument,e["move_start"],lookback,None)
        if snapshot_mode:
            # Freeze exact selected range for both expiries before downstream
            # forensic calculations. This does not alter the source raw DB.
            self._freeze_event_timeline(event_id,e)

        option_correlation=(self._correlate_option_event(event_id,e,starts,"PRE_START") if not snapshot_mode else {})
        full_chain_correlation=(self._full_chain_behavioral_correlation(event_id,e,"PRE_START") if not snapshot_mode else {})
        # D2.1: canonical Immediate State at the event boundary, now the
        # same snapshot_features() representation find_matches() already
        # builds and scores -- not the separate build_immediate_relative_state()
        # shape. Only the latest stored snapshot at-or-before move_start is
        # used; no post-event information is allowed into this state.
        immediate_relative_state = {}
        try:
            immediate_header = (self.raw.get_snapshot_by_uid(e.get("event_start_snapshot_uid") or e.get("event_snapshot_uid"))
                               if snapshot_mode and (e.get("event_start_snapshot_uid") or e.get("event_snapshot_uid")) else
                               self._latest_header_at_or_before(instrument, e.get("move_start"), expiry))
            if immediate_header:
                immediate_rows = self.raw.get_strikes_for_snapshot(
                    instrument, immediate_header["snapshot_id"]
                )
                immediate_relative_state = snapshot_features(
                    immediate_header, immediate_rows
                )
        except Exception:
            _log.exception(
                "D2.1 immediate relative state failed for event_id=%s", event_id
            )
        ends=self._mark_raw_window(event_id,"PRE_END",instrument,e["move_end"],lookback,None) if e.get("move_end") else []
        derived=self._derive_event_extremes_by_source(instrument,e.get("move_start"),e.get("move_end"),expiry,
                                                      e.get("event_source"),e.get("option_type"),e.get("option_strike"))
        if derived.get("start_price") is not None and derived.get("end_price") is not None:
            self.update_event(event_id,{
                "start_price":derived.get("start_price"),
                "end_price":derived.get("end_price"),
                "direction":derived.get("direction"),
                "low_after_start":derived.get("low_after_start"),
                "low_after_start_time":derived.get("low_after_start_time"),
                "high_after_start":derived.get("high_after_start"),
                "high_after_start_time":derived.get("high_after_start_time"),
                "directional_reference_price":derived.get("directional_reference_price"),
                "directional_reference_time":derived.get("directional_reference_time"),
            })
            e.update({k:v for k,v in derived.items() if v is not None})
        if len(starts)<2:
            self.update_event(event_id,{"status":"PENDING",
                "pattern_summary":_safe_json({"status":"PENDING","reason":"Insufficient M2.1 snapshots before move start","available_snapshots":len(starts)})})
            return {"status":"PENDING","snapshots":len(starts)}

        # Historical training is a sequential backfeed, not a batch reconstruction.
        # Each pre-start snapshot is fed to an isolated copy of the same
        # ForensicRelationshipEngine used by live ingestion. Future move/outcome
        # fields are never supplied to this trainer. The batch build_pattern()
        # path below remains a research cross-check and must not become the
        # training source of truth.
        sequential_training = {
            "status": "INSUFFICIENT_DATA",
            "training_model_version": TRAINING_MODEL_VERSION,
            "future_outcome_used": False,
        }
        try:
            training_rows = self.dbm.get_records(
                EVENT_RAW_DB, EVENT_RAW_TABLE,
                where={"event_id": int(event_id), "role": "EVENT_TIMELINE"},
                order_by="market_timestamp", ascending=True,
            )
            move_start_dt = _timestamp(e.get("move_start"))
            if move_start_dt is not None:
                training_rows = [
                    r for r in training_rows
                    if (_timestamp(r.get("market_timestamp")) or datetime.min) <= move_start_dt
                ]
            # The event's primary expiry is the training identity. Secondary
            # expiry rows remain frozen for cross-expiry forensic research but
            # cannot leak into the primary training state.
            training_rows = [
                r for r in training_rows
                if str(r.get("instrument") or "").upper() == instrument
                and (not expiry or str(r.get("expiry") or "") == str(expiry))
            ]
            def _training_progress(done, total, step):
                if progress_callback:
                    pct = 20 + (50 * (done / total)) if total else 70
                    progress_callback("SEQUENTIAL_TRAINING", pct, 100, step)
            sequential_training = SequentialEventTrainer(
                fetch_delay_sec=float(getattr(self.forensic_relationship, "fetch_delay_sec", 10.0))
            ).train(training_rows, symbol=instrument, expiry=expiry, progress_callback=_training_progress)
            # Persist the step-by-step training trace separately from the event
            # summary so high-frequency histories do not create giant JSON rows.
            trace_conn = self.dbm.open_database(EVENT_DB)
            trace_conn.execute(
                f'DELETE FROM "{EVENT_TRAINING_TRACE_TABLE}" WHERE event_id=?',
                (int(event_id),),
            )
            trace_now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            for step in sequential_training.get("trace", []):
                self.dbm.insert_record(EVENT_DB, EVENT_TRAINING_TRACE_TABLE, {
                    "event_id": int(event_id),
                    "position": int(step.get("index") or 0),
                    "snapshot_id": step.get("snapshot_id"),
                    "snapshot_uid": step.get("snapshot_uid"),
                    "market_timestamp": step.get("timestamp"),
                    "forensic_status": step.get("forensic_status") or step.get("status"),
                    "pattern_id": step.get("pattern_id"),
                    "behaviour_id": step.get("behaviour_id"),
                    "snapshot_sequence": step.get("snapshot_sequence"),
                    "created_at": trace_now,
                })
            trace_conn.commit()
            sequential_training = dict(sequential_training)
            sequential_training.pop("trace", None)
            sequential_training["trace_persisted"] = True
        except Exception as exc:
            _log.exception("sequential historical training failed for event_id=%s", event_id)
            sequential_training = {
                "status": "ERROR",
                "training_model_version": TRAINING_MODEL_VERSION,
                "future_outcome_used": False,
                "error_type": type(exc).__name__,
                "error": str(exc),
                "trace_persisted": False,
            }

        # A completed event is only trainable if the canonical sequential trainer
        # actually completed. Do not silently turn a training exception into an
        # ACTIVE event; that creates an event that Blind Test can never learn.
        if str(sequential_training.get("status") or "").upper() == "ERROR":
            reason = {
                "status": "ERROR",
                "reason": "Sequential historical training failed",
                "error_type": sequential_training.get("error_type"),
                "error": sequential_training.get("error"),
                "training_model_version": sequential_training.get("training_model_version"),
                "snapshots_seen": sequential_training.get("snapshots_seen", 0),
            }
            self.update_event(event_id, {
                "status": "ERROR",
                "pattern_summary": _safe_json(reason),
            })
            if progress_callback:
                progress_callback("ERROR", 100, 100, {"event_id": event_id, **reason})
            return {"status": "ERROR", "snapshots": len(starts), "reason": reason}

        # FIX22b: SequentialEventTrainer.train() above deliberately learns
        # inside an isolated, throwaway temp DB (sequence-transition purity --
        # it must never read the future move outcome). That isolation is
        # correct for the trainer's own trace, but it means the resulting
        # Data Patterns / Sequential Behaviours only ever existed in a
        # directory that no longer exists once train() returns. The inline
        # signatures embedded in relationship_signature_json (see
        # _build_event_pattern_relationships) are enough for the matcher to
        # work, but they never reach the canonical forensic_relationship.db
        # tables the Pattern Library / Forensic Brain UI panels read from --
        # so every Event Creation looked like it produced nothing.
        #
        # The raw snapshots trained on are not throwaway, though: they are
        # the same canonical rows already persisted in market_raw.db (that's
        # where training_rows/starts were sourced from). So the canonical
        # engine can decode them itself, exactly as live ingestion would
        # have, using backfill_ready_patterns() -- already-tested, already
        # idempotent (unique-index/existing-row checks), scoped to this
        # instrument so an Event doesn't trigger a whole-database rescan.
        # A decode failure must never fail Event Creation itself.
        try:
            backfill = self.forensic_relationship.backfill_ready_patterns(symbol=instrument)
            _log.info(
                "event creator: canonical library backfill event_id=%s instrument=%s "
                "patterns_created=%s behaviours_created=%s",
                event_id, instrument,
                backfill.get("patterns_created"), backfill.get("behaviours_created"),
            )
        except Exception:
            _log.exception(
                "event creator: canonical library backfill failed event_id=%s instrument=%s "
                "(matching is unaffected -- inline trained signatures still apply)",
                event_id, instrument,
            )

        if progress_callback:
            progress_callback("RESEARCH_DERIVATION", 75, 100, {"event_id": event_id})
        snapshot_mode=str(e.get("lookback_mode") or "TIME").upper() in ("SNAPSHOT","SNAPSHOT_RANGE")
        p1=self.build_pattern(
            instrument,
            (e.get("move_start") if not snapshot_mode else e.get("move_end")),
            lookback,expiry,
            snapshot_start_uid=(e.get("lookback_start_snapshot_uid") if snapshot_mode else None),
            snapshot_end_uid=((e.get("event_start_snapshot_uid") or e.get("event_snapshot_uid")) if snapshot_mode else None),
        )
        p2=(self.build_pattern(instrument,e["move_end"],lookback,expiry)
            if e.get("move_end") and not snapshot_mode else None)

        multi_expiry_analysis = p1.get("multi_expiry_analysis") or {
            "status":"NO_EXPIRY_DATA","expiry_count":0,"expiries":[]
        }

        # Snapshot-mode raw marks now contain all relevant expiries. For
        # time-mode, the same forensic layer is derived directly from M2.1.
        context_patterns=[]
        for lb in lookbacks:
            cp=self.build_pattern(instrument,e["move_start"],float(lb),expiry)
            if cp and cp.get("immediate"):
                context_patterns.append((float(lb),cp))
        if not context_patterns and p1 and p1.get("immediate"):
            context_patterns=[(lookback,p1)]
        chosen_expiry=expiry or (str(p1["headers"][-1].get("expiry","")) if p1["headers"] else None)
        # Replace prior context rows atomically by event id. The research
        # pattern is versioned by event + lookback, not by a global window.
        try:
            conn=self.dbm.open_database(EVENT_DB)
            conn.execute(f'DELETE FROM "{EVENT_PATTERN_CONTEXT_TABLE}" WHERE event_id=?',(int(event_id),))
            conn.commit()
        except Exception as e:
            # If this delete fails, the inserts below will pile up alongside
            # stale rows instead of atomically replacing them - worth
            # surfacing rather than swallowing.
            _log.warning(
                "build/store pattern: failed to clear stale %s rows for event_id=%s "
                "(new context rows may duplicate stale ones): %s",
                EVENT_PATTERN_CONTEXT_TABLE, event_id, e
            )
        for lb,cp in context_patterns:
            self.dbm.insert_record(EVENT_DB,EVENT_PATTERN_CONTEXT_TABLE,{
                "event_id":int(event_id),"lookback_minutes":float(lb),
                "pattern_json":_safe_json(cp),"data_coverage":cp.get("data_coverage",0.0),
                "created_at":datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            })
        option_analysis=(
            self.analyze_historical_move_options(
                instrument,e["move_start"],e["move_end"],lookback,chosen_expiry
            ) if e.get("move_end") else
            {"status":"PENDING","reason":"Move end is required for CE/PE historical analysis."}
        )
        cb=(
            (option_analysis.get("best_ce") or {}).get("return_pct"),
            (option_analysis.get("best_ce") or {}).get("strike")
        )
        pb=(
            (option_analysis.get("best_pe") or {}).get("return_pct"),
            (option_analysis.get("best_pe") or {}).get("strike")
        )
        overall=option_analysis.get("best") or {}
        cs=_num(cb[1]); ps=_num(pb[1])
        ref=None
        if overall:
            h=self._latest_header_at_or_before(instrument,e["move_start"],chosen_expiry)
            if h:
                sr=self.raw.get_strikes_for_snapshot(instrument,h["snapshot_id"])
                step=_strike_step(sr); spot=_num(h.get("underlying_value"))
                ref={
                    "side":overall.get("side"),
                    "strike":overall.get("strike"),
                    "offset":round((_num(overall.get("strike"))-spot)/step) if step and spot is not None and _num(overall.get("strike")) is not None else None,
                    "historical_return_pct":overall.get("return_pct"),
                    "analysis_score":overall.get("score"),
                }
        # Store the derived observations separately from the copied raw rows.
        # This is the marked/research layer; M2.1 remains untouched.
        # Snapshot-range events intentionally use the exact Lookback →
        # Event-Start range for the primary forensic pattern. There may be no
        # separate PRE_END pattern in SNAPSHOT_RANGE mode. Build the iterable
        # explicitly so an absent p2 never creates an empty tuple that Python
        # tries to unpack as (role, pat).
        pattern_roles=[("PRE_START",p1)]
        if p2:
            pattern_roles.append(("PRE_END",p2))
        for role, pat in pattern_roles:
            if not pat:
                continue
            role_rows=[r for r in self.dbm.get_records(EVENT_RAW_DB,EVENT_RAW_TABLE,
                         where={"event_id":int(event_id),"role":role},order_by="relative_seconds")]
            for idx,tr in enumerate(pat.get("transitions",[])):
                sid=int(role_rows[min(idx+1,len(role_rows)-1)]["snapshot_id"]) if role_rows else None
                if sid is None:
                    continue
                if self.dbm.get_record(EVENT_DB,EVENT_FEATURE_TABLE,
                    where={"event_id":int(event_id),"snapshot_id":sid,"role":role}):
                    continue
                self.dbm.insert_record(EVENT_DB,EVENT_FEATURE_TABLE,{
                    "event_id":int(event_id),"snapshot_id":sid,"role":role,
                    "sequence_index":idx,
                    "feature_json":_safe_json(tr),
                    "created_at":datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                })

        pattern_relationships=self._build_event_pattern_relationships(event_id,e,context_patterns,chosen_expiry,sequential_training)
        # Promote the learned relationship into the canonical forensic library.
        # event_context remains an evidence/presentation copy; Blind Test must
        # load reusable intelligence from forensic_relationship only.
        self._persist_canonical_learned_relationships(event_id, pattern_relationships, e, chosen_expiry)
        evolving_memory = self._update_evolving_pattern_memory(event_id, e, pattern_relationships)
        frozen_expiries=sorted({str(r.get("expiry") or "").strip() for r in self.dbm.get_records(EVENT_RAW_DB,EVENT_RAW_TABLE,where={"event_id":int(event_id)}) if r.get("expiry")})
        secondary_expiries=[x for x in frozen_expiries if x != str(chosen_expiry or "").strip()]
        secondary_pattern_relationships=self._build_event_expiry_relationships(event_id,e,context_patterns,secondary_expiries)
        summary={"status":"READY","event_source":str(e.get("event_source") or "SPOT").upper(),
                 "option_reference":(
                     {"type":e.get("option_type"),"strike":e.get("option_strike"),
                      "expiry":e.get("expiry")}
                     if str(e.get("event_source") or "SPOT").upper()=="OPTION" else None
                 ),
                 "option_correlation":option_correlation,
                 "full_chain_behavioral_correlation":full_chain_correlation,
                 "multi_expiry_analysis":multi_expiry_analysis,
                 "analysis_expiries":multi_expiry_analysis.get("expiries",[]),
                 "expiry_relativity_enabled":True,
                 "event_expiry_is_analysis_filter":False,
                 "immediate_relative_state": immediate_relative_state,
                 "relative_strike_reference":"full_chain_ATM_relative",
                 "behavioral_sequences":full_chain_correlation.get("sequence",[])[:100],
                 "pattern_relationships":pattern_relationships,
                 "evolving_pattern_memory":evolving_memory,
                 "secondary_expiry_pattern_relationships":secondary_pattern_relationships,
                 "start_points":p1["points"],
                 "end_points":p2["points"] if p2 else 0,
                 "start_window":(p1["start"],p1["end"]),
                 "end_window":(p2["start"],p2["end"]) if p2 else None,
                 "marked_raw_snapshots":len(self.dbm.get_records(EVENT_RAW_DB,EVENT_RAW_TABLE,where={"event_id":int(event_id)})),
                 "pattern_types":["IMMEDIATE","SEQUENTIAL"],
                 "lookback_mode":str(e.get("lookback_mode") or "TIME"),
                 "lookback_start_snapshot_uid":e.get("lookback_start_snapshot_uid"),
                 "event_snapshot_uid":e.get("event_snapshot_uid"),
                 "lookback_snapshot_count":e.get("lookback_snapshot_count"),
                 "lookback_snapshot_metadata":self._event_lookback_snapshot_metadata(
                     instrument, e.get("move_start"), lookback, expiry=chosen_expiry,
                 ),
                 "nested_lookback_contexts":self._event_lookback_snapshot_metadata(
                     instrument, e.get("move_start"), lookback, expiry=chosen_expiry,
                 ).get("contexts", []),
                 "immediate_boundary_rule":"latest_market_observation_at_or_before_move_start",
                 "immediate_snapshot_timestamp":(
                     p1["immediate"].get("market_timestamp") if p1.get("immediate") else None
                 ),
                 "sequential_data_coverage":p1.get("data_coverage",0.0),
                 "research_scope":p1.get("joint_research",{}).get("scope","INSUFFICIENT"),
                 "top_precursors":p1.get("joint_research",{}).get("top_precursors",[])[:10],
                 "end_pending":not bool(e.get("move_end")),
                 "historical_option_analysis":option_analysis,
                 "directional_option_policy":{
                     "actionable_side":option_analysis.get("directional_side"),
                     "counter_side":option_analysis.get("counter_direction_side"),
                     "rule":"UP -> CE BUY; DOWN -> PE BUY; counter-side retained for forensic evidence only"
                 },
                 "sequential_training":sequential_training,
                 "training_model_version":TRAINING_MODEL_VERSION,
                 "training_source_of_truth":"SNAPSHOT_BY_SNAPSHOT_BACKFEED",
                 "training_future_outcome_used":False}
        # FIX 5: canonical Event Signature is built strictly from forensic
        # Pattern/Behaviour evidence. Historical Best CE/PE ranking remains
        # in historical_option_analysis for research and trade selection only.
        summary["canonical_event_signature"] = self._build_canonical_event_signature(e, summary)
        self._store_forensic_event_context(
            event_id,e,p1=p1,p2=p2,context_patterns=context_patterns,
            immediate_relative_state=immediate_relative_state,multi_expiry_analysis=multi_expiry_analysis,
            option_analysis=option_analysis,option_correlation=option_correlation,
            full_chain_correlation=full_chain_correlation,derived=derived,summary=summary)
        self._store_forensic_stages(
            event_id,e,context_patterns=context_patterns,
            immediate_relative_state=immediate_relative_state,multi_expiry_analysis=multi_expiry_analysis,
            option_analysis=option_analysis,option_correlation=option_correlation,
            full_chain_correlation=full_chain_correlation,derived=derived,summary=summary)
        if progress_callback:
            progress_callback("PERSISTING_EVENT", 95, 100, {"event_id": event_id})
        self.update_event(event_id,{
            "expiry":chosen_expiry,
            "pre_start_pattern":_safe_json({
                "immediate":p1.get("immediate"),
                "sequential":p1.get("sequential"),
                "data_coverage":p1.get("data_coverage",0.0),
                "resampled_points":p1.get("resampled_points",DEFAULT_RESAMPLE_POINTS),
                "joint_research":p1.get("joint_research",{}),
                "full_chain_behavioral_correlation":full_chain_correlation,
                "multi_expiry_analysis":multi_expiry_analysis,
                "analysis_expiries":multi_expiry_analysis.get("expiries",[]),
                "expiry_relativity_enabled":True,
                "lookback_contexts":[float(lb) for lb,_cp in context_patterns],
            }),
            "pre_end_pattern":_safe_json({
                "immediate":p2.get("immediate"),
                "sequential":p2.get("sequential"),
                "data_coverage":p2.get("data_coverage",0.0),
                "resampled_points":p2.get("resampled_points",DEFAULT_RESAMPLE_POINTS),
            }) if p2 else None,
            "pre_start_trajectory":_safe_json(p1["transitions"]),
            "pre_end_trajectory":_safe_json(p2["transitions"]) if p2 else None,
            "pattern_summary":_safe_json(summary),
            "ce_best_return":cb[0],"ce_best_strike":cs,
            "pe_best_return":pb[0],"pe_best_strike":ps,
            "best_option_type":overall.get("side") if overall else None,
            "best_option_strike":_num(overall.get("strike")) if overall else None,
            "best_option_score":_num(overall.get("score")) if overall else None,
            "best_option_return":_num(overall.get("return_pct")) if overall else None,
            "option_analysis_json":_safe_json(option_analysis),
            "reference_option":_safe_json(ref) if ref else None,
            "status":"ACTIVE"
        })
        try:
            self.match_historical_events(event_id,min_score=0.55,store=True)
        except Exception:
            _log.exception("D2 historical matching failed for event_id=%s", event_id)
        try:
            frozen_count = self._freeze_event_timeline(event_id, e)
            _log.info("Frozen event timeline: event_id=%s snapshots=%s", event_id, frozen_count)
        except Exception:
            _log.exception("Event timeline freeze failed for event_id=%s", event_id)
        if progress_callback:
            progress_callback("COMPLETE", 100, 100, {"event_id": event_id, "snapshots": len(starts)})
        return {"status":"READY","snapshots":len(starts)}

    def process_pending_events(self,instrument=None):
        events=self.list_events()
        count=0
        for e in events:
            if e.get("status")!="PENDING": continue
            if instrument and str(e.get("instrument")).upper()!=str(instrument).upper(): continue
            try:
                if self.process_event(e["event_id"]).get("status")=="READY": count+=1
            except Exception as ex:
                _log.warning(
                    "process_pending_events: process_event failed for event_id=%s (left PENDING): %s",
                    e.get("event_id"), ex
                )
                continue
        return count

    def open_position_from_alert(self, alert_id, entry_price=None):
        """Open a management record linked to a qualified alert. No invented stop/target is created."""
        alert=self.dbm.get_record(EVENT_DB,ALERTS_TABLE,where={"alert_id":int(alert_id)})
        if not alert: raise ValueError(f"Alert {alert_id} not found")
        now=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        ids=[x.strip() for x in str(alert.get("matched_event_ids") or "").split(",") if x.strip()]
        event_id=int(ids[0]) if ids else None
        row={"alert_id":int(alert_id),"event_id":event_id,"instrument":alert.get("instrument"),
             "side":alert.get("recommended_side"),"strike":alert.get("recommended_strike"),
             "horizon":str(alert.get("horizon") or "INTRADAY").upper(),"opened_at":now,
             "entry_price":_num(entry_price),"status":"OPEN","thesis_status":"VALID",
             "last_checked_at":now,"last_check_reason":"Position opened from alert; thesis monitoring not yet evaluated.",
             "invalidation_reason":None,"closed_at":None,"exit_price":None,"outcome":"UNSCORED",
             "created_at":now,"updated_at":now}
        pid=self.dbm.insert_record(EVENT_DB,"position_lifecycle",row)
        self.dbm.update_record(EVENT_DB,ALERTS_TABLE,{"position_status":"OPEN","thesis_status":"VALID","entry_timestamp":now}, {"alert_id":int(alert_id)})
        return pid

    def update_position_thesis(self, position_id, thesis_status, reason=""):
        """Persist an evidence-backed thesis state supplied by the evaluator/UI."""
        allowed={"VALID","WEAKENING","INVALIDATED","NOT_STARTED"}
        status=str(thesis_status or "").upper()
        if status not in allowed: raise ValueError(f"Invalid thesis_status: {status}")
        now=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        pos=self.dbm.get_record(EVENT_DB,"position_lifecycle",where={"position_id":int(position_id)})
        if not pos: raise ValueError(f"Position {position_id} not found")
        fields={"thesis_status":status,"last_checked_at":now,"last_check_reason":reason,
                "updated_at":now}
        if status=="INVALIDATED": fields["status"]="EXIT_REQUIRED"; fields["invalidation_reason"]=reason
        self.dbm.update_record(EVENT_DB,"position_lifecycle",fields,{"position_id":int(position_id)})
        return self.dbm.get_record(EVENT_DB,"position_lifecycle",where={"position_id":int(position_id)})

    def close_position(self, position_id, exit_price=None, outcome="UNSCORED", reason=""):
        now=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        outcome=str(outcome or "UNSCORED").upper()
        fields={"status":"CLOSED","closed_at":now,"exit_price":_num(exit_price),
                "outcome":outcome,"last_checked_at":now,"last_check_reason":reason,"updated_at":now}
        self.dbm.update_record(EVENT_DB,"position_lifecycle",fields,{"position_id":int(position_id)})
        return self.dbm.get_record(EVENT_DB,"position_lifecycle",where={"position_id":int(position_id)})

    def list_positions(self, instrument=None, status=None, horizon=None):
        rows=self.dbm.get_records(EVENT_DB,"position_lifecycle",order_by="position_id",ascending=False)
        if instrument: rows=[r for r in rows if str(r.get("instrument","")).upper()==str(instrument).upper()]
        if status: rows=[r for r in rows if str(r.get("status","")).upper()==str(status).upper()]
        if horizon: rows=[r for r in rows if str(r.get("horizon","")).upper()==str(horizon).upper()]
        return rows

    def list_events(self):
        return self.dbm.get_records(EVENT_DB,EVENTS_TABLE,order_by="event_id",ascending=False)


    @staticmethod
    def _sequence_similarity(a_seq,b_seq):
        if not a_seq or not b_seq:
            return 0.0, 0
        def token(x):
            return (str(x.get("side","")), int(x.get("offset",0)))
        a=[token(x) for x in a_seq if x.get("side") in ("CE","PE")]
        b=[token(x) for x in b_seq if x.get("side") in ("CE","PE")]
        if not a or not b:
            return 0.0, 0
        dp=[[0]*(len(b)+1) for _ in range(len(a)+1)]
        for i in range(1,len(a)+1):
            for j in range(1,len(b)+1):
                dp[i][j]=dp[i-1][j-1]+1 if a[i-1]==b[j-1] else max(dp[i-1][j],dp[i][j-1])
        lcs=dp[-1][-1]
        return lcs/max(len(a),len(b)), lcs

    @staticmethod
    def _propagation_similarity(a_prop,b_prop):
        if not a_prop or not b_prop:
            return 0.0
        def tok(x):
            return (str(x.get("side","")),int(x.get("from_offset",0)),
                    int(x.get("to_offset",0)),str(x.get("direction","")))
        a={tok(x) for x in a_prop}; b={tok(x) for x in b_prop}
        return len(a&b)/len(a|b) if a and b else 0.0

    @staticmethod
    def _correlation_similarity(a_corr,b_corr):
        if not a_corr or not b_corr:
            return 0.0
        amap={(x.get("side"),int(x.get("offset",0)),x.get("feature")):float(x.get("pearson",0))
              for x in a_corr}
        bmap={(x.get("side"),int(x.get("offset",0)),x.get("feature")):float(x.get("pearson",0))
              for x in b_corr}
        common=set(amap)&set(bmap)
        if not common:
            return 0.0
        return sum(max(0.0,1.0-abs(amap[k]-bmap[k])/2.0) for k in common)/len(common)

    def _best_relative_option_offset(self,event):
        try:
            summary=_safe_json_loads(event.get("pattern_summary") or "{}")
            opt=summary.get("historical_option_analysis",{}).get("best") or {}
            strike=_num(opt.get("strike"))
            if strike is None: return None
            h=self._latest_header_at_or_before(event["instrument"],event["move_start"],event.get("expiry"))
            if not h: return None
            rows=self.raw.get_strikes_for_snapshot(event["instrument"],h["snapshot_id"])
            step=_strike_step(rows); spot=_num(h.get("underlying_value"))
            return int(round((strike-spot)/step)) if step and spot is not None else None
        except Exception:
            return None

    @staticmethod
    def _build_canonical_event_signature(event, summary):
        """Build the matcher-facing Event Signature from forensic evidence only.

        Legacy Best CE/PE ranking is deliberately excluded.  Option ranking
        remains research/trade-selection output and must never become event
        identity.  The signature is composed from relative/normalized
        forensic evidence and persisted Behaviour/Pattern relationships.
        """
        full=summary.get("full_chain_behavioral_correlation") or {}
        relationships=summary.get("pattern_relationships") or []
        secondary=summary.get("secondary_expiry_pattern_relationships") or []
        canonical_relationships=[]
        for rel in relationships:
            canonical_relationships.append({
                "lookback_minutes":rel.get("lookback_minutes"),
                "behaviour_count":rel.get("behaviour_count",0),
                "behaviours":rel.get("behaviours") or [],
                "signature_version":rel.get("signature_version"),
            })
        return {
            "signature_type":"CANONICAL_EVENT_SIGNATURE",
            "signature_version":"QL-EVT-1.0",
            "direction":str(event.get("direction") or "UNKNOWN").upper(),
            "lookback_mode":str(event.get("lookback_mode") or "TIME").upper(),
            "lookback_minutes":float(event.get("lookback_minutes") or 0),
            "immediate_relative_state":summary.get("immediate_relative_state") or {},
            "lookback_relative_state":summary.get("lookback_relative_state") or {},
            "data_pattern_relationships":canonical_relationships,
            "sequential_behaviours":full.get("sequence") or summary.get("behavioral_sequences") or [],
            "target_option_context":full.get("target_option_context") or {},
            "cross_strike_propagation":full.get("top_cross_strike_propagation") or [],
            "option_underlying_relationships":full.get("top_option_underlying_correlations") or [],
            "ce_pe_relationships":full.get("top_ce_pe_correlations") or [],
            "behaviour_onset":full.get("behavior_onset") or {},
            "transition_evidence_count":full.get("sequence_event_count",0),
            "cross_strike_link_count":full.get("cross_strike_link_count",0),
            "secondary_expiry_relationships":secondary,
        }

    def _event_signature(self,event):
        try: summary=_safe_json_loads(event.get("pattern_summary") or "{}")
        except Exception: summary={}
        canonical=summary.get("canonical_event_signature")
        if isinstance(canonical,dict) and canonical.get("signature_type")=="CANONICAL_EVENT_SIGNATURE":
            return canonical
        # Backward-compatible reconstruction for pre-FIX-5 events.  This is
        # intentionally based only on forensic fields; legacy option ranking
        # is never imported into the canonical signature.
        return self._build_canonical_event_signature(event,summary)

    def match_historical_events(self,current_event_id,min_score=0.55,store=True):
        """Operational D2 matcher. One historical event is enough."""
        current=self.get_event(current_event_id)
        if not current:
            raise ValueError(f"Event {current_event_id} not found")
        if str(current.get("status","")).upper() not in {"ACTIVE","OPEN","CLOSED"}:
            return {"status":"PENDING","matches":[],"day_1_eligible":False}

        cur=self._event_signature(current)
        rows=self.dbm.get_records(EVENT_DB,EVENTS_TABLE,
                                   where={"instrument":str(current["instrument"]).upper()})
        results=[]
        for hist in rows:
            hid=int(hist["event_id"])
            if hid==int(current_event_id): continue
            if str(hist.get("status","")).upper() not in {"ACTIVE","OPEN","CLOSED"}: continue
            hs=self._event_signature(hist)

            direction=1 if cur["direction"]==hs["direction"] and cur["direction"]!="UNKNOWN" else 0
            seq,seq_n=self._sequence_similarity(cur["sequence"],hs["sequence"])
            prop=self._propagation_similarity(cur["propagation"],hs["propagation"])
            corr=self._correlation_similarity(cur["option_underlying"],hs["option_underlying"])
            cepe=self._correlation_similarity(cur["ce_pe"],hs["ce_pe"])
            la,lb=cur.get("lookback_minutes",0),hs.get("lookback_minutes",0)
            lb_sim=min(la,lb)/max(la,lb) if la>0 and lb>0 else 0.0

            # Canonical event identity is forensic-only.  Legacy Best CE/PE
            # ranking is intentionally excluded from the score.
            score=(.38*seq+.22*prop+.17*corr+.11*cepe+
                   .08*direction+.04*lb_sim)
            reasons=[]
            if direction: reasons.append("same_direction")
            if seq>=.5: reasons.append("sequence_order_match")
            if prop>=.5: reasons.append("cross_strike_propagation_match")
            if corr>=.5: reasons.append("option_underlying_relationship_match")
            if cepe>=.5: reasons.append("ce_pe_relationship_match")
            if seq_n: reasons.append(f"{seq_n}_ordered_sequence_tokens")

            results.append({
                "historical_event_id":hid,"match_score":round(score,6),
                "sequence_similarity":round(seq,6),
                "propagation_similarity":round(prop,6),
                "correlation_similarity":round((corr+cepe)/2,6),
                "direction_match":direction,"evidence_count":len(reasons),
                "reasons":reasons,"historical_move_start":hist.get("move_start"),
                "historical_move_end":hist.get("move_end"),
                "historical_lookback":hist.get("lookback_minutes"),
                "canonical_signature_version":cur.get("signature_version"),
            })

        results.sort(key=lambda x:x["match_score"],reverse=True)
        accepted=[r for r in results if r["match_score"]>=float(min_score)]

        if store:
            conn=self.dbm.open_database(EVENT_DB)
            conn.execute(f'DELETE FROM "{EVENT_MATCH_TABLE}" WHERE current_event_id=?',(int(current_event_id),))
            conn.commit()
            now=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            for r in accepted:
                self.dbm.insert_record(EVENT_DB,EVENT_MATCH_TABLE,{
                    "current_event_id":int(current_event_id),
                    "historical_event_id":int(r["historical_event_id"]),
                    "match_score":r["match_score"],
                    "sequence_similarity":r["sequence_similarity"],
                    "propagation_similarity":r["propagation_similarity"],
                    "correlation_similarity":r["correlation_similarity"],
                    "direction_match":r["direction_match"],
                    "matched_reasons_json":_safe_json(r["reasons"]),
                    "evidence_count":r["evidence_count"],
                    "created_at":now})
            try: summary=_safe_json_loads(current.get("pattern_summary") or "{}")
            except Exception: summary={}
            summary["d2_historical_matching"]={
                "status":"MATCHED" if accepted else "NO_MATCH",
                "threshold":float(min_score),"candidate_count":len(results),
                "accepted_count":len(accepted),"matches":accepted[:20],
                "day_1_eligible":bool(accepted)}
            self.update_event(current_event_id,{"pattern_summary":_safe_json(summary)})
        return {"status":"MATCHED" if accepted else "NO_MATCH",
                "candidate_count":len(results),"accepted_count":len(accepted),
                "matches":accepted[:20],"day_1_eligible":bool(accepted)}

    def generate_trade_candidate_from_event(self,event_id,min_score=0.55):
        """§16 Trade Candidate. Bridges D2 matches -> an actionable candidate.

        Bullish event -> CE, bearish event -> PE (master doc §16). Direction
        comes from the event itself; if start/end price direction is not yet
        known (e.g. a live, still-open event), falls back to the event's own
        best-correlated side from D1.

        Entry is the option's current live LTP (strike = the event's own
        best_option_strike, i.e. the strike D1 identified as most correlated
        with this event's move). Stop-loss and target are NOT invented --
        per the master doc, execution values must be newly defined, so this
        derives them from the *actual* realized outcome (best_option_return)
        of the accepted D2-matched historical events: the median absolute
        historical move %, applied symmetrically around entry. If no accepted
        matches or no live price is available yet, the relevant fields are
        left None rather than guessed.

        Retains: event_id, matched historical event IDs, match scores,
        evidence/reasons -- per §16's explicit requirement.
        """
        event=self.get_event(event_id)
        if not event:
            raise ValueError(f"Event {event_id} not found")

        matches=self.dbm.get_records(EVENT_DB,EVENT_MATCH_TABLE,
                                      where={"current_event_id":int(event_id)})
        accepted=[m for m in matches if _num(m.get("match_score")) is not None
                  and _num(m.get("match_score"))>=float(min_score)]
        if not accepted:
            return {"status":"NO_MATCH","source_event_id":int(event_id),"candidate":None}

        direction=str(event.get("direction") or "UNKNOWN").upper()
        if direction=="UP":
            side="CE"
        elif direction=="DOWN":
            side="PE"
        else:
            side=event.get("best_option_type")
        if side not in ("CE","PE"):
            return {"status":"NO_DIRECTION","source_event_id":int(event_id),
                    "reason":"Event has no known direction (start/end price) and no "
                             "D1 best_option_type to fall back on.","candidate":None}

        strike=_num(event.get("best_option_strike"))
        instrument=event.get("instrument")
        expiry=event.get("expiry")

        entry_price=None
        latest=self._latest_header_at_or_before(instrument,
                    datetime.now().strftime("%Y-%m-%d %H:%M:%S"),expiry)
        if latest and strike is not None:
            entry_price=self._current_option_entry_price(
                instrument,int(latest["snapshot_id"]),side,strike)

        hist_returns=[]
        for m in accepted:
            hev=self.get_event(int(m["historical_event_id"]))
            if not hev: continue
            r=_num(hev.get("best_option_return"))
            if r is not None:
                hist_returns.append(abs(r))
        hist_returns.sort()
        median_move_pct=hist_returns[len(hist_returns)//2] if hist_returns else None

        target_price=stop_loss_price=None
        if entry_price is not None and median_move_pct is not None:
            target_price=round(entry_price*(1+median_move_pct/100.0),2)
            stop_loss_price=round(entry_price*(1-median_move_pct/100.0),2)

        matched_ids=[int(m["historical_event_id"]) for m in accepted]
        reasons_by_hist={}
        for m in accepted:
            try: reasons_by_hist[int(m["historical_event_id"])]=_safe_json_loads(m.get("matched_reasons_json") or "[]")
            except Exception: reasons_by_hist[int(m["historical_event_id"])]=[]

        row={
            "source_event_id":int(event_id),
            "instrument":instrument,"expiry":expiry,
            "option_type":side,"strike":strike,
            "direction":direction,
            "entry_price":entry_price,
            "stop_loss_price":stop_loss_price,
            "target_price":target_price,
            "historical_move_basis_pct":median_move_pct,
            "historical_move_basis_sample":len(hist_returns),
            "matched_historical_event_ids":_safe_json(matched_ids),
            "match_scores_json":_safe_json({int(m["historical_event_id"]):m["match_score"] for m in accepted}),
            "evidence_json":_safe_json({
                "accepted_match_count":len(accepted),
                "reasons_by_historical_event":reasons_by_hist,
            }),
            "status":"PROPOSED" if entry_price is not None else "AWAITING_LIVE_PRICE",
            "created_at":datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
        cid=self.dbm.insert_record(EVENT_DB,"trade_candidates",row)
        row["candidate_id"]=cid
        return {"status":row["status"],"source_event_id":int(event_id),"candidate":row}

    def get_event(self,event_id):
        return self.dbm.get_record(EVENT_DB,EVENTS_TABLE,where={"event_id":int(event_id)})

    def update_event(self,event_id,fields):
        fields=dict(fields); fields["updated_at"]=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        self.dbm.update_record(EVENT_DB,EVENTS_TABLE,fields,{"event_id":int(event_id)})

    # Tables in EVENT_DB whose rows are owned by one event, keyed by the column
    # holding that event's id. Removed together with the event itself.
    _EVENT_OWNED_DELETE_COLUMNS = (
        ("alert_outcomes", "event_id"),
        ("buyer_candidates", "event_id"),
        ("event_correlations", "event_id"),
        ("event_expiry_pattern_relationships", "event_id"),
        ("event_feature_marks", "event_id"),
        ("event_observations", "event_id"),
        ("event_outcomes", "event_id"),
        ("event_pattern_contexts", "event_id"),
        ("event_pattern_relationships", "event_id"),
        ("event_raw_snapshots", "event_id"),
        ("event_training_trace", "event_id"),
        ("forensic_event_contexts", "event_id"),
        ("forensic_event_stages", "event_id"),
        ("position_lifecycle", "event_id"),
        # Rows that merely point at the event (as the current or the matched
        # historical event) would dangle once it is gone.
        ("event_historical_matches", "current_event_id"),
        ("event_historical_matches", "historical_event_id"),
        ("forensic_context_matches", "historical_event_id"),
        ("fix8_shadow_matches", "best_event_id"),
        ("pattern_templates", "source_event_id"),
        ("candidate_discoveries", "source_event_id"),
    )

    def delete_event(self,event_id):
        """Permanently delete one recorded Event and everything derived from it.

        Removes the ``events`` row, every event-owned evidence/analysis row in
        the event database, match rows that reference the event, its
        ``learned_event_relationships`` rows, and its membership in evolving
        pattern clusters (a cluster left with no members is deleted).

        Deliberately NOT touched: the market raw database (snapshots/strikes
        are market evidence, not event-owned -- ``event_raw_snapshots`` only
        holds the event's own marks) and ``quantlense_alerts`` history.

        Cannot be undone: the evolving cluster's merged representative
        signature and any already-trained sequential model state are not
        un-merged. Returns ``{"deleted": bool, "event_id": int, "removed": {...}}``.
        """
        event_id=int(event_id)
        with self._lock:
            event=self.get_event(event_id)
            if not event:
                return {"deleted":False,"event_id":event_id,"reason":"not_found","removed":{}}
            removed={}
            conn=self.dbm.open_database(EVENT_DB)
            try:
                existing={r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                def _has_col(table,col):
                    return any(r[1]==col for r in conn.execute(f'PRAGMA table_info("{table}")'))
                for table,col in self._EVENT_OWNED_DELETE_COLUMNS:
                    if table not in existing or not _has_col(table,col):
                        continue
                    n=conn.execute(f'DELETE FROM "{table}" WHERE "{col}"=?',(event_id,)).rowcount
                    if n and n>0:
                        removed[table]=removed.get(table,0)+int(n)
                # Evolving pattern clusters: drop this event from member lists.
                if EVOLVING_PATTERN_TABLE in existing:
                    direction=str(event.get("direction") or "OTHER").upper()
                    for row in conn.execute(
                        f'SELECT memory_id,member_event_ids_json,up_count,down_count,other_count,last_event_id '
                        f'FROM "{EVOLVING_PATTERN_TABLE}"').fetchall():
                        mid,ids_json,up,down,other,last_id=row
                        try:
                            ids=[int(x) for x in json.loads(ids_json or "[]")]
                        except Exception:
                            continue
                        if event_id not in ids:
                            continue
                        ids=[x for x in ids if x!=event_id]
                        if not ids:
                            conn.execute(f'DELETE FROM "{EVOLVING_PATTERN_TABLE}" WHERE memory_id=?',(mid,))
                            removed["evolving_pattern_memory(clusters_deleted)"]=removed.get("evolving_pattern_memory(clusters_deleted)",0)+1
                            continue
                        up=int(up or 0)-(1 if direction=="UP" else 0)
                        down=int(down or 0)-(1 if direction=="DOWN" else 0)
                        other=int(other or 0)-(1 if direction not in ("UP","DOWN") else 0)
                        conn.execute(
                            f'UPDATE "{EVOLVING_PATTERN_TABLE}" SET member_event_ids_json=?,member_count=?,'
                            f'up_count=?,down_count=?,other_count=?,last_event_id=?,updated_at=? WHERE memory_id=?',
                            (json.dumps(ids),len(ids),max(up,0),max(down,0),max(other,0),
                             (max(ids) if last_id==event_id else last_id),
                             datetime.now().strftime("%Y-%m-%d %H:%M:%S"),mid))
                        removed["evolving_pattern_memory(clusters_updated)"]=removed.get("evolving_pattern_memory(clusters_updated)",0)+1
                n=conn.execute(f'DELETE FROM "{EVENTS_TABLE}" WHERE event_id=?',(event_id,)).rowcount
                removed[EVENTS_TABLE]=int(n or 0)
                conn.commit()
            except Exception:
                conn.rollback()
                _log.exception("delete_event(%s) failed; rolled back",event_id)
                raise
            # Separate database file, separate transaction.
            try:
                fconn=self.dbm.open_database("forensic_relationship")
                try:
                    n=fconn.execute('DELETE FROM "learned_event_relationships" WHERE event_id=?',(event_id,)).rowcount
                    fconn.commit()
                    if n and n>0:
                        removed["learned_event_relationships"]=int(n)
                except Exception:
                    fconn.rollback()
                    raise
            except Exception:
                _log.exception("delete_event(%s): learned_event_relationships cleanup failed",event_id)
            return {"deleted":True,"event_id":event_id,"removed":removed}

    def _flatten_numeric(self,obj,prefix=""):
        return _shared_flatten_numeric(obj, prefix)

    # -- similarity field handling -----------------------------------
    # tanh(x/scale) needs a scale matched to what the field actually
    # ranges over, or it either saturates to a near-constant "match"
    # (values far outside the scale) or barely moves off zero (values
    # far inside it) -- either way the field stops carrying real
    # information and just dilutes the average. Fields below get an
    # explicit scale; anything not listed keeps the original default
    # (5.0), preserving existing behaviour for every pre-existing
    # z-scored/ratio field untouched by this fix.
    # NOTE: dict order matters -- _similarity_field_scale() returns the
    # FIRST suffix match, so more specific suffixes (_spread_pct) must
    # be listed before the generic one (_pct) they would otherwise be
    # shadowed by.
    # Field-scale tables, _similarity, and _iv_regime_factor now live in
    # pattern_similarity.py (shared with evaluate_watch/confirm_with_lookback
    # in relative_state_engine.py). Delegated here so every existing call
    # site (self._similarity(...), self._similarity_field_scale(...), etc.)
    # keeps working unchanged -- same math, one definition.
    _SIMILARITY_FIELD_SCALES = _shared_similarity_field_scale.__globals__["SIMILARITY_FIELD_SCALES"]
    _SIMILARITY_EXCLUDE_SUFFIXES = _shared_similarity_field_scale.__globals__["SIMILARITY_EXCLUDE_SUFFIXES"]
    _SIMILARITY_EXCLUDE_EXACT_LEAVES = _shared_similarity_field_scale.__globals__["SIMILARITY_EXCLUDE_EXACT_LEAVES"]

    @classmethod
    def _similarity_field_scale(cls, key):
        return _shared_similarity_field_scale(key)

    @classmethod
    def _similarity_excluded(cls, key):
        return _shared_similarity_excluded(key)

    def _similarity(self,a,b):
        return _shared_similarity(a, b)

    def _iv_regime_factor(self, current_iv, event_iv):
        return _shared_iv_regime_factor(current_iv, event_iv)


    def _current_pattern(self,instrument,expiry,lookback,snapshot_count=None):
        # For snapshot-range events, rebuild the live context from the same
        # number of actual stored observations ending at the current snapshot.
        snapshot_mode=snapshot_count is not None
        points=bins_for_snapshot_count(snapshot_count) if snapshot_mode else bins_for_lookback(lookback)
        hs=self.raw.get_snapshots_for_expiry(instrument,expiry,ascending=True)
        if len(hs)<2: return None
        latest=hs[-1]
        t=_timestamp(latest.get("market_timestamp_sort") or latest.get("market_timestamp"))
        if not t: return None
        if snapshot_mode:
            n=max(2,int(snapshot_count))
            headers=hs[-n:]
        else:
            lo=(t-timedelta(minutes=int(lookback))).strftime("%Y-%m-%d %H:%M:%S")
            headers=[h for h in hs if _timestamp(h.get("market_timestamp_sort") or h.get("market_timestamp"))
                     and lo <= str(h.get("market_timestamp_sort") or "") <= str(latest.get("market_timestamp_sort") or "")]
        features=[snapshot_features(h,self.raw.get_strikes_for_snapshot(instrument,h["snapshot_id"])) for h in headers]
        selected,coverage=self._time_normalize_features(headers,features,points=points)
        transitions=self._transition_sequence(selected)

        latest_strikes=self.raw.get_strikes_for_snapshot(
            instrument, latest["snapshot_id"]
        )
        immediate=snapshot_features(latest,latest_strikes)

        current={
            "immediate": immediate,
            "sequential": normalize_pattern(transitions,coverage,points=points),
            "data_coverage": coverage,
            "resampled_points": points,
            "strike_reference": "ATM_RELATIVE_DYNAMIC",
            "microstructure_features": [
                "bid","ask","bid_qty","ask_qty","spread","spread_pct","book_imbalance"
            ],
            "microstructure_missing_is_not_zero": True,
            "joint_research": self._joint_research(transitions, immediate),
            # The market_timestamp of the FIRST observation in this poll's
            # lookback window -- i.e. "from where it started matching", not
            # just the latest tick. Mirrors the "start" field
            # _build_pattern_single_expiry already returns for a recorded
            # Event's own pattern; the live side never had the equivalent.
            "window_start_timestamp": headers[0].get("market_timestamp") if headers else None,
        }
        return current,latest

    def find_matches(self,instrument,expiry=None,threshold=DEFAULT_MATCH_THRESHOLD,limit=50,pattern_type="ANY",persist_matches=False):
        """Match current market against the persisted forensic hierarchy.

        The primary path consumes the already-created Data Pattern / Sequential
        Behaviour / Event Pattern Relationship layers. It does not rebuild the
        live relationship signature from Raw DB for matching. The legacy matcher
        remains as a compatibility fallback only when no event-specific forensic
        relationships exist yet.
        """
        try:
            events=[e for e in self._tick_memoized(("list_events",),self.list_events)
                    if str(e.get("instrument","")).upper()==str(instrument).upper()
                    and str(e.get("status") or "").upper()=="ACTIVE"]
            # Matching is pattern/footprint-based (relative, normalized
            # sequential signatures) -- not keyed to a specific expiry. Live
            # expiry is only used below to select which option-chain data to
            # read right now, never to exclude historical candidates: a
            # historical Event recorded on a different (e.g. rolled-over)
            # expiry cycle is exactly the kind of match this system exists
            # to find, and forensic_realtime_matcher.match() already ignores
            # expiry when it looks up an event's own relationships.
            # FIX 5: near expiry is the speed/alert layer; the next expiry is
            # an optional supporting forensic layer. DTE is intentionally not
            # part of matching or confirmation.
            # PERF: only the expiry column is used -- don't drag 5,000 wide
            # JSON-bearing rows through Python on every call.
            available = self._tick_memoized(("avail_expiries",str(instrument).upper()),
                lambda: self.dbm.get_records("forensic_relationship", "data_patterns",
                    where={"symbol": str(instrument).upper()}, order_by="end_market_timestamp",
                    ascending=False, limit=5000, columns=["expiry"]))
            available_expiries=[]
            for row in available:
                ex=str(row.get("expiry") or "").strip()
                if ex and ex not in available_expiries:
                    available_expiries.append(ex)
            near_expiry=str(expiry or (events[0].get("expiry") if events else "")).strip()
            if near_expiry:
                later=[]
                try:
                    pair=select_two_expiries(available_expiries)
                    if near_expiry in pair:
                        later=[x for x in pair if x != near_expiry]
                    else:
                        def _ekey(v):
                            for fmt in ("%d-%b-%Y", "%d-%B-%Y", "%Y-%m-%d"):
                                try: return datetime.strptime(str(v), fmt)
                                except ValueError: pass
                            return datetime.max
                        nkey=_ekey(near_expiry)
                        later=sorted([x for x in available_expiries if _ekey(x) > nkey], key=_ekey)[:1]
                except Exception:
                    later=[]
                next_expiry=later[0] if later else None
            else:
                pair=select_two_expiries(available_expiries)
                near_expiry=pair[0] if pair else ""
                next_expiry=pair[1] if len(pair)>1 else None
            forensic = self.forensic_realtime_matcher.match_multi_expiry(
                str(instrument).upper(), near_expiry, next_expiry,
                events, threshold=float(threshold), limit=int(limit)
            ) if events and near_expiry else None
            if forensic is not None:
                _persist_ts_cache=[]
                _persist_dirty=False
                for m in forensic:
                    # Preserve the fields consumed by the existing staged alert
                    # builder while making the source explicitly forensic.
                    m["immediate_match"] = m.get("stage",1) >= 1
                    m["sequential_match"] = m.get("stage",1) >= 2
                    m["matched_stage"] = int(m.get("stage") or 1)
                    m["matched_stage_label"] = m.get("stage_label") or "EARLY_DATA_PATTERN"
                    m["matched_contexts"] = [{
                        "stage": m.get("stage"),
                        "stage_label": m.get("stage_label"),
                        "lookback_minutes": m.get("lookback_minutes"),
                        "similarity": m.get("similarity"),
                        "immediate_similarity": m.get("immediate_similarity"),
                        "sequential_similarity": m.get("sequential_similarity"),
                        "data_coverage": m.get("coverage"),
                        "matched_components": m.get("matched_components"),
                        "cross_expiry_confirmation": m.get("cross_expiry_confirmation"),
                        "next_expiry_similarity": m.get("next_expiry_similarity"),
                        "next_expiry_stage_label": m.get("next_expiry_stage_label"),
                        "dte_used_for_matching": False,
                    }]
                    m["matched_context_count"] = 1
                    m["data_coverage"] = m.get("coverage", 0.0)
                    m["available_lookback_contexts"] = [m.get("lookback_minutes")]
                    m["current_atm_iv"] = None
                    m["event_atm_iv"] = None
                    m["iv_regime_factor"] = 1.0
                    m["source"] = "FORENSIC_RELATIONSHIP_DB"
                    m["forensic_match"] = True
                    m["expiry_confirmation_status"] = m.get("cross_expiry_confirmation", "PENDING")
                    m["matched_expiries"] = ",".join([x for x in [near_expiry, next_expiry] if x])
                    m["dte_used_for_matching"] = False
                    if persist_matches:
                        ex = str(expiry or (events[0].get("expiry") if events else ""))
                        if not _persist_ts_cache:
                            # Same for every match in this call: look it up once.
                            latest_rows = self.dbm.get_records(
                                "forensic_relationship", "data_patterns",
                                where={"symbol": str(instrument).upper(), "expiry": ex},
                                order_by="end_market_timestamp", ascending=False, limit=1,
                                columns=["end_market_timestamp"]
                            )
                            _persist_ts_cache.append((latest_rows[0].get("end_market_timestamp") if latest_rows else None) or datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
                        market_ts = _persist_ts_cache[0]
                        conn = self.dbm.open_database(EVENT_DB)
                        conn.execute(f'''DELETE FROM "{FORENSIC_MATCH_TABLE}" WHERE market_timestamp=? AND instrument=? AND historical_event_id=? AND stage=?''',
                                     (str(market_ts), str(instrument).upper(), int(m["event_id"]), int(m.get("stage") or 1)))
                        conn.execute(f'''INSERT INTO "{FORENSIC_MATCH_TABLE}" (market_timestamp,instrument,historical_event_id,stage,lookback_minutes,similarity,matched_components_json,created_at) VALUES (?,?,?,?,?,?,?,?)''',
                                     (str(market_ts), str(instrument).upper(), int(m["event_id"]), int(m.get("stage") or 1), float(m.get("lookback_minutes") or 0), float(m.get("similarity") or 0), _safe_json(m.get("matched_components") or {}), datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
                        _persist_dirty=True
                if _persist_dirty:
                    conn.commit()    # one commit for all matches (was one per match)
                return forensic
        except Exception as ex:
            _log.warning("forensic realtime matcher failed; using compatibility matcher: %s", ex)

        """Match current live context against frozen historical Stage 1/2/3 contexts.

        Historical event context is NEVER rebuilt from market_raw.db here. Only
        the current live context is calculated.
        """
        events=[e for e in self.list_events() if str(e.get("instrument","")).upper()==str(instrument).upper() and e.get("status")=="ACTIVE"]
        if expiry:
            same=[e for e in events if str(e.get("expiry",""))==str(expiry)]
            if same: events=same
        if not events: return []
        pattern_type=str(pattern_type or "ANY").upper()
        requested_stage={"IMMEDIATE":1,"SEQUENTIAL":2,"ANY":3}.get(pattern_type,3)
        matches=[]
        for e in events:
            try:
                rows=self.dbm.get_records(EVENT_DB,FORENSIC_STAGE_TABLE,where={"event_id":int(e["event_id"])},order_by="stage")
                if not rows: continue
                stage_rows={int(r["stage"]):r for r in rows}
                stage_candidates=[requested_stage] if requested_stage in stage_rows else sorted(stage_rows)
                event_stage_matches=[]
                for st in stage_candidates:
                    r=stage_rows.get(st)
                    if not r: continue
                    try: ctx=_safe_json_loads(r.get("stage_context_json") or "{}")
                    except Exception: continue
                    lb=float(ctx.get("representative_lookback_minutes") or r.get("lookback_minutes") or self._event_lookback_contexts(e)[0])
                    snap_count=(int(e.get("lookback_snapshot_count")) if str(e.get("lookback_mode") or "TIME").upper() in ("SNAPSHOT","SNAPSHOT_RANGE") and e.get("lookback_snapshot_count") else None)
                    cur=self._current_pattern(instrument,expiry or str(e.get("expiry","")),lb,snapshot_count=snap_count)
                    if not cur: continue
                    current,latest_header=cur
                    coverage=float(current.get("data_coverage",0.0))
                    if st in (2,3) and coverage < 0.50: continue
                    hist_im=ctx.get("immediate") or {}
                    hist_seq=ctx.get("sequential") or {}
                    im_score=self._similarity(current.get("immediate",{}),hist_im)
                    seq_score=self._similarity(current.get("sequential",{}),hist_seq)
                    cur_iv=_num(current.get("immediate",{}).get("atm_iv")); hist_iv=_num(hist_im.get("atm_iv"))
                    iv_factor=self._iv_regime_factor(cur_iv,hist_iv)
                    im_score*=iv_factor; seq_score*=iv_factor
                    score=im_score if st==1 else seq_score if st==2 else max(im_score,seq_score)
                    if score < threshold: continue
                    item={"stage":st,"stage_label":ctx.get("stage_label") or ("EARLY" if st==1 else "DEVELOPING" if st==2 else "FULL"),
                          "lookback_minutes":lb,"similarity":score,"immediate_similarity":im_score,"sequential_similarity":seq_score,
                          "data_coverage":coverage,"iv_regime_factor":iv_factor,
                          "current_atm_iv":cur_iv,"event_atm_iv":hist_iv,"matched_components":{"immediate":im_score,"sequential":seq_score}}
                    event_stage_matches.append(item)
                    if persist_matches:
                        latest=latest_header or {}
                        market_ts=latest.get("market_timestamp") or latest.get("market_timestamp_sort") or datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                        conn=self.dbm.open_database(EVENT_DB)
                        conn.execute(f'''DELETE FROM "{FORENSIC_MATCH_TABLE}" WHERE market_timestamp=? AND instrument=? AND historical_event_id=? AND stage=?''',(str(market_ts),str(instrument).upper(),int(e["event_id"]),st))
                        conn.execute(f'''INSERT INTO "{FORENSIC_MATCH_TABLE}" (market_timestamp,instrument,historical_event_id,stage,lookback_minutes,similarity,matched_components_json,created_at) VALUES (?,?,?,?,?,?,?,?)''',
                                     (str(market_ts),str(instrument).upper(),int(e["event_id"]),st,lb,float(score),_safe_json(item["matched_components"]),datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
                        conn.commit()
                if not event_stage_matches: continue
                best=max(event_stage_matches,key=lambda x:x["similarity"])
                matches.append({
                    "event_id":e["event_id"],"similarity":best["similarity"],
                    "immediate_similarity":max(x["immediate_similarity"] for x in event_stage_matches),
                    "sequential_similarity":max(x["sequential_similarity"] for x in event_stage_matches),
                    "immediate_match":any(x["stage"]==1 for x in event_stage_matches),
                    "sequential_match":any(x["stage"]>=2 for x in event_stage_matches),
                    "data_coverage":best["data_coverage"],
                    "current_atm_iv":_num(best.get("current_atm_iv")),"event_atm_iv":_num(best.get("event_atm_iv")),"iv_regime_factor":best["iv_regime_factor"],
                    "matched_lookback_minutes":best["lookback_minutes"],"matched_contexts":event_stage_matches,
                    "matched_context_count":len(event_stage_matches),"available_lookback_contexts":self._event_lookback_contexts(e),
                    "matched_stage":best["stage"],"matched_stage_label":best["stage_label"],"event":e
                })
            except Exception as ex:
                _log.warning("find_matches: event_id=%s excluded: %s",e.get("event_id"),ex)
        matches.sort(key=lambda x:x["similarity"],reverse=True)
        return matches[:limit]

    def _pattern_outcome_stats(self, event_id):
        rows=self.dbm.get_records(EVENT_DB,ALERTS_TABLE)
        worked=failed=0
        for r in rows:
            outcome=str(r.get("outcome") or "").upper()
            if outcome not in ("WORKED","FAILED"):
                continue
            ids={x.strip() for x in str(r.get("matched_event_ids") or "").split(",") if x.strip()}
            if str(event_id) in ids:
                if outcome=="WORKED":
                    worked+=1
                else:
                    failed+=1
        total=worked+failed
        # FIX: raw success_rate treats n=1 (one WORKED or FAILED alert) with
        # the same confidence as n=20 -- a single outcome could flip it from
        # None straight to 0.0 or 1.0. shrunk_success_rate applies Beta(1,1)
        # (Laplace) smoothing toward the neutral prior of 0.5, so weighting
        # logic downstream can treat thin evidence cautiously and only trust
        # the rate strongly once enough scored alerts have accumulated.
        shrunk=_shared_shrunk_success_rate(worked, total)
        return {"worked":worked,"failed":failed,"total":total,
                "success_rate":worked/total if total else None,
                "shrunk_success_rate":shrunk}

    def _current_option_entry_price(
        self, instrument, snapshot_id, side, strike
    ):
        """Read the current selected CE/PE LTP from the stored live snapshot."""
        if snapshot_id is None or strike is None or side not in ("CE", "PE"):
            return None
        try:
            rows = self.raw.get_strikes_for_snapshot(instrument, snapshot_id)
        except Exception as e:
            _log.warning(
                "_current_option_entry_price: could not read snapshot_id=%s for instrument=%s: %s",
                snapshot_id, instrument, e
            )
            return None
        wanted = _num(strike)
        if wanted is None:
            return None
        row = min(
            rows,
            key=lambda r: abs((_num(r.get("strike")) or 0) - wanted),
            default=None,
        )
        if not row:
            return None
        return _num(row.get("ce_ltp" if side == "CE" else "pe_ltp"))

    def _historical_alert_level_evidence(
        self, instrument, expiry, side, strike
    ):
        """Return historical post-alert excursion evidence for this contract."""
        rows = self.dbm.get_records(EVENT_DB, "alert_outcomes")
        selected = []
        for r in rows:
            aid = r.get("alert_id")
            if aid is None:
                continue
            try:
                a = self.dbm.get_record(
                    EVENT_DB, ALERTS_TABLE, {"alert_id": int(aid)}
                )
            except Exception as e:
                _log.warning(
                    "_historical_alert_level_evidence: could not load alert_id=%s (excluded from evidence): %s",
                    aid, e
                )
                a = None
            if not a:
                continue
            if str(a.get("instrument") or "").upper() != str(instrument).upper():
                continue
            if expiry is not None and str(a.get("expiry") or "") != str(expiry):
                continue
            if str(a.get("recommended_side") or "").upper() != str(side).upper():
                continue
            rs = _num(a.get("recommended_strike"))
            if rs is None or abs(rs - float(strike)) > 1e-6:
                continue
            selected.append(r)

        favorable = []
        adverse = []
        for r in selected:
            try:
                if r.get("favorable_move_pct") is not None:
                    favorable.append(float(r["favorable_move_pct"]))
                if r.get("adverse_move_pct") is not None:
                    adverse.append(float(r["adverse_move_pct"]))
            except (TypeError, ValueError):
                continue

        def median(values):
            if not values:
                return None
            s = sorted(values)
            return s[len(s)//2]

        return {
            "sample_count": len(selected),
            "favorable_median_pct": median(favorable),
            "adverse_median_pct": median(adverse),
        }

    def _stable_atm_anchor(self, instrument, expiry, spot, step):
        """Per-(instrument, expiry) memoized wrapper around
        ``_resolve_atm_anchor`` -- see that function for the hysteresis
        rationale. State lives on the engine instance (one running live
        session or one replay run) and is never persisted, so a fresh
        engine/replay starts with no anchor bias, same as before this fix.
        """
        cache = getattr(self, "_atm_anchor_cache", None)
        if cache is None:
            cache = {}
            self._atm_anchor_cache = cache
        key = (str(instrument or "").upper(), str(expiry or ""))
        anchor = _resolve_atm_anchor(cache.get(key), spot, step)
        cache[key] = anchor
        return anchor

    def _evaluate_stage(self,instrument,expiry=None,threshold=DEFAULT_MATCH_THRESHOLD,pattern_type="IMMEDIATE",replay_run_id=None):
        """Evaluate one pattern stage without blocking market acquisition.

        ``replay_run_id``: see ``evaluate_realtime`` -- forwarded as-is onto
        the returned alert dict (both the enriched and the fallback shape)
        so ``_commit_canonical_alert`` persists it verbatim. ``None`` for a
        genuine live tick.
        """
        learned=self._active_learning_model()
        apply_learning=bool(learned) and self.learning_mode=="ACTIVE"
        # A trusted Event may fire slightly below the global threshold, so
        # widen the matcher's net by the most generous learned offset, then
        # re-apply each Event's own threshold below.
        net_threshold=threshold+(learned.min_threshold_offset() if apply_learning else 0.0)
        matches=self.find_matches(instrument,expiry,net_threshold,pattern_type=pattern_type,persist_matches=True)
        learning_dropped=[]
        if matches and learned:
            matches,learning_dropped=learned.filter_matches(matches,threshold,apply=apply_learning)
        if not matches:
            return None
        if learned:
            matches[0]["_learning_dropped"]=learning_dropped

        for m in matches:
            m["learning"]=self._pattern_outcome_stats(m["event"]["event_id"])

        def weighted_side(field):
            # FIX: previously a single FAILED alert (n=1) discounted an
            # event's weight to 0.5, identical to an event with 8 failures
            # out of 10 -- no distinction by sample size. Now the discount
            # is continuous and driven by the shrunk (Beta(1,1)-smoothed)
            # success rate: thin evidence stays close to the neutral 1.0
            # weight, and the discount only approaches the same 0.5 floor
            # as more scored outcomes accumulate and consistently confirm
            # the event underperforms.
            vals=[]
            for m in matches:
                v=_num(m["event"].get(field))
                if v is None: continue
                shrunk_sr=m["learning"].get("shrunk_success_rate")
                weight=1.0 if shrunk_sr is None else 1.0-min(1.0,max(0.0,0.5-shrunk_sr))
                if apply_learning:
                    weight*=float(m.get("learning_multiplier") or 1.0)
                vals.append((v,weight))
            if not vals: return None
            return sum(v*w for v,w in vals)/sum(w for _,w in vals)

        ce_score=weighted_side("ce_best_return")
        pe_score=weighted_side("pe_best_return")
        if apply_learning:
            # Lead Event = strongest match after feedback-learned trust.
            chosen=max(matches,key=lambda m:m["similarity"]*float(m.get("learning_multiplier") or 1.0))
        else:
            chosen=max(matches,key=lambda m:m["similarity"])
        latest_event=chosen["event"]
        try:
            try:
                ref=_safe_json_loads(latest_event.get("reference_option") or "null")
            except Exception as e:
                _log.warning(
                    "malformed reference_option JSON for event_id=%s: %s",
                    latest_event.get("event_id"), e
                )
                ref=None

            # Directional option evidence: retain both sides for forensics, but
            # never let a counter-direction premium move determine the live BUY
            # strike. Historical Top-3 rankings are carried into the alert.
            try:
                hist_option=_safe_json_loads(latest_event.get("option_analysis_json") or "{}")
            except Exception as e:
                _log.warning("malformed option_analysis_json for event_id=%s: %s",latest_event.get("event_id"),e)
                hist_option={}
            hist_top_ce=list(hist_option.get("top_ce") or [])[:3]
            hist_top_pe=list(hist_option.get("top_pe") or [])[:3]
            event_direction=str(latest_event.get("direction") or hist_option.get("direction") or "").upper()
            directional_side=("CE" if event_direction in ("UP","BULL","BULLISH") else
                              "PE" if event_direction in ("DOWN","BEAR","BEARISH") else None)
            counter_side=("PE" if directional_side=="CE" else
                          "CE" if directional_side=="PE" else None)
            directional_best=hist_option.get("directional_best") or hist_option.get("best")
            if directional_side and isinstance(directional_best,dict):
                try:
                    h_ref=self._latest_header_at_or_before(
                        instrument,latest_event.get("move_start"),expiry or latest_event.get("expiry")
                    )
                    if h_ref:
                        sr_ref=self.raw.get_strikes_for_snapshot(instrument,h_ref["snapshot_id"])
                        step_ref=_strike_step(sr_ref); spot_ref=_num(h_ref.get("underlying_value"))
                        ds=_num(directional_best.get("strike"))
                        if step_ref and spot_ref is not None and ds is not None:
                            ref=dict(ref or {})
                            ref.update({"side":directional_side,"strike":ds,
                                        "offset":round((ds-spot_ref)/step_ref),
                                        "historical_return_pct":directional_best.get("return_pct"),
                                        "analysis_score":directional_best.get("score")})
                except Exception as ex:
                    _log.warning("directional reference rebuild failed for event_id=%s: %s",latest_event.get("event_id"),ex)

            latest_snap_count=(int(latest_event.get("lookback_snapshot_count"))
                               if str(latest_event.get("lookback_mode") or "TIME").upper() in ("SNAPSHOT","SNAPSHOT_RANGE") and latest_event.get("lookback_snapshot_count") else None)
            cur=self._current_pattern(
                instrument,expiry or str(latest_event.get("expiry","")),
                int(latest_event.get("lookback_minutes") or DEFAULT_LOOKBACK_MINUTES),
                snapshot_count=latest_snap_count)
            current_pattern=cur[0] if cur else {}
            current_atm=current_step=market_ts=price=None
            if cur:
                h=cur[1]
                market_ts=h.get("market_timestamp")
                price=h.get("underlying_value")
                current_atm=_num(price)
                current_step=_strike_step(self.raw.get_strikes_for_snapshot(instrument,h["snapshot_id"]))

            # Immediate trade direction follows the matched event direction.
            # Bullish/UP -> CE BUY; bearish/DOWN -> PE BUY. Learned option-return
            # scores are only a fallback when the matched event has no direction.
            event_direction = str(latest_event.get("direction") or "").upper()
            if event_direction in ("UP", "BULLISH", "BULL"):
                side = "CE"
            elif event_direction in ("DOWN", "BEARISH", "BEAR"):
                side = "PE"
            elif ce_score is not None and (pe_score is None or ce_score > pe_score):
                side = "CE"
            elif pe_score is not None:
                side = "PE"
            else:
                side = "UNRESOLVED"

            # FIX A: ref.get("offset",0) only falls back to 0 when the key is
            # *absent*. record_event legitimately stores reference_option
            # with an explicit "offset": null whenever no strike-step/spot
            # reference was available to compute a numeric offset at
            # creation time (see the directional-reference rebuild above,
            # which can also leave `ref` with a null offset if it couldn't
            # resolve a step/spot). ref.get("offset",0) then returns None
            # (the key IS present, just null), and int(None) raised
            # unconditionally -- caught by this method's broad try/except
            # and silently downgraded to a minimal "recommended_side":
            # "UNRESOLVED" alert with no strike/Best 3, even though `side`
            # itself (just above) had already resolved correctly from the
            # matched event's direction. `or 0` treats a present-but-null
            # offset the same as a genuinely absent one: ATM (0).
            preferred_offset=int(ref.get("offset") or 0) if ref else 0
            # An old event's reference offset can itself be far from ATM; never
            # carry it into the live recommendation beyond the near-ATM window.
            preferred_offset=max(-RECO_MAX_OFFSET_STEPS,min(RECO_MAX_OFFSET_STEPS,preferred_offset))
            # Hysteresis-stabilized ATM anchor (see _resolve_atm_anchor):
            # using raw current_atm directly here made the selected strike
            # flap between two adjacent real strikes whenever spot hovered
            # near their midpoint, minting a spurious new alert every time
            # (recommended_strike is part of the live-alert identity).
            atm_anchor = (
                self._stable_atm_anchor(instrument, expiry or latest_event.get("expiry"), current_atm, current_step)
                if current_atm is not None and current_step else current_atm
            )
            strike=(atm_anchor + preferred_offset*current_step
                    if atm_anchor is not None and current_step else None)

            # Best strike from CURRENT market data: rank the full live chain
            # (tradable contracts only) and take the winner for the matched
            # direction. The matched event only supplies direction; its old
            # strike offset is used solely as a last-resort fallback when the
            # live chain has no rankable contract. Never blocks the alert.
            _mem=getattr(self,"_reco_memory",None)
            if _mem is None:
                _mem={}; self._reco_memory=_mem
            _rkey=(str(instrument).upper(),str(expiry or latest_event.get("expiry")),side)
            live_top3=self.rank_live_option_candidates(
                instrument, expiry or latest_event.get("expiry"), h if cur else None,
                event_direction, prefer=({side:_mem.get(_rkey)} if side in ("CE","PE") and _mem.get(_rkey) is not None else None),
                atm_anchor=atm_anchor,
                hist_prior=({side:_hp} if side in ("CE","PE") and (_hp:=self._hist_strike_prior(matches,side,current_step,apply_learning)) else None))
            reco_row=(live_top3.get("recommended") or {}).get(side) if side in ("CE","PE") else None
            liq={"liquid":None,"reason":"side unresolved; no liquidity check run",
                 "spread_pct":None,"adjusted":False}
            if reco_row is not None and reco_row.get("strike") is not None:
                strike=float(reco_row["strike"])
                _mem[_rkey]=strike
                _roff=reco_row.get("relative_strike_offset")
                liq={"liquid":True,"strike":strike,
                     "offset":(int(round(_roff)) if _roff is not None else preferred_offset),
                     "spread_pct":(reco_row.get("spread_pct")*100.0 if reco_row.get("spread_pct") is not None else None),
                     "adjusted":False,
                     "reason":(f"best strike ranked from {'matched-event history + ' if reco_row.get('hist_score') is not None else ''}live chain (score {reco_row.get('score'):.1f}, "
                               f"{_roff:+.0f} from ATM)" if _roff is not None else
                               f"best strike ranked from live chain (score {reco_row.get('score'):.1f})")}
            elif side in ("CE","PE") and cur:
                h=cur[1]
                current_strikes=self.raw.get_strikes_for_snapshot(instrument,h["snapshot_id"])
                liq=find_liquid_strike(
                    current_strikes, atm_anchor, current_step, side, preferred_offset,
                    max_offset=RECO_MAX_OFFSET_STEPS, max_spread_pct=DEFAULT_MAX_SPREAD_PCT,
                )
                if liq.get("strike") is not None:
                    strike=liq["strike"]

            # Build the immediate best option candidate from the latest complete fetch.
            trade_candidate = None
            if side in ("CE", "PE") and cur:
                h = cur[1]
                current_rows = self.raw.get_strikes_for_snapshot(instrument, h["snapshot_id"])
                chosen_row = min(
                    (r for r in current_rows if _num(r.get("strike")) is not None),
                    key=lambda r: abs((_num(r.get("strike")) or 0.0) - float(strike or current_atm or 0.0)),
                    default=None,
                )
                if chosen_row is not None:
                    prefix = "ce" if side == "CE" else "pe"
                    def rv(name):
                        return _num(chosen_row.get(f"{prefix}_{name}"))
                    bid, ask, ltp = rv("bid"), rv("ask"), rv("ltp")
                    spread_pct = ((ask-bid)/abs(ltp)
                                  if bid is not None and ask is not None and ltp not in (None, 0)
                                  else None)
                    trade_candidate = {
                        "side": side,
                        "strike": _num(chosen_row.get("strike")),
                        "expiry": expiry or latest_event.get("expiry"),
                        "ltp": ltp, "bid": bid, "ask": ask,
                        "bid_qty": rv("bid_qty"), "ask_qty": rv("ask_qty"),
                        "oi": rv("oi"), "chg_oi": rv("chg_oi"),
                        "volume": rv("volume"), "iv": rv("iv"),
                        "delta": rv("delta"), "gamma": rv("gamma"),
                        "theta": rv("theta"), "vega": rv("vega"),
                        "spread_pct": spread_pct,
                        "relative_strike_offset": liq.get("offset", preferred_offset),
                        "liquidity_ok": liq.get("liquid"),
                        "liquidity_reason": liq.get("reason"),
                        "selection": "matched_event_direction + event_reference_offset + live_liquidity",
                    }

            live_top_ce=list(live_top3.get("top_ce") or [])[:3]
            live_top_pe=list(live_top3.get("top_pe") or [])[:3]

            matched_ids=",".join(str(m["event_id"]) for m in matches)
            learning_text=", ".join(
                f"Event #{m['event_id']}: {m['learning']['worked']} worked/{m['learning']['failed']} failed"
                for m in matches if m.get("learning",{}).get("total",0)
            ) or "No prior live alert outcomes for matched patterns."

            immediate_best=max((m["immediate_similarity"] for m in matches),default=0.0)
            sequential_best=max((m["sequential_similarity"] for m in matches),default=0.0)
            liquidity_note=f" Liquidity: {liq.get('reason')}." if liq.get("reason") else ""
            chosen_iv_factor=chosen.get("iv_regime_factor")
            iv_note=""
            if chosen_iv_factor is not None and chosen_iv_factor < 0.999:
                iv_note=(f" IV regime: event recorded at ATM IV {chosen.get('event_atm_iv'):.1f}, "
                         f"current ATM IV {chosen.get('current_atm_iv'):.1f} "
                         f"(match discounted {(1-chosen_iv_factor):.0%} for regime mismatch).")
            if pattern_type=="IMMEDIATE":
                alert_type="EARLY"
                confirmation="PENDING_SEQUENTIAL"
                reason=(f"Early alert: latest option-chain shot matches {len(matches)} recorded "
                        f"event latest-shot pattern(s); best immediate similarity "
                        f"{immediate_best:.1%}. Background sequential analysis is pending. "
                        f"Matched Events: {matched_ids}.{liquidity_note}{iv_note}")
            else:
                alert_type="SEQUENTIAL"
                confirmation="SEQUENTIAL_CONFIRMED"
                reason=(f"Sequential confirmation: current preceding 15-minute sequence matches "
                        f"{len(matches)} recorded event sequence pattern(s); best sequential "
                        f"similarity {sequential_best:.1%}; data coverage "
                        f"{chosen.get('data_coverage',0):.1%}. "
                        f"Matched Events: {matched_ids}. Historical outcomes: {learning_text}.{liquidity_note}{iv_note}")

            now=datetime.now().strftime("%Y-%m-%d %H:%M:%S")

            # Buyer entry/SL/target research is attached to the alert itself.
            # Entry comes from the currently selected option contract. SL/target
            # are empirical only when prior post-alert outcomes exist.
            snapshot_id = h.get("snapshot_id") if cur else None
            entry_price = self._current_option_entry_price(
                instrument, snapshot_id, side, strike
            )
            level_evidence = self._historical_alert_level_evidence(
                instrument, expiry or latest_event.get("expiry"), side, strike
            ) if side in ("CE", "PE") and strike is not None else {
                "sample_count": 0, "favorable_median_pct": None,
                "adverse_median_pct": None
            }
            levels = self.build_buyer_trade_levels(
                option_type=side,
                entry_price=entry_price,
                empirical_adverse_pct=level_evidence.get("adverse_median_pct"),
                empirical_favorable_pct=level_evidence.get("favorable_median_pct"),
            )

            return {
                "created_at":now,"instrument":instrument.upper(),
                "mode":latest_event.get("mode"),
                # Horizon (INTRADAY/BTST/SWING) is inherited from the matched
                # event that produced this alert -- the same tag chosen when
                # the event was recorded. ALERTS_TABLE.horizon already existed
                # and is already read downstream (open_position_from_alert()'s
                # default fallback, list_positions()'s horizon filter) but was
                # never actually populated here until now.
                "horizon":latest_event.get("horizon") or latest_event.get("event_type"),
                "expiry":expiry or latest_event.get("expiry"),
                "market_timestamp":market_ts,"current_price":price,
                "lookback_start_timestamp": current_pattern.get("window_start_timestamp") if current_pattern else None,
                "current_snapshot_uid":(h.get("snapshot_uid") if cur else None),
                "matched_event_snapshot_uids":_safe_json({int(m["event_id"]): (self.get_event(int(m["event_id"])).get("event_snapshot_uid") if self.get_event(int(m["event_id"])) else None) for m in matches}),
                "match_count":len(matches),"best_similarity":chosen["similarity"],
                # Match provenance: sourced from the exact same `chosen`/
                # `threshold` values that just gated this alert, never
                # recomputed. See ALERT_COLUMNS for the field contract.
                "match_engine":"FORENSIC",
                "forensic_match_pct":chosen["similarity"],
                "forensic_threshold_pct":float(threshold),
                "matched_event_ids":matched_ids,"matched_event_summaries_json":_safe_json([
                    {"event_id": int(m["event_id"]), "similarity": float(m.get("similarity") or 0.0),
                     "stage": int(m.get("matched_stage") or 1), "stage_label": m.get("matched_stage_label")}
                    for m in matches
                ]),"recommended_side":side,
                "matched_context_count":int(chosen.get("matched_context_count") or 0),
                "matched_contexts_json":_safe_json(chosen.get("matched_contexts") or []),
                "stage":int(chosen.get("matched_stage") or 1),
                "stage_reason":str(chosen.get("matched_stage_label") or "STAGE_1"),
                "recommended_strike":strike,
                "entry_price":levels.get("entry_price"),
                "stop_loss_price":levels.get("stop_loss_price"),
                "sl_buffer_points":levels.get("sl_buffer_points"),
                "sl_buffer_pct":levels.get("sl_buffer_pct"),
                "target_price":levels.get("target_price"),
                "target_points":levels.get("target_points"),
                "target_pct":levels.get("target_pct"),
                "risk_points":levels.get("risk_points"),
                "reward_points":levels.get("reward_points"),
                "risk_reward_ratio":levels.get("risk_reward_ratio"),
                "entry_method":levels.get("entry_method"),
                "sl_method":levels.get("sl_method"),
                "target_method":levels.get("target_method"),
                "level_evidence_sample_count":level_evidence.get("sample_count"),
                "recommended_relative_strike":liq.get("offset",preferred_offset),
                "strike_reference":"ATM_RELATIVE_DYNAMIC",
                "research_scope":current_pattern.get("joint_research",{}).get("research_scope"),
                "co_movement_score":current_pattern.get("joint_research",{}).get("co_movement_score"),
                "ce_score":ce_score,"pe_score":pe_score,
                "directional_side":directional_side,
                "counter_direction_side":counter_side,
                # Historical Top-3 is forensic evidence only.
                "historical_top_ce_json":_safe_json(hist_top_ce),
                "historical_top_pe_json":_safe_json(hist_top_pe),
                # FIX 5.1: realtime Top-3 is ranked from the CURRENT live chain.
                "directional_top3_json":_safe_json(live_top_ce if directional_side=="CE" else live_top_pe if directional_side=="PE" else []),
                "counter_direction_top3_json":_safe_json(live_top_pe if directional_side=="CE" else live_top_ce if directional_side=="PE" else []),
                "live_top3_source":live_top3.get("source"),
                "live_top3_start_snapshot_uid":live_top3.get("start_snapshot_uid"),
                "live_top3_end_snapshot_uid":live_top3.get("end_snapshot_uid"),
                "reason":reason,"alert_type":alert_type,
                "trade_candidate_json": _safe_json(trade_candidate) if trade_candidate else None,
                "immediate_similarity":immediate_best,
                "sequential_similarity":sequential_best,
                "confirmation_status":confirmation,"status":"NEW",
                "liquidity_ok":bool(liq.get("liquid")) if liq.get("liquid") is not None else None,
                "liquidity_reason":liq.get("reason"),
                "quoted_spread_pct":liq.get("spread_pct"),
                "current_atm_iv":chosen.get("current_atm_iv"),
                "event_atm_iv":chosen.get("event_atm_iv"),
                "iv_regime_factor":chosen_iv_factor,
                "replay_run_id":replay_run_id,
                "_matches":matches
            }
        except Exception as _ctx_exc:
            matched_ids = ",".join(str(m["event_id"]) for m in matches)
            _log.warning(
                "context-match alert enrichment failed for event(s) %s on %s/%s: %s "
                "-- falling back to a minimal alert so the valid context match is not lost",
                matched_ids, instrument, expiry, _ctx_exc
            )
            now=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            fallback_alert_type = "EARLY" if pattern_type == "IMMEDIATE" else pattern_type
            return {
                "created_at": now,
                "instrument": instrument.upper(),
                "mode": latest_event.get("mode"),
                "horizon": latest_event.get("horizon") or latest_event.get("event_type"),
                "expiry": expiry or latest_event.get("expiry"),
                "market_timestamp": now,
                "current_price": None,
                "match_count": len(matches),
                "best_similarity": chosen["similarity"],
                "matched_event_ids": matched_ids,
                "matched_event_summaries_json": _safe_json([
                    {"event_id": int(m["event_id"]), "similarity": float(m.get("similarity") or 0.0),
                     "stage": int(m.get("matched_stage") or 1), "stage_label": m.get("matched_stage_label")}
                    for m in matches
                ]),
                "recommended_side": "UNRESOLVED",
                "recommended_strike": None,
                "matched_context_count": int(chosen.get("matched_context_count") or 0),
                "matched_contexts_json": _safe_json(chosen.get("matched_contexts") or []),
                "stage": int(chosen.get("matched_stage") or 1),
                "stage_reason": str(chosen.get("matched_stage_label") or "STAGE_1"),
                "ce_score": ce_score, "pe_score": pe_score,
                "reason": (
                    f"Context match: {len(matches)} recorded event(s) matched at similarity "
                    f"{chosen['similarity']:.1%} (Events: {matched_ids}). Trade-level enrichment "
                    f"(strike/entry/liquidity) could not be completed this cycle: {_ctx_exc}. "
                    f"Alert recorded on the match alone so no valid context match is silently dropped."
                ),
                "alert_type": fallback_alert_type,
                "immediate_similarity": max((m.get("immediate_similarity") or 0.0) for m in matches),
                "sequential_similarity": max((m.get("sequential_similarity") or 0.0) for m in matches),
                "confirmation_status": "CONTEXT_MATCH_ONLY",
                "status": "NEW",
                "replay_run_id": replay_run_id,
                "_matches": matches,
            }


    def get_available_expiries(self, instrument):
        """Every expiry selectable for this symbol: the database's full record,
        not just whatever the current live NSE fetch happens to have returned.

        Used by the Event page so an expiry already recorded in a prior
        session (and not re-fetched live this run) is still selectable/
        editable -- callers merge this with any freshly-fetched live list.
        """
        return self.raw.get_all_expiries(instrument)

    def _live_relevant_expiries(self, instrument, as_of_date=None):
        """Return the two nearest expiries available for the reference trading date.

        This is expiry selection only. It is NOT an analysis/recording time
        window. Immediate and sequential analysis retain their existing rules.

        ``as_of_date`` is the trading date this call should treat as "now".
        It defaults to the real wall-clock date (``datetime.now()``), which
        is correct for live production -- a live tick genuinely is "today".
        Blind Test replay is not live, though: its snapshots carry their own
        historical (or synthetic library) trading dates, never today's real
        date, so a caller evaluating a replayed snapshot must pass that
        snapshot's own date here explicitly, or this always resolves to zero
        expiries for a sandbox that has nothing stored under real-today.
        """
        today=as_of_date if as_of_date is not None else datetime.now().date()
        expiries=self.raw.get_expiries_for_date(instrument,today)

        def expiry_key(value):
            text=str(value or "").strip()
            for fmt in ("%d-%b-%Y","%d-%B-%Y","%Y-%m-%d"):
                try:
                    return datetime.strptime(text,fmt).date()
                except ValueError:
                    pass
            return datetime.max.date()

        # `today` may arrive as a plain date (the wall-clock default) or as
        # a string/datetime (an explicit as_of_date, e.g. a replayed
        # snapshot's "YYYY-MM-DD HH:MM:SS" market_timestamp) -- normalize to
        # a date object the same way get_expiries_for_date's own
        # trading_date matching does, before comparing against
        # expiry_key()'s date output.
        today_date=datetime.strptime(self.raw._to_date_str(today),"%Y-%m-%d").date()

        ordered=sorted({str(x).strip() for x in expiries if str(x).strip()},key=expiry_key)
        future=[x for x in ordered if expiry_key(x) >= today_date]
        return (future[:2] if len(future)>=2 else ordered[-2:])[:2]

    def _multi_expiry_live_stage(self,instrument,threshold,pattern_type,as_of_date=None,replay_run_id=None):
        """Run the live matcher on both relevant expiries.

        Rule: one expiry match is sufficient to raise the MATCH/ALERT layer;
        the second expiry independently contributes to forensic confidence.
        No expiry is silently treated as a substitute for the other.

        ``as_of_date``: see ``_live_relevant_expiries`` -- forwarded as-is.
        ``replay_run_id``: see ``evaluate_realtime`` -- forwarded as-is.
        """
        expiries=self._live_relevant_expiries(instrument,as_of_date=as_of_date)
        if not expiries:
            return None
        per_expiry={}
        for ex in expiries:
            try:
                ms=self._evaluate_stage(instrument,ex,threshold,pattern_type,replay_run_id=replay_run_id)
                if ms:
                    per_expiry[ex]=ms
            except Exception as exc:
                _log.warning("multi-expiry live stage failed for %s/%s: %s",instrument,ex,exc)

        if not per_expiry:
            return None

        # Group matches by historical event. An event match on either expiry
        # is an alert; confirmation is strengthened when the other expiry also
        # independently matches the same historical event set.
        grouped={}
        for ex,data in per_expiry.items():
            for m in data.get("_matches",[]) or []:
                eid=int(m["event_id"])
                grouped.setdefault(eid,[]).append((ex,m))

        if not grouped:
            return None

        candidates=[]
        for eid,items in grouped.items():
            scores=[float(m.get("similarity") or 0) for _,m in items]
            matched_ex=[ex for ex,_ in items]
            primary=max(items,key=lambda x:float(x[1].get("similarity") or 0))
            best=primary[1]
            # Equal-weight evidence: each observed expiry gets equal weight.
            # If only one expiry matched, the second contributes a neutral
            # 0.50 confirmation component rather than disappearing.
            components=[]
            for ex in expiries:
                vals=[m for x,m in items if x==ex]
                components.append(float(vals[0].get("similarity") or 0) if vals else 0.50)
            confidence=sum(components)/len(components)
            if len(matched_ex)==2:
                confidence=min(1.0,confidence+0.05)
                status="BOTH_EXPIRIES_CONFIRMED"
            else:
                status="ONE_EXPIRY_MATCH_SECOND_NOT_CONFIRMED"
            candidates.append((confidence,best,eid,matched_ex,components,status))

        confidence,best,eid,matched_ex,components,status=max(candidates,key=lambda x:x[0])
        # Every qualifying historical Event is part of the live alert. The
        # strongest Event remains the source for trade-direction enrichment,
        # but the alert carries the full many-to-many match set.
        all_event_ids=sorted(grouped.keys())
        source=per_expiry[matched_ex[0]]
        data=dict(source)
        data.pop("_matches",None)
        raw_confidence=confidence
        learned=self._active_learning_model()
        adjustment={"model":None,"mode":self.learning_mode}
        if learned:
            calibrated=learned.confidence_for(raw_confidence,eid)
            dropped=sorted({d for ms in per_expiry.values()
                            for m in (ms.get("_matches") or [])[:1]
                            for d in (m.get("_learning_dropped") or [])})
            adjustment.update({
                "model":learned.version,"rated_alerts":learned.feedback_count,
                "raw_confidence":raw_confidence,"calibrated_confidence":calibrated,
                "suppressed_event_ids":dropped,
                "lead_event_id":int(eid),
                "quarantined_event_ids":learned.quarantined_events(),
            })
            if self.learning_mode=="ACTIVE":
                confidence=calibrated
        data["raw_forensic_confidence"]=raw_confidence
        data["learning_mode"]=self.learning_mode
        data["learning_adjustment_json"]=_safe_json(adjustment)
        data["forensic_confidence"]=confidence
        data["forensic_confidence_label"]=(
            "HIGH" if confidence>=0.80 else "MEDIUM" if confidence>=0.65 else "LOW"
        )
        data["matched_expiries"]=_safe_json(matched_ex)
        data["expiry_match_scores"]=_safe_json({
            ex:(next((float(m.get("similarity") or 0) for x,m in grouped[eid] if x==ex),None))
            for ex in expiries
        })
        data["expiry_confirmation_status"]=status
        data["matched_event_ids"] = ",".join(str(x) for x in all_event_ids)
        data["match_count"] = len(all_event_ids)
        data["best_matched_event_id"] = int(eid)
        data["matched_event_summaries"] = [
            {"event_id": int(x[1]["event_id"]), "similarity": float(x[1].get("similarity") or 0.0),
             "stage": int(x[1].get("stage") or 1), "stage_label": x[1].get("stage_label")}
            for _, items in grouped.items() for x in [max(items, key=lambda y: float(y[1].get("similarity") or 0.0))]
        ]
        data["reason"]=(
            f"{pattern_type} MATCH: {len(all_event_ids)} historical Event(s) matched; "
            f"best Event #{eid} matched on {', '.join(matched_ex)}. "
            f"Expiry evidence: {status.replace('_',' ').lower()}. "
            f"Forensic confidence {confidence:.1%}."
        )
        return data

    def evaluate_realtime_fix8(self, instrument, expiry=None, threshold=DEFAULT_FIX8_THRESHOLD, min_steps=DEFAULT_FIX8_MIN_STEPS, replay_run_id=None):
        """Evaluate FIX8's tail-anchored chain match and, on qualification,
        commit an alert through the same canonical alert path Realtime uses.

        FIX8 remains a structurally separate *matcher* (a different minimum-
        evidence model -- tail-anchored chain comparison vs. the forensic
        three-stage EARLY_DATA_PATTERN/PARTIAL_SEQUENCE/FULL_SEQUENCE model;
        see docs/FIX8_VS_FORENSIC_MATCHER_COMPARISON.md). What changed is the
        *alert* side: FIX8 used to build and insert its own alert row
        directly (a legacy/side-channel decision path). Now
        ``Fix8LiveMatcher.build_alert_payload`` only decides whether a match
        qualifies and builds the payload; this method commits it through
        ``_commit_canonical_alert`` -- the exact same enrich -> filter ->
        insert sequence ``evaluate_realtime_immediate/sequential/full`` use.
        There is exactly one alert decision/builder commit point for
        realtime alerts, shared by both matchers.
        """
        if not expiry:
            expiries = self._live_relevant_expiries(instrument)
            expiry = expiries[0] if expiries else None
        if not expiry:
            return None
        try:
            result = self.fix8_live_matcher.evaluate(
                instrument, expiry, threshold=float(threshold), min_steps=int(min_steps)
            )
            if result and result.get("stage") in ("EARLY_CHAIN", "STRONG_CHAIN"):
                payload = self.fix8_live_matcher.build_alert_payload(result)
                if payload:
                    if not payload.get("alert_id"):
                        payload["replay_run_id"] = replay_run_id
                        payload = _commit_canonical_alert(self, payload, _log)
                    result["alert_id"] = payload.get("alert_id")
                    result["live_alert"] = payload
            return result
        except Exception:
            _log.exception("FIX8 live evaluation failed for %s/%s", instrument, expiry)
            return None

    def evaluate_realtime_fingerprint(self, source_alert, fingerprint, replay_run_id=None):
        """Raise a separate FINGERPRINT alert when a live match also fits the learned
        good-trade profile for its side (CE or PE) and shows none of its red flags.

        * Only a side whose fingerprint is READY (enough trades AND the leave-one-out check
          passed) can alert -- never a provisional or unproven one.
        * Edge-triggered per setup (instrument, expiry, side, strike): one alert when the
          setup starts to qualify; it re-arms only after the setup stops qualifying or on a
          new trading day. No alert is minted every tick.
        * The row is committed with ``alert_type='FINGERPRINT'`` / ``match_engine='FINGERPRINT'``
          and is ignored by the forensic signal lifecycle (_find_active_signal), so it can
          never supersede or be merged into a forensic or FIX8 alert.
        Returns the committed alert dict, or None.
        """
        import fingerprint_learning as fl
        if not source_alert or not fingerprint:
            return None
        if str(source_alert.get("alert_type") or "").upper() == "FINGERPRINT":
            return None
        side = fl.normalize_side(source_alert.get("recommended_side"))
        side_fp = ((fingerprint.get("sides") or {}).get(side)) if side else None
        ident = _signal_identity(source_alert)
        state = self.__dict__.setdefault("_fp_alert_state", {})
        today = datetime.now().strftime("%Y-%m-%d")
        ev = None
        if side_fp and side_fp.get("status") == "READY":
            ev = fl.evaluate(side_fp, fl.extract_features(source_alert))
        now_dt = datetime.now()
        prev = state.get(ident)
        if not ev or not ev["passes"]:
            # Re-arm only once the setup has stopped qualifying AND the cooldown has passed, so a
            # similarity that wobbles around the rule cannot raise the same alert again and again.
            if prev:
                cool = float(fl.CFG.get("alert_cooldown_min", 15))
                if (now_dt - prev["at"]).total_seconds() >= cool * 60.0:
                    state.pop(ident, None)
            return None
        if prev and prev.get("day") == today:
            return None                      # already alerted for this setup while it kept qualifying
        data = {k: v for k, v in dict(source_alert).items() if k in ALERT_COLUMNS}
        for k in ("alert_id", "outcome", "entry_timestamp", "exit_timestamp", "management_note"):
            data.pop(k, None)
        chk = side_fp.get("check") or {}
        data.update({
            "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "alert_type": "FINGERPRINT",
            "match_engine": "FINGERPRINT",
            "status": "NEW",
            "signal_state": SIGNAL_STATE_NEW,
            "replay_run_id": replay_run_id,
            "reason": (f"FINGERPRINT MATCH ({side}): all {ev['core_total']} core good signals present "
                       f"({ev['good_matched']} of {ev['good_total']} good signals in total), no red flags. Built from {side_fp.get('n_good', 0)} good / {side_fp.get('n_bad', 0)} bad trades"
                       + (f"; held-out precision {chk['precision']:.0%}" if chk.get("precision") is not None else "")
                       + f". Based on alert #{source_alert.get('alert_id')}. Matched: " + "; ".join(ev["matched"])),
        })
        data = {k: v for k, v in data.items() if k in ALERT_COLUMNS}
        aid = self.dbm.insert_record(EVENT_DB, ALERTS_TABLE, data)
        data["alert_id"] = aid
        state[ident] = {"day": today, "alert_id": aid, "at": now_dt}
        if len(state) > 500:
            for k in list(state)[:250]:
                state.pop(k, None)
        data["fingerprint_evaluation"] = ev      # for callers/logs; not a DB column
        return data

    # Backward-compatible telemetry method name.
    def evaluate_realtime_fix8_shadow(self, instrument, expiry=None, threshold=DEFAULT_FIX8_THRESHOLD, min_steps=DEFAULT_FIX8_MIN_STEPS):
        return self.evaluate_realtime_fix8(instrument, expiry, threshold, min_steps)

    def link_dual_engine_alerts(self, forensic_alert, fix8_alert):
        """When Forensic and FIX8 both independently produced/updated an
        alert for the same instrument+expiry on the same live tick, mark
        both persisted rows so the trader sees "Match Engine: Forensic +
        FIX8" with both scores preserved -- never collapsed into one
        percentage, never recalculated.

        This only ever *copies* each row's already-persisted
        forensic_match_pct/forensic_threshold_pct or fix8_match_pct/
        fix8_threshold_pct onto the other row, and widens match_engine.
        It does not touch best_similarity, recommended_side, or any other
        decision field on either row -- the two matchers remain
        independently measurable (docs/FIX8_VS_FORENSIC_MATCHER_COMPARISON.md);
        this only records, after the fact, that both fired together.

        Caller contract: pass the two alert dicts returned this same tick
        by ``evaluate_realtime(...)`` and ``evaluate_realtime_fix8(...)``
        for the same instrument/expiry (see app.py's ``_run_live_analysis``).
        No-ops safely if either is missing/unresolved or they don't share
        an instrument+expiry.
        """
        if not forensic_alert or not fix8_alert:
            return
        f_id = forensic_alert.get("alert_id")
        x_id = fix8_alert.get("alert_id")
        if not f_id or not x_id:
            return
        if str(forensic_alert.get("instrument") or "").upper() != str(fix8_alert.get("instrument") or "").upper():
            return
        if str(forensic_alert.get("expiry") or "") != str(fix8_alert.get("expiry") or ""):
            return
        combined = "FORENSIC + FIX8"
        self.dbm.update_record(EVENT_DB, ALERTS_TABLE, {
            "match_engine": combined,
            "fix8_match_pct": fix8_alert.get("fix8_match_pct"),
            "fix8_threshold_pct": fix8_alert.get("fix8_threshold_pct"),
        }, {"alert_id": int(f_id)})
        self.dbm.update_record(EVENT_DB, ALERTS_TABLE, {
            "match_engine": combined,
            "forensic_match_pct": forensic_alert.get("forensic_match_pct"),
            "forensic_threshold_pct": forensic_alert.get("forensic_threshold_pct"),
        }, {"alert_id": int(x_id)})
        forensic_alert["match_engine"] = combined
        forensic_alert["fix8_match_pct"] = fix8_alert.get("fix8_match_pct")
        forensic_alert["fix8_threshold_pct"] = fix8_alert.get("fix8_threshold_pct")
        fix8_alert["match_engine"] = combined
        fix8_alert["forensic_match_pct"] = forensic_alert.get("forensic_match_pct")
        fix8_alert["forensic_threshold_pct"] = forensic_alert.get("forensic_threshold_pct")

    def evaluate_realtime_immediate(self,instrument,expiry=None,threshold=DEFAULT_MATCH_THRESHOLD,as_of_date=None,replay_run_id=None):
        """Fast stage: one latest shot -> historical immediate patterns."""
        data=self._multi_expiry_live_stage(instrument,threshold,"IMMEDIATE",as_of_date=as_of_date,replay_run_id=replay_run_id)
        if not data: return None
        # Signal identity + 0.5-point similarity-boundary gate (Fix Spec
        # items 1-6): a new poll of the *same* evolving setup (same
        # instrument/expiry/direction/strike, similarity still in the same
        # 0.5-point tier as the last emitted alert) updates the existing
        # active alert row in place instead of minting a new alert_id, so
        # the popup layer -- which only ever fires on a new alert_id --
        # stays silent for it. A materially new signal (identity changed,
        # or the boundary was crossed) still gets a fresh alert_id here,
        # same as before. See _gate_realtime_signal for the full decision.
        return _gate_realtime_signal(self, data, _log)

    def evaluate_realtime_sequential(self,instrument,expiry=None,threshold=DEFAULT_MATCH_THRESHOLD,early_alert=None,as_of_date=None,replay_run_id=None):
        """Background stage: 15-minute sequence -> historical sequential patterns."""
        data=self._multi_expiry_live_stage(instrument,threshold,"SEQUENTIAL",as_of_date=as_of_date,replay_run_id=replay_run_id)
        if not data:
            return None
        if early_alert:
            # Update the early alert in place: same alert now carries the
            # sequential confirmation instead of creating a second noise alert.
            # match_engine: preserve a prior "FORENSIC + FIX8" dual-match tag
            # (set only by _link_dual_engine_alerts) rather than clobbering it
            # back to plain "FORENSIC" on every stage-progression update.
            engine_tag = "FORENSIC + FIX8" if "FIX8" in str(early_alert.get("match_engine") or "") else "FORENSIC"
            self.dbm.update_record(EVENT_DB,ALERTS_TABLE,{
                "match_count":data["match_count"],
                "best_similarity":max(
                    _num(early_alert.get("best_similarity")) or 0,
                    _num(data.get("best_similarity")) or 0
                ),
                # Match provenance carried forward from this stage's own
                # decision -- never derived from best_similarity above, even
                # though the two are equal for a Forensic-origin alert.
                "match_engine":engine_tag,
                "forensic_match_pct":data.get("forensic_match_pct"),
                "forensic_threshold_pct":data.get("forensic_threshold_pct"),
                "matched_event_ids":data["matched_event_ids"],
                "matched_event_summaries_json":data.get("matched_event_summaries_json"),
                "recommended_side":data["recommended_side"],
                "recommended_strike":data["recommended_strike"],
                "entry_price":data.get("entry_price"),
                "stop_loss_price":data.get("stop_loss_price"),
                "sl_buffer_points":data.get("sl_buffer_points"),
                "sl_buffer_pct":data.get("sl_buffer_pct"),
                "target_price":data.get("target_price"),
                "target_points":data.get("target_points"),
                "target_pct":data.get("target_pct"),
                "risk_points":data.get("risk_points"),
                "reward_points":data.get("reward_points"),
                "risk_reward_ratio":data.get("risk_reward_ratio"),
                "entry_method":data.get("entry_method"),
                "sl_method":data.get("sl_method"),
                "target_method":data.get("target_method"),
                "ce_score":data["ce_score"],"pe_score":data["pe_score"],
                "directional_side":data.get("directional_side"),
                "counter_direction_side":data.get("counter_direction_side"),
                "historical_top_ce_json":data.get("historical_top_ce_json"),
                "historical_top_pe_json":data.get("historical_top_pe_json"),
                "directional_top3_json":data.get("directional_top3_json"),
                "counter_direction_top3_json":data.get("counter_direction_top3_json"),
                "reason":data["reason"],
                "alert_type":"EARLY+SEQUENTIAL",
                "immediate_similarity":_num(early_alert.get("immediate_similarity")),
                "sequential_similarity":data["sequential_similarity"],
                "confirmation_status":"SEQUENTIAL_CONFIRMED",
                "matched_expiries":data.get("matched_expiries"),
                "expiry_match_scores":data.get("expiry_match_scores"),
                "forensic_confidence":data.get("forensic_confidence"),
                "forensic_confidence_label":data.get("forensic_confidence_label"),
                "expiry_confirmation_status":data.get("expiry_confirmation_status"),
                "status":"NEW"
            },{"alert_id":int(early_alert["alert_id"])})
            early_alert.update(data)
            early_alert["alert_id"]=int(early_alert["alert_id"])
            early_alert["alert_type"]="EARLY+SEQUENTIAL"
            early_alert["confirmation_status"]="SEQUENTIAL_CONFIRMED"
            # early_alert.update(data) just overwrote match_engine with
            # data's plain "FORENSIC" -- restore the preserved dual-match
            # tag so the in-memory alert matches what was just persisted.
            early_alert["match_engine"]=engine_tag
            return early_alert

        # No Stage-1 (IMMEDIATE) alert to enrich in place this tick -- this
        # is the first time *any* stage matched for the current observation
        # (e.g. the setup only clears the SEQUENTIAL threshold, never the
        # IMMEDIATE one). Without routing through the same identity/
        # similarity-boundary gate Stage 1 uses, this call site used to
        # insert a brand-new alert_id via a raw _commit_canonical_alert on
        # every poll where SEQUENTIAL matched -- i.e. the exact popup-storm
        # bug the Stage-1 fix addressed, just re-entering through Stage 2
        # instead of Stage 1. Must go through the same gate so a repeated
        # observation of the same identity/tier updates in place instead of
        # minting a new alert_id.
        return _gate_realtime_signal(self, data, _log)

    def evaluate_realtime_full(self,instrument,expiry=None,threshold=DEFAULT_MATCH_THRESHOLD,prior_alert=None,as_of_date=None,replay_run_id=None):
        """Stage 3: match the current longest/full event context against frozen Stage 3 contexts.

        This is an in-place progression of the existing alert. It does not create
        a second notification when Stage 1 already alerted.
        """
        data=self._multi_expiry_live_stage(instrument,threshold,"ANY",as_of_date=as_of_date,replay_run_id=replay_run_id)
        if not data:
            return None
        if prior_alert:
            engine_tag = "FORENSIC + FIX8" if "FIX8" in str(prior_alert.get("match_engine") or "") else "FORENSIC"
            updates={
                "match_count":data.get("match_count"),
                "best_similarity":max(_num(prior_alert.get("best_similarity")) or 0,_num(data.get("best_similarity")) or 0),
                # Match provenance from this stage's own decision -- see
                # evaluate_realtime_sequential's identical comment.
                "match_engine":engine_tag,
                "forensic_match_pct":data.get("forensic_match_pct"),
                "forensic_threshold_pct":data.get("forensic_threshold_pct"),
                "matched_event_ids":data.get("matched_event_ids"),
                "matched_event_summaries_json":data.get("matched_event_summaries_json"),
                "matched_expiries":data.get("matched_expiries"),
                "expiry_match_scores":data.get("expiry_match_scores"),
                "forensic_confidence":data.get("forensic_confidence"),
                "forensic_confidence_label":data.get("forensic_confidence_label"),
                "expiry_confirmation_status":data.get("expiry_confirmation_status"),
                "reason":data.get("reason"),
                "alert_type":"EARLY+SEQUENTIAL+FULL" if str(prior_alert.get("alert_type") or "").startswith("EARLY+SEQUENTIAL") else "EARLY+FULL",
                "confirmation_status":"FULL_CONTEXT_CONFIRMED",
                "status":"NEW",
                "stage":3,
                "stage_reason":"FULL",
            }
            self.dbm.update_record(EVENT_DB,ALERTS_TABLE,updates,{"alert_id":int(prior_alert["alert_id"])})
            out=dict(prior_alert); out.update(updates); out["alert_id"]=int(prior_alert["alert_id"])
            return out
        # No Stage-1/Stage-2 alert to progress in place this tick -- same
        # re-entry gap as evaluate_realtime_sequential above, but for a
        # setup that only ever clears the FULL-context threshold. Must go
        # through the identity/similarity-boundary gate, not a raw insert,
        # or a persistently-matching FULL pattern mints a new alert_id
        # every poll.
        return _gate_realtime_signal(self, data, _log)

    def evaluate_realtime(self,instrument,expiry=None,threshold=DEFAULT_MATCH_THRESHOLD,as_of_date=None,replay_run_id=None):
        """Execute the canonical three-stage realtime progression.

        Stage 1 creates the first alert. Stage 2 and Stage 3 enrich that same
        alert in place; they do not create additional early notifications.

        ``as_of_date``: the trading date to treat as "now" when selecting
        relevant expiries (see ``_live_relevant_expiries``). Defaults to the
        real wall-clock date -- correct for a genuine live tick. A historical
        replay (see ``universal_replay.py``) passes the replayed snapshot's
        own historical date instead, since wall-clock "today" is never the
        date replayed data was actually recorded on.

        ``replay_run_id``: ``None`` for a genuine live tick. When this call is
        being driven by the Universal Replay System, the replay's own run_id
        is threaded onto whichever alert gets committed this call, through
        the exact same ``_commit_canonical_alert`` insert every live alert
        already uses -- there is no separate replay alert path, just this one
        traceability column (see ``ALERT_COLUMNS["replay_run_id"]``).
        """
        # FIX: this is the live-tick entry point, and unlike record_event()
        # it never took the engine's own self._lock -- so an overlapping
        # live tick (or a live tick racing a record_event()/process_event()
        # call) could interleave its EVENT_DB writes (via
        # _commit_canonical_alert -> insert_record) with another thread's
        # unsynchronized writes on the same sqlite3 connection. That doesn't
        # fail as ordinary "database is locked" contention -- it corrupts
        # sqlite3's internal transaction bookkeeping and surfaces as
        # "OperationalError: cannot commit - no transaction is active"
        # inside insert_record, even though insert_record itself takes the
        # per-database lock correctly. self._lock is an RLock, so this is
        # safe to hold even when evaluate_realtime is (indirectly) called
        # from a path that already holds it.
        with self._lock:
            # PERF: the three stages (and both expiries) re-read the same event
            # list / relationship rows many times per tick. Memoize those pure
            # reads for the duration of this one call only (same thread), so
            # nothing is ever stale beyond a single evaluation.
            outer = self.__dict__.get("_tick_memo") is not None
            if not outer:
                self._tick_memo = {}
                self._tick_owner = threading.get_ident()
                self.forensic_realtime_matcher.begin_tick(self._tick_owner)
            try:
                stage1=self.evaluate_realtime_immediate(instrument,expiry,threshold,as_of_date=as_of_date,replay_run_id=replay_run_id)
                stage2=self.evaluate_realtime_sequential(instrument,expiry,threshold,stage1,as_of_date=as_of_date,replay_run_id=replay_run_id)
                prior=stage2 or stage1
                stage3=self.evaluate_realtime_full(instrument,expiry,threshold,prior,as_of_date=as_of_date,replay_run_id=replay_run_id)
                return stage3 or prior
            finally:
                if not outer:
                    self._tick_memo = None
                    self._tick_owner = None
                    self.forensic_realtime_matcher.end_tick()

    def _tick_memoized(self, key, fn):
        """Return fn() once per evaluate_realtime() call (same thread only);
        outside such a call it simply runs fn()."""
        memo = self.__dict__.get("_tick_memo")
        if memo is None or self.__dict__.get("_tick_owner") != threading.get_ident():
            return fn()
        if key not in memo:
            memo[key] = fn()
        return memo[key]


    def get_rolling_forensic_evidence(self, instrument, threshold=DEFAULT_MATCH_THRESHOLD, limit=50):
        """Return current-session rolling forensic evidence for the instrument.

        This is working memory only. It is intentionally not persisted into the
        canonical forensic library until an Event/outcome is explicitly trained.
        """
        return self.forensic_realtime_matcher.rolling_snapshot(
            str(instrument).upper(), threshold=float(threshold), limit=int(limit)
        )

    def reset_rolling_forensic_evidence(self):
        """Clear current live rolling evidence without touching learned history."""
        self.forensic_realtime_matcher.reset_rolling_evidence()

    # ------------------------------------------------------------------
    # Feedback learning: users rate alerts; the system adapts.
    # ------------------------------------------------------------------
    @property
    def learning_mode(self):
        """OFF = ignore feedback, SHADOW = compute + record but don't change
        behaviour, ACTIVE = apply. Env QUANTLENS_LEARNING_MODE sets the default."""
        mode = getattr(self, "_learning_mode", None)
        if mode is None:
            mode = os.environ.get("QUANTLENS_LEARNING_MODE", "ACTIVE")
        return _fb_normalize_mode(mode)

    @learning_mode.setter
    def learning_mode(self, value):
        self._learning_mode = _fb_normalize_mode(value)

    def submit_alert_feedback(self, alert_id, verdict, note="", source="USER",
                              side_override=None, strike_override=None, took_trade=None):
        """Record one verdict on an alert and refresh what the system has learned.

        Append-only: re-rating an alert adds a newer row (latest wins); the
        verdict CLEAR retracts a previous rating.
        """
        verdict = _fb_normalize_verdict(verdict)
        alert = self.dbm.get_record(EVENT_DB, ALERTS_TABLE, {"alert_id": int(alert_id)})
        if not alert:
            raise ValueError(f"Alert {alert_id} not found")
        row = {
            "alert_id": int(alert_id),
            "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "verdict": verdict,
            "source": str(source or "USER").upper(),
            "note": str(note or "") or None,
            "side_override": (str(side_override).upper() if side_override else None),
            "strike_override": _num(strike_override),
            "took_trade": (None if took_trade is None else int(bool(took_trade))),
            "learning_mode": self.learning_mode,
        }
        row["feedback_id"] = self.dbm.insert_record(EVENT_DB, FEEDBACK_TABLE, row)
        self._feedback_model = None   # next alert re-learns from the new verdict
        return row

    def submit_alert_feedback_batch(self, items, source="USER"):
        """Save many verdicts at once (end-of-day review).

        ``items``: iterable of {alert_id, verdict, note?}. Rows with an empty
        verdict are skipped. Returns {"saved": n, "skipped": [...], "summary": ...}.
        One bad row never blocks the rest.
        """
        saved, skipped = 0, []
        for it in items or []:
            verdict = str((it or {}).get("verdict") or "").strip()
            if not verdict:
                continue
            try:
                self.submit_alert_feedback(it["alert_id"], verdict, note=it.get("note") or "", source=source)
                saved += 1
            except Exception as exc:
                skipped.append({"alert_id": it.get("alert_id"), "error": str(exc)})
        return {"saved": saved, "skipped": skipped, "summary": self.learning_summary()}

    def submit_rated_sheet(self, items, source="USER"):
        """Apply verdicts from an uploaded rating sheet. Only NEW or CHANGED ratings are saved (uploading the
        same file twice adds nothing); unknown alert ids are reported, never guessed."""
        latest = {}
        for f in self.dbm.get_records(EVENT_DB, FEEDBACK_TABLE, order_by="feedback_id", ascending=True):
            if str(f.get("source") or "USER").upper() == "USER":
                latest[int(f["alert_id"])] = f.get("verdict")
        known = {int(a["alert_id"]) for a in self.dbm.get_records(EVENT_DB, ALERTS_TABLE, columns=["alert_id"])}
        todo, unchanged, unknown = [], 0, []
        for it in items or []:
            aid = int(it["alert_id"])
            if aid not in known:
                unknown.append(aid)
                continue
            cur = latest.get(aid)
            want = it["verdict"]
            if (want == "CLEAR" and (cur is None or cur == "CLEAR")) or want == cur:
                unchanged += 1
                continue
            todo.append(it)
        res = self.submit_alert_feedback_batch(todo, source=source) if todo else {"saved": 0, "skipped": [], "summary": self.learning_summary()}
        res.update(unchanged=unchanged, unknown=unknown)
        return res

    @staticmethod
    def _is_replay_alert(a):
        return bool(a.get("replay_run_id")) or str(a.get("alert_type") or "").startswith("BLIND_TEST") \
            or str(a.get("mode") or "") == "BLIND_TEST"

    def eod_review(self, trading_date=None, scope="UNRATED", source="LIVE"):
        """The day's alerts, each with what the market did next and a suggested verdict.

        trading_date: 'YYYY-MM-DD' (default today). scope: UNRATED | ALL.
        source: LIVE | BLIND | ALL. Suggestions are hints only - nothing is saved.
        """
        day = str(trading_date or datetime.now().strftime("%Y-%m-%d"))[:10]
        latest, auto_latest = {}, {}
        for f in self.dbm.get_records(EVENT_DB, FEEDBACK_TABLE, order_by="feedback_id", ascending=True):
            if str(f.get("source") or "USER").upper() == "USER":
                latest[int(f["alert_id"])] = f
            else:
                auto_latest[int(f["alert_id"])] = f
        day_alerts = []
        for a in self.dbm.get_records(EVENT_DB, ALERTS_TABLE, order_by="alert_id", ascending=True):
            ts = _timestamp(a.get("market_timestamp")) or _timestamp(a.get("created_at"))
            if not ts or ts.strftime("%Y-%m-%d") != day:
                continue
            replay = self._is_replay_alert(a)
            if (source == "LIVE" and replay) or (source == "BLIND" and not replay):
                continue
            day_alerts.append((a, ts))

        paths = {}   # instrument -> (sorted keys, prices, day_range_pct)
        def path_for(instrument):
            if instrument not in paths:
                try:
                    hs = self.raw.get_snapshots_for_date(instrument, day)
                except Exception as exc:
                    _log.debug("eod_review: no raw path for %s: %s", instrument, exc)
                    hs = []
                pts = sorted((str(h.get("market_timestamp_sort") or ""), _num(h.get("underlying_value")))
                             for h in hs if _num(h.get("underlying_value")) is not None)
                keys = [k for k, _ in pts]; prices = [p for _, p in pts]
                rng = ((max(prices) - min(prices)) / prices[0] * 100.0) if prices and prices[0] else None
                paths[instrument] = (keys, prices, rng)
            return paths[instrument]

        rows = []
        for a, ts in day_alerts:
            fb = latest.get(int(a["alert_id"]))
            verdict = None if (fb is None or fb.get("verdict") == "CLEAR") else fb.get("verdict")
            if scope == "UNRATED" and verdict:
                continue
            auto_fb = auto_latest.get(int(a["alert_id"]))
            auto_verdict = None if (fb is not None or auto_fb is None or auto_fb.get("verdict") == "CLEAR") \
                else auto_fb.get("verdict")
            keys, prices, rng = path_for(str(a.get("instrument") or "").upper())
            i = bisect.bisect_left(keys, ts.strftime("%Y-%m-%d %H:%M:%S"))
            start = _num(a.get("current_price")) or (prices[i] if i < len(prices) else None)
            stats = _eod_move_stats(a.get("recommended_side"), start, prices[i:], rng)
            sug, why = _eod_suggest(stats)
            rows.append({
                "alert_id": int(a["alert_id"]), "market_timestamp": a.get("market_timestamp"),
                "created_at": a.get("created_at"), "instrument": a.get("instrument"), "expiry": a.get("expiry"),
                "side": a.get("recommended_side"), "strike": a.get("recommended_strike"),
                "entry": a.get("entry_price"), "stop_loss": a.get("stop_loss_price"),
                "target": a.get("target_price"), "confidence": a.get("forensic_confidence"),
                "similarity": a.get("best_similarity"), "replay": self._is_replay_alert(a),
                "verdict": verdict, "auto_verdict": auto_verdict, "note": (fb or {}).get("note"),
                "fav_pct": stats["fav_pct"], "adv_pct": stats["adv_pct"], "close_pct": stats["close_pct"],
                "suggested_verdict": sug, "suggestion_reason": why,
            })
        return rows

    def test_catch(self, trading_date=None, event_id=None, threshold=None, progress_callback=None):
        """TEST CATCH: for each recorded move, would QuantLens have alerted before it?

        Replays each Event's own frozen snapshots through the live matcher with
        that Event removed from the library, then classifies caught / wrong
        side / missed (+ why). Read-only for the real databases: the replay runs
        in a throw-away temp sandbox. Returns {"results", "summary", "text"}.
        """
        import shutil
        import tempfile
        from catch_test import classify_catch, summarize, summary_text
        from forensic_replay_engine import ForensicReplayEngine
        thr = float(DEFAULT_MATCH_THRESHOLD if threshold is None else threshold)
        events = [e for e in self.list_events() if str(e.get("status") or "ACTIVE").upper() == "ACTIVE"]
        if event_id is not None:
            events = [e for e in events if int(e["event_id"]) == int(event_id)]
        elif trading_date:
            day = str(trading_date)[:10]
            events = [e for e in events if str(e.get("market_date") or e.get("move_start") or "")[:10] == day]
        events.sort(key=lambda e: int(e["event_id"]))
        directions = {int(e["event_id"]): (str(e.get("direction") or "").upper() or None) for e in self.list_events()}
        model = self._active_learning_model()
        results = []
        for i, ev in enumerate(events):
            if progress_callback:
                progress_callback(i, len(events), {"event_id": ev["event_id"]})
            sandbox = tempfile.mkdtemp(prefix=f"ql_catch_{ev['event_id']}_")
            replay = None
            try:
                replay = ForensicReplayEngine(self, sandbox)
                rep = replay.replay_event_leave_one_out(int(ev["event_id"]), threshold=0.0)
                results.append(classify_catch(ev, rep, thr, directions, model))
            except Exception as exc:
                _log.warning("test_catch: event %s could not be tested: %s", ev.get("event_id"), exc)
                results.append(classify_catch(ev, {"snapshots_replayed": 0}, thr, directions, model))
            finally:
                if replay is not None:
                    try:
                        replay.target_dbm.close_all()
                    except Exception:
                        pass
                shutil.rmtree(sandbox, ignore_errors=True)
        summary = summarize(results)
        return {"results": results, "summary": summary, "text": summary_text(summary), "threshold": thr}

    # Alerts of a day are auto-scored only once the market has closed.
    AUTO_SCORE_AFTER = (15, 45)

    BLAST_NOTE_TAG = "auto: BLAST-RULE"

    def auto_score_blasts(self, trading_date, source="ALL", progress=None):
        """Rate the day's alerts from the blast rule (see blast_scorer).

        BLAST or GOOD (premium reached the good-trade multiple, default 2x) -> CORRECT;
        FAILED_RETRACE / FAILED_NO_TARGET -> WRONG, written as
        AUTO_OUTCOME feedback (half weight, never overrides a trader's own
        rating, supersedes the older direction-only auto score). Undecided
        alerts (OPEN / NO_DATA) are left alone. A BLAST or a retrace failure
        is final the moment it happens, so this is safe to run intraday.
        Returns {"day", "scored", "blasts", "failed"}.
        """
        out = {"day": str(trading_date)[:10], "scored": 0, "blasts": 0, "good": 0, "failed": 0}
        if str(globals().get("BLAST_LEARNING", "ON")).upper() != "ON":
            out["note"] = "blast learning is off"
            return out
        import blast_scorer
        day = out["day"]
        user_rated, blast_done = set(), set()
        for f in self.dbm.get_records(EVENT_DB, FEEDBACK_TABLE, order_by="feedback_id", ascending=True):
            if f.get("alert_id") is None:
                continue
            aid = int(f["alert_id"])
            if str(f.get("source") or "USER").upper() == "USER":
                user_rated.add(aid)
            elif str(f.get("note") or "").startswith(self.BLAST_NOTE_TAG):
                blast_done.add(aid)
        headers = {}
        out["undecided"] = 0; out["already_done"] = 0
        todo = []
        for a in self.dbm.get_records(EVENT_DB, ALERTS_TABLE, order_by="alert_id", ascending=True):
            aid = int(a["alert_id"])
            ts = _timestamp(a.get("market_timestamp")) or _timestamp(a.get("created_at"))
            if not ts or ts.strftime("%Y-%m-%d") != day:
                continue
            replay = self._is_replay_alert(a)
            if (source == "LIVE" and replay) or (source == "BLIND" and not replay):
                continue
            if aid in user_rated or aid in blast_done:
                out["already_done"] += 1
                continue
            todo.append(a)
        out["checked"] = len(todo)
        for n_done, a in enumerate(todo):
            if progress:
                try:
                    progress(n_done, len(todo), f"Checking alert {n_done + 1} of {len(todo)}: did the premium reach the target?")
                except Exception:
                    pass
            aid = int(a["alert_id"])
            key = (a.get("instrument"), a.get("expiry"))
            if key not in headers:
                try:
                    headers[key] = self.raw.get_snapshots_for_expiry(key[0], key[1], ascending=True)
                except Exception:
                    headers[key] = []
            r = blast_scorer.evaluate_blast(self.raw, a, headers=headers[key])
            if r["status"] == "BLAST":
                verdict = "CORRECT"; out["blasts"] += 1
            elif r["status"] == "GOOD":
                verdict = "CORRECT"; out["good"] += 1
            elif r["status"] in ("FAILED_RETRACE", "FAILED_NO_TARGET"):
                verdict = "WRONG"; out["failed"] += 1
            else:
                out["undecided"] += 1
                continue
            try:
                self.submit_alert_feedback(
                    aid, verdict, source="AUTO_OUTCOME",
                    note=(f"{self.BLAST_NOTE_TAG} {r['status']}: peak {r.get('peak_multiple')}x of entry "
                          f"{r.get('entry')}, worst retrace {r.get('max_retrace_pct')}%"))
                out["scored"] += 1
            except Exception as exc:
                _log.warning("auto_score_blasts: alert %s not scored: %s", aid, exc)
        return out

    def auto_score_day(self, trading_date, source="ALL", progress=None):
        """Score every alert of a finished day from what the market did next.

        Writes AUTO_OUTCOME feedback (half weight in learning) for alerts that
        have no rating yet and a clear outcome. Never touches an alert the
        trader rated (even CLEAR), and never scores an alert twice, so the
        trader only has to correct the scores they disagree with.
        Returns {"day", "scored", "skipped_unclear"}.
        """
        day = str(trading_date)[:10]
        now = datetime.now()
        today = now.strftime("%Y-%m-%d")
        blast_scored = 0; blast_res = {}
        try:   # blast rule first: it supersedes the direction-only auto score
            blast_res = self.auto_score_blasts(day, source, progress=progress)
            blast_scored = blast_res.get("scored", 0)
        except Exception as exc:
            _log.warning("auto_score_blasts failed (alerts unaffected): %s", exc)
        if day > today or (day == today and (now.hour, now.minute) < self.AUTO_SCORE_AFTER):
            return {"day": day, "scored": blast_scored, "skipped_unclear": 0, "note": "market not closed yet", "blast": blast_res}
        has_any = {int(f["alert_id"]) for f in self.dbm.get_records(EVENT_DB, FEEDBACK_TABLE)
                   if f.get("alert_id") is not None}
        scored = unclear = 0
        for r in self.eod_review(day, "ALL", source):
            if int(r["alert_id"]) in has_any:
                continue
            if not r.get("suggested_verdict"):
                unclear += 1
                continue
            try:
                self.submit_alert_feedback(r["alert_id"], r["suggested_verdict"],
                                           note=f"auto: {r.get('suggestion_reason') or ''}",
                                           source="AUTO_OUTCOME")
                scored += 1
            except Exception as exc:
                _log.warning("auto_score_day: alert %s not scored: %s", r.get("alert_id"), exc)
        return {"day": day, "scored": scored + blast_scored, "skipped_unclear": unclear, "blast": blast_res}

    def auto_score_pending(self, days=7):
        """Auto-score the last ``days`` days (today only after the close).
        Safe to call often: already-scored or rated alerts are skipped."""
        total = 0
        try:
            for back in range(int(days) + 1):
                d = (datetime.now() - timedelta(days=back)).strftime("%Y-%m-%d")
                total += self.auto_score_day(d).get("scored", 0)
        except Exception as exc:
            _log.warning("auto_score_pending failed (alerts unaffected): %s", exc)
        return total

    def list_alert_feedback(self, alert_id=None):
        where = {"alert_id": int(alert_id)} if alert_id is not None else None
        return self.dbm.get_records(EVENT_DB, FEEDBACK_TABLE, where=where,
                                    order_by="feedback_id", ascending=True)

    def get_learning_model(self, refresh=False):
        """The cached FeedbackLearningModel (rebuilt after any new feedback)."""
        with self._lock:
            model = getattr(self, "_feedback_model", None)
            if model is None or refresh:
                rows = self.dbm.get_records(EVENT_DB, FEEDBACK_TABLE)
                alerts = {}
                for aid in {int(r["alert_id"]) for r in rows if r.get("alert_id") is not None}:
                    a = self.dbm.get_record(EVENT_DB, ALERTS_TABLE, {"alert_id": aid})
                    if a:
                        alerts[aid] = a
                model = FeedbackLearningModel.build(rows, alerts)
                self._feedback_model = model
            return model

    def _active_learning_model(self):
        """Model to consult for this alert, or None. Never raises: learning
        must never be able to erase an alert a genuine match already earned."""
        try:
            if self.learning_mode == "OFF":
                return None
            model = self.get_learning_model()
            return model if model.feedback_count else None
        except Exception as exc:
            _log.warning("feedback learning unavailable, alert proceeds unadjusted: %s", exc)
            return None

    def learning_summary(self):
        try:
            model = self.get_learning_model()
            return {"mode": self.learning_mode, **model.summary(),
                    "text": f"[{self.learning_mode}] " + model.summary_text(),
                    "events": model.event_report(10)}
        except Exception as exc:
            return {"mode": self.learning_mode, "text": f"Learning unavailable: {exc}", "events": []}

    def list_alerts(self,limit=100):
        # PERF: apply the limit in SQL instead of loading every alert ever stored
        # (this runs every few seconds from the UI) and slicing afterwards.
        rows=self.dbm.get_records(EVENT_DB,ALERTS_TABLE,order_by="alert_id",ascending=False,
                                  limit=(int(limit) if limit is not None else None))
        try:
            latest={}
            for f in self.dbm.get_records(EVENT_DB,FEEDBACK_TABLE,order_by="feedback_id",ascending=True):
                latest[int(f["alert_id"])]=f.get("verdict")
            for r in rows:
                v=latest.get(int(r.get("alert_id") or -1))
                r["user_verdict"]=None if v in (None,"CLEAR") else v
        except Exception as exc:
            _log.debug("list_alerts: could not attach verdicts: %s",exc)
        try:   # date of the best matched historical Event, for the alert message
            ev_date={}
            for e in self.dbm.get_records(EVENT_DB,EVENTS_TABLE,columns=["event_id","market_date","move_start"]):
                ev_date[int(e["event_id"])]=e.get("market_date") or str(e.get("move_start") or "")[:10]
            for r in rows:
                from alert_message import best_event_id
                eid=best_event_id(r)
                if eid not in (None,""):
                    r["best_matched_event_date"]=ev_date.get(int(eid))
        except Exception as exc:
            _log.debug("list_alerts: could not attach matched event dates: %s",exc)
        return rows

    def update_alert(self,alert_id,outcome):
        self.dbm.update_record(EVENT_DB,ALERTS_TABLE,
                               {"outcome":outcome,"status":"CLOSED"},{"alert_id":int(alert_id)})
        return self.dbm.get_record(EVENT_DB,ALERTS_TABLE,{"alert_id":int(alert_id)})
