"""Blind historical-to-realtime replay validator for QuantLens.

FIX 4 proves that a user-recorded historical Event can be rediscovered when
its frozen raw snapshots are fed one-by-one through the exact same raw-store ->
forensic-processing -> matcher path used by live NSE ingestion.

Critical rule: Blind Test is not historical-direction analysis. It is a
time-correct simulation of the Realtime decision -- the same
evaluate_realtime() strike/entry/SL/target/confidence/liquidity output a
live tick would have produced, computed from only the data available up to
the replayed instant that crossed threshold, with the sole difference being
the BLIND_TEST tag added on commit. See _commit_blind_match_alert.

The replay engine is a validation tool. It does not call Event Creation while
replaying. Event Creation has already produced the historical library. The
replay only consumes frozen event_raw evidence and drives the live pipeline.
"""
from __future__ import annotations

import glob
import json
import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List

from database_manager import DatabaseManager, ALLOWED_DATABASES
from raw_database_engine import RawDatabaseEngine
from models.raw_snapshot import RawSnapshot
from quantlense_engine import (
    QuantlenseEngine, EVENT_RAW_DB, EVENT_RAW_TABLE, EVENT_DB,
    EVENT_PATTERN_RELATIONSHIP_TABLE, EVENTS_TABLE, _commit_canonical_alert, _timestamp,
)
from canonical_forensic import CANONICAL_SIGNATURE_VERSION
from sequential_backfeed import feed_sequential
from sequential_learning_model import SequentialLearningModel, MODEL_VERSION

LIBRARY_DATE = "LIBRARY"
LIBRARY_TIMESTAMP = "1900-01-01 00:00:00"

# Stage label -> the same 1/2/3 numeric rank the live alert path stores in
# ALERT_COLUMNS["stage"], so a Blind Test alert sorts/filters identically
# to a live one.
_STAGE_RANK = {"EARLY_DATA_PATTERN": 1, "PARTIAL_SEQUENCE": 2, "FULL_SEQUENCE": 3}

_log = logging.getLogger("forensic_replay_engine")
_log.addHandler(logging.NullHandler())

# The names of the sandbox database files that ForensicReplayEngine writes
# into `target_dir`. Kept separate from ALLOWED_DATABASES (which also
# permits bare names without ".db") because this list drives file deletion.
_SANDBOX_DB_FILES = tuple(sorted({n for n in ALLOWED_DATABASES if n.endswith(".db")}))


def _json(v, default):
    try:
        x = json.loads(v or "{}") if isinstance(v, str) else v
        return x if x is not None else default
    except Exception:
        return default


class ForensicReplayEngine:
    """Run a blind replay in an isolated DatabaseManager base directory.

    `target_dir` is a *sandbox*, not a durable store: every construction
    wipes any sqlite files left there by a previous run before cloning a
    fresh copy of the canonical library (see `_clone_pattern_library`).
    Without this, callers that reuse the same on-disk `target_dir` across
    repeated Blind Test runs (the app does, so re-running is fast) would
    silently accumulate a duplicate of the canonical library on every run
    -- `_clone_pattern_library` has no dedup step, it only ever inserts --
    which both drifts the sandbox out of sync with the current canonical
    Pattern Library / Forensic Brain content and corrupts match quality
    with growing duplicate candidates. Wiping first guarantees every
    replay starts from exactly one clean, current mirror of the canonical
    tables, never a stale or duplicated one.
    """

    def __init__(self, source_engine: QuantlenseEngine, target_dir: str | Path):
        self.source = source_engine
        target_dir = str(target_dir)
        self._reset_sandbox(target_dir)
        self.target_dbm = DatabaseManager(base_dir=target_dir)
        self.target_raw = RawDatabaseEngine(self.target_dbm)
        self.target_engine = QuantlenseEngine(self.target_dbm, self.target_raw)
        self.target_matcher = self.target_engine.forensic_realtime_matcher
        self.learning_model = SequentialLearningModel()
        # Leave-one-out (TEST CATCH): Event ids that must NOT exist in the sandbox
        # library, so an Event can never "catch" itself. Empty = normal Blind Test.
        self.exclude_event_ids: set = set()

    @staticmethod
    def _reset_sandbox(target_dir: str) -> None:
        """Delete any sandbox db files (+ WAL/SHM siblings) left in target_dir.

        Safe to call on a directory that doesn't exist yet or is already
        empty. Only ever touches the fixed set of sandbox database names --
        never anything else that might live under target_dir.
        """
        if not os.path.isdir(target_dir):
            return
        for name in _SANDBOX_DB_FILES:
            for path in glob.glob(os.path.join(target_dir, name + "*")):
                try:
                    os.remove(path)
                except OSError:
                    pass

    def _event_raw_rows(self, event_id: int, stop_at: str = None) -> List[Dict[str, Any]]:
        rows = self.source.dbm.get_records(
            EVENT_RAW_DB, EVENT_RAW_TABLE,
            where={"event_id": int(event_id)},
            order_by="market_timestamp", ascending=True,
        )
        # Event Raw may be delta-compressed. Replay always consumes the
        # reconstructed complete chain, never the physical storage encoding.
        if hasattr(self.source, "_event_raw_reconstruct_rows"):
            rows = self.source._event_raw_reconstruct_rows(rows)

        # FIX 18: normal replay already only ever contains rows frozen up to
        # the Event's own recorded move_end (see
        # QuantlenseEngine._mark_raw_window's PRE_END window, whose upper
        # bound *is* move_end) -- there is nothing to trim for the default
        # case. ``stop_at`` exists solely for the optional early-stop mode,
        # where the caller passes a timestamp *earlier* than move_end so a
        # replay can be evaluated on a partial window, i.e. "would the live
        # pipeline have recognised this pattern before the move finished?"
        # A stop_at at/after move_end (or unparsable) is a no-op -- it never
        # widens the window beyond what was actually frozen.
        if stop_at:
            cutoff = _timestamp(stop_at)
            if cutoff is not None:
                rows = [
                    r for r in rows
                    if (_timestamp(r.get("market_timestamp")) or cutoff) <= cutoff
                ]
        return rows

    def _clone_pattern_library(self) -> Dict[int, int]:
        """Clone the complete historical relationship library.

        Blind replay must NOT be told which Event produced the replay fixture.
        Therefore every active historical relationship is copied into the
        isolated replay database, while the replay observations themselves
        are kept on a separate synthetic trading date.
        """
        rels = self.source.dbm.get_records(
            EVENT_DB, EVENT_PATTERN_RELATIONSHIP_TABLE,
            order_by="event_id", ascending=True,
        )
        behaviour_map: Dict[int, int] = {}
        pattern_map: Dict[int, int] = {}
        rewritten_rels = []

        for rel in rels:
            if int(rel.get("event_id") or -1) in self.exclude_event_ids:
                continue
            old_bids = [int(x) for x in _json(rel.get("behaviour_ids_json"), [])]
            new_bids = []
            for old_bid in old_bids:
                if old_bid not in behaviour_map:
                    brow = self.source.dbm.get_record(
                        "forensic_relationship", "sequential_behaviours",
                        where={"behaviour_id": old_bid},
                    )
                    if not brow:
                        continue
                    members = self.source.dbm.get_records(
                        "forensic_relationship", "behaviour_members",
                        where={"behaviour_id": old_bid},
                        order_by="position", ascending=True,
                    )
                    new_member_pids = []
                    for m in members:
                        old_pid = int(m["pattern_id"])
                        if old_pid not in pattern_map:
                            prow = self.source.dbm.get_record(
                                "forensic_relationship", "data_patterns",
                                where={"pattern_id": old_pid},
                            )
                            if not prow:
                                continue
                            prow = dict(prow)
                            prow.pop("pattern_id", None)
                            prow["symbol"] = str(prow.get("symbol") or "").upper()
                            prow["trading_date"] = LIBRARY_DATE
                            prow["start_market_timestamp"] = LIBRARY_TIMESTAMP
                            prow["end_market_timestamp"] = LIBRARY_TIMESTAMP
                            prow["signature_version"] = (
                                prow.get("signature_version") or CANONICAL_SIGNATURE_VERSION
                            )
                            new_pid = self.target_dbm.insert_record(
                                "forensic_relationship", "data_patterns", prow
                            )
                            pattern_map[old_pid] = int(new_pid)
                        new_member_pids.append(pattern_map[old_pid])

                    if not new_member_pids:
                        continue

                    brow = dict(brow)
                    brow.pop("behaviour_id", None)
                    brow["symbol"] = str(brow.get("symbol") or "").upper()
                    brow["trading_date"] = LIBRARY_DATE
                    brow["start_timestamp"] = LIBRARY_TIMESTAMP
                    brow["end_timestamp"] = LIBRARY_TIMESTAMP
                    brow["pattern_start"] = new_member_pids[0] if len(new_member_pids) > 0 else 0
                    brow["pattern_middle"] = new_member_pids[1] if len(new_member_pids) > 1 else 0
                    brow["pattern_end"] = new_member_pids[2] if len(new_member_pids) > 2 else 0
                    brow["signature_version"] = (
                        brow.get("signature_version") or CANONICAL_SIGNATURE_VERSION
                    )
                    new_bid = self.target_dbm.insert_record(
                        "forensic_relationship", "sequential_behaviours", brow
                    )
                    behaviour_map[old_bid] = int(new_bid)
                    for pos, new_pid in enumerate(new_member_pids, 1):
                        self.target_dbm.insert_record(
                            "forensic_relationship", "behaviour_members",
                            {
                                "behaviour_id": int(new_bid),
                                "position": pos,
                                "pattern_id": int(new_pid),
                            },
                        )
                if old_bid in behaviour_map:
                    new_bids.append(behaviour_map[old_bid])

            # A relationship built from SequentialEventTrainer's isolated
            # temp-DB training (any normally-recorded Event) never had real
            # behaviour_ids -- the temp DB's primary keys are
            # discarded when training closes, so behaviour_ids_json is `[]`
            # for it even though relationship_signature_json still carries
            # the learned "patterns"/"behaviours" inline (exported by
            # sequential_event_trainer.py; consumed by
            # ForensicRealtimeMatcher._relationship_patterns()/
            # _relationship_behaviours()'s own inline fallback -- see those
            # docstrings). Previously this loop dropped the relationship
            # entirely whenever old_bids didn't resolve to any real
            # behaviour_id, which discarded EVERY trained Event's
            # relationship from the Blind Test sandbox before
            # target_matcher.match() ever ran -- silently defeating the one
            # path this class exists to exercise ("the exact same ... ->
            # matcher path used by live NSE ingestion") for that entire
            # class of Events. Only skip when there is truly nothing usable:
            # no resolvable behaviour_ids AND no inline signature to fall
            # back on.
            rel_sig = _json(rel.get("relationship_signature_json"), {})
            has_inline_signal = isinstance(rel_sig, dict) and (
                rel_sig.get("behaviours") or rel_sig.get("patterns")
            )
            if not new_bids and not has_inline_signal:
                continue
            rr = dict(rel)
            rr.pop("relationship_id", None)
            rr["event_id"] = int(rel.get("event_id"))
            rr["behaviour_ids_json"] = json.dumps(new_bids, separators=(",", ":"))
            rr["signature_version"] = (
                rr.get("signature_version") or CANONICAL_SIGNATURE_VERSION
            )
            rewritten_rels.append(rr)

        conn = self.target_dbm.open_database(EVENT_DB)
        conn.execute(f'DELETE FROM "{EVENT_PATTERN_RELATIONSHIP_TABLE}"')
        for rr in rewritten_rels:
            self.target_dbm.insert_record(EVENT_DB, EVENT_PATTERN_RELATIONSHIP_TABLE, rr)
        conn.commit()

        # FIX A: clone the actual `events` rows the cloned relationships
        # reference, preserving event_id exactly (never remapped, unlike
        # pattern_id/behaviour_id above -- the relationships above already
        # keep the source's real event_id verbatim, and downstream code
        # looks that id up directly).
        #
        # Without this, the sandbox's own `events` table stays completely
        # empty. `target_matcher.match()` (ForensicRealtimeMatcher, used by
        # `_replay_rows` to find the blind match itself) never needed it --
        # it matches purely off the cloned pattern/behaviour/relationship
        # signatures with no event identity supplied. But
        # `QuantlenseEngine.find_matches()` -- used internally by
        # `evaluate_realtime()`/`_evaluate_stage()` to build the actual
        # trade-level decision (direction, strike, Best 3) -- requires
        # `self.list_events()` (i.e. `target_engine`'s own `events` table)
        # to be non-empty for *both* its forensic and legacy-fallback
        # branches. An empty `events` table there means every call to
        # `find_matches()` against the sandbox returns `[]` unconditionally,
        # regardless of match quality or expiry availability --
        # `_evaluate_stage` then returns `None`, `evaluate_realtime()`
        # returns `None`, and the blind-test alert falls back to
        # `recommended_side="UNRESOLVED"` with no strike/Best 3, even though
        # `target_matcher.match()` found a perfectly valid match. This is
        # why fixing only `_live_relevant_expiries`'s wall-clock-vs-replay-
        # date mismatch (see `as_of_date` below) was not by itself enough.
        conn.execute(f'DELETE FROM "{EVENTS_TABLE}"')
        event_ids = sorted({rr["event_id"] for rr in rewritten_rels})
        event_cols = {r[1] for r in conn.execute(f'PRAGMA table_info("{EVENTS_TABLE}")').fetchall()}
        for eid in event_ids:
            row = self.source.get_event(eid)
            if not row:
                continue
            row = {k: v for k, v in dict(row).items() if k in event_cols}
            row["status"] = "ACTIVE"
            self.target_dbm.insert_record(EVENT_DB, EVENTS_TABLE, row)
        conn.commit()
        return behaviour_map

    def _load_learning_library(self) -> Dict[str, Any]:
        """Train the shared sequential learner from persisted Event relationships.

        This is the learning phase of Blind Test.  No replay snapshot is scored
        until this library has been built, and the originating Event ID is not
        supplied to the matcher.
        """
        relationships = self.source.dbm.get_records(
            "forensic_relationship", "learned_event_relationships",
            order_by="event_id", ascending=True,
        )
        # Compatibility migration for Events created by older builds (or that
        # hit the pre-fix expiry-resolution gap): promote any Event that is
        # missing from the canonical library, keyed per event_id. This must
        # run whenever there is a gap, not only when the whole canonical
        # table is empty -- otherwise one healthy Event's canonical row
        # permanently hides every other Event that still needs migrating.
        canonical_event_ids = {int(r["event_id"]) for r in relationships if r.get("event_id") is not None}
        legacy = self.source.dbm.get_records(
            EVENT_DB, EVENT_PATTERN_RELATIONSHIP_TABLE,
            order_by="event_id", ascending=True,
        )
        missing_legacy = [r for r in legacy if int(r.get("event_id") or -1) not in canonical_event_ids]
        if missing_legacy:
            conn=self.source.dbm.open_database("forensic_relationship")
            from datetime import datetime
            now=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            for rel in missing_legacy:
                sig=_json(rel.get("relationship_signature_json"),{})
                behaviours=sig.get("behaviours",[]) if isinstance(sig,dict) else []
                if not behaviours:
                    continue
                conn.execute("""INSERT INTO "learned_event_relationships"
                    (event_id,symbol,expiry,lookback_minutes,context_start,context_end,behaviour_count,relationship_signature_json,signature_version,source,created_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?)""",(
                    int(rel.get("event_id")), str(rel.get("symbol") or ""), str(rel.get("expiry") or ""),
                    float(rel.get("lookback_minutes") or 0), rel.get("context_start"), rel.get("context_end"),
                    int(rel.get("behaviour_count") or len(behaviours)), rel.get("relationship_signature_json") or "{}",
                    rel.get("signature_version") or CANONICAL_SIGNATURE_VERSION, "LEGACY_EVENT_CONTEXT_MIGRATION", now))
            conn.commit()
            relationships=self.source.dbm.get_records(
                "forensic_relationship", "learned_event_relationships",
                order_by="event_id", ascending=True,
            )
        if self.exclude_event_ids:
            relationships = [r for r in relationships
                             if int(r.get("event_id") or -1) not in self.exclude_event_ids]
        result = self.learning_model.train_from_relationships(relationships)
        result["canonical_relationships"] = len(relationships)
        result["canonical_library"] = "forensic_relationship.learned_event_relationships"
        result["library_frozen"] = True
        return result

    @staticmethod
    def _row_to_snapshot(row: Dict[str, Any]) -> RawSnapshot:
        # event_raw stores the normalized DB strike shape (lower-case field
        # names). RawSnapshot expects the parser's original strike field names,
        # so reconstruct that hand-off exactly before using the normal raw-store
        # path.
        stored = _json(row.get("strikes_json"), [])
        strikes = []
        field_map = {
            "strike": "Strike", "ce_oi": "CE_OI", "ce_chg_oi": "CE_ChgOI",
            "ce_volume": "CE_Volume", "ce_iv": "CE_IV", "ce_ltp": "CE_LTP",
            "ce_bid": "CE_Bid", "ce_ask": "CE_Ask",
            "pe_oi": "PE_OI", "pe_chg_oi": "PE_ChgOI", "pe_volume": "PE_Volume",
            "pe_iv": "PE_IV", "pe_ltp": "PE_LTP", "pe_bid": "PE_Bid", "pe_ask": "PE_Ask",
        }
        for item in stored if isinstance(stored, list) else []:
            if not isinstance(item, dict):
                continue
            out = {}
            for k, v in item.items():
                out[field_map.get(k, k)] = v
            strikes.append(out)
        return RawSnapshot(
            symbol=str(row.get("instrument") or "").upper(),
            expiry=str(row.get("expiry") or ""),
            mode="REPLAY",
            market_timestamp=row.get("market_timestamp"),
            fetch_timestamp=row.get("fetch_timestamp") or row.get("market_timestamp"),
            underlying_value=row.get("underlying_value"),
            strikes=strikes,
            raw_payload=_json(row.get("snapshot_json"), {}),
            source="REPLAY",
        )

    def _raw_db_rows(self, raw_db_path: str) -> List[Dict[str, Any]]:
        """Read raw snapshots + strikes from an external SQLite fixture.

        This deliberately does not use Event Raw. The selected file is treated
        as an untrusted replay fixture and is read read-only.
        """
        import sqlite3
        path = str(Path(raw_db_path).expanduser().resolve())
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        try:
            tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            if "snapshots" not in tables or "raw_strikes" not in tables:
                raise ValueError("Selected raw DB must contain snapshots and raw_strikes tables.")
            rows = conn.execute('SELECT * FROM "snapshots" ORDER BY market_timestamp_sort, snapshot_id').fetchall()
            out = []
            strike_cols = [r[1] for r in conn.execute('PRAGMA table_info("raw_strikes")').fetchall()]
            for row in rows:
                d = dict(row)
                strikes = []
                sr = conn.execute('SELECT * FROM "raw_strikes" WHERE snapshot_id=? ORDER BY strike', (d.get("snapshot_id"),)).fetchall()
                for r in sr:
                    x = dict(r)
                    # Reconstruct the normalized event_raw strike shape expected
                    # by _row_to_snapshot(). Preserve bid/ask quantities too.
                    strikes.append({
                        "strike": x.get("strike"), "ce_oi": x.get("ce_oi"), "ce_chg_oi": x.get("ce_chg_oi"),
                        "ce_volume": x.get("ce_volume"), "ce_iv": x.get("ce_iv"), "ce_ltp": x.get("ce_ltp"),
                        "ce_bid": x.get("ce_bid"), "ce_ask": x.get("ce_ask"), "ce_bid_qty": x.get("ce_bid_qty"),
                        "ce_ask_qty": x.get("ce_ask_qty"), "pe_oi": x.get("pe_oi"), "pe_chg_oi": x.get("pe_chg_oi"),
                        "pe_volume": x.get("pe_volume"), "pe_iv": x.get("pe_iv"), "pe_ltp": x.get("pe_ltp"),
                        "pe_bid": x.get("pe_bid"), "pe_ask": x.get("pe_ask"), "pe_bid_qty": x.get("pe_bid_qty"),
                        "pe_ask_qty": x.get("pe_ask_qty"),
                    })
                d["strikes_json"] = json.dumps(strikes, separators=(",", ":"))
                out.append(d)
            return out
        finally:
            conn.close()

    def _commit_blind_match_alert(self, matches: List[Dict[str, Any]], fallback_symbol: str,
                                   fallback_expiry: str, threshold: float,
                                   live_decision: Dict[str, Any] | None = None) -> Dict[str, Any] | None:
        """Commit one real ``quantlense_alerts`` row proving the canonical
        matcher -- running in this replay's fresh, isolated sandbox against
        a clone of the actual persistent library, with no event identity
        supplied -- rediscovered a real historical Event above threshold.

        Blind Test is not historical-direction analysis -- it is a
        time-correct simulation of the Realtime decision. ``live_decision``
        is the actual output of ``target_engine.evaluate_realtime()``,
        captured by ``_replay_rows`` at the exact replayed snapshot where
        the match first crossed ``threshold`` -- i.e. the same instant a
        live tick would have alerted -- using only sandbox data ingested up
        to and including that snapshot. Because the sandbox is fed strictly
        in time order, that call sees exactly what a live tick would have
        seen at that moment: nothing from later in the fixture leaks in.
        Its strike/entry/SL/target/R:R/confidence/liquidity fields are
        therefore genuine, not fabricated, and are carried into this alert
        as-is. The only thing added is the BLIND_TEST tag: ``alert_type``/
        ``mode``/``confirmation_status`` mark it so the Alerts tab (and
        anything else reading ``quantlense_alerts``) can always tell it
        apart from a genuine live detection -- the decision itself is
        identical to what Realtime would have produced.

        If ``live_decision`` is unavailable (fixture never crossed
        threshold, or the time-correct evaluation itself failed), the
        alert still commits as proof of detection, but with no strike/
        entry/SL/target -- never a fabricated placeholder for a decision
        that was never actually computed.

        Committed through ``_commit_canonical_alert`` against ``self.source``
        -- the real production engine passed into this class's constructor
        -- never against ``self.target_engine`` (the throwaway sandbox),
        because the sandbox's own alerts table is wiped on every subsequent
        run and nothing in the app ever reads it. `self.source`'s copy is
        the only one the Alerts tab (``QuantlenseEngine.list_alerts()``)
        can ever see.

        Returns the committed alert dict (with its real ``alert_id``), or
        ``None`` if there was no event match at or above ``threshold``.
        """
        top = matches[0] if matches else None
        if not top or top.get("event_id") is None:
            return None
        similarity = float(top.get("similarity") or 0)
        if similarity < float(threshold):
            return None
        eid = int(top["event_id"])
        try:
            source_event = self.source.get_event(eid)
        except Exception:
            source_event = None
        stage_label = top.get("stage_label")
        matched_ids = ",".join(
            str(int(m["event_id"])) for m in matches if m.get("event_id") is not None
        )
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        instrument = str((source_event or {}).get("instrument") or fallback_symbol or "").upper()
        expiry = (source_event or {}).get("expiry") or fallback_expiry
        data = {
            "created_at": now,
            "instrument": instrument,
            "mode": "BLIND_TEST",
            "expiry": expiry,
            "market_timestamp": now,
            "match_count": len(matches),
            "best_similarity": similarity,
            "matched_event_ids": matched_ids,
            "matched_event_summaries_json": json.dumps([
                {"event_id": int(m["event_id"]), "similarity": float(m.get("similarity") or 0.0),
                 "stage_label": m.get("stage_label")}
                for m in matches if m.get("event_id") is not None
            ], separators=(",", ":"), default=str),
            "recommended_side": "UNRESOLVED",
            "recommended_strike": None,
            "stage": _STAGE_RANK.get(stage_label, 1),
            "stage_reason": stage_label,
            "status": "NEW",
            "horizon": (source_event or {}).get("horizon") or (source_event or {}).get("event_type"),
            "reason": (
                f"Blind Test replay: canonical matcher rediscovered real Event #{eid} "
                f"from the persistent library in a fresh isolated sandbox at "
                f"{similarity:.1%} similarity (stage {stage_label}), at or above the "
                f"{float(threshold):.1%} alert threshold, with no event identity "
                f"supplied to the matcher."
            ),
        }
        if live_decision:
            # Merge the actual time-correct Realtime decision: the same
            # dict evaluate_realtime()/_evaluate_stage() produce for a live
            # tick -- strike, entry, SL, target, R:R, confidence, liquidity,
            # the lot -- just computed against the sandbox's point-in-time
            # replayed state instead of production's live feed. Excluded
            # keys are ones this alert must keep its own blind-test
            # identity for, not the live call's.
            _exclude = {
                "alert_id", "alert_type", "mode", "confirmation_status",
                "created_at", "status", "market_timestamp",
            }
            for k, v in live_decision.items():
                if k not in _exclude:
                    data[k] = v
            data["reason"] = (
                data["reason"] + " Strike/entry/SL/target below are the exact Realtime "
                "decision as it would have fired at that point in the replay -- "
                "no data beyond that snapshot was used to compute them."
            )
        # Tag as Blind Test *after* merging live_decision, so the merge can
        # never overwrite the tag with whatever alert_type/confirmation_status
        # the live-style evaluate_realtime() call used internally.
        data["alert_type"] = "BLIND_TEST"
        data["mode"] = "BLIND_TEST"
        data["confirmation_status"] = "BLIND_TEST_CONTEXT_MATCH"
        return _commit_canonical_alert(self.source, data, _log)

    def _replay_rows(self, rows: List[Dict[str, Any]], threshold: float = 0.0,
                     progress_callback=None) -> Dict[str, Any]:
        if not rows:
            raise ValueError("Replay fixture contains no snapshots")
        self._clone_pattern_library()
        learning = self._load_learning_library()
        self.target_engine.forensic_relationship.set_fetch_delay_sec(
            float(getattr(self.source.forensic_relationship, "fetch_delay_sec", 10.0))
        )
        seen_matches: List[Dict[str, Any]] = []
        match_timeline: List[Dict[str, Any]] = []
        total_match_calls = 0
        state_updates = 0
        observations_generated = 0
        ingestion = []
        live_decision: Dict[str, Any] | None = None
        total = len(rows)
        if progress_callback:
            progress_callback(0, total, {"phase": "TRAINING_LIBRARY", "status": "Learning library ready", "training_library": learning})

        def _process(row, idx):
            nonlocal total_match_calls, state_updates, observations_generated, live_decision
            snap = self._row_to_snapshot(row)
            stored = self.target_raw.store_snapshot(snap)
            step = {"snapshot_uid": row.get("snapshot_uid"), "status": stored.get("status"),
                    "snapshot_id": stored.get("snapshot_id"), "pattern_id": None, "behaviour_id": None,
                    "match_count": 0}
            if stored.get("status") in ("stored", "duplicate"):
                # Storage deduplication is independent of blind processing.
                result = self.target_engine.forensic_relationship.process_snapshot(stored["snapshot_id"])
                state_updates += 1
                step.update(result)
                step["processing_status"] = "processed"
                if result.get("pattern_id"):
                    observations_generated += 1
                    # Exactly the same live-style matcher entry point used by the
                    # production pipeline. No originating Event ID is supplied.
                    matches = self.target_matcher.match(  # match(symbol, expiry, None, ...)
                        snap.symbol, snap.expiry, None, threshold=threshold, limit=50
                    ) or []
                    total_match_calls += 1
                    # Shared learned relationship layer: observe the sequence
                    # after this snapshot, never the whole fixture at once.
                    learned_matches = []
                    current_behaviours = self.target_dbm.get_records(
                        "forensic_relationship", "sequential_behaviours",
                        where={"symbol": snap.symbol, "expiry": snap.expiry,
                               "trading_date": str(row.get("market_date") or row.get("trading_date") or str(row.get("market_timestamp") or "")[:10])},
                        order_by="behaviour_sequence", ascending=True, limit=50,
                    )
                    if current_behaviours:
                        learned_matches = self.learning_model.observe(
                            {"lookback_minutes": 0, "behaviours": [
                                {"signature": _json(b.get("behaviour_signature_json"), {})}
                                for b in current_behaviours
                            ]}, threshold=threshold, limit=50
                        )
                        # Preserve the canonical replay stage vocabulary so the
                        # learned-library path is observable as the same evolving
                        # recognition stages used by realtime matching.
                        learned_count = max((int(x.get("behaviour_count") or 0) for x in learned_matches), default=0)
                        current_count = len(current_behaviours)
                        for lm in learned_matches:
                            lm["stage_label"] = (
                                "EARLY_DATA_PATTERN" if current_count <= 1 else
                                "PARTIAL_SEQUENCE" if current_count < learned_count else
                                "FULL_SEQUENCE"
                            )
                    combined = list(matches)
                    known = {(int(m.get("event_id")), float(m.get("lookback_minutes") or 0)) for m in combined if m.get("event_id") is not None}
                    for lm in learned_matches:
                        key = (int(lm["event_id"]), float(lm.get("lookback_minutes") or 0))
                        if key not in known:
                            combined.append(lm)
                    combined.sort(key=lambda x: float(x.get("similarity") or 0), reverse=True)
                    step["match_count"] = len(combined)
                    step["learned_match_count"] = len(learned_matches)
                    if combined:
                        seen_matches.extend(combined)
                        match_timeline.append({
                            "snapshot_uid": row.get("snapshot_uid"),
                            "snapshot_timestamp": row.get("market_timestamp"),
                            "pattern_id": result.get("pattern_id"),
                            "behaviour_id": result.get("behaviour_id"),
                            "event_id": combined[0].get("event_id"),
                            "stage_label": combined[0].get("stage_label"),
                            "similarity": combined[0].get("similarity"),
                            "lookback_minutes": combined[0].get("lookback_minutes"),
                            "match_count": len(combined),
                        })
                        # Time-correct capture: the instant this replayed
                        # snapshot's match first crosses threshold is exactly
                        # when a live tick would have alerted. Run the real
                        # decision pipeline right here, once, against
                        # target_engine -- which at this point in the replay
                        # has ingested only this snapshot and everything
                        # before it, in time order, so the result uses
                        # nothing a live tick couldn't have seen at that
                        # moment. Never re-captured on a later snapshot: a
                        # later, stronger match is still a different (later)
                        # instant, and re-running here would let later data
                        # leak into "what Realtime decided" at this one.
                        if (live_decision is None and
                                float(combined[0].get("similarity") or 0) >= float(threshold)):
                            try:
                                live_decision = self.target_engine.evaluate_realtime(
                                    snap.symbol, expiry=snap.expiry, threshold=threshold,
                                    # FIX A: evaluate_realtime's expiry-selection step
                                    # (_live_relevant_expiries) defaults to real
                                    # wall-clock "today". A replayed snapshot's own
                                    # trading date is never that, so without this the
                                    # sandbox always resolves zero relevant expiries,
                                    # every stage silently returns None, and the
                                    # committed alert falls back to
                                    # recommended_side="UNRESOLVED" with no strike/
                                    # Best 3 -- even though the match itself (found via
                                    # target_matcher.match() above, which has no such
                                    # date dependency) was perfectly valid. Passing the
                                    # snapshot's own market_timestamp as the reference
                                    # date makes this time-correct evaluation actually
                                    # see the expiries it just stored.
                                    as_of_date=snap.market_timestamp,
                                )
                            except Exception as exc:
                                _log.warning(
                                    "time-correct Realtime decision failed during blind "
                                    "replay at snapshot_uid=%s: %s -- alert will commit as "
                                    "detection proof only, with no strike/entry/SL/target",
                                    row.get("snapshot_uid"), exc
                                )
                                live_decision = None
            ingestion.append(step.copy())
            return step

        fed = feed_sequential(rows, _process, progress_callback=progress_callback)
        rows = fed["rows"]
        trace = fed["trace"]
        best: Dict[tuple, Dict[str, Any]] = {}
        for m in seen_matches:
            key = (int(m.get("event_id", -1)), float(m.get("lookback_minutes", 0)), str(m.get("stage_label")))
            if key not in best or float(m.get("similarity", 0)) > float(best[key].get("similarity", 0)):
                best[key] = m
        matches = sorted(best.values(), key=lambda x: float(x.get("similarity", 0)), reverse=True)
        stages = {m.get("stage_label") for m in match_timeline}
        alert = self._commit_blind_match_alert(
            matches,
            rows[0].get("instrument") if rows else None,
            rows[0].get("expiry") if rows else None,
            threshold,
            live_decision=live_decision,
        )
        return {
            "snapshots_replayed": len(rows),
            "new_snapshots_stored": sum(1 for x in ingestion if x.get("status") == "stored"),
            "patterns_created": sum(1 for x in ingestion if x.get("pattern_id")),
            "behaviours_created": sum(1 for x in ingestion if x.get("behaviour_id")),
            "matches": matches, "match_timeline": match_timeline, "alert": alert,
            "stages_observed": sorted(stages), "signature_version": CANONICAL_SIGNATURE_VERSION,
            "state_updates": state_updates,
            "observations_generated": observations_generated,
            "matcher_evaluations": total_match_calls,
            "trace": trace,
            "finalization_complete": True,
            "top_event_id": (int(matches[0].get("event_id")) if matches else None),
            "ingestion": ingestion,
            "learning_model_version": MODEL_VERSION,
            "training_library": learning,
            "learning_observations": self.learning_model.observations,
            "learned_match_count": self.learning_model.match_count,
        }

    def replay_event_leave_one_out(self, event_id: int, threshold: float = 0.0,
                                   progress_callback=None) -> Dict[str, Any]:
        """Replay one Event's frozen evidence with that Event removed from the library."""
        self.exclude_event_ids = {int(event_id)}
        try:
            return self.replay_event(event_id, threshold=threshold, progress_callback=progress_callback)
        finally:
            self.exclude_event_ids = set()

    def replay_event(self, event_id: int, threshold: float = 0.0, progress_callback=None,
                      stop_at: str = None) -> Dict[str, Any]:
        """Developer helper: replay one Event's frozen raw evidence blindly.

        The event ID is used only to obtain the fixture; it is never passed to
        the matcher. The returned expected_event_id is evaluator metadata.

        Normal replay (``stop_at=None``) requires no manual configuration: it
        automatically consumes the full frozen window, which is already
        bounded by the Event's own recorded ``move_end``. Pass ``stop_at`` (an
        ISO/canonical timestamp earlier than move_end) to run an optional
        early-stop replay instead -- feeding the matcher only evidence up to
        that custom cutoff, for testing whether the pattern would have been
        recognised before the move actually completed.
        """
        rows = self._event_raw_rows(event_id, stop_at=stop_at)
        result = self._replay_rows(rows, threshold=threshold, progress_callback=progress_callback)
        result["expected_event_id"] = int(event_id)
        result["matched_event"] = any(
            int(m.get("event_id")) == int(event_id) for m in result.get("matches", [])
        )
        result["stop_at"] = stop_at
        return result

    def replay_raw_database(self, raw_db_path: str, threshold: float = 0.0,
                            progress_callback=None) -> Dict[str, Any]:
        """Replay an uploaded raw DB fixture without an expected Event ID.

        The matcher receives the complete historical relationship library and
        discovers candidate events itself. The fixture is therefore blind:
        no event identity from the fixture is supplied to the matcher.
        """
        rows = self._raw_db_rows(raw_db_path)
        return self._replay_rows(rows, threshold=threshold, progress_callback=progress_callback)
