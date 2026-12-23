"""QuantLens forensic relationship/data-pattern engine.

Pipeline (frozen baseline):
    6 persisted raw snapshots -> 1 Data Pattern
    3 consecutive Data Patterns -> 1 Sequential Behaviour

This module never changes raw market evidence. It creates a dedicated
``forensic_relationship.db`` analytical layer with explicit lineage back to
Universal Snap IDs.  It deliberately records observable changes and
relationships; it does not invent a causal "reason".
"""
from __future__ import annotations

import json
import logging
import math
from statistics import mean
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple
from canonical_forensic import (CANONICAL_SIGNATURE_VERSION, build_data_pattern_signature, build_sequential_behaviour_signature)

log = logging.getLogger("forensic_relationship_engine")

FORENSIC_DB = "forensic_relationship"
PATTERN_TABLE = "data_patterns"
CHANGE_TABLE = "change_relationships"
BEHAVIOUR_TABLE = "sequential_behaviours"
BEHAVIOUR_MEMBER_TABLE = "behaviour_members"
BEHAVIOUR_CHAIN_TABLE = "behaviour_chains"
BEHAVIOUR_CHAIN_MEMBER_TABLE = "behaviour_chain_members"


def _num(v):
    if v in (None, "", "-"):
        return None
    try:
        x = float(v)
        return None if not math.isfinite(x) else x
    except Exception:
        return None


def _delta(a, b):
    a, b = _num(a), _num(b)
    return None if a is None or b is None else b - a


def _pct(a, b):
    a, b = _num(a), _num(b)
    if a is None or b is None or abs(a) < 1e-12:
        return None
    return (b - a) / abs(a) * 100.0


def _direction(v, eps=1e-12):
    v = _num(v)
    if v is None or abs(v) <= eps:
        return "FLAT"
    return "UP" if v > 0 else "DOWN"


def _pair_relation(a_delta, b_delta):
    """Generic directional relationship for any two observable series."""
    a, b = _direction(a_delta), _direction(b_delta)
    if a == "FLAT" or b == "FLAT":
        return "FLAT_OR_MISSING"
    return f"{a}_{b}"


def _relation(price_delta, oi_delta):
    """Observed price/OI relationship; intentionally not a trade reason."""
    p, o = _direction(price_delta), _direction(oi_delta)
    if p == "FLAT" or o == "FLAT":
        return "NO_CLEAR_RELATION"
    if p == "UP" and o == "UP":
        return "PRICE_UP_OI_UP"
    if p == "DOWN" and o == "DOWN":
        return "PRICE_DOWN_OI_DOWN"
    if p == "UP" and o == "DOWN":
        return "PRICE_UP_OI_DOWN"
    return "PRICE_DOWN_OI_UP"


def _safe_json(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), sort_keys=True, default=str)


class ForensicRelationshipEngine:
    """Build persistent, lineage-preserving forensic layers from Raw DB."""

    def __init__(self, dbm, raw_engine, snapshots_per_pattern: Optional[int] = None,
                 patterns_per_behaviour: int = 3, fetch_delay_sec: Optional[float] = None):
        self.dbm = dbm
        self.raw = raw_engine
        if fetch_delay_sec is not None:
            delay = float(fetch_delay_sec)
            if delay <= 0:
                raise ValueError("fetch_delay_sec must be positive")
            derived = max(1, int(round(60.0 / delay)))
            if snapshots_per_pattern is not None and int(snapshots_per_pattern) != derived:
                raise ValueError("snapshots_per_pattern conflicts with fetch_delay_sec")
            snapshots_per_pattern = derived
        if snapshots_per_pattern is None:
            # Safe standalone default only; live UI/engine must pass the user-selected delay.
            snapshots_per_pattern = 6
        self.snapshots_per_pattern = int(snapshots_per_pattern)
        self.fetch_delay_sec = 60.0 / self.snapshots_per_pattern
        self.patterns_per_behaviour = int(patterns_per_behaviour)
        if self.snapshots_per_pattern <= 0 or self.patterns_per_behaviour <= 0:
            raise ValueError("pattern grouping sizes must be positive")
        self._ensure_schema()

    def set_fetch_delay_sec(self, fetch_delay_sec: float) -> int:
        """Apply the operator-selected fetch delay and derive snapshots/minute.

        Grouping is configuration-driven; no production path should hardcode six
        snapshots. The value is applied before the next snapshot is processed.
        """
        delay = float(fetch_delay_sec)
        if delay <= 0:
            raise ValueError("fetch_delay_sec must be positive")
        self.fetch_delay_sec = delay
        self.snapshots_per_pattern = max(1, int(round(60.0 / delay)))
        return self.snapshots_per_pattern

    def _ensure_schema(self):
        # Canonical learned Event relationship library. This is the persistent
        # intelligence store consumed by Blind Test and realtime recognition.
        # Event-context keeps a presentation/evidence copy, but this table is
        # the single source of truth for reusable learned relationships.
        self.dbm.create_table(FORENSIC_DB, "learned_event_relationships", columns={
            "learned_relationship_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
            "event_id": "INTEGER NOT NULL",
            "symbol": "TEXT NOT NULL",
            "expiry": "TEXT NOT NULL",
            "lookback_minutes": "REAL NOT NULL",
            "context_start": "TEXT",
            "context_end": "TEXT",
            "behaviour_count": "INTEGER NOT NULL DEFAULT 0",
            "relationship_signature_json": "TEXT NOT NULL",
            "signature_version": "TEXT NOT NULL DEFAULT 'QL-FOR-1.0'",
            "source": "TEXT NOT NULL DEFAULT 'EVENT_SEQUENTIAL_TRAINING'",
            "created_at": "TEXT NOT NULL",
        }, indexes=[
            ("event_id", "lookback_minutes"),
            ("symbol", "expiry", "lookback_minutes"),
        ])
        self.dbm.create_table(FORENSIC_DB, PATTERN_TABLE, columns={
            "pattern_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
            "symbol": "TEXT NOT NULL",
            "expiry": "TEXT NOT NULL",
            "trading_date": "TEXT NOT NULL",
            "pattern_sequence": "INTEGER NOT NULL",
            "start_snapshot_id": "INTEGER NOT NULL",
            "end_snapshot_id": "INTEGER NOT NULL",
            "start_uid": "TEXT NOT NULL",
            "end_uid": "TEXT NOT NULL",
            "start_market_timestamp": "TEXT NOT NULL",
            "end_market_timestamp": "TEXT NOT NULL",
            "snapshot_count": "INTEGER NOT NULL",
            "underlying_start": "REAL",
            "underlying_end": "REAL",
            "underlying_change": "REAL",
            "underlying_pct_change": "REAL",
            "atm_start": "REAL",
            "atm_end": "REAL",
            "atm_change": "REAL",
            "atm_pct_change": "REAL",
            "underlying_direction": "TEXT",
            "pattern_signature": "TEXT",
            "pattern_signature_json": "TEXT",
            "signature_version": "TEXT NOT NULL DEFAULT 'QL-FOR-1.0'",
            "status": "TEXT NOT NULL DEFAULT 'COMPLETE'",
            "created_at": "TEXT NOT NULL",
        }, indexes=[
            ("symbol", "expiry", "trading_date", "pattern_sequence"),
            ("end_snapshot_id",),
        ])
        self.dbm.create_table(FORENSIC_DB, CHANGE_TABLE, columns={
            "change_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
            "pattern_id": "INTEGER NOT NULL",
            "strike": "REAL",
            "atm_offset": "INTEGER NOT NULL",
            "start_strike": "REAL",
            "end_strike": "REAL",
            "ce_ltp_start": "REAL", "ce_ltp_end": "REAL", "ce_ltp_change": "REAL", "ce_ltp_pct": "REAL",
            "ce_oi_start": "REAL", "ce_oi_end": "REAL", "ce_oi_change": "REAL", "ce_oi_pct": "REAL",
            "ce_volume_start": "REAL", "ce_volume_end": "REAL", "ce_volume_change": "REAL", "ce_volume_pct": "REAL",
            "ce_iv_start": "REAL", "ce_iv_end": "REAL", "ce_iv_change": "REAL", "ce_iv_pct": "REAL",
            "ce_bid_start": "REAL", "ce_bid_end": "REAL", "ce_bid_change": "REAL", "ce_bid_pct": "REAL",
            "ce_ask_start": "REAL", "ce_ask_end": "REAL", "ce_ask_change": "REAL", "ce_ask_pct": "REAL",
            "pe_ltp_start": "REAL", "pe_ltp_end": "REAL", "pe_ltp_change": "REAL", "pe_ltp_pct": "REAL",
            "pe_oi_start": "REAL", "pe_oi_end": "REAL", "pe_oi_change": "REAL", "pe_oi_pct": "REAL",
            "pe_volume_start": "REAL", "pe_volume_end": "REAL", "pe_volume_change": "REAL", "pe_volume_pct": "REAL",
            "pe_iv_start": "REAL", "pe_iv_end": "REAL", "pe_iv_change": "REAL", "pe_iv_pct": "REAL",
            "pe_bid_start": "REAL", "pe_bid_end": "REAL", "pe_bid_change": "REAL", "pe_bid_pct": "REAL",
            "pe_ask_start": "REAL", "pe_ask_end": "REAL", "pe_ask_change": "REAL", "pe_ask_pct": "REAL",
            "ce_price_oi_relation": "TEXT",
            "pe_price_oi_relation": "TEXT",
            "ce_bid_ask_relationship": "TEXT",
            "pe_bid_ask_relationship": "TEXT",
            "ce_pe_price_relationship": "TEXT",
            "ce_pe_oi_relationship": "TEXT",
            "ce_pe_iv_relationship": "TEXT",
        }, indexes=[("pattern_id", "strike")])
        conn = self.dbm.open_database(FORENSIC_DB)
        for side in ("ce", "pe"):
            for metric in ("ltp", "oi", "volume", "iv", "bid", "ask"):
                for suffix, typ in (("_path", "TEXT"), ("_transitions", "INTEGER")):
                    col = f"{side}_{metric}{suffix}"
                    try:
                        conn.execute(f'ALTER TABLE "{CHANGE_TABLE}" ADD COLUMN "{col}" {typ}')
                    except Exception:
                        pass
        for side in ("ce", "pe"):
            for metric in ("ltp", "oi", "volume", "iv", "bid", "ask"):
                col = f"{side}_{metric}_relative_path"
                try:
                    conn.execute(f'ALTER TABLE "{CHANGE_TABLE}" ADD COLUMN "{col}" TEXT')
                except Exception:
                    pass
        # Additive migrations for the relative/ATM forensic schema. Raw data
        # remains untouched; these columns are analytical only.
        extra_columns = {
            "atm_offset": "INTEGER NOT NULL DEFAULT 0",
            "start_strike": "REAL", "end_strike": "REAL",
            "ce_volume_pct": "REAL", "ce_iv_pct": "REAL",
            "ce_bid_pct": "REAL", "ce_ask_pct": "REAL",
            "pe_volume_pct": "REAL", "pe_iv_pct": "REAL",
            "pe_bid_pct": "REAL", "pe_ask_pct": "REAL",
            **{f"ce_pe_{m}_relative_ratio": "REAL" for m in ("ltp", "oi", "volume", "iv")},
        }
        for col, typ in extra_columns.items():
            try:
                conn.execute(f'ALTER TABLE "{CHANGE_TABLE}" ADD COLUMN "{col}" {typ}')
            except Exception:
                pass
        for col, typ in {
            "underlying_pct_change": "REAL", "atm_start": "REAL", "atm_end": "REAL",
            "atm_change": "REAL", "atm_pct_change": "REAL", "pattern_signature_json": "TEXT",
        }.items():
            try:
                conn.execute(f'ALTER TABLE "{PATTERN_TABLE}" ADD COLUMN "{col}" {typ}')
            except Exception:
                pass
        conn.commit()
        self.dbm.create_table(FORENSIC_DB, BEHAVIOUR_TABLE, columns={
            "behaviour_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
            "symbol": "TEXT NOT NULL", "expiry": "TEXT NOT NULL", "trading_date": "TEXT NOT NULL",
            "behaviour_sequence": "INTEGER NOT NULL",
            "pattern_start": "INTEGER NOT NULL", "pattern_middle": "INTEGER NOT NULL", "pattern_end": "INTEGER NOT NULL",
            "start_timestamp": "TEXT NOT NULL", "end_timestamp": "TEXT NOT NULL",
            "behaviour_signature": "TEXT NOT NULL",
            "behaviour_signature_json": "TEXT",
            "signature_version": "TEXT NOT NULL DEFAULT 'QL-FOR-1.0'",
            "transition_signature_json": "TEXT",
            "pattern_count": "INTEGER NOT NULL DEFAULT 3",
            "created_at": "TEXT NOT NULL",
        }, indexes=[("symbol", "expiry", "trading_date", "behaviour_sequence")])
        self.dbm.create_table(FORENSIC_DB, BEHAVIOUR_MEMBER_TABLE, columns={
            "id": "INTEGER PRIMARY KEY AUTOINCREMENT",
            "behaviour_id": "INTEGER NOT NULL",
            "position": "INTEGER NOT NULL",
            "pattern_id": "INTEGER NOT NULL",
        }, indexes=[("behaviour_id", "position")])
        for table in (PATTERN_TABLE, BEHAVIOUR_TABLE):
            try:
                conn = self.dbm.open_database(FORENSIC_DB)
                conn.execute(f'ALTER TABLE "{table}" ADD COLUMN "signature_version" TEXT')
                conn.execute(f'UPDATE "{table}" SET "signature_version"=? WHERE "signature_version" IS NULL', (CANONICAL_SIGNATURE_VERSION,))
                conn.commit()
            except Exception:
                pass
        conn = self.dbm.open_database(FORENSIC_DB)
        # Additive migration for mathematical sequential-behaviour signatures.
        for col, typ in {
            "behaviour_signature_json": "TEXT",
            "signature_version": "TEXT NOT NULL DEFAULT 'QL-FOR-1.0'",
            "transition_signature_json": "TEXT",
            "pattern_count": "INTEGER NOT NULL DEFAULT 3",
        }.items():
            try:
                conn.execute(f'ALTER TABLE "{BEHAVIOUR_TABLE}" ADD COLUMN "{col}" {typ}')
            except Exception:
                pass
        conn.execute('CREATE UNIQUE INDEX IF NOT EXISTS "uq_pattern_series" ON "data_patterns" ("symbol","expiry","trading_date","pattern_sequence")')
        conn.execute('CREATE UNIQUE INDEX IF NOT EXISTS "uq_behaviour_series" ON "sequential_behaviours" ("symbol","expiry","trading_date","behaviour_sequence")')
        # PERF: the live matcher asks for "latest pattern for symbol/expiry" (ORDER BY
        # end_market_timestamp DESC LIMIT 1) every tick; without these it scans and sorts
        # the whole day's pattern rows (large JSON) each time.
        conn.execute('CREATE INDEX IF NOT EXISTS "idx_patterns_sym_exp_end" ON "data_patterns" ("symbol","expiry","end_market_timestamp")')
        conn.execute('CREATE INDEX IF NOT EXISTS "idx_patterns_sym_end" ON "data_patterns" ("symbol","end_market_timestamp")')
        self.dbm.create_table(FORENSIC_DB, BEHAVIOUR_CHAIN_TABLE, columns={
            "chain_id": "INTEGER PRIMARY KEY AUTOINCREMENT",
            "symbol": "TEXT NOT NULL", "expiry": "TEXT NOT NULL", "trading_date": "TEXT NOT NULL",
            "chain_sequence": "INTEGER NOT NULL",
            "start_behaviour_id": "INTEGER NOT NULL", "end_behaviour_id": "INTEGER NOT NULL",
            "start_timestamp": "TEXT NOT NULL", "end_timestamp": "TEXT NOT NULL",
            "behaviour_count": "INTEGER NOT NULL",
            "chain_signature_json": "TEXT NOT NULL",
            "created_at": "TEXT NOT NULL"
        }, indexes=[("symbol","expiry","trading_date","chain_sequence"), ("start_timestamp","end_timestamp")])
        self.dbm.create_table(FORENSIC_DB, BEHAVIOUR_CHAIN_MEMBER_TABLE, columns={
            "id": "INTEGER PRIMARY KEY AUTOINCREMENT",
            "chain_id": "INTEGER NOT NULL", "position": "INTEGER NOT NULL", "behaviour_id": "INTEGER NOT NULL"
        }, indexes=[("chain_id","position"), ("behaviour_id",)])
        conn.commit()

    def _headers_for_series(self, symbol, expiry, trading_date):
        # Raw DB is intentionally queried through its public API.
        rows = self.dbm.get_records(
            self.raw.ensure_schema(symbol), "snapshots",
            where={"symbol": str(symbol).upper(), "expiry": str(expiry), "trading_date": str(trading_date)},
            order_by="market_timestamp_sort", ascending=True,
        )
        return rows

    def _strikes(self, symbol, snapshot_id):
        return self.raw.get_strikes_for_snapshot(symbol, int(snapshot_id))

    @staticmethod
    def _strike_map(rows):
        return {float(r["strike"]): r for r in rows if _num(r.get("strike")) is not None}

    @staticmethod
    def _atm_and_offsets(rows, underlying):
        """Return ATM and an ATM-relative strike map for one snapshot.

        ATM is the anchor. Strike identity inside the forensic layer is the
        integer offset from the ATM row on the actual strike grid, not the
        absolute strike number. The absolute strike is retained only as
        lineage/evidence (start_strike/end_strike).
        """
        clean = sorted([r for r in rows if _num(r.get("strike")) is not None], key=lambda r: float(r["strike"]))
        u = _num(underlying)
        if not clean or u is None:
            return None, {}
        atm_idx = min(range(len(clean)), key=lambda i: abs(float(clean[i]["strike"]) - u))
        atm = float(clean[atm_idx]["strike"])
        return atm, {i - atm_idx: r for i, r in enumerate(clean)}

    def _build_change_rows(self, snapshot_rows, headers):
        """Build one analytical change/relationship table from all six snapshots.

        Every comparison is made at the same ATM-relative strike offset. The
        first/last values are retained for auditability, while percentage and
        normalized relationships are the pattern-facing quantities.
        """
        maps = []
        atms = []
        for rows, header in zip(snapshot_rows, headers):
            atm, rel = self._atm_and_offsets(rows, header.get("underlying_value"))
            atms.append(atm)
            maps.append(rel)
        offsets = sorted(set().union(*(set(m) for m in maps)))
        metrics = ("ltp", "oi", "volume", "iv", "bid", "ask")
        out_rows = []
        for offset in offsets:
            first = maps[0].get(offset, {})
            last = maps[-1].get(offset, {})
            out = {
                "atm_offset": int(offset),
                "start_strike": _num(first.get("strike")),
                "end_strike": _num(last.get("strike")),
                # legacy strike field is retained as a representative end
                # strike for compatibility; pattern logic uses atm_offset.
                "strike": _num(last.get("strike")) or _num(first.get("strike")),
            }
            for side in ("ce", "pe"):
                for metric in metrics:
                    k = f"{side}_{metric}"
                    x, y = _num(first.get(k)), _num(last.get(k))
                    out[f"{k}_start"], out[f"{k}_end"] = x, y
                    out[f"{k}_change"] = _delta(x, y)
                    out[f"{k}_pct"] = _pct(x, y)
                # Six-snapshot mathematical path: U/D/F for every adjacent
                # observation, plus count of real transitions.
                for metric in ("ltp", "oi", "volume", "iv", "bid", "ask"):
                    values = [_num(m.get(offset, {}).get(f"{side}_{metric}")) for m in maps]
                    steps = [_delta(values[i], values[i + 1]) for i in range(len(values) - 1)]
                    out[f"{side}_{metric}_path"] = "".join(_direction(x)[0] for x in steps)
                    out[f"{side}_{metric}_transitions"] = sum(1 for x in steps if x is not None and abs(x) > 1e-12)
                    # Relative path magnitude, normalized to the first valid
                    # value, keeps the signature scale-independent.
                    base = next((v for v in values if v is not None and abs(v) > 1e-12), None)
                    out[f"{side}_{metric}_relative_path"] = _safe_json([
                        None if d is None or base is None else round(d / abs(base), 10) for d in steps
                    ])
            out["ce_price_oi_relation"] = _relation(out["ce_ltp_change"], out["ce_oi_change"])
            out["pe_price_oi_relation"] = _relation(out["pe_ltp_change"], out["pe_oi_change"])
            out["ce_bid_ask_relationship"] = _pair_relation(out["ce_bid_change"], out["ce_ask_change"])
            out["pe_bid_ask_relationship"] = _pair_relation(out["pe_bid_change"], out["pe_ask_change"])
            out["ce_pe_price_relationship"] = _direction(_delta(out["ce_ltp_change"], out["pe_ltp_change"]))
            out["ce_pe_oi_relationship"] = _direction(_delta(out["ce_oi_change"], out["pe_oi_change"]))
            out["ce_pe_iv_relationship"] = _direction(_delta(out["ce_iv_change"], out["pe_iv_change"]))
            # Relative CE/PE change ratios; no absolute strike is involved.
            for metric in ("ltp", "oi", "volume", "iv"):
                c, p = _num(out.get(f"ce_{metric}_pct")), _num(out.get(f"pe_{metric}_pct"))
                out[f"ce_pe_{metric}_relative_ratio"] = None if c is None or p is None or abs(p) < 1e-12 else c / p
            out_rows.append(out)
        return out_rows, atms

    def _pattern_signature(self, header_start, header_end, changes, atms):
        return build_data_pattern_signature(header_start, header_end, changes, atms)

    def build_pattern(self, headers: Sequence[Dict[str, Any]]) -> Optional[int]:
        if len(headers) != self.snapshots_per_pattern:
            return None
        headers = sorted(headers, key=lambda r: str(r.get("market_timestamp_sort") or r.get("market_timestamp")))
        first, last = headers[0], headers[-1]
        symbol, expiry, date = first["symbol"], first["expiry"], first["trading_date"]
        if any((h["symbol"], h["expiry"], h["trading_date"]) != (symbol, expiry, date) for h in headers):
            return None
        sequences = [int(h.get("snapshot_sequence") or 0) for h in headers]
        if any(x <= 0 for x in sequences) or sequences != list(range(sequences[0], sequences[0] + self.snapshots_per_pattern)):
            return None
        seq = sequences[0]
        if seq % self.snapshots_per_pattern != 1:
            return None
        pattern_sequence = (seq - 1) // self.snapshots_per_pattern + 1
        existing = self.dbm.get_record(FORENSIC_DB, PATTERN_TABLE, where={
            "symbol": symbol, "expiry": expiry, "trading_date": date, "pattern_sequence": pattern_sequence
        })
        if existing:
            return int(existing["pattern_id"])
        all_rows = [self._strikes(symbol, h["snapshot_id"]) for h in headers]
        changes, atms = self._build_change_rows(all_rows, headers)
        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        uid_start = first.get("snapshot_uid") or ""
        uid_end = last.get("snapshot_uid") or ""
        signature, signature_obj = self._pattern_signature(first, last, changes, atms)
        row = {
            "symbol": symbol, "expiry": expiry, "trading_date": date,
            "pattern_sequence": pattern_sequence,
            "start_snapshot_id": first["snapshot_id"], "end_snapshot_id": last["snapshot_id"],
            "start_uid": uid_start, "end_uid": uid_end,
            "start_market_timestamp": first["market_timestamp"], "end_market_timestamp": last["market_timestamp"],
            "snapshot_count": len(headers),
            "underlying_start": _num(first.get("underlying_value")), "underlying_end": _num(last.get("underlying_value")),
            "underlying_change": _delta(first.get("underlying_value"), last.get("underlying_value")),
            "underlying_pct_change": _pct(first.get("underlying_value"), last.get("underlying_value")),
            "atm_start": atms[0] if atms else None,
            "atm_end": atms[-1] if atms else None,
            "atm_change": _delta(atms[0], atms[-1]) if atms else None,
            "atm_pct_change": _pct(atms[0], atms[-1]) if atms else None,
            "underlying_direction": _direction(_delta(first.get("underlying_value"), last.get("underlying_value"))),
            "pattern_signature": signature,
            "pattern_signature_json": _safe_json(signature_obj), "signature_version": CANONICAL_SIGNATURE_VERSION, "status": "COMPLETE", "created_at": now,
        }
        conn = self.dbm.open_database(FORENSIC_DB)
        try:
            cur = conn.execute(
                'INSERT INTO "data_patterns" (' + ','.join(f'"{k}"' for k in row) + ') VALUES (' + ','.join('?' for _ in row) + ')',
                tuple(row.values()),
            )
            pid = cur.lastrowid
            for cr in changes:
                cr["pattern_id"] = pid
                cols = list(cr.keys())
                sql = (
                    'INSERT INTO "change_relationships" (' +
                    ','.join(f'"{k}"' for k in cols) +
                    ') VALUES (' + ','.join('?' for _ in cols) + ')'
                )
                conn.execute(sql, [cr[k] for k in cols])
            conn.commit()
            return int(pid)
        except Exception:
            conn.rollback()
            raise

    def _pattern_headers(self, symbol, expiry, date, pattern_sequence):
        rows = self.dbm.get_records(FORENSIC_DB, PATTERN_TABLE,
            where={"symbol": symbol, "expiry": expiry, "trading_date": date, "pattern_sequence": pattern_sequence},
            limit=1)
        return rows[0] if rows else None

    def _build_behaviour_group(self, group, bseq):
        """Persist one three-Data-Pattern mathematical behaviour sequence."""
        symbol, expiry, trading_date = group[0]["symbol"], group[0]["expiry"], group[0]["trading_date"]
        expected = list(range(int(group[0]["pattern_sequence"]), int(group[0]["pattern_sequence"]) + self.patterns_per_behaviour))
        if len(group) != self.patterns_per_behaviour or [int(x["pattern_sequence"]) for x in group] != expected:
            return None
        existing = self.dbm.get_record(FORENSIC_DB, BEHAVIOUR_TABLE, where={
            "symbol": symbol, "expiry": expiry, "trading_date": trading_date, "behaviour_sequence": bseq
        })
        if existing:
            return int(existing["behaviour_id"])

        # Canonical transition signature: the same pure builder is used by
        # historical event creation and realtime forensic matching.
        sigs = []
        for p in group:
            try:
                obj = json.loads(p.get("pattern_signature_json") or p.get("pattern_signature") or "{}")
            except Exception:
                obj = {}
            sigs.append(obj if isinstance(obj, dict) else {})
        signature, behaviour_json, transitions = build_sequential_behaviour_signature(
            sigs, [p["pattern_id"] for p in group]
        )
        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        row = {
            "symbol": symbol, "expiry": expiry, "trading_date": trading_date,
            "behaviour_sequence": bseq,
            "pattern_start": group[0]["pattern_id"], "pattern_middle": group[1]["pattern_id"], "pattern_end": group[2]["pattern_id"],
            "start_timestamp": group[0]["start_market_timestamp"], "end_timestamp": group[-1]["end_market_timestamp"],
            "behaviour_signature": signature,
            "behaviour_signature_json": _safe_json(behaviour_json),
            "signature_version": CANONICAL_SIGNATURE_VERSION,
            "transition_signature_json": _safe_json(transitions),
            "pattern_count": self.patterns_per_behaviour,
            "created_at": now,
        }
        conn = self.dbm.open_database(FORENSIC_DB)
        cols = list(row.keys())
        try:
            cur = conn.execute('INSERT INTO "sequential_behaviours" (' + ','.join(f'"{k}"' for k in cols) + ') VALUES (' + ','.join('?' for _ in cols) + ')', tuple(row.values()))
            bid = cur.lastrowid
            for pos, p in enumerate(group, 1):
                conn.execute('INSERT INTO "behaviour_members" (behaviour_id,position,pattern_id) VALUES (?,?,?)', (bid, pos, p["pattern_id"]))
            conn.commit()
            return int(bid)
        except Exception:
            conn.rollback()
            raise

    def build_behaviour_if_ready(self, symbol, expiry, trading_date) -> Optional[int]:
        patterns = self.dbm.get_records(FORENSIC_DB, PATTERN_TABLE,
            where={"symbol": symbol, "expiry": expiry, "trading_date": trading_date},
            order_by="pattern_sequence", ascending=True)
        n = self.patterns_per_behaviour
        if len(patterns) < n or len(patterns) % n:
            return None
        group = patterns[-n:]
        expected = list(range(int(group[0]["pattern_sequence"]), int(group[0]["pattern_sequence"]) + n))
        if [int(x["pattern_sequence"]) for x in group] != expected:
            return None
        bseq = (expected[0] - 1) // n + 1
        return self._build_behaviour_group(group, bseq)

    def process_snapshot(self, snapshot_id: int) -> Dict[str, Any]:
        """After a raw snapshot is stored, build the next complete layers if ready."""
        h = self.raw.get_snapshot_by_id(snapshot_id)
        if not h:
            return {"status": "not_found"}
        headers = self._headers_for_series(h["symbol"], h["expiry"], h["trading_date"])
        # Process complete, non-overlapping six-snapshot blocks ending at the
        # current sequence. This is deliberately based on persisted sequence,
        # not fetch completion order.
        seq = int(h.get("snapshot_sequence") or 0)
        if seq < self.snapshots_per_pattern or seq % self.snapshots_per_pattern != 0:
            return {"status": "waiting", "snapshot_sequence": seq}
        expected = list(range(seq - self.snapshots_per_pattern + 1, seq + 1))
        by_seq = {int(x.get("snapshot_sequence") or 0): x for x in headers}
        if any(n not in by_seq for n in expected):
            return {"status": "waiting", "snapshot_sequence": seq}
        block = [by_seq[n] for n in expected]
        pid = self.build_pattern(block)
        bid = self.build_behaviour_if_ready(h["symbol"], h["expiry"], h["trading_date"])
        return {"status": "pattern_created" if pid else "waiting", "pattern_id": pid, "behaviour_id": bid,
                "snapshot_sequence": seq}

    def backfill_ready_patterns(self, symbol: Optional[str] = None) -> Dict[str, int]:
        """Build all currently complete, non-overlapping forensic blocks.

        This is an explicit rebuild/backfill operation for historical Raw DB
        data. Live ingestion uses ``process_snapshot`` incrementally; this is
        the counterpart used to decode raw snapshots that were stored without
        going through that incremental path -- e.g. Event Creation's frozen
        historical window, or any raw data that accumulated before live
        decoding was wired up.

        ``symbol`` optionally scopes the scan to a single instrument (case-
        insensitive) so a single Event Creation call doesn't rescan the
        entire raw database. Omitted/None preserves the original whole-
        database behaviour.
        """
        headers = self.dbm.get_records(
            self.raw.ensure_schema(""), "snapshots",
            order_by="market_timestamp_sort", ascending=True,
        )
        if symbol:
            wanted = str(symbol).strip().upper()
            headers = [h for h in headers if str(h.get("symbol") or "").strip().upper() == wanted]
        groups = {}
        for h in headers:
            key = (h.get("symbol"), h.get("expiry"), h.get("trading_date"))
            groups.setdefault(key, []).append(h)
        patterns = behaviours = 0
        for (symbol, expiry, trading_date), rows in groups.items():
            rows = sorted(rows, key=lambda r: int(r.get("snapshot_sequence") or 0))
            run = []
            prev_seq = None
            for row in rows:
                current_seq = int(row.get("snapshot_sequence") or 0)
                if prev_seq is None or current_seq == prev_seq + 1:
                    run.append(row)
                else:
                    run = [row]
                prev_seq = current_seq
                if len(run) == self.snapshots_per_pattern:
                    pid = self.build_pattern(run)
                    if pid:
                        patterns += 1
                    run = []
                    prev_seq = None
            # Create every complete sequential group through the same helper
            # used by live processing. This guarantees replay parity.
            p_rows = self.list_patterns(symbol, expiry, trading_date)
            usable_p = len(p_rows) - (len(p_rows) % self.patterns_per_behaviour)
            for end_idx in range(self.patterns_per_behaviour, usable_p + 1, self.patterns_per_behaviour):
                group = p_rows[end_idx - self.patterns_per_behaviour:end_idx]
                expected = list(range(int(group[0]["pattern_sequence"]), int(group[0]["pattern_sequence"]) + self.patterns_per_behaviour))
                if [int(x["pattern_sequence"]) for x in group] != expected:
                    continue
                bseq = (expected[0] - 1) // self.patterns_per_behaviour + 1
                before = self.dbm.get_record(FORENSIC_DB, BEHAVIOUR_TABLE, where={
                    "symbol": symbol, "expiry": expiry, "trading_date": trading_date, "behaviour_sequence": bseq})
                bid = self._build_behaviour_group(group, bseq)
                if bid and not before:
                    behaviours += 1
        return {"patterns_created": patterns, "behaviours_created": behaviours}

    def build_behaviour_chain(self, symbol, expiry, trading_date, *, start_timestamp=None, end_timestamp=None, chain_sequence=None):
        """Build one chronological chain of complete Sequential Behaviours.

        Boundary behaviours are excluded unless fully contained in the requested
        interval. This prevents an event lookback from silently borrowing a
        partial behaviour from outside its own forensic window.
        """
        where={"symbol":str(symbol).upper(),"expiry":str(expiry),"trading_date":str(trading_date)}
        behaviours=self.dbm.get_records(FORENSIC_DB, BEHAVIOUR_TABLE, where=where, order_by="behaviour_sequence", ascending=True)
        if start_timestamp:
            behaviours=[b for b in behaviours if str(b.get("start_timestamp") or "") >= str(start_timestamp)]
        if end_timestamp:
            behaviours=[b for b in behaviours if str(b.get("end_timestamp") or "") <= str(end_timestamp)]
        if not behaviours:
            return None
        if chain_sequence is None:
            # deterministic chain sequence: first behaviour sequence in the chain
            chain_sequence=int(behaviours[0]["behaviour_sequence"])
        existing=self.dbm.get_record(FORENSIC_DB, BEHAVIOUR_CHAIN_TABLE, where={
            "symbol":str(symbol).upper(),"expiry":str(expiry),"trading_date":str(trading_date),"chain_sequence":int(chain_sequence)
        })
        if existing:
            return int(existing["chain_id"])
        # Require contiguous behaviour sequence numbers.
        seqs=[int(b["behaviour_sequence"]) for b in behaviours]
        if any(b != a+1 for a,b in zip(seqs,seqs[1:])):
            return None
        signatures=[]
        for b in behaviours:
            try: obj=json.loads(b.get("behaviour_signature_json") or "{}")
            except Exception: obj={}
            signatures.append({"behaviour_id":int(b["behaviour_id"]),"sequence":int(b["behaviour_sequence"]),"signature":obj})
        chain={"behaviours":signatures,"behaviour_count":len(signatures),"relative_only":True}
        now=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        row={"symbol":str(symbol).upper(),"expiry":str(expiry),"trading_date":str(trading_date),
             "chain_sequence":int(chain_sequence),"start_behaviour_id":int(behaviours[0]["behaviour_id"]),
             "end_behaviour_id":int(behaviours[-1]["behaviour_id"]),"start_timestamp":behaviours[0]["start_timestamp"],
             "end_timestamp":behaviours[-1]["end_timestamp"],"behaviour_count":len(behaviours),
             "chain_signature_json":_safe_json(chain),"created_at":now}
        conn=self.dbm.open_database(FORENSIC_DB)
        try:
            cur=conn.execute('INSERT INTO "behaviour_chains" ('+','.join(f'"{k}"' for k in row)+') VALUES ('+','.join('?' for _ in row)+')',tuple(row.values()))
            cid=int(cur.lastrowid)
            for pos,b in enumerate(behaviours,1):
                conn.execute('INSERT INTO "behaviour_chain_members" (chain_id,position,behaviour_id) VALUES (?,?,?)',(cid,pos,int(b["behaviour_id"])))
            conn.commit(); return cid
        except Exception:
            conn.rollback(); raise

    def list_behaviour_chains(self, symbol, expiry, trading_date=None):
        where={"symbol":str(symbol).upper(),"expiry":str(expiry)}
        if trading_date: where["trading_date"]=str(trading_date)
        return self.dbm.get_records(FORENSIC_DB, BEHAVIOUR_CHAIN_TABLE, where=where, order_by="chain_sequence", ascending=True)

    def list_patterns(self, symbol, expiry, trading_date=None):
        where = {"symbol": str(symbol).upper(), "expiry": str(expiry)}
        if trading_date:
            where["trading_date"] = str(trading_date)
        return self.dbm.get_records(FORENSIC_DB, PATTERN_TABLE, where=where, order_by="pattern_sequence", ascending=True)

    def get_pattern_changes(self, pattern_id):
        return self.dbm.get_records(FORENSIC_DB, CHANGE_TABLE, where={"pattern_id": int(pattern_id)}, order_by="strike", ascending=True)
