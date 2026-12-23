#!/usr/bin/env python3
"""
Raw Database Engine (Module 2, Stage 2.1 -- Raw Database Architecture)
========================================================================

Implements ONLY M2.1 -- the raw-database architecture M3 (Feature Engine)
and later M2 stages will depend on. No feature calculation, no alerting,
no probability/decision logic lives here -- this module's only job is to
durably store exactly what M1 (nse_client.py + parser.py) received.

    M1 -- Fetch Management
        v
    RawSnapshot (models/raw_snapshot.py)
        v
    RawDatabaseEngine (this module)
        v
    Permanent unified raw history (Database/market_raw.db)
        v
    M3 -- Feature Engine (future, not built here)

Architecture
------------
- One application-wide SQLite database -- ``Database/market_raw.db`` --
  auto-created on first use. Symbol/instrument is a column and index, not a
  database-file boundary. This reuses the exact convention already
  referenced (but not yet implemented) elsewhere in this codebase --
  see the "NIFTY.db / ADANIENT.db raw-snapshot databases" comment next
  to ALERT_HISTORY_DB in ui/option_chain_page.py, and
  archive/old_database/legacy_db_recording.py's ``<symbol>.db`` per-fetch
  recorder -- rather than introducing the nested
  ``database/<SYMBOL>/raw.db`` folder layout some earlier planning notes
  sketched. Same ``Database/`` root Alert History (MODIFICATION 10C)
  already uses, via the SAME shared ``database_manager.DatabaseManager``
  instance -- one generic connection registry for every database this
  application opens, not a parallel one for raw data.
- Table/DB creation is entirely automatic and idempotent
  (``ensure_schema``): symbol in -> normalized -> database opened or
  created -> tables/indexes created if missing -> ready. Nothing here
  ever drops a table or deletes a database; every DDL statement is
  ``IF NOT EXISTS``.
- Two tables per scrip database:
    snapshots     -- one row per raw market observation (header):
                      symbol, expiry, trading_date, market_timestamp
                      (NSE timestamp, canonicalized to full
                      "YYYY-MM-DD HH:MM:SS" form),
                      market_timestamp_sort (a derived, normalized
                      "YYYY-MM-DD HH:MM:SS" form used ONLY for correct
                      chronological ordering/range queries across
                      trading days -- see models.raw_snapshot
                      .derive_market_timestamp_sort), fetch_timestamp,
                      underlying_value, schema_version, the ORIGINAL
                      raw NSE JSON response, created_at.
    raw_strikes   -- one row per strike within a snapshot (CE/PE fields),
                      foreign-keyed to snapshots.snapshot_id.
  This is a practical, not fully star-normalized, design: cheap to write
  at fetch-tick frequency, and the historical-time-series queries M2.1
  is meant to support (all snapshots for a symbol+expiry within a time
  window; the full chain history around a move) are both a straight
  indexed WHERE clause against `snapshots`, then a `snapshot_id` join
  into `raw_strikes` -- see get_snapshots_for_date /
  get_strikes_for_snapshot below.
- Indexes on `snapshots`: (symbol, trading_date) for date-scoped
  retrieval; a UNIQUE index on (symbol, expiry, market_timestamp) for
  the identity rule below; and one on market_timestamp_sort for
  chronological ordering/range queries. No plain, non-unique duplicate
  of the (symbol, expiry, market_timestamp) UNIQUE index is kept -- it
  would only serve the exact same lookups the UNIQUE index already
  does. Indexes on `raw_strikes`: only the composite
  (snapshot_id, strike) -- a standalone index on snapshot_id alone
  would be redundant, since snapshot_id is already that composite
  index's leftmost column.
- Snapshot identity / duplicate rule: see models.raw_snapshot.RawSnapshot
  docstring. Enforced twice -- an explicit existence check before insert
  (the normal path) AND a UNIQUE index on (symbol, expiry,
  market_timestamp) -- the canonical full NSE timestamp, never
  market_timestamp_sort -- as a defense-in-depth backstop against a
  race between two near-simultaneous fetches.
- Schema versioning: SQLite's own ``PRAGMA user_version`` -- a single
  integer stamped on the database file itself, no separate version
  table needed for this stage. Only ever raised, never lowered, so an
  older build of this engine can never silently downgrade a database a
  newer build has already migrated. v2 added market_timestamp_sort (+
  backfilled it on any v1 database via `_migrate_market_timestamp_sort`)
  and dropped the two redundant indexes above.
- Transaction safety: a snapshot header row and its strike rows are
  written as one logical unit. If the strike-rows write fails after the
  header row already committed, the header row is deleted again
  (compensating rollback) so no partial/orphan snapshot is ever left
  behind -- see store_snapshot().
- Every actual SQLite statement in this file goes through the existing,
  generic ``database_manager.DatabaseManager`` -- this module never
  opens a ``sqlite3`` connection directly, with one narrow exception
  (the UNIQUE/market_timestamp_sort index creation, the redundant-index
  cleanup, the market_timestamp_sort migration, and the PRAGMA
  user_version statements in ensure_schema, none of which
  DatabaseManager's plain column-spec ``create_table()`` API can
  express) run against a DatabaseManager-opened connection, the same
  pattern this codebase's Alert History feature already uses for its
  own one-off column migration.
"""

from __future__ import annotations

import csv
import logging
import os
import re
import sqlite3
import hashlib
import json
from pathlib import Path
import threading
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional

from data_quality import validate_option_inputs
from greeks import black_scholes_greeks

from database_manager import DatabaseManager, DatabaseManagerError
from models.raw_snapshot import NSE_TIMESTAMP_FORMATS, derive_market_timestamp_sort, normalize_market_timestamp, normalize_expiry

logger = logging.getLogger("raw_database_engine")
logger.addHandler(logging.NullHandler())

__all__ = ["RawDatabaseEngine", "RawDatabaseEngineError", "RAW_DB_SCHEMA_VERSION"]

# --------------------------------------------------------------------------
# Schema
# --------------------------------------------------------------------------
# v1 -- original M2.1 schema.
# v2 -- added `snapshots.market_timestamp_sort` (a derived, normalized
#       "YYYY-MM-DD HH:MM:SS" form of market_timestamp used for correct
#       cross-date chronological ordering/range queries -- NSE's own
#       "%d-%b-%Y ..." display string does not sort correctly as plain
#       text across different months); dropped the non-unique
#       (symbol, expiry, market_timestamp) index on `snapshots` (made
#       redundant by the UNIQUE index already enforcing that identity),
#       and the standalone (snapshot_id) index on `raw_strikes` (made
#       redundant by the composite (snapshot_id, strike) index, whose
#       leftmost column already serves the same queries). Only ever
#       raised, never lowered -- see ensure_schema().
RAW_DB_SCHEMA_VERSION = 11

SNAPSHOTS_TABLE = "snapshots"
STRIKES_TABLE = "raw_strikes"

RAW_DB_NAME = "market_raw"

def _sqlite_readonly_connect(source, timeout=15):
    """Open SQLite read-only with a Windows-safe URI."""
    source = Path(source).expanduser().resolve()
    if os.name == "nt":
        uri = source.as_uri() + "?mode=ro"
    else:
        uri = f"file:{source.as_posix()}?mode=ro"
    return sqlite3.connect(uri, uri=True, timeout=timeout)

SNAPSHOTS_COLUMNS = {
    "snapshot_id":          "INTEGER PRIMARY KEY AUTOINCREMENT",
    "snapshot_uid":         "TEXT",
    "snapshot_sequence":    "INTEGER",
    "symbol":               "TEXT NOT NULL",
    "expiry":               "TEXT NOT NULL",
    "mode":                 "TEXT",
    "trading_date":         "TEXT NOT NULL",
    "market_timestamp":     "TEXT",
    "market_timestamp_sort": "TEXT",
    "fetch_timestamp":      "TEXT NOT NULL",
    "saved_timestamp":      "TEXT NOT NULL",
    "content_hash":         "TEXT NOT NULL",
    "canonical_payload_version": "INTEGER NOT NULL",
    "validation_status":    "TEXT",
    "duplicate_of":         "INTEGER",
    "underlying_value":     "REAL",
    "source":               "TEXT",
    "schema_version":       "INTEGER NOT NULL",
    "raw_payload":          "TEXT",
    "created_at":           "TEXT NOT NULL",
}
# NOTE: the (symbol, expiry, market_timestamp) UNIQUE index and the
# market_timestamp_sort index are deliberately NOT listed here -- both
# are created manually in ensure_schema() instead (see there for why).
SNAPSHOTS_INDEXES = [
    ("symbol", "trading_date"),
    ("market_timestamp",),
]

STRIKES_COLUMNS = {
    "id":          "INTEGER PRIMARY KEY AUTOINCREMENT",
    "snapshot_id": "INTEGER NOT NULL",
    "strike":      "REAL NOT NULL",
    "ce_oi":       "REAL",
    "ce_chg_oi":   "REAL",
    "ce_volume":   "REAL",
    "ce_iv":       "REAL",
    "ce_ltp":      "REAL",
    "ce_chg":      "REAL",
    "ce_bid_qty":  "REAL",
    "ce_bid":      "REAL",
    "ce_ask":      "REAL",
    "ce_ask_qty":  "REAL",
    "pe_bid_qty":  "REAL",
    "pe_bid":      "REAL",
    "pe_ask":      "REAL",
    "pe_ask_qty":  "REAL",
    "pe_chg":      "REAL",
    "pe_ltp":      "REAL",
    "pe_iv":       "REAL",
    "pe_volume":   "REAL",
    "pe_chg_oi":   "REAL",
    "pe_oi":       "REAL",
    # Derived Greeks. Raw market inputs remain authoritative; these are
    # populated only after the data-quality gate passes.
    "ce_delta": "REAL", "ce_gamma": "REAL", "ce_theta": "REAL", "ce_vega": "REAL",
    "ce_greeks_model": "TEXT", "ce_greeks_quality": "TEXT",
    "pe_delta": "REAL", "pe_gamma": "REAL", "pe_theta": "REAL", "pe_vega": "REAL",
    "pe_greeks_model": "TEXT", "pe_greeks_quality": "TEXT",
}
# NOTE: the standalone (snapshot_id) index was removed -- the composite
# (snapshot_id, strike) index below already covers any query that
# filters/joins on snapshot_id alone, since snapshot_id is its leftmost
# column.
STRIKES_INDEXES = [
    ("snapshot_id", "strike"),
]

# RawSnapshot.strikes dicts use parser.py's own column names (the same
# names the on-screen table and CSV export use) -- mapped here to this
# table's storage column names. Any parser.py column NOT listed here is
# still preserved losslessly inside snapshots.raw_payload (section 8),
# just not broken out into its own raw_strikes column at this stage.
_STRIKE_FIELD_MAP = {
    "Strike": "strike",
    "CE_OI": "ce_oi", "CE_ChgOI": "ce_chg_oi", "CE_Volume": "ce_volume",
    "CE_IV": "ce_iv", "CE_LTP": "ce_ltp", "CE_Chng": "ce_chg",
    "CE_BidQty": "ce_bid_qty", "CE_Bid": "ce_bid", "CE_Ask": "ce_ask", "CE_AskQty": "ce_ask_qty",
    "PE_BidQty": "pe_bid_qty", "PE_Bid": "pe_bid", "PE_Ask": "pe_ask", "PE_AskQty": "pe_ask_qty",
    "PE_Chng": "pe_chg", "PE_LTP": "pe_ltp", "PE_IV": "pe_iv", "PE_Volume": "pe_volume",
    "PE_ChgOI": "pe_chg_oi", "PE_OI": "pe_oi",
}

_SAFE_SYMBOL_RE = re.compile(r"[^A-Za-z0-9_]")


class RawDatabaseEngineError(Exception):
    """Base class for errors raised by RawDatabaseEngine."""


class RawDatabaseEngine:
    """M2.1 -- Raw Database Architecture.

    Owns table/schema management and read/write access for the
    per-scrip raw databases. Takes an existing ``DatabaseManager``
    instance (dependency injection) rather than constructing its own,
    so it shares the SAME connection registry/base_dir Alert History
    already uses instead of standing up a second, parallel one.
    """

    def __init__(self, dbm: DatabaseManager):
        self._dbm = dbm
        self._ensured_symbols = set()
        self._ensure_lock = threading.RLock()

    # ------------------------------------------------------------------
    # Symbol -> database name
    # ------------------------------------------------------------------
    @staticmethod
    def normalize_symbol(symbol: str) -> str:
        """Deterministic symbol -> database-name mapping: uppercase,
        every character outside [A-Za-z0-9_] collapsed to "_" (so
        "NIFTY" -> "NIFTY", "M&M" -> "M_M", "nifty " -> "NIFTY"). This is
        the identical rule the (now-archived) legacy per-fetch DB
        recorder used for its own per-symbol filenames -- see
        archive/old_database/legacy_db_recording.py -- reused here
        rather than inventing a second convention.
        """
        safe = _SAFE_SYMBOL_RE.sub("_", str(symbol).strip().upper())
        return safe or "UNKNOWN"

    # ------------------------------------------------------------------
    # Automatic database + schema creation (M2.1 spec sections 5/6)
    # ------------------------------------------------------------------
    def ensure_schema(self, symbol: str = "") -> str:
        """Ensure the single application-wide market_raw.db schema exists."""
        db_name = RAW_DB_NAME
        with self._ensure_lock:
            if db_name in self._ensured_symbols:
                return db_name
            try:
                self._dbm.create_table(db_name, SNAPSHOTS_TABLE,
                                        columns=SNAPSHOTS_COLUMNS,
                                        indexes=SNAPSHOTS_INDEXES)
                self._dbm.create_table(db_name, STRIKES_TABLE,
                                        columns=STRIKES_COLUMNS,
                                        indexes=STRIKES_INDEXES)
                conn = self._dbm.open_database(db_name)
                self._migrate_market_timestamp_sort(conn)
                self._migrate_raw_ingestion_v3(conn)
                self._migrate_expiry_canonical(conn)
                self._migrate_snapshot_uid(conn)
                self._migrate_snapshot_sequence(conn)
                # Additive migration for derived Greeks. No historical raw
                # values are overwritten; rows are enriched only when the
                # quality-gated calculation can be reproduced.
                for col, ctype in (
                    ("ce_delta","REAL"),("ce_gamma","REAL"),("ce_theta","REAL"),("ce_vega","REAL"),
                    ("ce_greeks_model","TEXT"),("ce_greeks_quality","TEXT"),
                    ("pe_delta","REAL"),("pe_gamma","REAL"),("pe_theta","REAL"),("pe_vega","REAL"),
                    ("pe_greeks_model","TEXT"),("pe_greeks_quality","TEXT"),
                ):
                    if not self._has_column(conn, STRIKES_TABLE, col):
                        try:
                            conn.execute(f'ALTER TABLE "{STRIKES_TABLE}" ADD COLUMN "{col}" {ctype}')
                            conn.commit()
                        except sqlite3.OperationalError:
                            pass
                # Canonicalize the exchange timestamp before rebuilding the
                # identity index.  This prevents equivalent representations
                # such as "21-Aug-2026 11:19:10" and
                # "2026-08-21 11:19:10" from becoming separate identities.
                # Missing/invalid timestamps are intentionally NOT invented;
                # they remain legacy rows for forensic audit, while all new
                # RawSnapshot objects are rejected before storage.
                self._migrate_market_timestamp_canonical(conn)

                # Canonical snapshot identity is exactly
                # (symbol, expiry, market_timestamp). Content hash is NOT
                # part of identity. A repeated timestamp therefore cannot
                # create a second sequential observation.
                conn.execute(f'DROP INDEX IF EXISTS "idx_{SNAPSHOTS_TABLE}_identity"')
                conn.execute(f'DROP INDEX IF EXISTS "idx_{SNAPSHOTS_TABLE}_content_identity"')
                conn.execute(f'CREATE UNIQUE INDEX IF NOT EXISTS "idx_{SNAPSHOTS_TABLE}_identity" '
                             f'ON "{SNAPSHOTS_TABLE}" '
                             f'("symbol", "expiry", "market_timestamp")')
                conn.execute(f'CREATE INDEX IF NOT EXISTS "idx_{SNAPSHOTS_TABLE}_symbol_time" '
                             f'ON "{SNAPSHOTS_TABLE}" ("symbol", "market_timestamp_sort")')
                conn.execute(f'CREATE INDEX IF NOT EXISTS "idx_{SNAPSHOTS_TABLE}_cycle" '
                             f'ON "{SNAPSHOTS_TABLE}" ("cycle_id")') if self._has_column(conn, SNAPSHOTS_TABLE, "cycle_id") else None
                conn.execute(f'DROP INDEX IF EXISTS "idx_{SNAPSHOTS_TABLE}_series_seq"')
                conn.execute(f'CREATE UNIQUE INDEX IF NOT EXISTS "idx_{SNAPSHOTS_TABLE}_series_date_seq" '
                             f'ON "{SNAPSHOTS_TABLE}" ("symbol","expiry","trading_date","snapshot_sequence")')
                current_version = conn.execute("PRAGMA user_version").fetchone()[0]
                if current_version < RAW_DB_SCHEMA_VERSION:
                    conn.execute(f"PRAGMA user_version = {RAW_DB_SCHEMA_VERSION}")
                conn.commit()
            except (DatabaseManagerError, sqlite3.Error) as e:
                logger.error("ensure_schema failed: %s", e)
                raise RawDatabaseEngineError(f"ensure_schema failed: {e}") from e
            self._ensured_symbols.add(db_name)
            logger.info("Raw database ready: Database/market_raw.db")
            return db_name

    @staticmethod
    def _has_column(conn, table, column):
        return column in [row[1] for row in conn.execute(f'PRAGMA table_info("{table}")').fetchall()]

    @staticmethod
    def _expiry_mmdd(expiry):
        text = str(expiry or '').strip()
        for fmt in ('%d-%b-%Y', '%d-%B-%Y', '%d/%m/%Y', '%Y-%m-%d', '%d-%m-%Y'):
            try:
                return datetime.strptime(text, fmt).strftime('%m%d')
            except ValueError:
                pass
        digits = re.sub(r'[^0-9]', '', text)
        return digits if len(digits) == 4 else (digits[-4:].zfill(4) if digits else '0000')

    @staticmethod
    def _to_date_str_static(value):
        if isinstance(value, date):
            return value.strftime('%Y-%m-%d')
        text = str(value or '').strip()
        for fmt in ('%Y-%m-%d', '%d-%b-%Y', '%d-%B-%Y', '%d/%m/%Y'):
            try:
                return datetime.strptime(text, fmt).strftime('%Y-%m-%d')
            except ValueError:
                pass
        return text

    @classmethod
    def canonical_snapshot_uid(cls, uid, symbol=None, expiry=None, trading_date=None, market_timestamp=None, count=None):
        """Return a canonical Universal Snapshot UID.

        Existing canonical UIDs are preserved. Legacy shortened forms such as
        SS-0901/0826-111019/001 are expanded only when enough market identity
        is supplied; otherwise the original UID is retained for auditability.
        Matching must never use this identifier as a behavioural feature.
        """
        raw = str(uid or "").strip()
        if raw.startswith("SS-") and re.match(r"^SS-[A-Z0-9]+\d{4}/\d{4}-\d{6}/\d{3}$", raw):
            return raw
        if symbol and expiry and trading_date and market_timestamp and count is not None:
            return cls._snapshot_uid_for(symbol, expiry, trading_date, market_timestamp, count)
        return raw

    @classmethod
    def _snapshot_uid_for(cls, symbol, expiry, trading_date, market_timestamp, count):
        """Build the frozen Universal Snap ID.

        Format:
            SS-[SYMBOL][EXPIRY_MMDD]/[MARKET_DATE_MMDD]-[HHMMSS]/[SEQ]

        The sequence is scoped to SYMBOL + EXPIRY + MARKET_DATE and is ordered
        by the full market timestamp within that market date. The database
        identity itself remains exactly (symbol, expiry, market_timestamp).
        """
        text = str(market_timestamp or '').strip()
        dt = None
        for fmt in NSE_TIMESTAMP_FORMATS:
            try:
                dt = datetime.strptime(text, fmt)
                break
            except ValueError:
                pass
        if dt is None:
            try:
                dt = datetime.strptime(
                    cls._to_date_str_static(trading_date) + ' ' + text[-8:],
                    '%Y-%m-%d %H:%M:%S'
                )
            except Exception:
                dt = datetime.now()
        return (
            f'SS-{str(symbol).strip().upper()}{cls._expiry_mmdd(expiry)}/'
            f'{dt.strftime("%m%d")}-{dt.strftime("%H%M%S")}/'
            f'{int(count):03d}'
        )

    def _migrate_snapshot_uid(self, conn):
        """Ensure snapshot UIDs exist without renumbering stable history.

        FIX 7.1: the previous migration rebuilt all UIDs on every first
        schema open. We now repair only when the UID column is new/missing,
        contains NULLs, or fails the series integrity check. Normal startup
        leaves valid historical identifiers untouched.
        """
        added = False
        if not self._has_column(conn, SNAPSHOTS_TABLE, 'snapshot_uid'):
            conn.execute(f'ALTER TABLE "{SNAPSHOTS_TABLE}" ADD COLUMN "snapshot_uid" TEXT')
            conn.commit()
            added = True
        null_count = conn.execute(
            f'SELECT COUNT(*) FROM "{SNAPSHOTS_TABLE}" WHERE snapshot_uid IS NULL OR TRIM(snapshot_uid)=""'
        ).fetchone()[0]
        if added or null_count:
            self._repair_snapshot_sequences_locked(conn)
            return
        bad = conn.execute(
            f"SELECT 1 FROM \"{SNAPSHOTS_TABLE}\" WHERE snapshot_uid NOT LIKE 'SS-%/%-%/%' LIMIT 1"
        ).fetchone()
        if bad:
            self._repair_snapshot_sequences_locked(conn)
            return
        conn.execute(
            f'CREATE UNIQUE INDEX IF NOT EXISTS "idx_{SNAPSHOTS_TABLE}_uid" '
            f'ON "{SNAPSHOTS_TABLE}" ("snapshot_uid")'
        )
        conn.commit()

    def _migrate_snapshot_sequence(self, conn):
        """Ensure logical sequence metadata exists and is internally valid."""
        if not self._has_column(conn, SNAPSHOTS_TABLE, "snapshot_sequence"):
            conn.execute(f'ALTER TABLE "{SNAPSHOTS_TABLE}" ADD COLUMN "snapshot_sequence" INTEGER')
            conn.commit()
        null_count = conn.execute(
            f'SELECT COUNT(*) FROM "{SNAPSHOTS_TABLE}" WHERE snapshot_sequence IS NULL OR snapshot_sequence <= 0'
        ).fetchone()[0]
        if null_count:
            self._repair_snapshot_sequences_locked(conn)
            return
        rows = conn.execute(
            f"SELECT symbol,expiry,trading_date,snapshot_sequence,snapshot_uid FROM \"{SNAPSHOTS_TABLE}\" ORDER BY symbol,expiry,trading_date,market_timestamp_sort,snapshot_id"
        ).fetchall()
        counters = {}
        sequence_ok = True
        for row in rows:
            key = (str(row[0]).strip().upper(), str(row[1]).strip(), str(row[2] or '')[:10])
            counters[key] = counters.get(key, 0) + 1
            suffix = None
            m = re.search(r'/([0-9]{3,})$', str(row[4] or ''))
            if m:
                suffix = int(m.group(1))
            if int(row[3] or 0) != counters[key] or suffix != counters[key]:
                sequence_ok = False
                break
        if not sequence_ok:
            self._repair_snapshot_sequences_locked(conn)
            return
        conn.execute(f'DROP INDEX IF EXISTS "idx_{SNAPSHOTS_TABLE}_series_seq"')
        conn.execute(
            f'CREATE UNIQUE INDEX IF NOT EXISTS "idx_{SNAPSHOTS_TABLE}_series_date_seq" '
            f'ON "{SNAPSHOTS_TABLE}" ("symbol","expiry","trading_date","snapshot_sequence")'
        )
        conn.execute(
            f'CREATE INDEX IF NOT EXISTS "idx_{SNAPSHOTS_TABLE}_series_time" '
            f'ON "{SNAPSHOTS_TABLE}" ("symbol","expiry","market_timestamp_sort")'
        )
        conn.commit()

    def _repair_snapshot_sequences_locked(self, conn, series=None, update_dependents=True):
        """Repair sequence/UIDs deterministically by market time."""
        where = ""
        params = []
        if series:
            clauses = []
            for symbol, expiry, trading_date in series:
                clauses.append('(symbol=? AND expiry=? AND trading_date=?)')
                params.extend([symbol, expiry, trading_date])
            where = ' WHERE ' + ' OR '.join(clauses)
        rows = conn.execute(
            f'''SELECT snapshot_id,snapshot_uid,symbol,expiry,trading_date,
                       market_timestamp,market_timestamp_sort
                FROM "{SNAPSHOTS_TABLE}"{where}
                ORDER BY symbol,expiry,trading_date,market_timestamp_sort,snapshot_id''',
            params,
        ).fetchall()
        mapping = {}
        counters = {}
        for row in rows:
            key = (str(row[2]).strip().upper(), str(row[3]).strip(), str(row[4] or row[6] or '')[:10])
            counters[key] = counters.get(key, 0) + 1
            new_uid = self._snapshot_uid_for(row[2], row[3], row[4], row[5] or row[6], counters[key])
            old_uid = row[1]
            if old_uid and old_uid != new_uid:
                mapping[str(old_uid)] = new_uid
        if not rows:
            return mapping
        conn.execute(f'DROP INDEX IF EXISTS "idx_{SNAPSHOTS_TABLE}_uid"')
        conn.execute(f'DROP INDEX IF EXISTS "idx_{SNAPSHOTS_TABLE}_series_date_seq"')
        conn.execute(f'UPDATE "{SNAPSHOTS_TABLE}" SET snapshot_uid=NULL, snapshot_sequence=NULL{where}', params)
        counters.clear()
        for row in rows:
            key = (str(row[2]).strip().upper(), str(row[3]).strip(), str(row[4] or row[6] or '')[:10])
            counters[key] = counters.get(key, 0) + 1
            new_uid = self._snapshot_uid_for(row[2], row[3], row[4], row[5] or row[6], counters[key])
            conn.execute(
                f'UPDATE "{SNAPSHOTS_TABLE}" SET snapshot_sequence=?, snapshot_uid=? WHERE snapshot_id=?',
                (counters[key], new_uid, row[0]),
            )
        conn.execute(
            f'CREATE UNIQUE INDEX "idx_{SNAPSHOTS_TABLE}_uid" ON "{SNAPSHOTS_TABLE}" ("snapshot_uid")'
        )
        conn.execute(
            f'CREATE UNIQUE INDEX "idx_{SNAPSHOTS_TABLE}_series_date_seq" '
            f'ON "{SNAPSHOTS_TABLE}" ("symbol","expiry","trading_date","snapshot_sequence")'
        )
        conn.execute(
            f'CREATE INDEX IF NOT EXISTS "idx_{SNAPSHOTS_TABLE}_series_time" '
            f'ON "{SNAPSHOTS_TABLE}" ("symbol","expiry","market_timestamp_sort")'
        )
        conn.commit()
        if mapping and update_dependents:
            self._update_dependent_snapshot_uids(mapping)
        return mapping

    def repair_snapshot_sequences(self, series=None):
        """Explicitly repair imported/legacy snapshot numbering."""
        db_name = self.ensure_schema("")
        lock = self._dbm._get_lock(db_name)
        with lock:
            conn = self._dbm.open_database(db_name)
            mapping = self._repair_snapshot_sequences_locked(conn, series=series, update_dependents=True)
        return {"changed": len(mapping), "mapping": mapping}

    def _update_dependent_snapshot_uids(self, mapping):
        """Update event/context references after a derived UID repair."""
        if not mapping:
            return
        for db_name in ("event_context", "event_raw"):
            try:
                path = self._dbm._resolve_path(db_name)
                if not os.path.exists(path):
                    continue
                conn = self._dbm.open_database(db_name, create_if_missing=False)
                lock = self._dbm._get_lock(db_name)
                with lock:
                    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
                    for table in tables:
                        cols = {r[1] for r in conn.execute(f'PRAGMA table_info("{table}")').fetchall()}
                        for col in ("snapshot_uid", "lookback_start_snapshot_uid", "event_snapshot_uid",
                                    "event_start_snapshot_uid", "lookback_end_snapshot_uid", "current_snapshot_uid"):
                            if col not in cols:
                                continue
                            for old_uid, new_uid in mapping.items():
                                conn.execute(f'UPDATE "{table}" SET "{col}"=? WHERE "{col}"=?', (new_uid, old_uid))
                    conn.commit()
            except Exception as exc:
                logger.warning("Snapshot UID dependent-reference repair skipped for %s: %s", db_name, exc)

    def _allocate_snapshot_identity(self, conn, symbol, expiry, trading_date, market_timestamp):
        """Allocate the next series sequence and build the Universal Snap ID.

        Caller must hold the database write lock. The market identity is
        already checked before this call.
        """
        market_date = str(trading_date or '').strip()[:10]
        row = conn.execute(
            f'SELECT COALESCE(MAX(snapshot_sequence), 0) FROM "{SNAPSHOTS_TABLE}" '
            f'WHERE symbol=? AND expiry=? AND trading_date=?',
            (str(symbol).strip().upper(), str(expiry).strip(), market_date)
        ).fetchone()
        seq = int(row[0] or 0) + 1
        uid = self._snapshot_uid_for(symbol, expiry, trading_date, market_timestamp, seq)
        return seq, uid

    def _next_snapshot_uid(self, conn, symbol, expiry, trading_date, market_timestamp):
        """Return the next sequence for the exact SYMBOL+EXPIRY+MARKET DATE."""
        market_date = self._to_date_str_static(trading_date or market_timestamp)[:10]
        row = conn.execute(
            f'SELECT COALESCE(MAX(snapshot_sequence), 0) FROM "{SNAPSHOTS_TABLE}" '
            f'WHERE symbol=? AND expiry=? AND trading_date=?',
            (str(symbol).strip().upper(), str(expiry).strip(), market_date),
        ).fetchone()
        count = int(row[0] or 0)
        return self._snapshot_uid_for(symbol, expiry, market_date, market_timestamp, count + 1)

    def _migrate_raw_ingestion_v3(self, conn):
        """Add acquisition metadata columns without deleting existing raw data."""
        additions = {
            "saved_timestamp": "TEXT",
            "content_hash": "TEXT",
            "canonical_payload_version": "INTEGER",
            "validation_status": "TEXT",
            "duplicate_of": "INTEGER",
            "cycle_id": "TEXT",
        }
        for col, typ in additions.items():
            if not self._has_column(conn, SNAPSHOTS_TABLE, col):
                conn.execute(f'ALTER TABLE "{SNAPSHOTS_TABLE}" ADD COLUMN "{col}" {typ}')
        # Existing rows predate content hashing. Give them a deterministic
        # hash from their preserved raw_payload where possible.
        rows = conn.execute(f'SELECT snapshot_id, raw_payload FROM "{SNAPSHOTS_TABLE}" WHERE content_hash IS NULL OR content_hash = ""').fetchall()
        import json as _json, hashlib as _hashlib
        for row in rows:
            try:
                payload = _json.loads(row[1] or "{}")
                canonical = _json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True, default=str).encode("utf-8")
                h = _hashlib.sha256(canonical).hexdigest()
            except Exception as e:
                logger.debug(
                    "backfill content_hash: snapshot_id=%s has non-JSON raw_payload, "
                    "hashing raw bytes instead: %s", row[0], e
                )
                h = _hashlib.sha256(str(row[1] or "").encode("utf-8")).hexdigest()
            conn.execute(f'UPDATE "{SNAPSHOTS_TABLE}" SET content_hash=?, canonical_payload_version=1, saved_timestamp=COALESCE(saved_timestamp, created_at), validation_status=COALESCE(validation_status, "legacy") WHERE snapshot_id=?', (h, row[0]))
        conn.commit()

    def _migrate_expiry_canonical(self, conn: sqlite3.Connection) -> None:
        """Normalize legacy expiry text before rebuilding raw identity indexes.

        Expiry is part of the canonical raw identity. Equivalent provider
        spellings (for example ``2026-08-25`` and ``25-Aug-2026``) must map to
        one contract series. If normalization would collapse two rows that
        already share symbol + market timestamp, migration fails closed rather
        than silently merging evidence.
        """
        rows = conn.execute(
            f'SELECT "snapshot_id", "symbol", "expiry", "market_timestamp" '
            f'FROM "{SNAPSHOTS_TABLE}" WHERE "expiry" IS NOT NULL AND TRIM("expiry") <> ""'
        ).fetchall()
        normalized = {}
        for row in rows:
            try:
                value = normalize_expiry(row["expiry"])
            except ValueError:
                continue
            identity = (str(row["symbol"] or "").strip().upper(), value, str(row["market_timestamp"] or "").strip())
            normalized.setdefault(identity, []).append(row["snapshot_id"])
        collisions = {k: v for k, v in normalized.items() if len(v) > 1}
        if collisions:
            raise RawDatabaseEngineError(
                "Cannot canonicalize expiries: multiple legacy rows collapse "
                f"to the same symbol+expiry+market timestamp identity: {collisions}"
            )
        for row in rows:
            try:
                value = normalize_expiry(row["expiry"])
            except ValueError:
                continue
            if str(row["expiry"]) != value:
                conn.execute(
                    f'UPDATE "{SNAPSHOTS_TABLE}" SET "expiry"=? WHERE "snapshot_id"=?',
                    (value, row["snapshot_id"]),
                )
        conn.commit()

    def _migrate_market_timestamp_canonical(self, conn: sqlite3.Connection) -> None:
        """Normalize existing provider timestamps to full date + time.

        Only valid, non-empty timestamps are changed.  If two legacy rows
        collapse to the same canonical identity, fail the schema migration
        rather than silently deleting or merging historical evidence.
        """
        rows = conn.execute(
            f'SELECT "snapshot_id", "symbol", "expiry", "market_timestamp" FROM "{SNAPSHOTS_TABLE}" '
            f'WHERE "market_timestamp" IS NOT NULL AND TRIM("market_timestamp") <> ""'
        ).fetchall()
        normalized = {}
        for row in rows:
            try:
                value = normalize_market_timestamp(row["market_timestamp"])
            except ValueError:
                # Leave malformed legacy evidence untouched; new ingestion will
                # refuse it. The forensic audit can report these rows explicitly.
                continue
            # A timestamp may legitimately repeat across symbols and expiries.
            # Only the raw market identity (symbol + expiry + market timestamp)
            # is forbidden from colliding.
            identity = (
                str(row["symbol"] or "").strip().upper(),
                str(row["expiry"] or "").strip(),
                value,
            )
            normalized.setdefault(identity, []).append(row["snapshot_id"])
        collisions = {k: v for k, v in normalized.items() if len(v) > 1}
        if collisions:
            raise RawDatabaseEngineError(
                "Cannot canonicalize market timestamps: multiple legacy rows "
                f"collapse to the same symbol+expiry+NSE timestamp identity: {collisions}"
            )
        for row in rows:
            try:
                value = normalize_market_timestamp(row["market_timestamp"])
            except ValueError:
                continue
            if str(row["market_timestamp"]) != value:
                conn.execute(
                    f'UPDATE "{SNAPSHOTS_TABLE}" SET "market_timestamp"=?, "market_timestamp_sort"=? '
                    f'WHERE "snapshot_id"=?',
                    (value, value, row["snapshot_id"]),
                )
        conn.commit()

    def _migrate_market_timestamp_sort(self, conn: sqlite3.Connection) -> None:
        """Schema v1 -> v2 migration for one already-open connection.

        Adds `market_timestamp_sort` to `snapshots` if a table created
        before this column existed is detected (via ``PRAGMA
        table_info`` -- checked explicitly rather than relying on
        ALTER TABLE's own "duplicate column" error for control flow),
        then backfills every existing row's value from that row's own
        `market_timestamp` (+ `fetch_timestamp` as the same fallback
        `derive_market_timestamp_sort` always uses). The original
        `market_timestamp` column is never read destructively or
        written to -- this only populates the new derived column, so no
        existing record is lost, altered, or duplicated. No-op (and
        safe to call every startup) once the column is already present.
        """
        cols = [row[1] for row in conn.execute(f'PRAGMA table_info("{SNAPSHOTS_TABLE}")').fetchall()]
        if "market_timestamp_sort" in cols:
            return

        conn.execute(f'ALTER TABLE "{SNAPSHOTS_TABLE}" ADD COLUMN "market_timestamp_sort" TEXT')

        rows = conn.execute(
            f'SELECT "snapshot_id", "market_timestamp", "fetch_timestamp" '
            f'FROM "{SNAPSHOTS_TABLE}"'
        ).fetchall()
        for row in rows:
            sort_value = derive_market_timestamp_sort(row["market_timestamp"], row["fetch_timestamp"])
            conn.execute(
                f'UPDATE "{SNAPSHOTS_TABLE}" SET "market_timestamp_sort" = ? WHERE "snapshot_id" = ?',
                (sort_value, row["snapshot_id"]),
            )
        conn.commit()
        logger.info(
            "Migrated %r: added + backfilled market_timestamp_sort for %d existing row(s)",
            SNAPSHOTS_TABLE, len(rows),
        )


    # ------------------------------------------------------------------
    # Write path
    # ------------------------------------------------------------------
    @staticmethod
    def _enrich_strike_greeks(snapshot, mapped):
        """Quality-gate and derive CE/PE Greeks before raw strike persistence."""
        instrument = str(getattr(snapshot, "symbol", "") or "").upper()
        spot = getattr(snapshot, "underlying_value", None)
        expiry = getattr(snapshot, "expiry", None)
        market_ts = getattr(snapshot, "market_timestamp", None)
        strike = mapped.get("strike")

        for side in ("ce", "pe"):
            quality = validate_option_inputs(
                instrument=instrument,
                underlying=spot,
                strike=strike,
                implied_volatility=mapped.get(f"{side}_iv"),
                expiry=expiry,
                market_timestamp=market_ts,
                bid=mapped.get(f"{side}_bid"),
                ask=mapped.get(f"{side}_ask"),
                ltp=mapped.get(f"{side}_ltp"),
            )
            mapped[f"{side}_greeks_quality"] = (
                "PASS" if quality["greek_ready"]
                else "REFUSED:" + ",".join(quality["reasons"])
            )
            if not quality["greek_ready"]:
                continue
            g = black_scholes_greeks(
                instrument=instrument,
                option_type=side.upper(),
                spot=quality["underlying"],
                strike=quality["strike"],
                implied_volatility=quality["iv"],
                expiry=expiry,
                market_timestamp=market_ts,
            )
            if not g.get("greeks_ready"):
                mapped[f"{side}_greeks_quality"] = "REFUSED:" + str(g.get("reason"))
                continue
            mapped[f"{side}_delta"] = g["delta"]
            mapped[f"{side}_gamma"] = g["gamma"]
            mapped[f"{side}_theta"] = g["theta_per_day"]
            mapped[f"{side}_vega"] = g["vega_per_vol_point"]
            mapped[f"{side}_greeks_model"] = g["pricing_model"]
        return mapped

    def _store_snapshot_locked(self, snapshot) -> Dict[str, Any]:
        """Persists one RawSnapshot (models.raw_snapshot.RawSnapshot).

        Returns a result dict, one of:
            {"status": "stored",    "snapshot_id": int, "strike_count": int}
            {"status": "duplicate", "snapshot_id": int}
            {"status": "error",     "error": str}

        Never raises -- the caller (the existing Fetch Now / Auto
        Refresh / Analyse All render path) must be able to keep
        displaying data even if raw storage fails for any reason
        (disk full, corrupted file, locked database, ...); see M2.1
        spec section 17.
        """
        try:
            db_name = self.ensure_schema(snapshot.symbol)

            identity_where = {
                "symbol": snapshot.symbol,
                "expiry": snapshot.expiry,
                "market_timestamp": snapshot.market_timestamp,
            }
            existing = self._dbm.get_record(db_name, SNAPSHOTS_TABLE, where=identity_where)

            # Existing identity is immutable. A duplicate reuses the exact
            # stored Universal Snap ID; no new sequence is consumed.
            snapshot_uid = existing.get("snapshot_uid") if existing is not None else None
            if existing is not None:
                if existing.get("content_hash") == snapshot.content_hash:
                    logger.info(
                        "Duplicate raw observation for %s %s @ %s -- unchanged payload; "
                        "snapshot_id=%s",
                        snapshot.symbol, snapshot.expiry, snapshot.market_timestamp,
                        existing["snapshot_id"],
                    )
                    return {"status": "duplicate", "snapshot_id": existing["snapshot_id"], "snapshot_uid": existing.get("snapshot_uid")}

                # A canonical market observation is immutable. The identity is
                # ONLY (symbol, expiry, full market_timestamp). If the same
                # identity arrives with a different canonical payload, that is
                # a data-integrity conflict, NOT a replacement opportunity.
                # Never overwrite an existing market observation and never
                # create a second row for the same identity.
                logger.error(
                    "RAW DATA INTEGRITY CONFLICT for %s %s @ %s: "
                    "existing snapshot_id=%s has a different payload hash",
                    snapshot.symbol, snapshot.expiry, snapshot.market_timestamp,
                    existing["snapshot_id"],
                )
                return {
                    "status": "conflict",
                    "snapshot_id": existing["snapshot_id"],
                    "snapshot_uid": existing.get("snapshot_uid"),
                    "error": "Same symbol+expiry+market_timestamp identity has different payload",
                }
            else:
                snapshot_id = None
                conn = self._dbm.open_database(db_name)
                snapshot_sequence, snapshot_uid = self._allocate_snapshot_identity(
                    conn, snapshot.symbol, snapshot.expiry, snapshot.trading_date, snapshot.market_timestamp
                )

            created_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            header_row = {
                "snapshot_uid": snapshot_uid,
                "snapshot_sequence": snapshot_sequence,
                "symbol": snapshot.symbol,
                "expiry": snapshot.expiry,
                "mode": snapshot.mode,
                "trading_date": snapshot.trading_date,
                "market_timestamp": snapshot.market_timestamp,
                "market_timestamp_sort": snapshot.market_timestamp_sort,
                "fetch_timestamp": snapshot.fetch_timestamp,
                "saved_timestamp": created_at,
                "content_hash": snapshot.content_hash,
                "canonical_payload_version": snapshot.canonical_payload_version,
                "validation_status": "valid",
                "duplicate_of": None,
                "cycle_id": getattr(snapshot, "cycle_id", None),
                "underlying_value": snapshot.underlying_value,
                "source": snapshot.source,
                "schema_version": snapshot.schema_version,
                "raw_payload": snapshot.raw_payload_json(),
                "created_at": created_at,
            }

            try:
                if snapshot_id is None:
                    snapshot_id = self._dbm.insert_record(db_name, SNAPSHOTS_TABLE, header_row)
            except DatabaseManagerError as e:
                # Most likely the UNIQUE index catching a race the
                # get_record check above missed (two near-simultaneous
                # fetches resolving the same identity) -- treat that
                # exactly like an ordinary duplicate instead of
                # surfacing an error.
                if "UNIQUE" in str(e).upper():
                    existing = self._dbm.get_record(db_name, SNAPSHOTS_TABLE, where=identity_where)
                    if existing is not None:
                        return {"status": "duplicate", "snapshot_id": existing["snapshot_id"], "snapshot_uid": existing.get("snapshot_uid")}
                raise

            strike_count = len(snapshot.strikes or [])
            if strike_count == 0:
                logger.info(
                    "Snapshot %s %s with 0 strike rows (empty chain)",
                    snapshot_id, "stored"
                )
                return {
                    "status": "replaced" if existing is not None else "stored",
                    "snapshot_id": snapshot_id,
                    "snapshot_uid": snapshot_uid,
                    "strike_count": 0,
                }

            statements = []
            for strike_row in snapshot.strikes:
                mapped = {"snapshot_id": snapshot_id}
                for src_col, dest_col in _STRIKE_FIELD_MAP.items():
                    if src_col in strike_row:
                        mapped[dest_col] = strike_row[src_col]
                mapped = self._enrich_strike_greeks(snapshot, mapped)
                cols = list(mapped.keys())
                placeholders = ", ".join("?" for _ in cols)
                col_sql = ", ".join(f'"{c}"' for c in cols)
                sql = f'INSERT INTO "{STRIKES_TABLE}" ({col_sql}) VALUES ({placeholders})'
                statements.append((sql, [mapped[c] for c in cols]))

            try:
                # All strike rows for this snapshot, atomically -- all
                # succeed and commit together, or all roll back (M2.1
                # spec section 18).
                self._dbm.execute_transaction(db_name, statements)
            except DatabaseManagerError:
                # Compensating rollback: the header row must not survive
                # without its strike rows -- delete it so no
                # partial/orphan snapshot is left behind.
                try:
                    self._dbm.delete_record(db_name, SNAPSHOTS_TABLE, {"snapshot_id": snapshot_id})
                except DatabaseManagerError as cleanup_err:
                    logger.error(
                        "store_snapshot: strike insert failed AND header cleanup failed for "
                        "snapshot_id=%s (%s) -- an orphan header row may remain: %s",
                        snapshot_id, snapshot.symbol, cleanup_err,
                    )
                raise

            logger.info("%s snapshot_id=%s for %s %s (%d strikes)",
                        "Replaced" if existing is not None else "Stored",
                        snapshot_id, snapshot.symbol, snapshot.expiry, strike_count)
            return {
                "status": "stored",
                "snapshot_id": snapshot_id,
                "snapshot_uid": snapshot_uid,
                "snapshot_sequence": snapshot_sequence,
                "strike_count": strike_count,
            }

        except Exception as e:  # noqa: BLE001 - storage must never break the fetch/display path
            logger.error("store_snapshot failed for %r: %s",
                         getattr(snapshot, "symbol", "?"), e)
            return {"status": "error", "error": str(e)}

    def store_snapshot(self, snapshot) -> Dict[str, Any]:
        """Store a validated snapshot under one immutable identity.

        The database write lock covers identity lookup, sequence allocation,
        UID creation, header insertion and strike persistence. This prevents
        concurrent expiry fetches from sharing or reusing a sequence number.
        """
        db_name = self.ensure_schema(getattr(snapshot, "symbol", ""))
        lock = self._dbm._get_lock(db_name)
        with lock:
            return self._store_snapshot_locked(snapshot)


    # ------------------------------------------------------------------
    # Read path -- thin, generic pass-throughs to DatabaseManager.
    # Full query surfacing (a UI, an export) is out of scope for M2.1;
    # these exist so the historical-retrieval query patterns the spec
    # calls for (section 10/11) -- Scrip -> Trading Date -> Expiry ->
    # Market Timestamp, exact-timestamp lookup, time-range lookup, and
    # complete raw-chain reconstruction for a selected market timestamp
    # -- are provably supported by the schema, and are exercised by the
    # M2.1 test script.
    # ------------------------------------------------------------------
    @staticmethod
    def _identity_symbol(symbol: str) -> str:
        """The exact `symbol` value stored on a snapshot row -- matches
        `RawSnapshot.from_fetch`'s own normalization (stripped,
        uppercased, NOT the `normalize_symbol` filename collapsing used
        for db routing) so identity lookups compare like-for-like."""
        return str(symbol).strip().upper()

    @staticmethod
    def _to_date_str(value) -> str:
        """Accepts a str/date/datetime and returns just the
        `YYYY-MM-DD` portion, for exact equality matching against the
        `trading_date` column."""
        if isinstance(value, datetime):
            return value.strftime("%Y-%m-%d")
        text = str(value).strip()
        return text.split(" ")[0].split("T")[0]

    @staticmethod
    def _normalize_sort_bound(value) -> str:
        """Normalizes a `get_snapshots_in_range` bound into the same
        sortable ``YYYY-MM-DD HH:MM:SS``-style representation stored in
        `market_timestamp_sort`, so range comparisons are always done
        against like-for-like values regardless of whether the caller
        passes NSE's original display format ("11-Aug-2026 10:15:00"),
        a date/datetime object, or an already-normalized string."""
        if isinstance(value, (date, datetime)):
            return (value.strftime("%Y-%m-%d %H:%M:%S")
                    if isinstance(value, datetime) else value.isoformat())
        text = str(value).strip()
        for fmt in NSE_TIMESTAMP_FORMATS:
            try:
                return datetime.strptime(text, fmt).strftime("%Y-%m-%d %H:%M:%S")
            except ValueError:
                continue
        # Already sortable (e.g. "2026-08-11 09:00:00") or an
        # unrecognized format -- used as-is, same as before this fix.
        return text

    def get_snapshots_for_date(self, symbol: str, trading_date) -> List[Dict[str, Any]]:
        """All snapshot header rows for `symbol` on one trading day, in
        true chronological order (sorted on the normalized
        `market_timestamp_sort`, not the original display-format
        `market_timestamp` text -- see `models.raw_snapshot
        .derive_market_timestamp_sort`). Each row's own
        `market_timestamp` is returned exactly as originally received."""
        db_name = self.ensure_schema(symbol)
        return self._dbm.get_records_by_date(
            db_name, SNAPSHOTS_TABLE, "trading_date", trading_date,
            order_by="market_timestamp_sort")

    def get_snapshots_for_expiry(
        self, symbol: str, expiry: str, trading_date=None,
        ascending: bool = True,
    ) -> List[Dict[str, Any]]:
        """All snapshot header rows for `symbol` + `expiry` (optionally
        narrowed to one `trading_date`), in true chronological order --
        the Scrip -> Trading Date -> Expiry step of the required
        retrieval hierarchy."""
        db_name = self.ensure_schema(symbol)
        where: Dict[str, Any] = {
            "symbol": self._identity_symbol(symbol),
            "expiry": str(expiry).strip(),
        }
        if trading_date is not None:
            where["trading_date"] = self._to_date_str(trading_date)
        return self._dbm.get_records(
            db_name, SNAPSHOTS_TABLE, where=where,
            order_by="market_timestamp_sort", ascending=ascending)

    def get_recent_snapshots(self, limit: int = 20) -> List[Dict[str, Any]]:
        """Return the most recently persisted raw snapshot headers globally.

        This is a read-only dashboard feed. It uses persisted market snapshots
        and never creates another log database. Ordering is by the exchange
        market timestamp, not local fetch/save time or internal snapshot_id.
        """
        db_name = self.ensure_schema("")
        n = max(1, int(limit))
        conn = self._dbm.open_database(db_name)
        rows = conn.execute(
            f'SELECT * FROM "{SNAPSHOTS_TABLE}" '
            f'ORDER BY market_timestamp_sort DESC, snapshot_id DESC LIMIT ?',
            (n,)
        ).fetchall()
        return [dict(r) for r in rows]

    def get_snapshot(self, symbol: str, expiry: str, market_timestamp: str) -> Optional[Dict[str, Any]]:
        """Exact-timestamp retrieval: the one snapshot header row for
        (symbol, expiry, market_timestamp) -- the same identity key
        `store_snapshot` deduplicates on -- or None if nothing has been
        stored for that exact market moment yet. Matched against the
        original `market_timestamp` value, exactly as received."""
        db_name = self.ensure_schema(symbol)
        where = {
            "symbol": self._identity_symbol(symbol),
            "expiry": normalize_expiry(expiry),
            "market_timestamp": normalize_market_timestamp(market_timestamp),
        }
        return self._dbm.get_record(db_name, SNAPSHOTS_TABLE, where=where)

    def get_snapshot_at_datetime(
        self, symbol: str, date_value, time_value: str, expiry: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """Return stored snapshots at one exact exchange date/time.

        Expiry is an optional part of the lookup, but when supplied it is
        included in the database predicate so a timestamp shared by multiple
        expiries can never be resolved to the wrong chain.
        """
        db_name = self.ensure_schema(symbol)
        date_str = self._to_date_str(date_value)
        time_str = str(time_value).strip()
        normalized = f"{date_str} {time_str}"
        where = {
            "symbol": self._identity_symbol(symbol),
            "market_timestamp_sort": normalized,
        }
        if expiry is not None and str(expiry).strip():
            where["expiry"] = normalize_expiry(expiry)
        return self._dbm.get_records(
            db_name, SNAPSHOTS_TABLE, where=where,
            order_by="market_timestamp_sort", ascending=True,
        )

    def get_historical_dates_for_expiry(self, symbol: str, expiry: str) -> List[str]:
        """Return stored market dates for one symbol/expiry, newest first."""
        db_name = self.ensure_schema(symbol)
        rows = self._dbm.get_records(
            db_name, SNAPSHOTS_TABLE,
            where={"symbol": self._identity_symbol(symbol), "expiry": normalize_expiry(expiry)},
            order_by="market_timestamp_sort", ascending=False,
        )
        return sorted({str(r.get("trading_date") or r.get("market_timestamp_sort", "")[:10])[:10] for r in rows if r.get("trading_date") or r.get("market_timestamp_sort")}, reverse=True)

    def get_historical_times_for_expiry_date(self, symbol: str, expiry: str, trading_date) -> List[str]:
        """Return exact stored market times for one symbol/expiry/date, newest first."""
        rows = self.get_snapshots_for_expiry(symbol, expiry, trading_date=trading_date, ascending=False)
        out = []
        seen = set()
        for r in rows:
            ts = str(r.get("market_timestamp_sort") or r.get("market_timestamp") or "").strip()
            tm = ts[11:19] if len(ts) >= 19 and ts[10:11] == " " else ""
            if tm and tm not in seen:
                seen.add(tm)
                out.append(tm)
        return out

    def get_snapshots_in_range(self, symbol: str, start_timestamp: str,
                                end_timestamp: str) -> List[Dict[str, Any]]:
        """All snapshot header rows for `symbol` whose market timestamp
        falls within [start_timestamp, end_timestamp] -- e.g. "all NIFTY
        snapshots between 10:00 and 11:00" (M2.1 spec section 10). Bounds
        and comparison are done on the normalized `market_timestamp_sort`
        (see `_normalize_sort_bound`), so a range spanning multiple
        trading days/months compares and orders correctly; each
        returned row's `market_timestamp` is still the original value."""
        db_name = self.ensure_schema(symbol)
        start = self._normalize_sort_bound(start_timestamp)
        end = self._normalize_sort_bound(end_timestamp)
        # Raw DB is intentionally shared across instruments. A time-range
        # query therefore MUST retain the caller's symbol boundary; otherwise
        # adjacent BANKNIFTY/NIFTY rows at the same market times leak into an
        # Event's sequence. Symbol is an Event-universe invariant, not a UI
        # cleanup step. Empty symbol is reserved for explicit global/system
        # queries (for example maintenance/backfill).
        where = None if not str(symbol or "").strip() else {
            "symbol": self._identity_symbol(symbol)
        }
        return self._dbm.get_records_by_time_range(
            db_name, SNAPSHOTS_TABLE, "market_timestamp_sort",
            start, end, order_by="market_timestamp_sort", where=where)

    def get_snapshot_by_id(self, snapshot_id: int) -> Optional[Dict[str, Any]]:
        """Return an exact raw snapshot header by its immutable snapshot_id."""
        db_name = self.ensure_schema("")
        return self._dbm.get_record(db_name, SNAPSHOTS_TABLE, where={"snapshot_id": int(snapshot_id)})

    def get_snapshot_by_uid(self, snapshot_uid: str) -> Optional[Dict[str, Any]]:
        """Return the exact snapshot represented by its human-readable UID."""
        db_name=self.ensure_schema("")
        return self._dbm.get_record(db_name,SNAPSHOTS_TABLE,where={"snapshot_uid":str(snapshot_uid).strip()})

    def get_expiries_for_date(self, symbol: str, date_value) -> List[str]:
        """Return stored expiries for one symbol/trading date."""
        db_name = self.ensure_schema(symbol)
        date_str = self._to_date_str(date_value)
        rows = self._dbm.get_records(
            db_name, SNAPSHOTS_TABLE,
            where={'symbol': self._identity_symbol(symbol), 'trading_date': date_str},
            order_by='market_timestamp_sort', ascending=True,
        )
        seen, out = set(), []
        for r in rows:
            e = str(r.get('expiry') or '').strip()
            if e and e not in seen:
                seen.add(e); out.append(e)
        return out

    def get_all_expiries(self, symbol: str) -> List[str]:
        """Return every distinct expiry ever stored for this symbol, across all
        trading dates -- not scoped to "today" or to whatever a live NSE fetch
        currently returns. This is the database's own record of what's actually
        on disk, so it still surfaces an expiry whose trading dates are all in
        the past (already-recorded events for it remain selectable/editable).
        """
        db_name = self.ensure_schema(symbol)
        rows = self._dbm.get_records(
            db_name, SNAPSHOTS_TABLE,
            where={'symbol': self._identity_symbol(symbol)},
        )
        seen = set()
        for r in rows:
            e = str(r.get('expiry') or '').strip()
            if e:
                seen.add(e)
        return sorted(seen, key=self._expiry_mmdd)

    def get_snapshot_times_for_date(self, symbol: str, date_value, expiry: Optional[str] = None) -> List[str]:
        """Return unique stored market times for symbol/date/(optional) expiry."""
        db_name = self.ensure_schema(symbol)
        date_str = self._to_date_str(date_value)
        where = {"symbol": self._identity_symbol(symbol), "trading_date": date_str}
        if expiry:
            where["expiry"] = str(expiry).strip()
        rows = self._dbm.get_records(
            db_name, SNAPSHOTS_TABLE, where=where,
            order_by="market_timestamp_sort", ascending=True,
        )
        out, seen = [], set()
        for r in rows:
            value = str(r.get("market_timestamp_sort") or "")
            if len(value) >= 19:
                tm = value[11:19]
                if tm not in seen:
                    seen.add(tm); out.append(tm)
        return out

    def get_nearest_snapshots(self, symbol: str, date_value, time_value: str,
                              limit: int = 12, expiry: Optional[str] = None) -> List[Dict[str, Any]]:
        """Return nearest stored snapshots for symbol/date/time, optionally one expiry."""
        date_str = self._to_date_str(date_value)
        time_str = str(time_value).strip() or '00:00:00'
        if len(time_str) == 5:
            time_str += ':00'
        target = f'{date_str} {time_str}'
        db_name = self.ensure_schema(symbol)
        where = {'symbol': self._identity_symbol(symbol), 'trading_date': date_str}
        if expiry:
            where['expiry'] = str(expiry).strip()
        rows = self._dbm.get_records(db_name, SNAPSHOTS_TABLE, where=where,
                                     order_by='market_timestamp_sort', ascending=True)
        def dist(r):
            try:
                return abs((datetime.strptime(str(r.get('market_timestamp_sort')), '%Y-%m-%d %H:%M:%S') -
                            datetime.strptime(target, '%Y-%m-%d %H:%M:%S')).total_seconds())
            except Exception:
                return 10**30
        return sorted(rows, key=lambda r: (dist(r), str(r.get('market_timestamp_sort') or ''),
                                           int(r.get('snapshot_id') or 0)))[:max(1, int(limit))]

    def get_snapshots_between_uids(self, symbol: str, start_uid: str, end_uid: str, expiry: Optional[str] = None) -> List[Dict[str, Any]]:
        """Return all actual snapshots chronologically between two UIDs, inclusive."""
        a=self.get_snapshot_by_uid(start_uid); b=self.get_snapshot_by_uid(end_uid)
        if not a or not b: return []
        rows=self.get_snapshots_in_range(symbol,a.get("market_timestamp_sort") or a.get("market_timestamp"),b.get("market_timestamp_sort") or b.get("market_timestamp"))
        if expiry:
            rows=[r for r in rows if str(r.get("expiry") or "").strip()==str(expiry).strip()]
        return rows

    def get_option_strikes_for_event(self, symbol: str, date_value, time_value: str,
                                     expiry: Optional[str] = None,
                                     snapshot_uid: Optional[str] = None) -> List[Dict[str, Any]]:
        """Resolve the option strike universe for Event creation.

        The UI may have an Event move time but no explicit Snapshot-ID selection.
        Resolve the nearest stored snapshot for the requested symbol and expiry,
        then return that snapshot's complete strike universe.  If an explicit
        snapshot UID is supplied it is authoritative.  This keeps the option
        selector independent of the shared/mixed raw DB layout.
        """
        symbol = self._identity_symbol(symbol)
        requested_expiry = str(expiry or '').strip()
        header = None
        if snapshot_uid:
            header = self.get_snapshot_by_uid(snapshot_uid)
            if header and str(header.get('symbol') or '').upper() != symbol:
                header = None
            if header and requested_expiry and str(header.get('expiry') or '').strip() != requested_expiry:
                # The explicit snapshot is still valid evidence, but it belongs
                # to a different expiry than the currently selected option series.
                header = None

        if header is None:
            rows = self.get_nearest_snapshots(symbol, date_value, time_value,
                                              limit=12, expiry=(requested_expiry or None))
            if not rows and requested_expiry:
                # Graceful fallback for a UI race where the expiry selector has
                # not refreshed yet.  The resolved header's own expiry is then
                # used; we never mix strikes from another snapshot.
                rows = self.get_nearest_snapshots(symbol, date_value, time_value,
                                                  limit=12, expiry=None)
                rows = [r for r in rows if not requested_expiry or
                        str(r.get('expiry') or '').strip() == requested_expiry]
            header = rows[0] if rows else None

        if not header or header.get('snapshot_id') is None:
            return []
        strikes = self.get_strikes_for_snapshot(symbol, int(header['snapshot_id']))
        return sorted(
            [dict(r) for r in strikes if r.get('strike') is not None],
            key=lambda r: float(r.get('strike')),
        )

    def get_strikes_for_snapshot(self, symbol: str, snapshot_id: int) -> List[Dict[str, Any]]:
        """The full raw option chain (every strike) for one stored
        snapshot, ordered by strike."""
        db_name = self.ensure_schema(symbol)
        return self._dbm.get_records(
            db_name, STRIKES_TABLE, where={"snapshot_id": snapshot_id}, order_by="strike")

    def get_full_chain(self, symbol: str, expiry: str, market_timestamp: str) -> Optional[Dict[str, Any]]:
        """Complete raw option-chain reconstruction for one exact market
        timestamp: the snapshot header plus every one of its CE/PE
        strike rows, in a single call. Returns None if no snapshot
        exists for that (symbol, expiry, market_timestamp) identity.

        This is the read-side mirror of `store_snapshot` -- it never
        recomputes or reinterprets anything; it only reassembles exactly
        what was written (header row + strikes.raw_payload untouched).
        """
        header = self.get_snapshot(symbol, expiry, market_timestamp)
        if header is None:
            return None
        strikes = self.get_strikes_for_snapshot(symbol, header["snapshot_id"])
        return {"snapshot": header, "strikes": strikes}

    def backfill_greeks(self, symbol=None, start_timestamp=None, end_timestamp=None):
        """Backfill quality-gated Greeks for existing historical snapshots."""
        symbols = [str(symbol).upper()] if symbol else [""]
        db_name = self.ensure_schema("")
        headers = []
        if start_timestamp is not None and end_timestamp is not None:
            headers = self.get_snapshots_in_range("", start_timestamp, end_timestamp)
        else:
            headers = self._dbm.get_records(
                db_name, SNAPSHOTS_TABLE, order_by="market_timestamp_sort", ascending=True
            )
        updated = 0
        refused = 0
        for header in headers:
            if symbol and str(header.get("symbol","")).upper() != str(symbol).upper():
                continue
            rows = self.get_strikes_for_snapshot("", header["snapshot_id"])
            conn = self._dbm.open_database(db_name)
            for row in rows:
                mapped = dict(row)
                mapped = self._enrich_strike_greeks(
                    type("SnapshotProxy", (), {
                        "symbol": header.get("symbol"),
                        "underlying_value": header.get("underlying_value"),
                        "expiry": header.get("expiry"),
                        "market_timestamp": header.get("market_timestamp"),
                    })(),
                    mapped,
                )
                data = {k:mapped.get(k) for k in (
                    "ce_delta","ce_gamma","ce_theta","ce_vega","ce_greeks_model","ce_greeks_quality",
                    "pe_delta","pe_gamma","pe_theta","pe_vega","pe_greeks_model","pe_greeks_quality"
                )}
                self._dbm.update_record(db_name, STRIKES_TABLE, data, {"id": row["id"]})
                updated += 1
                if not any(str(mapped.get(f"{s}_greeks_quality","")).startswith("PASS") for s in ("ce","pe")):
                    refused += 1
        return {"updated_rows": updated, "rows_with_no_ready_greeks": refused}

    def export_raw_window(self, path, symbol, start_timestamp, end_timestamp, expiry=None):
        """Export the exact raw snapshot window [start, end], preserving the full chain.

        One CSV row represents one stored strike observation. Snapshot header fields
        are repeated so the export is self-contained and suitable for ground-test
        archiving/replay. No derived intelligence fields are substituted.
        """
        field_order = [
            "snapshot_uid","snapshot_id","symbol","expiry","mode","trading_date",
            "market_timestamp","fetch_timestamp","underlying_value","source",
            "strike","ce_oi","ce_chg_oi","ce_volume","ce_iv","ce_ltp","ce_chg",
            "ce_bid_qty","ce_bid","ce_ask","ce_ask_qty","pe_bid_qty","pe_bid",
            "pe_ask","pe_ask_qty","pe_chg","pe_ltp","pe_iv","pe_volume",
            "pe_chg_oi","pe_oi"
        ]
        symbol = str(symbol or "").strip().upper()
        if not symbol:
            raise ValueError("symbol is required")
        start = str(start_timestamp).strip()
        end = str(end_timestamp).strip()
        if not start or not end:
            raise ValueError("start_timestamp and end_timestamp are required")
        if self._normalize_sort_bound(end) < self._normalize_sort_bound(start):
            raise ValueError("end_timestamp must be after start_timestamp")

        headers = self.get_snapshots_in_range(symbol, start, end)
        if expiry:
            expiry = str(expiry).strip()
            headers = [h for h in headers if str(h.get("expiry") or "").strip() == expiry]

        written = snapshots = 0
        with open(path, "w", newline="", encoding="utf-8-sig") as fh:
            writer = csv.DictWriter(fh, fieldnames=field_order, extrasaction="ignore")
            writer.writeheader()
            for h in headers:
                strikes = self.get_strikes_for_snapshot(symbol, int(h["snapshot_id"]))
                snapshots += 1
                for st in strikes:
                    row = {k: h.get(k) for k in field_order if k in h}
                    row.update({k: st.get(k) for k in field_order if k in st})
                    writer.writerow(row)
                    written += 1
        return {"snapshots": snapshots, "rows": written, "path": str(path),
                "start": start, "end": end, "symbol": symbol, "expiry": expiry}

    def export_csv_range(self, path, start_date, end_date, symbols=None, expiries=None):
        """Export existing market_raw data without creating another database.

        One CSV row represents one stored snapshot strike. Header fields are
        repeated on each row so the file is self-contained and re-importable.
        """
        field_order = [
            "snapshot_uid","symbol","expiry","mode","trading_date",
            "market_timestamp","fetch_timestamp","underlying_value","source",
            "strike","ce_oi","ce_chg_oi","ce_volume","ce_iv","ce_ltp","ce_chg",
            "ce_bid_qty","ce_bid","ce_ask","ce_ask_qty","pe_bid_qty","pe_bid",
            "pe_ask","pe_ask_qty","pe_chg","pe_ltp","pe_iv","pe_volume",
            "pe_chg_oi","pe_oi"
        ]
        start = str(start_date).strip()
        end = str(end_date).strip()
        symbols = [str(x).strip().upper() for x in (symbols or []) if str(x).strip()]
        expiries = [str(x).strip() for x in (expiries or []) if str(x).strip()]
        written = 0
        snapshots = 0
        with open(path, "w", newline="", encoding="utf-8-sig") as fh:
            writer = csv.DictWriter(fh, fieldnames=field_order, extrasaction="ignore")
            writer.writeheader()
            # Current architecture uses the single approved market_raw.db.
            # Symbol filtering happens against the snapshot header rows.
            db_names = ["market_raw"]
            for db_name in db_names:
                try:
                    rows = self._dbm.get_records(
                        db_name, SNAPSHOTS_TABLE,
                        order_by="market_timestamp_sort", ascending=True
                    )
                except Exception:
                    continue
                for h in rows:
                    td = str(h.get("trading_date") or "")
                    if td < start or td > end:
                        continue
                    if symbols and str(h.get("symbol") or "").upper() not in symbols:
                        continue
                    if expiries and str(h.get("expiry") or "") not in expiries:
                        continue
                    strikes = self._dbm.get_records(
                        db_name, STRIKES_TABLE,
                        where={"snapshot_id": h.get("snapshot_id")},
                        order_by="strike", ascending=True
                    )
                    if not strikes:
                        strikes = [{}]
                    snapshots += 1
                    for st in strikes:
                        row = {
                            "snapshot_uid": h.get("snapshot_uid"),
                            "symbol": h.get("symbol"),
                            "expiry": h.get("expiry"),
                            "mode": h.get("mode"),
                            "trading_date": h.get("trading_date"),
                            "market_timestamp": h.get("market_timestamp"),
                            "fetch_timestamp": h.get("fetch_timestamp"),
                            "underlying_value": h.get("underlying_value"),
                            "source": h.get("source") or "NSE",
                        }
                        row.update({k: st.get(k) for k in field_order if k in st})
                        writer.writerow(row)
                        written += 1
        return {"snapshots": snapshots, "rows": written, "path": str(path)}

    def list_recorded_snapshots(self, start_date=None, end_date=None, symbols=None, expiries=None):
        """Header-only index of everything recorded: a list of dicts with
        instrument, expiry, date, time, market_timestamp (exact stored value)
        and underlying_value, sorted by instrument, expiry, date, time.
        No strike rows are read, so this stays fast on a large history."""
        start = str(start_date or "").strip()
        end = str(end_date or "").strip()
        symbols = [str(x).strip().upper() for x in (symbols or []) if str(x).strip()]
        expiries = [str(x).strip() for x in (expiries or []) if str(x).strip()]
        rows = self._dbm.get_records(
            "market_raw", SNAPSHOTS_TABLE,
            order_by="market_timestamp_sort", ascending=True
        )
        out = []
        for h in rows:
            sym = str(h.get("symbol") or "")
            exp = str(h.get("expiry") or "")
            ts = str(h.get("market_timestamp") or "").strip()
            parts = ts.replace("T", " ").split(" ")
            d = str(h.get("trading_date") or "") or (parts[0] if parts else "")
            t = parts[1].split(".")[0].split("+")[0] if len(parts) > 1 else ""
            if start and d < start:
                continue
            if end and d > end:
                continue
            if symbols and sym.upper() not in symbols:
                continue
            if expiries and exp not in expiries:
                continue
            out.append({"instrument": sym, "expiry": exp, "date": d, "time": t,
                        "market_timestamp": ts,
                        "underlying_value": h.get("underlying_value")})
        out.sort(key=lambda r: (r["instrument"], r["expiry"], r["date"], r["time"]))
        return out

    def export_recorded_index_csv(self, path, start_date=None, end_date=None, symbols=None, expiries=None):
        """CSV of recorded snapshots: instrument, expiry, date, time (one row each)."""
        recs = self.list_recorded_snapshots(start_date, end_date, symbols, expiries)
        with open(path, "w", newline="", encoding="utf-8-sig") as fh:
            writer = csv.writer(fh)
            writer.writerow(["instrument", "expiry", "date", "time"])
            writer.writerows([(r["instrument"], r["expiry"], r["date"], r["time"]) for r in recs])
        return {"rows": len(recs), "path": str(path)}

    def import_csv(self, path):
        """Import a previously exported QuantLens raw CSV into market_raw.

        Existing data is never deleted. Exact same Symbol+Expiry+Timestamp
        with the same reconstructed payload is skipped by store_snapshot;
        changed payload replaces that single market observation.
        """
        groups = {}
        with open(path, "r", newline="", encoding="utf-8-sig") as fh:
            reader = csv.DictReader(fh)
            required = {"symbol","expiry","market_timestamp","trading_date"}
            if not required.issubset(set(reader.fieldnames or [])):
                raise ValueError("CSV is missing required raw snapshot columns")
            for row in reader:
                key = (
                    str(row.get("symbol") or "").strip().upper(),
                    str(row.get("expiry") or "").strip(),
                    str(row.get("market_timestamp") or "").strip(),
                )
                groups.setdefault(key, []).append(row)

        imported = skipped = replaced = errors = 0
        for (symbol, expiry, market_ts), rows in groups.items():
            try:
                strike_rows = []
                for r in rows:
                    mapped = {}
                    for col in (
                        "strike","ce_oi","ce_chg_oi","ce_volume","ce_iv","ce_ltp","ce_chg",
                        "ce_bid_qty","ce_bid","ce_ask","ce_ask_qty","pe_bid_qty","pe_bid",
                        "pe_ask","pe_ask_qty","pe_chg","pe_ltp","pe_iv","pe_volume",
                        "pe_chg_oi","pe_oi"
                    ):
                        if col in r and r[col] not in ("", None):
                            mapped[col] = self._coerce_csv_number(r[col])
                    # store_snapshot expects parser column names, not DB names.
                    reverse = {
                        "strike":"Strike","ce_oi":"CE_OI","ce_chg_oi":"CE_ChgOI",
                        "ce_volume":"CE_Volume","ce_iv":"CE_IV","ce_ltp":"CE_LTP",
                        "ce_chg":"CE_Chng","ce_bid_qty":"CE_BidQty","ce_bid":"CE_Bid",
                        "ce_ask":"CE_Ask","ce_ask_qty":"CE_AskQty","pe_bid_qty":"PE_BidQty",
                        "pe_bid":"PE_Bid","pe_ask":"PE_Ask","pe_ask_qty":"PE_AskQty",
                        "pe_chg":"PE_Chng","pe_ltp":"PE_LTP","pe_iv":"PE_IV",
                        "pe_volume":"PE_Volume","pe_chg_oi":"PE_ChgOI","pe_oi":"PE_OI"
                    }
                    strike_rows.append({reverse[k]: v for k, v in mapped.items()})
                raw_payload = {
                    "imported_from": os.path.basename(str(path)),
                    "market_timestamp": market_ts,
                    "symbol": symbol,
                    "expiry": expiry,
                    "rows": strike_rows,
                }
                from models.raw_snapshot import RawSnapshot
                snap = RawSnapshot(
                    symbol=symbol, expiry=expiry,
                    mode=str(rows[0].get("mode") or "Imported"),
                    market_timestamp=market_ts,
                    fetch_timestamp=str(rows[0].get("fetch_timestamp") or market_ts),
                    underlying_value=self._coerce_csv_number(rows[0].get("underlying_value")),
                    strikes=strike_rows,
                    raw_payload=raw_payload,
                    source=str(rows[0].get("source") or "IMPORT"),
                )
                result = self.store_snapshot(snap)
                if result.get("status") == "stored":
                    imported += 1
                elif result.get("status") == "duplicate":
                    skipped += 1
                elif result.get("status") == "error":
                    errors += 1
                else:
                    replaced += 1
            except Exception as exc:
                logger.exception("CSV import failed for %s %s @ %s", symbol, expiry, market_ts)
                errors += 1
        return {"imported": imported, "skipped": skipped, "replaced": replaced, "errors": errors}

    @staticmethod
    def _coerce_csv_number(value):
        if value in (None, ""):
            return None
        try:
            f = float(str(value).strip())
            return int(f) if f.is_integer() else f
        except Exception:
            return value

    def import_option_database(self, source_path, progress_callback=None):
        """Migrate an earlier QuantLens SQLite option/raw database locally.

        The source DB is read-only. Data is merged into the existing
        application-wide market_raw database; nothing in the current DB is
        deleted. Identity is Symbol + Expiry + Market Timestamp. Existing
        identical observations are skipped. This is designed for large
        (hundreds of MB) local databases, so the file never needs to be
        uploaded or converted to CSV first.
        """
        source = Path(source_path).expanduser().resolve()
        if not source.exists() or not source.is_file():
            raise FileNotFoundError(f"Database not found: {source}")
        if source.suffix.lower() not in {".db", ".sqlite", ".sqlite3"}:
            raise ValueError("Please select a SQLite database (.db/.sqlite/.sqlite3).")

        self.ensure_schema("")
        src = _sqlite_readonly_connect(source)
        src.row_factory = sqlite3.Row
        current = self._dbm.open_database(RAW_DB_NAME)
        current.row_factory = sqlite3.Row
        # FIX: store_snapshot() (live acquisition) takes RAW_DB_NAME's
        # per-database lock for its whole write; this import worker wrote to
        # the same connection completely unlocked. Running an import while
        # Live is on lets the two race on commit/rollback of the same
        # sqlite3.Connection, which corrupts its transaction bookkeeping
        # rather than failing as ordinary lock contention -- surfacing as
        # "OperationalError: cannot commit - no transaction is active" at a
        # call site that did nothing wrong. Held for the whole import loop,
        # released in the existing `finally` below, matching store_snapshot's
        # own lock scope.
        _import_lock = self._dbm._get_lock(RAW_DB_NAME)
        _import_lock.acquire()

        def tables(conn):
            return {
                r[0] for r in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }

        def cols(conn, table):
            return {
                r[1] for r in conn.execute(
                    f'PRAGMA table_info("{table}")'
                ).fetchall()
            }

        def choose(candidates, available):
            for name in candidates:
                if name in available:
                    return name
            return None

        stables = tables(src)
        snap_table = choose(
            ["snapshots", "raw_snapshots", "option_snapshots", "market_snapshots"],
            stables,
        )
        strike_table = choose(
            ["raw_strikes", "strikes", "option_chain", "option_chain_data"],
            stables,
        )
        if not snap_table or not strike_table:
            raise ValueError(
                "Could not identify the historical option-chain tables. "
                "Expected a snapshot table and a strike/option-chain table."
            )

        scols = cols(src, snap_table)
        kcols = cols(src, strike_table)
        required = {"symbol", "expiry", "market_timestamp"}
        if not required.issubset(scols):
            raise ValueError(
                f"Snapshot table '{snap_table}' is missing required columns: "
                f"{sorted(required - scols)}"
            )

        # Current schema columns are fixed by this module.
        current_snapshot_cols = set(SNAPSHOTS_COLUMNS)
        current_strike_cols = set(STRIKES_COLUMNS)

        def pick(row, names, default=None):
            for name in names:
                if name in row.keys() and row[name] is not None:
                    return row[name]
            return default

        def json_safe(v):
            if isinstance(v, bytes):
                return v.decode("utf-8", "replace")
            return v

        def hash_payload(header, strike_rows):
            payload = {
                "symbol": header["symbol"],
                "expiry": header["expiry"],
                "market_timestamp": header["market_timestamp"],
                "underlying_value": header.get("underlying_value"),
                "strikes": strike_rows,
            }
            blob = json.dumps(payload, sort_keys=True, default=str, separators=(",", ":"))
            return hashlib.sha256(blob.encode("utf-8")).hexdigest()

        total = src.execute(f'SELECT COUNT(*) FROM "{snap_table}"').fetchone()[0]
        imported = skipped = changed = errors = 0
        processed = 0

        snap_cur = src.execute(f'SELECT * FROM "{snap_table}" ORDER BY market_timestamp, rowid')
        try:
            for old in iter(snap_cur.fetchone, None):
                processed += 1
                try:
                    symbol = str(pick(old, ["symbol", "instrument", "underlying_symbol"], "") or "").strip().upper()
                    expiry = str(pick(old, ["expiry", "expiry_date"], "") or "").strip()
                    market_ts = str(pick(old, ["market_timestamp", "timestamp", "market_time", "datetime"], "") or "").strip()
                    if not symbol or not expiry or not market_ts:
                        errors += 1
                        continue

                    # Pull all strike rows belonging to the old snapshot.
                    old_sid = pick(old, ["snapshot_id", "id", "raw_snapshot_id"])
                    if "snapshot_id" in kcols and old_sid is not None:
                        strikes = src.execute(
                            f'SELECT * FROM "{strike_table}" WHERE snapshot_id=? ORDER BY strike',
                            (old_sid,),
                        ).fetchall()
                    elif "snapshot_uid" in kcols and pick(old, ["snapshot_uid"]):
                        strikes = src.execute(
                            f'SELECT * FROM "{strike_table}" WHERE snapshot_uid=? ORDER BY strike',
                            (pick(old, ["snapshot_uid"]),),
                        ).fetchall()
                    else:
                        strikes = []

                    strike_payload = []
                    for r in strikes:
                        strike_payload.append({
                            c: json_safe(r[c])
                            for c in current_strike_cols
                            if c in r.keys() and c not in {"id", "snapshot_id"}
                        })
                    content_hash = str(pick(old, ["content_hash"], "") or "")
                    if not content_hash:
                        content_hash = hash_payload(
                            {"symbol": symbol, "expiry": expiry,
                             "market_timestamp": market_ts,
                             "underlying_value": pick(old, ["underlying_value"])},
                            strike_payload,
                        )

                    existing = current.execute(
                        f'SELECT snapshot_id,content_hash,snapshot_uid FROM "{SNAPSHOTS_TABLE}" '
                        f'WHERE symbol=? AND expiry=? AND market_timestamp=?',
                        (symbol, expiry, market_ts),
                    ).fetchone()
                    if existing:
                        if str(existing["content_hash"] or "") == content_hash:
                            skipped += 1
                        else:
                            # Preserve current record rather than silently replacing
                            # live data during migration.
                            changed += 1
                        if progress_callback and (processed == 1 or processed % 100 == 0):
                            progress_callback(processed, total, imported, skipped, changed, errors)
                        continue

                    trading_date = str(pick(old, ["trading_date", "trade_date", "date"], "") or market_ts[:10])
                    uid = self._next_snapshot_uid(
                        current, symbol, expiry, trading_date, market_ts
                    )
                    now = datetime.now(timezone.utc).isoformat()
                    header = {
                        "snapshot_uid": uid,
                        "symbol": symbol,
                        "expiry": expiry,
                        "mode": pick(old, ["mode"], "Imported"),
                        "trading_date": trading_date,
                        "market_timestamp": market_ts,
                        "market_timestamp_sort": pick(old, ["market_timestamp_sort"], market_ts),
                        "fetch_timestamp": pick(old, ["fetch_timestamp"], market_ts),
                        "saved_timestamp": pick(old, ["saved_timestamp"], now),
                        "content_hash": content_hash,
                        "canonical_payload_version": pick(old, ["canonical_payload_version"], 1),
                        "validation_status": pick(old, ["validation_status"], "IMPORTED"),
                        "duplicate_of": None,
                        "underlying_value": pick(old, ["underlying_value", "underlying", "underlying_price"]),
                        "source": pick(old, ["source"], "IMPORT"),
                        "schema_version": pick(old, ["schema_version"], RAW_DB_SCHEMA_VERSION),
                        "raw_payload": pick(old, ["raw_payload", "payload"]),
                        "created_at": pick(old, ["created_at"], now),
                    }

                    hcols = [c for c in header if c in current_snapshot_cols]
                    hvals = [header[c] for c in hcols]
                    cur = current.execute(
                        f'INSERT INTO "{SNAPSHOTS_TABLE}" ({",".join(hcols)}) '
                        f'VALUES ({",".join("?" for _ in hcols)})',
                        hvals,
                    )
                    new_sid = cur.lastrowid

                    if strikes:
                        insert_cols = [c for c in current_strike_cols if c not in {"id", "snapshot_id"}]
                        for r in strikes:
                            vals = []
                            for c in insert_cols:
                                if c == "strike":
                                    v = pick(r, ["strike", "Strike", "strike_price"])
                                else:
                                    v = r[c] if c in r.keys() else None
                                vals.append(v)
                            if vals[insert_cols.index("strike")] is None:
                                continue
                            current.execute(
                                f'INSERT INTO "{STRIKES_TABLE}" '
                                f'({",".join(["snapshot_id"] + insert_cols)}) '
                                f'VALUES ({",".join(["?"] * (len(insert_cols) + 1))})',
                                [new_sid] + vals,
                            )
                    current.commit()
                    imported += 1
                except Exception:
                    current.rollback()
                    errors += 1
                    logger.exception("Historical DB import failed at source row %s", processed)

                if progress_callback and (processed == 1 or processed % 100 == 0 or processed == total):
                    progress_callback(processed, total, imported, skipped, changed, errors)
        finally:
            src.close()
            _import_lock.release()

        repair_report = self.repair_snapshot_sequences() if imported else {"changed": 0, "mapping": {}}

        return {
            "source": str(source),
            "source_snapshots": total,
            "processed": processed,
            "imported": imported,
            "skipped": skipped,
            "changed_not_replaced": changed,
            "errors": errors,
            "snapshot_uid_repaired": repair_report.get("changed", 0),
        }

    def health_check(self, symbol: str) -> Dict[str, Any]:
        db_name = self.ensure_schema(symbol)
        return self._dbm.health_check(db_name)
