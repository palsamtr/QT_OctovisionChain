#!/usr/bin/env python3
"""
Database Manager (Module 2)
============================

The single, generic interface between this application and SQLite.

This module is intentionally independent of Module 1 (the Fetch
Management System in ``chain.py``, which is complete/frozen and is not
imported, modified, or referenced here). ``DatabaseManager`` knows
nothing about option chains, symbols, or any other business concept --
it only knows how to safely create, open, read from, write to, back up,
and maintain SQLite database files, using schemas its caller supplies.

That genericness is deliberate: it is what lets the SAME class serve
every future database this application will need --

    Raw | Feature | Event | Alert | Knowledge

-- without this module (or its callers) needing to change shape. Each
future module owns its own table schema(s) and calls this class's
generic CRUD/maintenance API; this file never grows a special case for
any of them.

Design summary
---------------
- One ``DatabaseManager`` instance can hold multiple *named* databases
  open concurrently (e.g. "raw", "feature", "event"), each its own
  SQLite file, each its own connection + lock.
- A short *name* (``"raw"``) resolves to ``<base_dir>/raw.db`` by
  default; a path-like string (contains a path separator, or ends in
  ``.db``/``.sqlite``/``.sqlite3``) is used verbatim instead, so callers
  can also point at an arbitrary existing file.
- Connections are opened with ``check_same_thread=False`` and guarded
  by a per-database ``threading.RLock``, because this application fetches
  and writes from background worker threads (the same pattern
  ``chain.py`` itself uses for its own, now-superseded, ad hoc SQLite
  code). WAL journal mode is enabled by default so concurrent readers
  don't block a writer.
- Every query is parameterized (``?`` placeholders) -- table and column
  *names* are never interpolated from untrusted input; they are only
  ever taken from schema dicts the calling module itself defines in
  code, and are validated against a strict identifier pattern before
  use.
- All public methods catch ``sqlite3.Error`` and re-raise as one of the
  narrow ``DatabaseManagerError`` subclasses below, after logging the
  underlying error -- callers never see a bare ``sqlite3`` traceback,
  but also never have an error silently swallowed.
- Multi-statement writes go through ``execute_transaction()``, which
  commits once at the end and rolls back completely on any failure.

Usage
-----
    from database_manager import DatabaseManager

    dbm = DatabaseManager(base_dir="databases")

    dbm.create_table(
        "raw", "ticks",
        columns={
            "id": "INTEGER PRIMARY KEY AUTOINCREMENT",
            "symbol": "TEXT NOT NULL",
            "ts": "TEXT NOT NULL",
            "price": "REAL",
        },
        indexes=[("symbol", "ts")],
    )

    dbm.insert_record("raw", "ticks", {"symbol": "NIFTY", "ts": "...", "price": 25000.5})

    rows = dbm.get_records("raw", "ticks", where={"symbol": "NIFTY"}, limit=10)

    dbm.close_database("raw")   # or dbm.close_all() at shutdown

This module only implements the Database Manager. It contains no
feature-engineering, alerting, or other business logic.
"""

from __future__ import annotations

import logging
import os
import re
import shutil
import sqlite3
import threading
from contextlib import closing
from datetime import date, datetime, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple, Union

__all__ = [
    "DatabaseManager",
    "DatabaseManagerError",
    "DatabaseNotOpenError",
    "InvalidIdentifierError",
    "RecordNotFoundError",
    "TransactionError",
]

# --------------------------------------------------------------------------
# Logging
# --------------------------------------------------------------------------
# Library-style logging: attach a NullHandler so importing this module never
# prints anything or configures logging on the host application's behalf.
# The host app (or the __main__ smoke test at the bottom of this file) can
# call logging.basicConfig(...) / attach its own handler to "database_manager"
# to see log output.
logger = logging.getLogger("database_manager")
logger.addHandler(logging.NullHandler())

# Identifiers (database names, table names, column names) are restricted to
# this pattern before ever being placed into a SQL string via f-string/format
# (values themselves always go through parameterized "?" placeholders --
# this check exists solely to keep identifiers, which SQLite's parameter
# binding cannot cover, safe).
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

_PATH_LIKE_RE = re.compile(r"[\\/]|\.(db|sqlite3?|sqlite)$", re.IGNORECASE)


# --------------------------------------------------------------------------
# Exceptions
# --------------------------------------------------------------------------

# Three-Database Architecture: normal operation uses only market_raw,
# event_raw, and forensic_relationship. "event_context" stays allowlisted
# solely so QuantlenseEngine._migrate_legacy_event_context_db() can open
# and read a prior installation's leftover event_context.db file during
# its one-time migration into event_raw.db -- no other code path opens it.
ALLOWED_DATABASES = frozenset({"market_raw", "event_raw", "event_context", "forensic_relationship", "market_raw.db", "event_raw.db", "event_context.db", "forensic_relationship.db"})

class DatabaseManagerError(Exception):
    """Base class for every error this module raises."""


class InvalidIdentifierError(DatabaseManagerError):
    """Raised when a database/table/column name fails identifier validation."""


class DatabaseNotOpenError(DatabaseManagerError):
    """Raised when an operation needs an open connection that isn't open."""


class RecordNotFoundError(DatabaseManagerError):
    """Raised by operations that require an existing record to act on."""


class TransactionError(DatabaseManagerError):
    """Raised when a multi-statement transaction fails and is rolled back."""


# --------------------------------------------------------------------------
# DatabaseManager
# --------------------------------------------------------------------------
class DatabaseManager:
    """Generic, thread-safe SQLite manager -- the only class in this
    application that is allowed to touch ``sqlite3`` directly.

    Parameters
    ----------
    base_dir:
        Directory that bare database *names* (e.g. ``"raw"``) resolve
        into (as ``<base_dir>/raw.db``). Created on first use if it
        doesn't exist. Ignored for callers that pass a path-like string
        instead of a bare name (see module docstring).
    enable_wal:
        Enable SQLite's WAL journal mode on every connection this
        manager opens. Recommended for an app with concurrent readers
        and a background writer thread; defaults to True.
    busy_timeout_seconds:
        How long a connection will wait on a lock held by another
        connection/thread before raising ``sqlite3.OperationalError``
        ("database is locked"). Defaults to 30s.
    """

    def __init__(
        self,
        base_dir: str = "databases",
        enable_wal: bool = True,
        busy_timeout_seconds: float = 30.0,
    ) -> None:
        self.base_dir = base_dir
        self.enable_wal = enable_wal
        self.busy_timeout_seconds = busy_timeout_seconds

        # name -> sqlite3.Connection
        self._connections: Dict[str, sqlite3.Connection] = {}
        # name -> per-database lock (guards that connection's cursor use)
        self._locks: Dict[str, threading.RLock] = {}
        # Guards the two dicts above themselves (open/close/registry churn)
        self._registry_lock = threading.RLock()

        logger.debug(
            "DatabaseManager initialized (base_dir=%r, wal=%s, busy_timeout=%ss)",
            base_dir, enable_wal, busy_timeout_seconds,
        )

    # ---- context manager -------------------------------------------------
    def __enter__(self) -> "DatabaseManager":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close_all()

    # ------------------------------------------------------------------
    # Path / identifier resolution
    # ------------------------------------------------------------------
    def _resolve_path(self, db_name: str) -> str:
        """Bare name -> ``<base_dir>/<name>.db``. Path-like string
        (contains a separator, or already ends in a known SQLite
        extension) -> used as-is."""
        if _PATH_LIKE_RE.search(db_name):
            return db_name
        return os.path.join(self.base_dir, f"{db_name}.db")

    @staticmethod
    def _validate_identifier(name: str, kind: str) -> str:
        """Validates a table/column name against a strict allow-list
        pattern. Raises InvalidIdentifierError rather than ever letting
        an unexpected identifier reach raw SQL string assembly."""
        if not isinstance(name, str) or not _IDENTIFIER_RE.match(name):
            raise InvalidIdentifierError(
                f"Invalid {kind} name: {name!r}. Identifiers must start with a "
                f"letter or underscore and contain only letters, digits, and "
                f"underscores."
            )
        return name

    # ------------------------------------------------------------------
    # 1/2/3/4 -- create / open / close a database, safe connection mgmt
    # ------------------------------------------------------------------
    def create_database(self, db_name: str) -> str:
        """Creates the SQLite file for ``db_name`` if it doesn't already
        exist (directories are created as needed). Idempotent -- safe to
        call on a database that already exists. Returns the resolved
        file path.
        """
        path = self._resolve_path(db_name)
        directory = os.path.dirname(path)
        if directory:
            os.makedirs(directory, exist_ok=True)

        already_existed = os.path.exists(path)
        # Opening a connection is enough to create the file on disk.
        conn = self._raw_connect(path)
        conn.close()

        logger.info(
            "Database %r %s at %r", db_name,
            "already existed" if already_existed else "created", path,
        )
        return path

    def _raw_connect(self, path: str) -> sqlite3.Connection:
        conn = sqlite3.connect(path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute(f"PRAGMA busy_timeout = {int(self.busy_timeout_seconds * 1000)}")
        if self.enable_wal:
            try:
                conn.execute("PRAGMA journal_mode = WAL")
            except sqlite3.Error as e:
                # Not fatal (e.g. some network filesystems don't support WAL) --
                # the database still works, just without WAL's concurrency benefit.
                logger.warning("Could not enable WAL mode for %r: %s", path, e)
        return conn

    def open_database(self, db_name: str, create_if_missing: bool = True) -> sqlite3.Connection:

        db_name = str(db_name).strip()
        candidate = db_name if db_name.endswith(".db") else db_name + ".db"
        if db_name not in ALLOWED_DATABASES and candidate not in ALLOWED_DATABASES:
            allowed_names = sorted(n for n in ALLOWED_DATABASES if n.endswith(".db"))
            raise ValueError(
                f"QuantLens V1 allows only {', '.join(allowed_names)}; requested {db_name!r}"
            )
        if db_name not in ALLOWED_DATABASES:
            db_name = candidate[:-3]

        """Opens (or returns the already-open) connection for
        ``db_name``. Safe to call repeatedly -- returns the same
        connection object rather than opening duplicates.
        """
        with self._registry_lock:
            if db_name in self._connections:
                return self._connections[db_name]

            path = self._resolve_path(db_name)
            if not create_if_missing and not os.path.exists(path):
                raise DatabaseNotOpenError(
                    f"Database {db_name!r} does not exist at {path!r} and "
                    f"create_if_missing=False."
                )

            directory = os.path.dirname(path)
            if directory:
                os.makedirs(directory, exist_ok=True)

            try:
                conn = self._raw_connect(path)
            except sqlite3.Error as e:
                logger.error("Failed to open database %r at %r: %s", db_name, path, e)
                raise DatabaseManagerError(f"Failed to open database {db_name!r}: {e}") from e

            self._connections[db_name] = conn
            self._locks[db_name] = threading.RLock()
            logger.info("Opened database %r at %r", db_name, path)
            return conn

    def close_database(self, db_name: str) -> None:
        """Commits any pending work and closes ``db_name``'s connection.
        A no-op (not an error) if it isn't currently open.
        """
        with self._registry_lock:
            conn = self._connections.pop(db_name, None)
            self._locks.pop(db_name, None)
        if conn is None:
            logger.debug("close_database(%r) called but it wasn't open", db_name)
            return
        try:
            conn.commit()
        except sqlite3.Error as e:
            logger.warning("Commit-before-close failed for %r: %s", db_name, e)
        finally:
            conn.close()
            logger.info("Closed database %r", db_name)

    def close_all(self) -> None:
        """Closes every currently-open database. Intended for use at
        application shutdown."""
        with self._registry_lock:
            names = list(self._connections.keys())
        for name in names:
            self.close_database(name)

    def _get_connection(self, db_name: str) -> sqlite3.Connection:
        """Internal helper used by every data-access method below.
        Auto-opens (and auto-creates, per objective #2) the database on
        first use so callers don't have to sequence
        create_database()/open_database() calls by hand for the common
        case -- while open_database()/create_database() remain available
        directly for callers that want explicit control.
        """
        with self._registry_lock:
            conn = self._connections.get(db_name)
        if conn is not None:
            return conn
        return self.open_database(db_name, create_if_missing=True)

    def _get_lock(self, db_name: str) -> threading.RLock:
        with self._registry_lock:
            lock = self._locks.get(db_name)
        if lock is None:
            # Ensures a lock exists even if _get_connection just auto-opened it
            # under a race -- open_database() always creates one, so this is
            # just a defensive fallback.
            with self._registry_lock:
                lock = self._locks.setdefault(db_name, threading.RLock())
        return lock

    # ------------------------------------------------------------------
    # 5 -- create_table
    # ------------------------------------------------------------------
    def create_table(
        self,
        db_name: str,
        table_name: str,
        columns: Mapping[str, str],
        indexes: Optional[Sequence[Union[str, Sequence[str]]]] = None,
        if_not_exists: bool = True,
    ) -> None:
        """Creates a table from a caller-supplied column specification.

        Parameters
        ----------
        columns:
            Ordered mapping of ``column_name -> SQL type/constraints``,
            e.g. ``{"id": "INTEGER PRIMARY KEY AUTOINCREMENT",
            "symbol": "TEXT NOT NULL", "value": "REAL"}``. This module
            has no opinion on schema -- every future database (Raw,
            Feature, Event, Alert, Knowledge) defines its own.
        indexes:
            Optional list of column names (single-column index) or
            tuples/lists of column names (composite index) to create
            after the table.
        if_not_exists:
            When True (default), uses ``CREATE TABLE IF NOT EXISTS`` so
            this is safe to call every time the owning module starts up.
        """
        table_name = self._validate_identifier(table_name, "table")
        if not columns:
            raise DatabaseManagerError(f"create_table({table_name!r}): columns cannot be empty")

        col_defs = []
        for col_name, col_type in columns.items():
            col_name = self._validate_identifier(col_name, "column")
            if not isinstance(col_type, str) or not col_type.strip():
                raise DatabaseManagerError(
                    f"create_table({table_name!r}): column {col_name!r} has an "
                    f"empty/invalid type definition"
                )
            # col_type is a schema-definition string written by the calling
            # module's own source code (e.g. "TEXT NOT NULL"), not
            # user/network input -- it is deliberately not parameterizable
            # since SQL DDL doesn't support bind parameters for types.
            col_defs.append(f'"{col_name}" {col_type}')

        exists_clause = "IF NOT EXISTS " if if_not_exists else ""
        ddl = f'CREATE TABLE {exists_clause}"{table_name}" ({", ".join(col_defs)})'

        conn = self._get_connection(db_name)
        lock = self._get_lock(db_name)
        try:
            with lock:
                conn.execute(ddl)
                if indexes:
                    for idx_cols in indexes:
                        if isinstance(idx_cols, str):
                            idx_cols = (idx_cols,)
                        idx_cols = [self._validate_identifier(c, "column") for c in idx_cols]
                        idx_name = f'idx_{table_name}_{"_".join(idx_cols)}'
                        cols_sql = ", ".join(f'"{c}"' for c in idx_cols)
                        conn.execute(
                            f'CREATE INDEX IF NOT EXISTS "{idx_name}" '
                            f'ON "{table_name}" ({cols_sql})'
                        )
                conn.commit()
        except sqlite3.Error as e:
            conn.rollback()
            logger.error("create_table(%r, %r) failed: %s", db_name, table_name, e)
            raise DatabaseManagerError(f"create_table failed: {e}") from e

        logger.info("Ensured table %r exists in database %r", table_name, db_name)

    # ------------------------------------------------------------------
    # WHERE-clause builder shared by the read/update/delete/exists methods
    # ------------------------------------------------------------------
    @classmethod
    def _build_where(cls, where: Optional[Mapping[str, Any]]) -> Tuple[str, List[Any]]:
        """Builds a parameterized ``WHERE col1 = ? AND col2 = ?`` clause
        (empty string if ``where`` is empty/None) plus its bound values,
        in a stable column order.

        A value of ``None`` in ``where`` matches SQL ``IS NULL``
        correctly (``col = ?`` with a bound NULL never matches in SQL,
        so this is handled specially).
        """
        if not where:
            return "", []
        clauses = []
        params: List[Any] = []
        for col, val in where.items():
            col = cls._validate_identifier(col, "column")
            if val is None:
                clauses.append(f'"{col}" IS NULL')
            else:
                clauses.append(f'"{col}" = ?')
                params.append(val)
        return " WHERE " + " AND ".join(clauses), params

    @staticmethod
    def _row_to_dict(row: Optional[sqlite3.Row]) -> Optional[Dict[str, Any]]:
        return dict(row) if row is not None else None

    @staticmethod
    def _normalize_datetime(value: Union[str, date, datetime]) -> str:
        """Accepts a str (used as-is) or a date/datetime object
        (formatted to ISO 8601), so callers can pass either."""
        if isinstance(value, (date, datetime)):
            return value.isoformat(sep=" ") if isinstance(value, datetime) else value.isoformat()
        return str(value)

    # ------------------------------------------------------------------
    # 5 -- insert / update / delete / exists / get / get(s)
    # ------------------------------------------------------------------
    def insert_record(self, db_name: str, table_name: str, data: Mapping[str, Any]) -> int:
        """Inserts one row. Returns the new row's ``rowid``
        (``cursor.lastrowid``)."""
        table_name = self._validate_identifier(table_name, "table")
        if not data:
            raise DatabaseManagerError("insert_record: data cannot be empty")

        cols = [self._validate_identifier(c, "column") for c in data.keys()]
        placeholders = ", ".join("?" for _ in cols)
        col_sql = ", ".join(f'"{c}"' for c in cols)
        sql = f'INSERT INTO "{table_name}" ({col_sql}) VALUES ({placeholders})'
        values = list(data.values())

        conn = self._get_connection(db_name)
        lock = self._get_lock(db_name)
        try:
            with lock:
                cur = conn.execute(sql, values)
                conn.commit()
                return cur.lastrowid
        except sqlite3.Error as e:
            conn.rollback()
            logger.error("insert_record(%r, %r) failed: %s", db_name, table_name, e)
            raise DatabaseManagerError(f"insert_record failed: {e}") from e

    def update_record(
        self,
        db_name: str,
        table_name: str,
        data: Mapping[str, Any],
        where: Mapping[str, Any],
    ) -> int:
        """Updates rows matching ``where`` with the columns/values in
        ``data``. Returns the number of rows affected.

        ``where`` is required and must be non-empty -- this method
        deliberately refuses to run an unconditional UPDATE (use
        ``execute_transaction`` directly if a full-table update is ever
        genuinely intended).
        """
        table_name = self._validate_identifier(table_name, "table")
        if not data:
            raise DatabaseManagerError("update_record: data cannot be empty")
        if not where:
            raise DatabaseManagerError(
                "update_record: where cannot be empty (refusing an unconditional UPDATE)"
            )

        set_cols = [self._validate_identifier(c, "column") for c in data.keys()]
        set_sql = ", ".join(f'"{c}" = ?' for c in set_cols)
        where_sql, where_params = self._build_where(where)
        sql = f'UPDATE "{table_name}" SET {set_sql}{where_sql}'
        params = list(data.values()) + where_params

        conn = self._get_connection(db_name)
        lock = self._get_lock(db_name)
        try:
            with lock:
                cur = conn.execute(sql, params)
                conn.commit()
                return cur.rowcount
        except sqlite3.Error as e:
            conn.rollback()
            logger.error("update_record(%r, %r) failed: %s", db_name, table_name, e)
            raise DatabaseManagerError(f"update_record failed: {e}") from e

    def delete_record(self, db_name: str, table_name: str, where: Mapping[str, Any]) -> int:
        """Deletes rows matching ``where``. Returns the number of rows
        deleted. ``where`` is required, for the same reason as
        ``update_record`` (refuses an unconditional DELETE)."""
        table_name = self._validate_identifier(table_name, "table")
        if not where:
            raise DatabaseManagerError(
                "delete_record: where cannot be empty (refusing an unconditional DELETE)"
            )

        where_sql, where_params = self._build_where(where)
        sql = f'DELETE FROM "{table_name}"{where_sql}'

        conn = self._get_connection(db_name)
        lock = self._get_lock(db_name)
        try:
            with lock:
                cur = conn.execute(sql, where_params)
                conn.commit()
                return cur.rowcount
        except sqlite3.Error as e:
            conn.rollback()
            logger.error("delete_record(%r, %r) failed: %s", db_name, table_name, e)
            raise DatabaseManagerError(f"delete_record failed: {e}") from e

    def record_exists(self, db_name: str, table_name: str, where: Mapping[str, Any]) -> bool:
        """Returns True if at least one row matches ``where``."""
        table_name = self._validate_identifier(table_name, "table")
        where_sql, where_params = self._build_where(where)
        sql = f'SELECT 1 FROM "{table_name}"{where_sql} LIMIT 1'

        conn = self._get_connection(db_name)
        lock = self._get_lock(db_name)
        try:
            with lock:
                cur = conn.execute(sql, where_params)
                return cur.fetchone() is not None
        except sqlite3.Error as e:
            logger.error("record_exists(%r, %r) failed: %s", db_name, table_name, e)
            raise DatabaseManagerError(f"record_exists failed: {e}") from e

    def get_record(
        self, db_name: str, table_name: str, where: Mapping[str, Any]
    ) -> Optional[Dict[str, Any]]:
        """Returns the first row matching ``where`` as a dict, or None
        if no row matches."""
        table_name = self._validate_identifier(table_name, "table")
        where_sql, where_params = self._build_where(where)
        sql = f'SELECT * FROM "{table_name}"{where_sql} LIMIT 1'

        conn = self._get_connection(db_name)
        lock = self._get_lock(db_name)
        try:
            with lock:
                cur = conn.execute(sql, where_params)
                return self._row_to_dict(cur.fetchone())
        except sqlite3.Error as e:
            logger.error("get_record(%r, %r) failed: %s", db_name, table_name, e)
            raise DatabaseManagerError(f"get_record failed: {e}") from e

    def get_records(
        self,
        db_name: str,
        table_name: str,
        where: Optional[Mapping[str, Any]] = None,
        order_by: Optional[str] = None,
        ascending: bool = True,
        limit: Optional[int] = None,
        offset: Optional[int] = None,
        columns: Optional[Sequence[str]] = None,
    ) -> List[Dict[str, Any]]:
        """Returns every row matching ``where`` (all rows if
        ``where`` is None/empty) as a list of dicts.

        ``columns`` (optional) restricts the SELECT to those columns -- a pure
        speed-up for callers that only need a few fields of wide rows (large
        JSON blobs). ``None`` keeps the original ``SELECT *``.
        """
        table_name = self._validate_identifier(table_name, "table")
        where_sql, where_params = self._build_where(where)
        if columns:
            col_sql = ", ".join(f'"{self._validate_identifier(c, "column")}"' for c in columns)
        else:
            col_sql = "*"
        sql = f'SELECT {col_sql} FROM "{table_name}"{where_sql}'
        if order_by:
            order_by = self._validate_identifier(order_by, "column")
            sql += f' ORDER BY "{order_by}" {"ASC" if ascending else "DESC"}'
        if limit is not None:
            sql += " LIMIT ?"
            where_params = where_params + [int(limit)]
            if offset is not None:
                sql += " OFFSET ?"
                where_params = where_params + [int(offset)]

        conn = self._get_connection(db_name)
        lock = self._get_lock(db_name)
        try:
            with lock:
                cur = conn.execute(sql, where_params)
                return [dict(row) for row in cur.fetchall()]
        except sqlite3.Error as e:
            logger.error("get_records(%r, %r) failed: %s", db_name, table_name, e)
            raise DatabaseManagerError(f"get_records failed: {e}") from e

    # ------------------------------------------------------------------
    # Date / time range convenience readers
    # ------------------------------------------------------------------
    def get_records_by_date(
        self,
        db_name: str,
        table_name: str,
        date_column: str,
        target_date: Union[str, date, datetime],
        order_by: Optional[str] = None,
        ascending: bool = True,
    ) -> List[Dict[str, Any]]:
        """Returns every row whose ``date_column`` falls on
        ``target_date`` (calendar day), regardless of whether that
        column stores a bare date or a full timestamp -- matching is
        done via SQLite's ``date()`` function, so ``"2024-01-05"`` and
        ``"2024-01-05 14:30:00"`` both match ``target_date="2024-01-05"``.
        """
        table_name = self._validate_identifier(table_name, "table")
        date_column = self._validate_identifier(date_column, "column")
        target = self._normalize_datetime(target_date)
        # Keep only the date portion if a full datetime/timestamp was passed.
        target = target.split(" ")[0].split("T")[0]

        sql = f'SELECT * FROM "{table_name}" WHERE date("{date_column}") = ?'
        params: List[Any] = [target]
        if order_by:
            order_by = self._validate_identifier(order_by, "column")
            sql += f' ORDER BY "{order_by}" {"ASC" if ascending else "DESC"}'

        conn = self._get_connection(db_name)
        lock = self._get_lock(db_name)
        try:
            with lock:
                cur = conn.execute(sql, params)
                return [dict(row) for row in cur.fetchall()]
        except sqlite3.Error as e:
            logger.error("get_records_by_date(%r, %r) failed: %s", db_name, table_name, e)
            raise DatabaseManagerError(f"get_records_by_date failed: {e}") from e

    def get_records_by_time_range(
        self,
        db_name: str,
        table_name: str,
        time_column: str,
        start_time: Union[str, date, datetime],
        end_time: Union[str, date, datetime],
        order_by: Optional[str] = None,
        ascending: bool = True,
        inclusive: bool = True,
        where: Optional[Mapping[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """Returns every row whose ``time_column`` falls within
        ``[start_time, end_time]`` (inclusive by default). Accepts str,
        date, or datetime for the bounds; both are normalized to ISO
        8601 strings, which sort/compare correctly against
        ``TEXT``-stored ISO timestamps in SQLite.
        """
        table_name = self._validate_identifier(table_name, "table")
        time_column = self._validate_identifier(time_column, "column")
        start = self._normalize_datetime(start_time)
        end = self._normalize_datetime(end_time)

        op_lo, op_hi = (">=", "<=") if inclusive else (">", "<")
        sql = f'SELECT * FROM "{table_name}" WHERE "{time_column}" {op_lo} ? AND "{time_column}" {op_hi} ?'
        params: List[Any] = [start, end]
        extra_sql, extra_params = self._build_where(where)
        if extra_sql:
            sql += extra_sql.replace(" WHERE ", " AND ")
            params.extend(extra_params)
        if order_by:
            order_by = self._validate_identifier(order_by, "column")
            sql += f' ORDER BY "{order_by}" {"ASC" if ascending else "DESC"}'

        conn = self._get_connection(db_name)
        lock = self._get_lock(db_name)
        try:
            with lock:
                cur = conn.execute(sql, params)
                return [dict(row) for row in cur.fetchall()]
        except sqlite3.Error as e:
            logger.error("get_records_by_time_range(%r, %r) failed: %s", db_name, table_name, e)
            raise DatabaseManagerError(f"get_records_by_time_range failed: {e}") from e

    # ------------------------------------------------------------------
    # Transactions
    # ------------------------------------------------------------------
    def execute_transaction(
        self,
        db_name: str,
        statements: Sequence[Tuple[str, Optional[Sequence[Any]]]],
    ) -> None:
        """Executes multiple parameterized statements as a single
        atomic transaction: all succeed and are committed together, or
        (on any failure) all are rolled back and the original error is
        raised as ``TransactionError``.

        Parameters
        ----------
        statements:
            Sequence of ``(sql, params)`` pairs. ``sql`` must use ``?``
            placeholders for every value; ``params`` may be ``None``/
            omitted values for a parameterless statement.

        This is the generic building block future modules use for
        multi-table writes that must be all-or-nothing (e.g. inserting
        into both an Event table and a related Alert table together) --
        this module has no opinion on what those statements are.
        """
        if not statements:
            return

        conn = self._get_connection(db_name)
        lock = self._get_lock(db_name)
        try:
            with lock:
                try:
                    for sql, params in statements:
                        conn.execute(sql, params or [])
                    conn.commit()
                except sqlite3.Error as e:
                    conn.rollback()
                    logger.error(
                        "execute_transaction(%r) failed, rolled back %d statement(s): %s",
                        db_name, len(statements), e,
                    )
                    raise TransactionError(f"Transaction failed and was rolled back: {e}") from e
        except TransactionError:
            raise
        except sqlite3.Error as e:  # pragma: no cover - defensive
            logger.error("execute_transaction(%r) failed outside statement loop: %s", db_name, e)
            raise TransactionError(f"Transaction failed: {e}") from e

        logger.debug("execute_transaction(%r): committed %d statement(s)", db_name, len(statements))

    # ------------------------------------------------------------------
    # Maintenance
    # ------------------------------------------------------------------
    def backup_database(self, db_name: str, backup_path: Optional[str] = None) -> str:
        """Creates a consistent, point-in-time copy of ``db_name`` using
        SQLite's native online backup API (safe to call while the
        database is open and being written to). Returns the backup file
        path.

        If ``backup_path`` is omitted, the backup is written next to the
        source database as ``<name>_backup_<UTC timestamp>.db``.
        """
        conn = self._get_connection(db_name)
        lock = self._get_lock(db_name)

        source_path = self._resolve_path(db_name)
        if backup_path is None:
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            root, _ext = os.path.splitext(source_path)
            backup_path = f"{root}_backup_{stamp}.db"

        directory = os.path.dirname(backup_path)
        if directory:
            os.makedirs(directory, exist_ok=True)

        try:
            with lock:
                with closing(sqlite3.connect(backup_path)) as dest:
                    conn.backup(dest)
        except sqlite3.Error as e:
            logger.error("backup_database(%r) failed: %s", db_name, e)
            raise DatabaseManagerError(f"backup_database failed: {e}") from e

        logger.info("Backed up database %r to %r", db_name, backup_path)
        return backup_path

    def vacuum_database(self, db_name: str) -> None:
        """Runs ``VACUUM`` to reclaim space and defragment the database
        file. Requires no transaction to be active, so this commits any
        pending work first.
        """
        conn = self._get_connection(db_name)
        lock = self._get_lock(db_name)
        try:
            with lock:
                conn.commit()  # VACUUM cannot run inside an open transaction
                conn.execute("VACUUM")
        except sqlite3.Error as e:
            logger.error("vacuum_database(%r) failed: %s", db_name, e)
            raise DatabaseManagerError(f"vacuum_database failed: {e}") from e

        logger.info("Vacuumed database %r", db_name)

    def health_check(self, db_name: str) -> Dict[str, Any]:
        """Runs a set of non-destructive diagnostics against
        ``db_name`` and returns a report dict. Never raises -- any
        failure is captured in ``report["status"] = "error"`` and
        ``report["error"]`` so this is always safe to call, including
        for monitoring/alerting hooks in future modules.
        """
        report: Dict[str, Any] = {
            "database": db_name,
            "status": "ok",
            "error": None,
            "file_path": None,
            "file_exists": False,
            "file_size_bytes": None,
            "journal_mode": None,
            "integrity_check": None,
            "foreign_key_violations": None,
            "tables": [],
        }
        try:
            path = self._resolve_path(db_name)
            report["file_path"] = path
            report["file_exists"] = os.path.exists(path)
            if report["file_exists"]:
                report["file_size_bytes"] = os.path.getsize(path)

            conn = self._get_connection(db_name)
            lock = self._get_lock(db_name)
            with lock:
                report["journal_mode"] = conn.execute("PRAGMA journal_mode").fetchone()[0]

                integrity_rows = conn.execute("PRAGMA integrity_check").fetchall()
                integrity_result = [r[0] for r in integrity_rows]
                report["integrity_check"] = (
                    "ok" if integrity_result == ["ok"] else integrity_result
                )

                fk_violations = conn.execute("PRAGMA foreign_key_check").fetchall()
                report["foreign_key_violations"] = len(fk_violations)

                tables = conn.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table' "
                    "AND name NOT LIKE 'sqlite_%' ORDER BY name"
                ).fetchall()
                report["tables"] = [t[0] for t in tables]

            if report["integrity_check"] != "ok" or report["foreign_key_violations"]:
                report["status"] = "degraded"

        except Exception as e:  # noqa: BLE001 - health_check must never raise
            report["status"] = "error"
            report["error"] = str(e)
            logger.error("health_check(%r) failed: %s", db_name, e)

        return report


# --------------------------------------------------------------------------
# Smoke test / usage example (not business logic -- just exercises the
# public API end-to-end so this module can be verified in isolation).
# --------------------------------------------------------------------------
if __name__ == "__main__":
    import tempfile

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    with tempfile.TemporaryDirectory() as tmp:
        dbm = DatabaseManager(base_dir=tmp)

        # 2/3 -- automatic database + table creation
        dbm.create_database("raw")
        dbm.create_table(
            "raw",
            "ticks",
            columns={
                "id": "INTEGER PRIMARY KEY AUTOINCREMENT",
                "symbol": "TEXT NOT NULL",
                "ts": "TEXT NOT NULL",
                "price": "REAL",
            },
            indexes=[("symbol", "ts")],
        )

        # insert / exists / get / update / delete
        rid = dbm.insert_record("raw", "ticks", {"symbol": "NIFTY", "ts": "2026-08-07 09:15:00", "price": 25000.5})
        print("inserted id:", rid)
        print("exists:", dbm.record_exists("raw", "ticks", {"symbol": "NIFTY"}))
        print("get_record:", dbm.get_record("raw", "ticks", {"id": rid}))

        dbm.insert_record("raw", "ticks", {"symbol": "NIFTY", "ts": "2026-08-07 09:16:00", "price": 25005.0})
        dbm.insert_record("raw", "ticks", {"symbol": "BANKNIFTY", "ts": "2026-08-07 09:16:00", "price": 51000.0})

        print("get_records (NIFTY):", dbm.get_records("raw", "ticks", where={"symbol": "NIFTY"}))
        print("get_records_by_date:", dbm.get_records_by_date("raw", "ticks", "ts", "2026-08-07"))
        print(
            "get_records_by_time_range:",
            dbm.get_records_by_time_range(
                "raw", "ticks", "ts", "2026-08-07 09:15:30", "2026-08-07 10:00:00"
            ),
        )

        updated = dbm.update_record("raw", "ticks", {"price": 25010.0}, where={"id": rid})
        print("rows updated:", updated)

        # transaction
        dbm.execute_transaction(
            "raw",
            [
                ("INSERT INTO ticks (symbol, ts, price) VALUES (?, ?, ?)",
                 ("FINNIFTY", "2026-08-07 09:17:00", 23000.0)),
                ("UPDATE ticks SET price = ? WHERE symbol = ?", (23050.0, "FINNIFTY")),
            ],
        )
        print("after transaction:", dbm.get_records("raw", "ticks", where={"symbol": "FINNIFTY"}))

        deleted = dbm.delete_record("raw", "ticks", where={"symbol": "BANKNIFTY"})
        print("rows deleted:", deleted)

        print("health_check:", dbm.health_check("raw"))
        backup_path = dbm.backup_database("raw")
        print("backup at:", backup_path, "exists:", os.path.exists(backup_path))
        dbm.vacuum_database("raw")

        dbm.close_database("raw")
        print("Smoke test complete -- all Module 2 APIs exercised successfully.")
