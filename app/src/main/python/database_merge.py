"""Merge-only import for the QuantLens databases (event_raw / forensic / legacy event_context).

Importing a database NEVER replaces the live one.  New rows are appended,
rows that already exist are skipped, and every integer id that links tables
together (event_id, alert_id, pattern_id, ...) is re-numbered so that rows
imported from another machine/day cannot collide with, or silently attach to,
a different row that happens to carry the same number.

Re-importing the same file is a no-op (idempotent).

market_raw (snapshots/strikes) is merged by RawDatabaseEngine.import_option_database;
this module only provides the snapshot_id translation for event tables.
"""
from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional, Tuple

# column name -> table whose primary key it references (cross-table id links)
FK_COLUMNS: Dict[str, str] = {
    "event_id": "events", "current_event_id": "events", "historical_event_id": "events",
    "source_event_id": "events", "best_event_id": "events",
    "start_event_id": "events", "end_event_id": "events",
    "alert_id": "quantlense_alerts",
    "template_id": "pattern_templates",
    "pattern_id": "data_patterns",
    "behaviour_id": "sequential_behaviours",
    "start_behaviour_id": "sequential_behaviours", "end_behaviour_id": "sequential_behaviours",
    "chain_id": "behaviour_chains",
}
# columns holding a list of ids as JSON / comma text -> parent table
LIST_FK_COLUMNS: Dict[str, str] = {
    "matched_event_ids": "events", "member_event_ids_json": "events",
}
# tables are merged parents-first
TABLE_ORDER: List[str] = [
    "events", "quantlense_alerts", "pattern_templates",
    "data_patterns", "sequential_behaviours", "behaviour_chains",
]
# Natural identity (columns that define "the same row") where the full row is
# too volatile (status/notes/updated_at change over time).
NATURAL_KEYS: Dict[str, Tuple[str, ...]] = {
    "events": ("instrument", "event_type", "horizon", "expiry", "move_start", "move_end",
               "event_source", "option_type", "option_strike"),
    "quantlense_alerts": ("instrument", "created_at", "market_timestamp", "current_snapshot_uid",
                          "recommended_side", "recommended_strike"),
    "pattern_templates": ("source_event_id", "template_name", "symbol", "created_at"),
}
SNAPSHOT_ID_COLUMNS = {"snapshot_id", "start_snapshot_id", "end_snapshot_id"}
SKIP_TABLES_SUFFIX = "__migrated_legacy"


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _tables(conn) -> List[str]:
    return [r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")]


def _info(conn, table):
    return conn.execute(f"PRAGMA table_info({_q(table)})").fetchall()


def _pk(info) -> Optional[str]:
    pks = [r[1] for r in info if r[5]]
    if len(pks) == 1 and (info[[r[1] for r in info].index(pks[0])][2] or "").upper() == "INTEGER":
        return pks[0]
    return None


def _norm(v):
    if isinstance(v, float):
        return round(v, 9)
    if isinstance(v, bytes):
        return v.hex()
    return v


def _key(values) -> str:
    return hashlib.blake2b(json.dumps([_norm(v) for v in values], default=str).encode(),
                           digest_size=16).hexdigest()


def _ids_in(text):
    return [int(x) for x in re.findall(r"\d+", text or "")]


def _remap_list(value, mapping: Dict[int, int]):
    """Rewrite ids inside a JSON list / comma text; returns (new_value, ok).
    ok=False when an id has no mapping (the row is then not importable)."""
    if value is None or value == "":
        return value, True
    ok = True

    def sub(m):
        nonlocal ok
        old = int(m.group(0))
        if old not in mapping:
            ok = False
            return m.group(0)
        return str(mapping[old])
    # only touch bare integers (not inside quoted strings like "SS-1/2")
    if isinstance(value, str) and value.lstrip().startswith("[") and '"' not in value:
        return re.sub(r"\d+", sub, value), ok
    if isinstance(value, str) and re.fullmatch(r"[\d,\s]+", value):
        return re.sub(r"\d+", sub, value), ok
    return value, True  # structured JSON we don't understand: keep as is


class MergeContext:
    """Id maps shared across databases in one import session
    (events live in event_raw but are referenced from forensic_relationship)."""

    def __init__(self):
        self.maps: Dict[str, Dict[int, int]] = {}      # parent table -> {src_id: dst_id}
        self.snapshot_map: Dict[int, int] = {}          # src snapshot_id -> dst snapshot_id
        self.snapshot_map_available = False


def build_snapshot_map(source_market_db: Optional[str], dest_market_db: Optional[str], ctx: MergeContext):
    """src snapshot_id -> dst snapshot_id via the stable (symbol, expiry, market_timestamp) identity."""
    if not source_market_db or not dest_market_db:
        return
    try:
        s = sqlite3.connect(f"file:{Path(source_market_db).as_posix()}?mode=ro", uri=True, timeout=30)
        d = sqlite3.connect(f"file:{Path(dest_market_db).as_posix()}?mode=ro", uri=True, timeout=30)
        try:
            dst = {(a, b, c): i for i, a, b, c in d.execute(
                "SELECT snapshot_id,symbol,expiry,market_timestamp FROM snapshots")}
            for i, a, b, c in s.execute("SELECT snapshot_id,symbol,expiry,market_timestamp FROM snapshots"):
                if (a, b, c) in dst:
                    ctx.snapshot_map[i] = dst[(a, b, c)]
            ctx.snapshot_map_available = True
        finally:
            s.close(); d.close()
    except sqlite3.Error:
        pass


def merge_database(source_path: str, dest_path: str, ctx: Optional[MergeContext] = None,
                   progress: Optional[Callable[[str, int, int], None]] = None) -> dict:
    """Merge every table of *source_path* into *dest_path* (both SQLite files).
    The source is opened read-only; the destination is modified in ONE transaction
    (all-or-nothing). Returns a per-table report."""
    ctx = ctx or MergeContext()
    src = sqlite3.connect(f"file:{Path(source_path).resolve().as_posix()}?mode=ro", uri=True, timeout=30)
    dst = sqlite3.connect(str(dest_path), timeout=60)
    dst.execute("PRAGMA busy_timeout=60000")
    report = {"source": str(source_path), "dest": str(dest_path), "tables": {}, "warnings": []}
    try:
        src_tables = [t for t in _tables(src) if not t.endswith(SKIP_TABLES_SUFFIX)]
        ordered = [t for t in TABLE_ORDER if t in src_tables] + \
                  [t for t in src_tables if t not in TABLE_ORDER]
        dst.execute("BEGIN IMMEDIATE")
        for t in ordered:
            if t not in _tables(dst):
                row = src.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (t,)).fetchone()
                if not row or not row[0]:
                    continue
                dst.execute(row[0])
            res = _merge_table(src, dst, t, ctx, report)
            report["tables"][t] = res
            if progress:
                progress(t, res["new"], res["source_rows"])
        dst.commit()
    except Exception:
        dst.rollback()
        raise
    finally:
        src.close(); dst.close()
    report["new_rows"] = sum(x["new"] for x in report["tables"].values())
    return report


def _merge_table(src, dst, table, ctx: MergeContext, report) -> dict:
    sinfo, dinfo = _info(src, table), _info(dst, table)
    scols = [r[1] for r in sinfo]
    dcols = {r[1] for r in dinfo}
    pk = _pk(dinfo)
    cols = [c for c in scols if c in dcols]
    data_cols = [c for c in cols if c != pk]
    natural = NATURAL_KEYS.get(table)
    key_cols = [c for c in natural if c in data_cols] if natural else data_cols
    res = {"source_rows": 0, "new": 0, "duplicate": 0, "skipped_orphan": 0,
           "conflict": 0, "pk": pk}

    # destination identity index (key hash -> pk).  Keys are compared AFTER the
    # source row's ids have been translated into destination ids.
    have: Dict[str, Optional[int]] = {}
    sel = ", ".join(_q(c) for c in ([pk] if pk else []) + key_cols)
    if sel:
        for r in dst.execute(f"SELECT {sel} FROM {_q(table)}"):
            if pk:
                have[_key(r[1:])] = r[0]
            else:
                have[_key(r)] = None

    my_map = ctx.maps.setdefault(table, {}) if pk else {}
    ins_cols = data_cols
    ins_sql = (f"INSERT INTO {_q(table)} ({', '.join(_q(c) for c in ins_cols)}) "
               f"VALUES ({', '.join('?' for _ in ins_cols)})") if ins_cols else None
    sel_src = ", ".join(_q(c) for c in ([pk] if pk else []) + data_cols)
    snap_warned = False

    for row in src.execute(f"SELECT {sel_src} FROM {_q(table)}"):
        res["source_rows"] += 1
        src_pk = row[0] if pk else None
        vals = dict(zip(([pk] if pk else []) + data_cols, row))
        ok = True
        for c in data_cols:
            v = vals[c]
            parent = FK_COLUMNS.get(c)
            if parent and v is not None:
                pm = ctx.maps.get(parent)
                if pm is None or v not in pm:
                    # parent was a duplicate-skipped/conflicting row, or parent table not merged
                    if pm is None:
                        w = f"{table}.{c}: parent table {parent} not merged in this session; ids kept as-is"
                        if w not in report["warnings"]:
                            report["warnings"].append(w)
                        continue
                    ok = False
                    break
                vals[c] = pm[v]
            elif c in LIST_FK_COLUMNS and v:
                pm = ctx.maps.get(LIST_FK_COLUMNS[c])
                if pm:
                    vals[c], good = _remap_list(v, pm)
                    if not good:
                        # keep row; unmappable ids simply refer to events not imported
                        pass
            elif c in SNAPSHOT_ID_COLUMNS and v is not None:
                if ctx.snapshot_map_available:
                    if v in ctx.snapshot_map:
                        vals[c] = ctx.snapshot_map[v]
                    else:
                        ok = False
                        break
                elif not snap_warned:
                    snap_warned = True
                    report["warnings"].append(
                        f"{table}: snapshot ids kept as-is (market_raw of the source not available for id translation)")
        if not ok:
            res["skipped_orphan"] += 1
            continue
        kvals = [vals[c] for c in key_cols]
        k = _key(kvals)
        if k in have:
            res["duplicate"] += 1
            if pk and src_pk is not None and have[k] is not None:
                my_map[src_pk] = have[k]
            continue
        try:
            cur = dst.execute(ins_sql, [vals[c] for c in ins_cols]) if ins_sql else None
        except sqlite3.IntegrityError:
            res["conflict"] += 1       # unique constraint: existing row wins, children skipped
            continue
        have[k] = cur.lastrowid if (pk and cur is not None) else None
        if pk and src_pk is not None:
            my_map[src_pk] = cur.lastrowid
        res["new"] += 1
    return res


# ---------------------------------------------------------------------------
def classify_db(path: str) -> str:
    """'market_raw' | 'event_raw' | 'forensic_relationship' | 'unknown'."""
    c = sqlite3.connect(f"file:{Path(path).resolve().as_posix()}?mode=ro", uri=True, timeout=30)
    try:
        t = set(_tables(c))
    finally:
        c.close()
    if t & {"snapshots", "raw_snapshots", "option_snapshots", "market_snapshots"}:
        return "market_raw"
    if t & {"events", "quantlense_alerts", "event_raw_snapshots"}:
        return "event_raw"
    if t & {"data_patterns", "sequential_behaviours", "learned_event_relationships"}:
        return "forensic_relationship"
    return "unknown"


def find_databases(folder: str) -> Dict[str, str]:
    """Locate QuantLens .db files inside a folder tree -> {path: kind}."""
    found: Dict[str, str] = {}
    for p in sorted(Path(folder).rglob("*.db")):
        if "backup" in p.name.lower():
            continue
        try:
            kind = classify_db(str(p))
        except sqlite3.Error:
            continue
        if kind != "unknown":
            found[str(p)] = kind
    return found


def merge_into_library(sources: Iterable[str], db_dir: str, progress=None) -> dict:
    """Merge a set of source .db files into <db_dir>/{event_raw,forensic_relationship}.db.
    market_raw sources are NOT handled here (use RawDatabaseEngine.import_option_database);
    they are only used to translate snapshot ids."""
    db_dir = Path(db_dir)
    ctx = MergeContext()
    by_kind: Dict[str, List[str]] = {}
    for s in sources:
        by_kind.setdefault(classify_db(s), []).append(s)
    out = {"merged": [], "market_raw_sources": by_kind.get("market_raw", []), "unknown": by_kind.get("unknown", [])}
    dest_market = db_dir / "market_raw.db"
    if by_kind.get("market_raw") and dest_market.exists():
        build_snapshot_map(by_kind["market_raw"][0], str(dest_market), ctx)
    for kind, dest_name in (("event_raw", "event_raw.db"), ("forensic_relationship", "forensic_relationship.db")):
        for s in by_kind.get(kind, []):
            dest = db_dir / dest_name
            if not dest.exists():
                raise FileNotFoundError(f"{dest} not found - start QuantLens once so the databases exist.")
            out["merged"].append(merge_database(s, str(dest), ctx, progress))
    return out
