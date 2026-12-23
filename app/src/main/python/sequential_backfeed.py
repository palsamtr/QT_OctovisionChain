"""Canonical snapshot-by-snapshot backfeed used by training and blind replay.

This module contains no market intelligence.  It only enforces chronological,
unique-snapshot delivery so historical training and blind replay cannot drift
into different ingestion semantics.
"""
from __future__ import annotations
from typing import Any, Callable, Dict, Iterable, List, Optional


def prepare_rows(rows: Iterable[Dict[str, Any]], *, symbol: Optional[str] = None,
                 expiry: Optional[str] = None) -> List[Dict[str, Any]]:
    """Filter, sort and de-duplicate to exactly one row per snapshot."""
    symbol = str(symbol or "").upper() or None
    expiry = str(expiry) if expiry else None
    selected = []
    for raw in rows:
        r = dict(raw)
        if symbol and str(r.get("instrument") or r.get("symbol") or "").upper() != symbol:
            continue
        if expiry and str(r.get("expiry") or "") != expiry:
            continue
        selected.append(r)
    selected.sort(key=lambda r: str(r.get("market_timestamp_sort") or r.get("market_timestamp") or ""))
    out, seen = [], set()
    for r in selected:
        uid = str(r.get("snapshot_uid") or "")
        key = ("uid", uid) if uid else ("fallback", str(r.get("market_timestamp") or ""), str(r.get("snapshot_id") or ""))
        if key in seen:
            continue
        seen.add(key)
        out.append(r)
    return out


def feed_sequential(rows: Iterable[Dict[str, Any]], process_row: Callable[[Dict[str, Any], int], Dict[str, Any]],
                    *, symbol: Optional[str] = None, expiry: Optional[str] = None,
                    progress_callback: Optional[Callable[[int, int, Dict[str, Any]], None]] = None) -> Dict[str, Any]:
    """Feed prepared snapshots strictly one-by-one into ``process_row``.

    The callback receives (row, 1-based position) and returns a step dictionary.
    This is deliberately shared by Event training and blind replay.
    """
    prepared = prepare_rows(rows, symbol=symbol, expiry=expiry)
    trace: List[Dict[str, Any]] = []
    for idx, row in enumerate(prepared, 1):
        step = dict(process_row(row, idx) or {})
        step.setdefault("index", idx)
        step.setdefault("snapshot_uid", row.get("snapshot_uid"))
        step.setdefault("timestamp", row.get("market_timestamp"))
        trace.append(step)
        if progress_callback:
            progress_callback(idx, len(prepared), step)
    return {"rows": prepared, "trace": trace, "snapshots_seen": len(prepared)}
