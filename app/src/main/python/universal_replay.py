"""FIX — Universal Replay System.

Replaces the special-purpose Blind Test mechanism (identity-blind sandbox
clone in ``forensic_replay_engine.py``) with one historical replay engine
that makes the *existing* production realtime pipeline receive historical
data exactly like live data.

Design contract (see progress.md, "FIX — Universal Replay System"):

* Single symbol -> only that symbol's stored snapshots, chronological.
* Universe -> selected symbols merged into one chronological timestamp
  stream (global market clock across symbols, not one stream per symbol).
* Start/end date+time window, replay speed, minimum snapshot delay.
* Start / Pause / Resume / Stop, runnable in a background thread so it can
  keep going while the user navigates pages (a "global replay bar" is a
  thin UI shell around this controller -- see app.py's ReplayBarWidget).
* Drives the SAME ``QuantlenseEngine``/``RawDatabaseEngine`` instances the
  live tick loop uses -- never an isolated sandbox clone. Each replayed
  snapshot goes through the identical post-store production sequence a
  live tick uses (``ForensicRelationshipEngine.process_snapshot`` ->
  ``QuantlenseEngine.evaluate_realtime`` -> ``evaluate_realtime_fix8``),
  so matcher, direction, Best 3, recommendation and alert are all produced
  by the exact same code a live tick would run -- see app.py's
  ``fetch_once``/``_run_live_analysis`` for the live-side equivalent of
  this same two-step sequence.
* Alerts a replay run produces are committed through the exact same
  ``_commit_canonical_alert`` every live/FIX8 alert already uses -- there
  is no separate replay alert type, table, or notification path. The only
  thing that marks a replay-produced alert is the ``replay_run_id``
  column threaded through ``evaluate_realtime``/``evaluate_realtime_fix8``
  (see quantlense_engine.py), which exists purely for traceability so a
  replay run's alerts can be identified/filtered/cleaned up later -- it
  never changes enrichment, filtering, popup, sound, or Telegram delivery.
* Strict timestamp ordering, zero future-data leakage: rows are always
  fed strictly in ascending market-timestamp order and each row is fully
  processed (through its own alert commit) before the next one is fed, so
  no evaluation ever has visibility into a later snapshot.
* Deterministic/repeatable: for a fixed (symbols, start, end) the exact
  same ordered row sequence is fed every run (see ``_ordered_rows``), and
  each run gets its own ``run_id`` for traceability across repeats.
"""
from __future__ import annotations

import logging
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

_log = logging.getLogger("universal_replay")
_log.addHandler(logging.NullHandler())

# Replay run lifecycle states.
IDLE = "IDLE"
RUNNING = "RUNNING"
PAUSED = "PAUSED"
STOPPED = "STOPPED"
COMPLETED = "COMPLETED"
ERROR = "ERROR"

_ACTIVE_STATES = (RUNNING, PAUSED)


@dataclass
class ReplayConfig:
    """One replay run's parameters.

    ``symbols``: one symbol for a single-symbol replay, or several for a
    universe replay (merged into one chronological stream). Order in this
    list has no effect on replay order -- only timestamp does.
    ``start``/``end``: inclusive market-timestamp bounds (any format
    ``RawDatabaseEngine._normalize_sort_bound`` accepts -- e.g.
    "2026-08-11 09:15:00" or "11-Aug-2026 09:15:00"). ``None`` means
    unbounded on that side.
    ``speed``: playback speed multiplier applied to the real elapsed time
    between consecutive historical snapshots. 1.0 replays at the same
    pace the market originally moved at; 60.0 replays 60x faster; ``0`` or
    ``None`` replays as fast as ``min_snapshot_delay`` allows (no
    proportional wait).
    ``min_snapshot_delay``: minimum wall-clock seconds between feeding two
    consecutive snapshots, regardless of speed -- a floor, never a
    ceiling, so a very high speed can never collapse the whole replay
    into a single instant.
    ``run_fix8``: also run ``evaluate_realtime_fix8`` per snapshot, same
    as the live tick loop does (see app.py's ``_run_live_analysis``).
    """

    symbols: List[str]
    start: Optional[str] = None
    end: Optional[str] = None
    speed: Optional[float] = 1.0
    min_snapshot_delay: float = 0.0
    threshold: Optional[float] = None
    run_fix8: bool = True

    def normalized_symbols(self) -> List[str]:
        out, seen = [], set()
        for s in self.symbols or []:
            u = str(s or "").strip().upper()
            if u and u not in seen:
                seen.add(u)
                out.append(u)
        return out


@dataclass
class ReplayProgress:
    run_id: str
    state: str = IDLE
    total_snapshots: int = 0
    processed_snapshots: int = 0
    current_timestamp: Optional[str] = None
    current_symbol: Optional[str] = None
    alerts_committed: int = 0
    error: Optional[str] = None
    started_at: Optional[str] = None
    finished_at: Optional[str] = None
    symbols: List[str] = field(default_factory=list)

    def as_dict(self) -> Dict[str, Any]:
        return dict(self.__dict__)


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _sort_key(row: Dict[str, Any]) -> tuple:
    """Deterministic total order for the merged replay stream.

    Primary key is the normalized sortable market timestamp every raw
    snapshot header already carries. Ties (two symbols captured at
    literally the same instant, or two expiries of the same symbol at the
    same instant) are broken by symbol then expiry then snapshot_id, so
    the exact same input set always replays in the exact same order --
    the "deterministic/repeatable" requirement.
    """
    return (
        str(row.get("market_timestamp_sort") or row.get("market_timestamp") or ""),
        str(row.get("symbol") or ""),
        str(row.get("expiry") or ""),
        int(row.get("snapshot_id") or 0),
    )


def _ordered_rows(raw_engine, symbols: List[str], start: Optional[str], end: Optional[str]) -> List[Dict[str, Any]]:
    """Fetch every stored snapshot header for ``symbols`` within
    [start, end] and merge into one chronological stream.

    Single symbol -> that symbol's own snapshots, chronological (this is
    just the one-element case). Universe -> every selected symbol's
    snapshots merged by real market timestamp, so e.g. a NIFTY tick at
    09:16:03 and a BANKNIFTY tick at 09:16:01 replay BANKNIFTY-then-NIFTY,
    matching how they actually occurred.
    """
    rows: List[Dict[str, Any]] = []
    for sym in symbols:
        if start is not None or end is not None:
            fetched = raw_engine.get_snapshots_in_range(
                sym, start if start is not None else "0000-01-01 00:00:00",
                end if end is not None else "9999-12-31 23:59:59",
            )
        else:
            # No bound at all -- still route through the same range call so
            # ordering/normalization logic is identical to the bounded case.
            fetched = raw_engine.get_snapshots_in_range(sym, "0000-01-01 00:00:00", "9999-12-31 23:59:59")
        rows.extend(fetched)
    rows.sort(key=_sort_key)
    return rows


class ReplayController:
    """Runs one Universal Replay against a live ``QuantlenseEngine``.

    ``engine`` and ``raw`` are the SAME production instances the app's
    live tick loop already uses (``app.py``'s ``self.engine``/``self.raw``)
    -- this controller never builds or clones a separate database. That is
    the entire point: the exact production realtime pipeline runs,
    unmodified, against historical instead of freshly-fetched data.

    Only one replay may be RUNNING/PAUSED at a time per controller
    instance; ``app.py`` holds exactly one controller (see
    ``get_replay_manager``) so the same run is visible/controllable from
    every page -- a global replay bar, not a per-page one.
    """

    def __init__(self, engine, raw):
        self.engine = engine
        self.raw = raw
        self._lock = threading.Lock()
        self._thread: Optional[threading.Thread] = None
        self._pause_event = threading.Event()
        self._pause_event.set()  # not paused
        self._stop_event = threading.Event()
        self._progress = ReplayProgress(run_id="")
        self._listeners: List[Callable[[ReplayProgress], None]] = []

    # -- observation --------------------------------------------------
    def subscribe(self, callback: Callable[[ReplayProgress], None]) -> None:
        """Register a callback invoked (from the replay thread) on every
        state change/progress tick. Used by the global replay bar so it
        can reflect the running replay regardless of which page is open.
        """
        self._listeners.append(callback)

    def status(self) -> Dict[str, Any]:
        with self._lock:
            return self._progress.as_dict()

    def is_active(self) -> bool:
        with self._lock:
            return self._progress.state in _ACTIVE_STATES

    def _emit(self) -> None:
        with self._lock:
            snapshot = ReplayProgress(**self._progress.__dict__)
        for cb in list(self._listeners):
            try:
                cb(snapshot)
            except Exception:
                _log.exception("replay progress listener failed")

    # -- lifecycle ------------------------------------------------------
    def start(self, config: ReplayConfig) -> str:
        """Start a new replay run. Raises RuntimeError if one is already
        active (stop/let-finish it first) -- exactly one replay drives the
        shared realtime engine at a time, matching how there is exactly
        one live tick loop.
        """
        if self.is_active():
            raise RuntimeError("A replay run is already active; stop it before starting another.")
        symbols = config.normalized_symbols()
        if not symbols:
            raise ValueError("Universal Replay requires at least one symbol.")

        run_id = uuid.uuid4().hex[:12]
        with self._lock:
            self._progress = ReplayProgress(
                run_id=run_id, state=RUNNING, symbols=symbols, started_at=_now(),
            )
        self._pause_event.set()
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run, args=(config, run_id), name=f"universal-replay-{run_id}", daemon=True,
        )
        self._thread.start()
        self._emit()
        return run_id

    def pause(self) -> None:
        with self._lock:
            if self._progress.state != RUNNING:
                return
            self._progress.state = PAUSED
        self._pause_event.clear()
        self._emit()

    def resume(self) -> None:
        with self._lock:
            if self._progress.state != PAUSED:
                return
            self._progress.state = RUNNING
        self._pause_event.set()
        self._emit()

    def stop(self) -> None:
        """Request a stop. Takes effect at the next snapshot boundary (the
        row currently being processed always finishes -- a partially
        processed snapshot would itself be a leakage/consistency risk).
        """
        self._stop_event.set()
        self._pause_event.set()  # release a paused wait so stop can land
        with self._lock:
            if self._progress.state in _ACTIVE_STATES:
                self._progress.state = STOPPED

    def wait(self, timeout: Optional[float] = None) -> None:
        t = self._thread
        if t is not None:
            t.join(timeout=timeout)

    # -- worker -----------------------------------------------------------
    def _run(self, config: ReplayConfig, run_id: str) -> None:
        try:
            symbols = config.normalized_symbols()
            rows = _ordered_rows(self.raw, symbols, config.start, config.end)
            with self._lock:
                self._progress.total_snapshots = len(rows)
            self._emit()

            prev_ts: Optional[datetime] = None
            for row in rows:
                if self._stop_event.is_set():
                    break
                self._pause_event.wait()  # blocks here while PAUSED
                if self._stop_event.is_set():
                    break

                self._pace(row, prev_ts, config)
                prev_ts = self._row_datetime(row)

                alerts_before = self._committed_count(row)
                self._process_row(row, config, run_id)
                alerts_after = self._committed_count(row)

                with self._lock:
                    self._progress.processed_snapshots += 1
                    self._progress.current_timestamp = row.get("market_timestamp")
                    self._progress.current_symbol = row.get("symbol")
                    self._progress.alerts_committed += max(0, alerts_after - alerts_before)
                self._emit()

            with self._lock:
                if self._progress.state != STOPPED:
                    self._progress.state = COMPLETED
                self._progress.finished_at = _now()
            self._emit()
        except Exception as exc:  # pragma: no cover - defensive
            _log.exception("Universal Replay run %s failed", run_id)
            with self._lock:
                self._progress.state = ERROR
                self._progress.error = str(exc)
                self._progress.finished_at = _now()
            self._emit()

    def _committed_count(self, row: Dict[str, Any]) -> int:
        # Best-effort counter only (drives the progress display, never
        # correctness) -- a missing/failing count must never interrupt replay.
        try:
            from quantlense_engine import EVENT_DB, ALERTS_TABLE
            return len(self.engine.dbm.get_records(
                EVENT_DB, ALERTS_TABLE,
                where={"instrument": str(row.get("symbol") or "").upper()},
            ))
        except Exception:
            return 0

    def _row_datetime(self, row: Dict[str, Any]) -> Optional[datetime]:
        text = str(row.get("market_timestamp_sort") or row.get("market_timestamp") or "").strip()
        try:
            return datetime.strptime(text, "%Y-%m-%d %H:%M:%S")
        except ValueError:
            return None

    def _pace(self, row: Dict[str, Any], prev_ts: Optional[datetime], config: ReplayConfig) -> None:
        """Sleep the appropriate amount before feeding this row.

        Wait time is the larger of (a) the real historical gap since the
        previous snapshot, scaled by 1/speed, and (b) min_snapshot_delay --
        min_snapshot_delay is always a floor, never bypassed by a high
        speed.
        """
        min_delay = max(0.0, float(config.min_snapshot_delay or 0.0))
        wait = min_delay
        speed = config.speed
        if prev_ts is not None and speed:
            cur_ts = self._row_datetime(row)
            if cur_ts is not None:
                gap = max(0.0, (cur_ts - prev_ts).total_seconds())
                wait = max(wait, gap / float(speed))
        if wait > 0:
            # Sleep in small slices so pause/stop react promptly instead of
            # blocking for the full wait window.
            deadline = time.monotonic() + wait
            while time.monotonic() < deadline:
                if self._stop_event.is_set():
                    return
                self._pause_event.wait(timeout=0.05)
                if not self._pause_event.is_set():
                    # Paused mid-wait: extend the deadline by however long
                    # we end up waiting here, so pause time never counts
                    # against playback pacing.
                    deadline += 0.05
                    continue
                time.sleep(min(0.05, max(0.0, deadline - time.monotonic())))

    def _process_row(self, row: Dict[str, Any], config: ReplayConfig, run_id: str) -> None:
        """Feed one historical snapshot through the exact same post-store
        production sequence a live tick uses (see app.py's ``fetch_once``/
        ``_run_live_analysis``): decode into the forensic pattern/behaviour
        tables, then run the realtime decision pipeline, time-correct --
        ``as_of_date`` is this snapshot's own trading date, never
        wall-clock "today", so expiry selection and every downstream
        decision see only what was actually available at this replayed
        instant (zero future-data leakage).
        """
        symbol = str(row.get("symbol") or "").upper()
        expiry = row.get("expiry")
        snapshot_id = row.get("snapshot_id")
        as_of_date = row.get("market_timestamp_sort") or row.get("market_timestamp")
        threshold = config.threshold

        try:
            self.engine.forensic_relationship.process_snapshot(int(snapshot_id))
        except Exception as exc:
            _log.warning("replay run %s: process_snapshot failed for snapshot_id=%s: %s", run_id, snapshot_id, exc)

        try:
            kwargs = dict(as_of_date=as_of_date, replay_run_id=run_id)
            if threshold is not None:
                kwargs["threshold"] = threshold
            self.engine.evaluate_realtime(symbol, expiry=expiry, **kwargs)
        except Exception as exc:
            _log.warning("replay run %s: evaluate_realtime failed for %s/%s: %s", run_id, symbol, expiry, exc)

        if config.run_fix8:
            try:
                fix8_kwargs = dict(replay_run_id=run_id)
                if threshold is not None:
                    fix8_kwargs["threshold"] = threshold
                self.engine.evaluate_realtime_fix8(symbol, expiry=expiry, **fix8_kwargs)
            except Exception as exc:
                _log.warning("replay run %s: evaluate_realtime_fix8 failed for %s/%s: %s", run_id, symbol, expiry, exc)


# ---------------------------------------------------------------------
# Global singleton so every page shares one replay bar / one controller,
# matching the "runs independently in the background while navigating
# pages" requirement -- there is exactly one Universal Replay controller
# per running app instance, the same way there is exactly one live tick
# loop.
# ---------------------------------------------------------------------
_manager_lock = threading.Lock()
_manager: Optional[ReplayController] = None


def get_replay_manager(engine=None, raw=None) -> ReplayController:
    """Return the process-wide ``ReplayController``, creating it on first
    call. ``engine``/``raw`` are required the first time (or after
    ``reset_replay_manager``); later calls may omit them and just reuse
    the existing controller regardless of which page/module asks.
    """
    global _manager
    with _manager_lock:
        if _manager is None:
            if engine is None or raw is None:
                raise RuntimeError("get_replay_manager() needs (engine, raw) on first call")
            _manager = ReplayController(engine, raw)
        return _manager


def reset_replay_manager() -> None:
    """Test-only: drop the singleton so a fresh engine/raw pair can be
    installed. Never call this while a replay is active.
    """
    global _manager
    with _manager_lock:
        _manager = None
