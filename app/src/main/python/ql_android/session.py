"""Headless QuantLens session for Android (and any PC without Qt).

Nothing here decides anything: every matching / analysis call is the original engine's,
made in the same order as the desktop app's live loop (app.py fetch_once ->
_on_fetch -> _run_live_analysis).  This file only does what the Qt window used to do:
start the backend, run the poll loop, import databases, expose results as plain dicts.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import tempfile
import threading
import time
import zipfile
from collections import deque
from datetime import datetime
from pathlib import Path

from . import phone_link


# Delivery / convenience settings only. None of these touch a matching or analysis rule:
# the engine decides what is an alert; these only decide how it is shown on the phone.
SETTING_DEFAULTS = {
    "notify_enabled": True,          # show phone notifications for new alerts
    "notify_min_match_pct": 0.0,     # only notify when the alert's best match >= this % (0 = every alert)
    "notify_sound": True,
    "notify_vibrate": True,
    "default_symbol": "NIFTY",       # pre-selected on the Live tab
    "default_interval": 3.0,         # seconds between NSE polls (0.5 - 60)
    "fingerprint_alerts": False,     # same switch as the Windows app (off by default)
    "tone_name": "",                 # display name of the custom alert-tone file ("" = phone's default sound)
    "tone_stream": "notification",   # "notification" volume or "alarm" volume
    "tone_max_seconds": 10.0,        # stop the tone after this many seconds
    "wake_screen": True,             # turn the screen on when an alert arrives (phone stays locked)
    "theme": "auto",                 # screen theme: auto (follow phone) / dark (night) / light (white)
    "auto_resume_live": True,        # restart live matching by itself if Android had to restart the app
    "order_key": "",                 # shown by the Windows app; signs phone BUY orders together with the PIN
    "pc_link": "",                   # code shown by the Windows app; alerts are also sent there ("" = off)
}
RESUME_MAX_AGE_S = 8 * 3600
INTERVAL_MIN, INTERVAL_MAX = 0.5, 60.0                 # same range as the Windows CADENCE box
SYMBOLS = ("NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "SENSEX")


class Session:
    def __init__(self, home, nse_client_factory=None):
        self.home = Path(home)
        self.home.mkdir(parents=True, exist_ok=True)
        os.environ["QUANTLENS_HOME"] = str(self.home)          # app_paths.app_dir() -> private storage
        self.db_dir = self.home / "Database"
        self.db_dir.mkdir(parents=True, exist_ok=True)
        self._log = deque(maxlen=800)
        self._nse_factory = nse_client_factory
        self._nse = None
        self.dbm = self.raw = self.engine = None
        self._heavy = threading.Lock()                         # one import / record_event at a time
        self._live_thread = None
        self._live_stop = threading.Event()
        self._live = {"running": False, "symbol": None, "expiry": None, "interval": 3.0,
                      "ticks": 0, "last_ok": None, "last_error": None, "last_result": None,
                      "last_snapshot": None, "underlying": None, "market_ts": None}
        self._seen_alert_ids = set()
        self._notes = deque(maxlen=200)
        self._notes_lock = threading.Lock()
        # Visible folder (Android: Android/data/com.quantlens.app/files/QuantLens). The working databases stay in
        # private storage (fast, safe); this folder is for dropping PC databases in (Import) and copying them out (Export).
        self.share_dir = Path(os.environ.get("QUANTLENS_SHARED") or (self.home / "shared"))
        self._make_share_dirs()
        self._settings = self._load_settings()
        self._fp_enabled = bool(self._settings["fingerprint_alerts"])
        self.log("INFO", f"QuantLens home: {self.home}")
        self._init_backend()

    # ------------------------------------------------------------------ plumbing
    def log(self, kind, msg):
        line = f"{datetime.now():%H:%M:%S} [{kind}] {msg}"
        self._log.append(line)
        try:
            with open(self.home / "app.log", "a", encoding="utf-8") as fh:
                fh.write(line + "\n")
        except Exception:
            pass

    def log_tail(self, n=200):
        return list(self._log)[-int(n):]

    def _init_backend(self):
        # Same three constructors as app.py _init_backend (no data client here: NSE is made lazily).
        from database_manager import DatabaseManager
        from raw_database_engine import RawDatabaseEngine
        from quantlense_engine import QuantlenseEngine
        self.dbm = DatabaseManager(base_dir=str(self.db_dir))
        self.raw = RawDatabaseEngine(self.dbm)
        self.engine = QuantlenseEngine(self.dbm, self.raw)
        self.log("INFO", "Engine ready")

    def nse(self):
        if self._nse is None:
            if self._nse_factory is not None:
                self._nse = self._nse_factory()
            else:
                from nse_client import NseClient
                self._nse = NseClient()
        return self._nse

    # ------------------------------------------------------------------ status
    def status(self):
        live = dict(self._live)
        try:
            n_events = len(self.engine.list_events() or [])
        except Exception:
            n_events = None
        return {"home": str(self.home), "live": live, "events": n_events,
                "fingerprint_alerts": self._fp_enabled, "now": datetime.now().isoformat(timespec="seconds")}

    # ------------------------------------------------------------------ visible folder: Import / Export
    def _make_share_dirs(self):
        try:
            (self.share_dir / "Import").mkdir(parents=True, exist_ok=True)
            (self.share_dir / "Export").mkdir(parents=True, exist_ok=True)
            note = self.share_dir / "README.txt"
            if not note.exists():
                note.write_text(
                    "QuantLens folder\n\nImport/  put your PC database files here (market_raw.db, event_raw.db, "
                    "forensic_relationship.db), then open the app: Data tab -> Import from folder. Your files are only "
                    "read (copied), never changed or deleted.\nExport/  the app copies its current databases here when you "
                    "press Export databases now. Copy them to your PC from here.\n", encoding="utf-8")
        except Exception as exc:
            self.log("WARN", f"could not create the visible folder {self.share_dir}: {exc}")

    def _list_dbs(self, folder):
        out = []
        try:
            import database_merge as dm
            for p in sorted(Path(folder).glob("*.db")):
                try:
                    kind = dm.classify_db(str(p))
                except Exception:
                    kind = "unknown"
                out.append({"name": p.name, "mb": round(p.stat().st_size / 1048576, 2), "kind": kind})
        except Exception as exc:
            self.log("WARN", f"could not list {folder}: {exc}")
        return out

    def shared_info(self):
        return {"path": str(self.share_dir), "import": self._list_dbs(self.share_dir / "Import"),
                "export": self._list_dbs(self.share_dir / "Export")}

    def import_from_folder(self, folder=None):
        """Import every .db in Import/ . Works on temporary COPIES, so your originals are never opened for writing."""
        source = Path(folder) if folder else self.share_dir / "Import"
        src = sorted(p for p in source.glob("*.db") if p.is_file())
        nz = source / "quantlens_notes.zip"
        if nz.is_file():                                       # comments + attachments exported by the app
            try:
                r = self.notes.import_bundle(nz)
                self.log("IMPORT", f"Notes restored: {r['notes']} comment(s), {r['attachments']} attachment(s)")
                if not src:
                    return {"notes": r}
            except Exception as exc:
                self.log("WARN", f"notes import failed: {exc}")
        if not src:
            raise ValueError(f"No .db files found in {source}. Copy your PC database files there first.")
        tmp = Path(tempfile.mkdtemp(prefix="imp_", dir=str(self.home)))
        try:
            copies = []
            for p in src:
                d = tmp / p.name
                shutil.copyfile(p, d)
                copies.append(str(d))
            return self.import_databases(copies)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def export_databases(self, folder=None):
        """Consistent copies of the live databases into Export/ (SQLite backup API: safe even while live is running)."""
        import sqlite3
        dest_dir = Path(folder) if folder else self.share_dir / "Export"
        if dest_dir.resolve() == Path(self.db_dir).resolve():
            raise ValueError("Choose another folder: this one holds the app's working databases.")
        out = {"folder": str(dest_dir), "files": []}
        dest_dir.mkdir(parents=True, exist_ok=True)
        for src_path in sorted(self.db_dir.glob("*.db")):
            final = dest_dir / src_path.name
            tmp = dest_dir / (src_path.name + ".part")
            src = dst = None
            try:
                src = sqlite3.connect(f"file:{src_path}?mode=ro", uri=True, timeout=30)
                dst = sqlite3.connect(str(tmp))
                src.backup(dst)
                dst.execute("PRAGMA journal_mode=DELETE")          # one self-contained file, no -wal / -shm
                dst.commit()
                dst.close(); dst = None
                os.replace(tmp, final)
                out["files"].append({"name": src_path.name, "mb": round(final.stat().st_size / 1048576, 2)})
            except Exception as exc:
                self.log("WARN", f"export of {src_path.name} failed: {exc}")
                out.setdefault("errors", []).append(f"{src_path.name}: {exc}")
            finally:
                for c in (src, dst):
                    try:
                        c and c.close()
                    except Exception:
                        pass
                try:
                    tmp.unlink()
                except OSError:
                    pass
        try:                                                   # comments + attachments travel with the databases
            self.notes.export_bundle(dest_dir / "quantlens_notes.zip")
            out["files"].append({"name": "quantlens_notes.zip", "mb": round((dest_dir / "quantlens_notes.zip").stat().st_size / 1048576, 2)})
        except Exception as exc:
            self.log("WARN", f"export of notes failed: {exc}")
            out.setdefault("errors", []).append(f"notes: {exc}")
        self.log("EXPORT", f"Exported {len(out['files'])} file(s) to {dest_dir}")
        return out

    # ------------------------------------------------------------------ import (same sequence as the desktop MERGE IMPORT)
    def import_databases(self, paths):
        import database_merge as dm
        paths = [str(Path(p)) for p in paths]
        if not paths:
            raise ValueError("No database files were selected.")
        notes = None                             # the notes .zip is not a database: restore it separately
        for z in [p for p in paths if p.lower().endswith(".zip")]:
            paths.remove(z)
            try:
                notes = self.notes.import_bundle(Path(z))
            except Exception as exc:
                self.log("WARN", f"notes import failed: {exc}")
        if not paths:
            if notes is None:
                raise ValueError("No database files were selected.")
            return {"notes": notes, "safety_backup": "not needed (notes only)"}
        with self._heavy:
            live = {str((self.db_dir / n).resolve()) for n in ("market_raw.db", "event_raw.db", "forensic_relationship.db")}
            files = [p for p in paths if str(Path(p).resolve()) not in live]
            if not files:
                raise ValueError("No importable QuantLens database found in the selection.")
            result = {"market_raw": [], "library": [], "skipped": [], "warnings": []}
            result["safety_backup"] = self._backup()
            kinds = {f: dm.classify_db(f) for f in files}
            for f, k in kinds.items():
                self.log("IMPORT", f"{Path(f).name}: {k}")
            for f, k in kinds.items():                               # 1) market data first
                if k != "market_raw":
                    continue

                def progress(done, total, imported, skipped, changed, errors, _n=Path(f).name):
                    self.log("IMPORT", f"{_n}: {done}/{total} snapshots, new {imported}, duplicate {skipped}")
                result["market_raw"].append({"file": f, **self.raw.import_option_database(f, progress_callback=progress)})
            lib = [f for f, k in kinds.items() if k in ("event_raw", "forensic_relationship")]
            if lib:                                                  # 2) events / alerts / patterns
                ctx_sources = [f for f, k in kinds.items() if k == "market_raw"]
                ordered = [f for f in lib if kinds[f] == "event_raw"] + [f for f in lib if kinds[f] == "forensic_relationship"]
                lib_res = dm.merge_into_library(
                    ordered + ctx_sources, str(self.db_dir),
                    progress=lambda t, new, tot: self.log("IMPORT", f"merged {t}: +{new} of {tot}"))
                result["library"] = lib_res["merged"]
            result["skipped"] = [f for f, k in kinds.items() if k == "unknown"]
            self.log("IMPORT", "Import complete")
            return result

    def _backup(self):
        """Safety zip of the current databases before an import, like the desktop app."""
        out = self.home / f"QuantLens_PreImport_{datetime.now():%Y%m%d_%H%M%S}.zip"
        with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
            for n in ("market_raw.db", "event_raw.db", "forensic_relationship.db", "event_context.db"):
                p = self.db_dir / n
                if p.exists():
                    try:
                        z.write(p, n)
                    except Exception as exc:
                        self.log("WARN", f"backup skipped {n}: {exc}")
        return str(out)

    # ------------------------------------------------------------------ events / training
    def list_events(self):
        rows = self.engine.list_events() or []
        try:
            n = self.notes.get_many("event", [r.get("event_id") for r in rows])
        except Exception as exc:
            self.log("WARN", f"notes lookup failed: {exc}")
            n = {}
        out = []
        for r in rows:
            r = dict(r)
            r["ql_notes"] = n.get(int(r["event_id"])) if r.get("event_id") is not None else None
            out.append(r)
        return out

    def get_event(self, event_id):
        return self.engine.get_event(int(event_id))

    def delete_event(self, event_id):
        return self.engine.delete_event(int(event_id))

    def record_event(self, symbol, start, end=None, expiry=None, lookback_minutes=None,
                     event_source="SPOT", option_type=None, option_strike=None, comment=None, from_alert=None):
        """Record + train one historical move (same call the desktop RECORD EVENT button makes)."""
        symbol = str(symbol).strip().upper()
        kwargs = dict(move_end=end or None, expiry=expiry or None,
                      event_source=event_source or "SPOT",
                      option_type=option_type or None,
                      option_strike=float(option_strike) if option_strike not in (None, "") else None)
        if lookback_minutes not in (None, ""):
            kwargs["lookback_minutes"] = int(lookback_minutes)

        def progress(stage, done, total, meta=None):
            self.log("EVENT", f"{stage} {done}/{total}")
        with self._heavy:
            self.log("EVENT", f"Recording {symbol} start={start} end={end or 'open'}")
            comment = str(comment or "").strip()
            if from_alert not in (None, ""):                  # recorded from a signal: keep the comment on the signal too
                try:
                    aid = int(from_alert)
                    old = self.notes.get("alert", aid)["text"]
                    if comment and comment not in old:
                        self.notes.set_text("alert", aid, (old + "\n" + comment).strip() if old else comment)
                except Exception as exc:
                    self.log("WARN", f"could not save the signal comment: {exc}")
            event_id = int(self.engine.record_event(symbol, start, progress_callback=progress, **kwargs))
            try:                                              # comment + attachments follow the event (own store, engine untouched)
                if comment:
                    self.notes.set_text("event", event_id, comment)
                if from_alert not in (None, ""):
                    self.notes.copy("alert", int(from_alert), "event", event_id, with_text=not comment)
            except Exception as exc:
                self.log("WARN", f"could not save the event comment: {exc}")
            row = self.engine.get_event(event_id)
            self.log("EVENT", f"Event #{event_id} status={(row or {}).get('status')}")
            return row

    def learning_summary(self):
        return self.engine.learning_summary()

    def expiries(self, symbol):
        symbol = str(symbol).strip().upper()
        out = {"db": [], "nse": [], "error": None}
        try:
            out["db"] = list(self.engine.get_available_expiries(symbol) or [])
        except Exception as exc:
            out["error"] = f"db: {exc}"
        try:
            out["nse"] = list(self.nse().fetch_expiries(symbol) or [])
        except Exception as exc:
            out["error"] = (out["error"] or "") + f" nse: {exc}"
        return out

    # ------------------------------------------------------------------ comments + attachments (own store, never read by the engine)
    @property
    def notes(self):
        ns = getattr(self, "_note_store", None)
        if ns is None:
            from ql_android.notes import NoteStore
            ns = self._note_store = NoteStore(self.home)
        return ns

    def note_get(self, kind, ref_id):
        return self.notes.get(kind, int(ref_id))

    def note_save(self, kind, ref_id, text):
        return self.notes.set_text(kind, int(ref_id), text)

    def att_delete(self, att_id):
        return self.notes.delete_att(int(att_id))

    def att_path(self, att_id):
        return self.notes.att_info(int(att_id))

    @staticmethod
    def _matched_order(r, matched_key):
        """[(event_id, similarity, stage)], best match first, then second best, and so on."""
        from ql_android.notes import ids_from
        out, seen = [], set()
        raw = r.get("matched_event_summaries_json") or r.get("matched_summaries")
        try:
            data = json.loads(raw) if isinstance(raw, str) else (raw or [])
            for d in data:
                i = int(d["event_id"])
                if i not in seen:
                    seen.add(i)
                    out.append((i, d.get("similarity"), d.get("stage")))
        except Exception:
            pass
        for i in ids_from(r.get(matched_key)):
            if i not in seen:
                seen.add(i)
                out.append((i, None, None))
        def _key(t):                                   # best match first; events with no similarity keep their stored order at the end
            try:
                return -float(t[1])
            except (TypeError, ValueError):
                return float("inf")
        out.sort(key=_key)                                 # stable sort
        return out

    def _sequence_text(self, r):
        """'#1 (91%) -> #7 (89%) -> #9' : matched events in the order this alert stored them."""
        parts = []
        for i, sim, _ in self._matched_order(r, "matched_event_ids"):
            try:
                pct = f" ({(float(sim) * 100 if float(sim) <= 1.5 else float(sim)):.0f}%)" if sim is not None else ""
            except (TypeError, ValueError):
                pct = ""
            parts.append(f"#{i}{pct}")
        return " -> ".join(parts)

    def _attach_alert_notes(self, rows, matched_key):
        """Adds r['ql_notes'] = {own, matched:[{event_id,text,atts}]} to copies of the given alert rows."""
        from ql_android.notes import ids_from
        try:
            own = self.notes.get_many("alert", [r.get("alert_id") for r in rows])
            ev_ids = sorted({i for r in rows for i, _, _ in self._matched_order(r, matched_key)})
            evn = self.notes.get_many("event", ev_ids)
        except Exception as exc:
            self.log("WARN", f"notes lookup failed: {exc}")
            return [dict(r) for r in rows]
        out = []
        for r in rows:
            r = dict(r)
            aid = r.get("alert_id")
            r["ql_notes"] = {"own": own.get(int(aid)) if aid is not None else None,
                             "matched": [dict(event_id=i, similarity=sim, stage=stg, **evn[i])
                                         for i, sim, stg in self._matched_order(r, matched_key) if i in evn]}
            out.append(r)
        return out

    def _first_comment(self, alert_row):
        """Comment of the first matched event that has one (shown in the phone notification)."""
        try:
            for m in (self._attach_alert_notes([alert_row], "matched_event_ids")[0]["ql_notes"]["matched"]):
                if m.get("text"):
                    return m["text"]
        except Exception:
            pass
        return ""

    # ------------------------------------------------------------------ alerts / EOD
    def alerts(self, limit=100):
        return self._attach_alert_notes(self.engine.list_alerts(limit=int(limit)) or [], "matched_event_ids")

    # ------------------------------------------------------------------ Signals page (read-only: lists every alert ever stored)
    SIGNAL_DB_COLUMNS = (
        "alert_id", "created_at", "instrument", "expiry", "mode", "recommended_side", "recommended_strike",
        "current_price", "best_similarity", "alert_type", "stage", "stage_reason", "forensic_confidence_label",
        "confirmation_status", "entry_price", "stop_loss_price", "target_price", "risk_reward_ratio",
        "status", "outcome", "reason", "matched_event_ids", "matched_event_summaries_json")
    SIGNAL_EXPORT_HEADERS = (
        ("alert_id", "Alert ID"), ("date", "Date"), ("time", "Time"), ("instrument", "Instrument"), ("expiry", "Expiry"),
        ("side", "Side"), ("strike", "Strike"), ("spot", "Spot price"), ("match_pct", "Match %"), ("alert_type", "Type"),
        ("stage", "Stage"), ("confidence", "Confidence"), ("confirmation", "Confirmation"), ("entry", "Entry"),
        ("sl", "Stop loss"), ("target", "Target"), ("rr", "Risk:Reward"), ("status", "Status"), ("outcome", "Outcome"),
        ("verdict", "Your verdict"), ("matched_events", "Matched event IDs"), ("sequence", "Match sequence"), ("reason", "Reason"),
        ("note", "Your comment"), ("event_notes", "Matched event comments"), ("att_names", "Attachments"))

    @staticmethod
    def _split_ts(ts):
        t = str(ts or "").strip().replace("T", " ")
        d, _, rest = t.partition(" ")
        return d, rest[:8]

    def _all_signals(self):
        """Every stored alert, newest first, as flat display rows. Only reads; never changes the engine or the data."""
        from quantlense_engine import EVENT_DB, ALERTS_TABLE, FEEDBACK_TABLE
        rows = self.dbm.get_records(EVENT_DB, ALERTS_TABLE, order_by="alert_id", ascending=False,
                                    columns=list(self.SIGNAL_DB_COLUMNS))
        verdict = {}
        try:
            for f in self.dbm.get_records(EVENT_DB, FEEDBACK_TABLE, order_by="feedback_id", ascending=True):
                verdict[int(f["alert_id"])] = f.get("verdict")
        except Exception as exc:
            self.log("WARN", f"signals: could not read verdicts: {exc}")
        out = []
        for r in rows:
            d, t = self._split_ts(r.get("created_at"))
            sim = r.get("best_similarity")
            try:
                pct = round(float(sim) * 100.0, 1) if sim is not None else None
            except (TypeError, ValueError):
                pct = None
            v = verdict.get(int(r.get("alert_id") or -1))
            out.append({
                "alert_id": r.get("alert_id"), "created_at": r.get("created_at"), "date": d, "time": t,
                "instrument": r.get("instrument"), "expiry": r.get("expiry"),
                "side": str(r.get("recommended_side") or "").upper(), "strike": r.get("recommended_strike"),
                "spot": r.get("current_price"), "match_pct": pct, "alert_type": r.get("alert_type"),
                "stage": r.get("stage"), "stage_reason": r.get("stage_reason"), "confidence": r.get("forensic_confidence_label"),
                "confirmation": r.get("confirmation_status"), "entry": r.get("entry_price"), "sl": r.get("stop_loss_price"),
                "target": r.get("target_price"), "rr": r.get("risk_reward_ratio"), "status": r.get("status"),
                "outcome": r.get("outcome"), "verdict": None if v in (None, "CLEAR") else v,
                "matched_events": r.get("matched_event_ids"), "sequence": self._sequence_text(r),
                "matched_summaries": r.get("matched_event_summaries_json"),
                "reason": r.get("reason")})
        out.sort(key=lambda x: (str(x.get("created_at") or ""), int(x.get("alert_id") or 0)), reverse=True)
        return out

    @staticmethod
    def _filter_signals(rows, date_from=None, date_to=None, side=None, alert_type=None, q=None):
        df, dt = str(date_from or "")[:10], str(date_to or "")[:10]
        side = str(side or "").upper()
        ql = str(q or "").strip().lower()
        res = []
        for r in rows:
            if df and r["date"] < df:
                continue
            if dt and r["date"] > dt:
                continue
            if side and r["side"] != side:
                continue
            if alert_type and str(r.get("alert_type") or "") != str(alert_type):
                continue
            if ql and ql not in " ".join(str(r.get(k) or "") for k in
                                         ("alert_id", "instrument", "strike", "side", "alert_type", "reason", "outcome", "verdict", "expiry")).lower():
                continue
            res.append(r)
        return res

    def signals(self, date_from=None, date_to=None, side=None, alert_type=None, q=None, limit=100, offset=0):
        allrows = self._all_signals()
        types = sorted({str(r["alert_type"]) for r in allrows if r.get("alert_type")})
        rows = self._filter_signals(allrows, date_from, date_to, side, alert_type, q)
        off, lim = max(0, int(offset or 0)), max(1, min(int(limit or 100), 500))
        page = self._attach_alert_notes(rows[off:off + lim], "matched_events")
        return {"total_all": len(allrows), "total": len(rows), "types": types, "offset": off, "rows": page}

    def export_signals(self, fmt="csv", date_from=None, date_to=None, side=None, alert_type=None, q=None):
        """Write the (filtered) signal list to Export/ as CSV (opens in Excel / Sheets) or JSON. Returns the file path."""
        import csv
        import json as _json
        rows = self._attach_alert_notes(self._filter_signals(self._all_signals(), date_from, date_to, side, alert_type, q), "matched_events")
        for r in rows:
            nn = r.pop("ql_notes", None) or {}
            own = nn.get("own") or {}
            r["note"] = own.get("text") or ""
            r["event_notes"] = " | ".join(f"#{m['event_id']}: {m['text']}" for m in nn.get("matched", []) if m.get("text"))
            r["att_names"] = ", ".join([a["name"] for a in own.get("atts", [])] +
                                       [a["name"] for m in nn.get("matched", []) for a in m.get("atts", [])])
        fmt = "json" if str(fmt).lower() == "json" else "csv"
        dest_dir = self.share_dir / "Export"
        dest_dir.mkdir(parents=True, exist_ok=True)
        path = dest_dir / f"quantlens_signals_{datetime.now():%Y%m%d_%H%M%S}.{fmt}"
        if fmt == "json":
            path.write_text(_json.dumps(rows, indent=1, default=str), encoding="utf-8")
        else:
            with open(path, "w", newline="", encoding="utf-8-sig") as fh:      # BOM so Excel reads it as UTF-8
                w = csv.writer(fh)
                w.writerow([h for _, h in self.SIGNAL_EXPORT_HEADERS])
                for r in rows:
                    w.writerow(["" if r.get(k) is None else r.get(k) for k, _ in self.SIGNAL_EXPORT_HEADERS])
        self.log("EXPORT", f"Exported {len(rows)} signal(s) to {path}")
        return {"path": str(path), "name": path.name, "count": len(rows), "format": fmt,
                "mime": "application/json" if fmt == "json" else "text/csv"}

    def eod(self, trading_date=None, scope="UNRATED"):
        return self.engine.eod_review(trading_date=trading_date or None, scope=scope)

    def feedback(self, alert_id, verdict, note=""):
        return self.engine.submit_alert_feedback(int(alert_id), verdict, note=note or "")

    def feedback_batch(self, items):
        return self.engine.submit_alert_feedback_batch(items)

    def auto_score(self, days=7):
        return self.engine.auto_score_pending(days=int(days))

    def set_fingerprint_alerts(self, on):
        self._fp_enabled = bool(on)
        self._settings["fingerprint_alerts"] = self._fp_enabled
        self._save_settings()
        return self._fp_enabled

    # ------------------------------------------------------------------ settings (delivery only; never matching rules)
    def _settings_path(self):
        return self.home / "settings.json"

    def _load_settings(self):
        out = dict(SETTING_DEFAULTS)
        try:
            saved = json.loads(self._settings_path().read_text(encoding="utf-8"))
            if isinstance(saved, dict):
                for k, v in saved.items():
                    if k in out:
                        try:
                            out[k] = self._clean_setting(k, v)
                        except ValueError:
                            pass
        except FileNotFoundError:
            pass
        except Exception as exc:
            self.log("WARN", f"settings.json unreadable, using defaults: {exc}")
        return out

    def _save_settings(self):
        tmp = self._settings_path().with_suffix(".tmp")
        tmp.write_text(json.dumps(self._settings, indent=1), encoding="utf-8")
        os.replace(tmp, self._settings_path())

    @staticmethod
    def _clean_setting(key, v):
        if key in ("notify_enabled", "notify_sound", "notify_vibrate", "fingerprint_alerts", "wake_screen", "auto_resume_live"):
            if isinstance(v, str):
                return v.strip().lower() in ("1", "true", "yes", "on")
            return bool(v)
        if key == "notify_min_match_pct":
            f = float(v)
            if not 0.0 <= f <= 100.0:
                raise ValueError("Minimum match % must be between 0 and 100.")
            return f
        if key == "default_interval":
            f = float(v)
            if not INTERVAL_MIN <= f <= INTERVAL_MAX:
                raise ValueError(f"Interval must be between {INTERVAL_MIN} and {INTERVAL_MAX} seconds.")
            return f
        if key == "theme":
            if str(v) not in ("auto", "dark", "light"):
                raise ValueError("Theme must be auto, dark or light.")
            return str(v)
        if key == "order_key":
            value = str(v).strip().lower()
            if value and not re.fullmatch(r"[0-9a-f]{32}", value):
                raise ValueError("The order key is 32 characters, as shown on the PC.")
            return value
        if key == "pc_link":
            link = str(v).strip().lower()
            if link and not re.fullmatch(r"ql-[0-9a-f]{32}(@(\d{1,3}\.){3}\d{1,3}:\d{2,5})?", link):
                raise ValueError("PC code must be ql- ..., exactly as shown on the PC.")
            return link
        if key == "tone_name":
            return "".join(ch for ch in str(v) if ch.isprintable()).strip()[:120]
        if key == "tone_stream":
            if str(v) not in ("notification", "alarm"):
                raise ValueError("Tone volume must be 'notification' or 'alarm'.")
            return str(v)
        if key == "tone_max_seconds":
            f = float(v)
            if not 1.0 <= f <= 30.0:
                raise ValueError("Tone length must be between 1 and 30 seconds.")
            return f
        if key == "default_symbol":
            sym = str(v).strip().upper()
            if sym not in SYMBOLS:
                raise ValueError(f"Symbol must be one of {', '.join(SYMBOLS)}.")
            return sym
        raise ValueError(f"Unknown setting: {key}")

    def _note_flags(self):
        st = self._settings
        return {"sound": bool(st["notify_sound"]), "vibrate": bool(st["notify_vibrate"]),
                "tone": bool(st["tone_name"]) and bool(st["notify_sound"]),
                "tone_stream": st["tone_stream"], "tone_max_seconds": st["tone_max_seconds"],
                "wake": bool(st["wake_screen"])}

    def get_settings(self):
        return dict(self._settings)

    def set_settings(self, values):
        if not isinstance(values, dict):
            raise ValueError("Settings must be an object.")
        clean = {k: self._clean_setting(k, v) for k, v in values.items() if k in SETTING_DEFAULTS}   # all-or-nothing
        self._settings.update(clean)
        self._fp_enabled = bool(self._settings["fingerprint_alerts"])
        self._save_settings()
        self.log("INFO", "Settings saved: " + ", ".join(f"{k}={v}" for k, v in clean.items()))
        return self.get_settings()

    def test_notification(self):
        """Queue a sample notification using the CURRENT sound/vibrate settings (the Android shell shows it within ~2 s)."""
        st = self._settings
        if not st["notify_enabled"]:
            return {"queued": False, "reason": "Alert notifications are switched off in Settings."}
        with self._notes_lock:
            self._notes.append({"alert_id": 0, "title": "QuantLens test notification",
                                "body": "If you can see this, alerts will reach you. Sound: "
                                        + ("on" if st["notify_sound"] else "off") + ", vibration: "
                                        + ("on" if st["notify_vibrate"] else "off") + ".",
                                **self._note_flags()})
        return {"queued": True, "reason": "Sent. It should appear within a couple of seconds."}

    # ------------------------------------------------------------------ notifications for the Android shell
    def tv(self, instrument=None, strike=None, side=None, expiry=None):
        """TV button on the phone: the page opens the signal-side chart."""
        from .tv import chart_symbols
        pair = chart_symbols({"instrument": instrument, "strike": strike, "side": side, "expiry": expiry})
        return {"symbol": pair[0] if pair else None}

    def send_pc(self, instrument=None, strike=None, side=None, expiry=None, date=None, alert_id=None):
        """PC button on the phone: switch the PC chart to this signal."""
        from .tv import chart_symbols
        note = {"instrument": instrument, "strike": strike, "side": side, "expiry": expiry,
                "date": date or "", "title": f"Sent from phone: {instrument} {strike} {side}"}
        try:                                       # match % and your note travel with the tap
            row = next(r for r in self.engine.list_alerts(limit=500) or [] if str(r.get("alert_id")) == str(alert_id))
            note.update(match=self._pct(row.get("best_similarity")), note=self._first_comment(row)[:200])
        except Exception:
            pass
        link = self._settings.get("pc_link")
        if not link:
            return {"sent": False, "reason": "Enter the PC code first: Settings, PC chart switching."}
        if not chart_symbols(note):
            return {"sent": False, "reason": "This signal has no strike, side or expiry."}
        phone_link.send(link, note, self.log)
        return {"sent": True}

    def send_buy(self, instrument=None, strike=None, side=None, expiry=None, price=None, sl=None, lots=None, pin=None, market=False):
        """Phone BUY button: a PIN-signed order for the PC, which places and logs it."""
        import secrets
        from .tv import chart_symbols
        link, order_key = self._settings.get("pc_link"), self._settings.get("order_key")
        if not link or not order_key:
            return {"sent": False, "reason": "Enter the PC code and order key in Settings first."}
        note = {"instrument": instrument, "strike": strike, "side": str(side or "").upper(), "expiry": expiry}
        try:
            price, sl, lots = float(price), float(sl), int(lots)
        except (TypeError, ValueError):
            return {"sent": False, "reason": "Enter limit price, stop loss and lots."}
        if not chart_symbols(note) or not 0 < sl < price or lots < 1:
            return {"sent": False, "reason": "Check the strike and expiry; stop loss must be below the price."}
        if not re.fullmatch(r"\d{4}", str(pin or "")):
            return {"sent": False, "reason": "Enter your 4-digit PIN."}
        order = json.dumps(dict(note, market=bool(market), price=price, sl=sl, lots=lots, ts=time.time(), nonce=secrets.token_hex(8)))
        mac = phone_link.sign(phone_link.pin_key(str(pin), order_key), order)
        phone_link.send(link, {"order": order, "mac": mac}, self.log)
        self.log("INFO", f"BUY sent to PC: {instrument} {strike} {side} at {price:g}, {lots} lot(s)")
        return {"sent": True}

    def pick_folder(self):
        """Folder dialog on the PC (the Windows app replaces this). The phone uses Android's own picker."""
        return {"available": False, "folder": None}

    def pc_tone(self, action=None):
        """Alert tone on the PC (the Windows app replaces this). The phone uses Android's own picker."""
        return {"available": False}

    def pop_notifications(self):
        with self._notes_lock:
            out = list(self._notes)
            self._notes.clear()
        link = self._settings.get("pc_link")
        if link:
            for note in out:
                phone_link.send(link, note, self.log)
        return out

    @staticmethod
    def _pct(similarity):
        try:
            return round(float(similarity) * 100.0, 1)
        except (TypeError, ValueError):
            return None

    def _scan_new_alerts(self, baseline=False):
        try:
            rows = self.engine.list_alerts(limit=50) or []
        except Exception as exc:
            self.log("WARN", f"alert scan failed: {exc}")
            return
        for r in rows:
            aid = r.get("alert_id")
            if aid is None or aid in self._seen_alert_ids:
                continue
            self._seen_alert_ids.add(aid)
            if baseline:
                continue
            st = self._settings
            if not st["notify_enabled"]:
                continue
            sim = r.get("best_similarity")
            try:                                   # unknown similarity -> never silently suppress an alert
                if sim is not None and float(sim) * 100.0 < float(st["notify_min_match_pct"]):
                    continue
            except (TypeError, ValueError):
                pass
            title = f"{r.get('instrument')} {r.get('recommended_strike') or ''} {r.get('recommended_side') or ''}".strip()
            body = str(r.get("reason") or r.get("alert_type") or "Match")[:200]
            cm = self._first_comment(r)
            if cm:
                body = ("Note: " + cm[:140] + "\n" + body)[:360]
            try:                                   # full signal data for the popup; never block the alert
                from alert_message import format_alert_message
                detail = format_alert_message(r)
            except Exception as exc:
                self.log("WARN", f"popup details failed: {exc}")
                detail = body
            if cm:
                detail = "Note: " + cm[:500] + "\n\n" + detail
            with self._notes_lock:
                self._notes.append({"alert_id": aid, "title": f"QuantLens alert #{aid}: {title}", "body": body,
                                    "detail": detail,
                                    "instrument": r.get("instrument"), "expiry": r.get("expiry"),
                                    "strike": r.get("recommended_strike"),
                                    "side": r.get("recommended_side") or r.get("directional_side"),
                                    "match": self._pct(sim), "note": (cm or "")[:200],      # for the PC's Mobile Signals
                                    **self._note_flags()})

    # ------------------------------------------------------------------ live loop (app.py fetch_once + _run_live_analysis, unchanged order)
    def start_live(self, symbol, expiry, interval=3.0):
        symbol = str(symbol).strip().upper()
        expiry = str(expiry).strip()
        if not symbol or not expiry:
            raise ValueError("Symbol and expiry are required.")
        interval = self._clean_setting("default_interval", interval)
        if self._live_thread is not None and self._live_thread.is_alive():
            self.stop_live()
        self._live_stop.clear()
        self._live.update(running=True, symbol=symbol, expiry=expiry, interval=float(interval),
                          ticks=0, last_error=None)
        self._scan_new_alerts(baseline=True)
        self._live_thread = threading.Thread(target=self._live_loop, name="ql-live", daemon=True)
        self._live_thread.start()
        self._save_live_state(True)
        self.log("INFO", f"Live acquisition started: {symbol} / {expiry} every {interval}s")
        return self._live

    def stop_live(self):
        self._live_stop.set()
        t = self._live_thread
        if t is not None and t.is_alive() and t is not threading.current_thread():
            t.join(timeout=10)
        self._live["running"] = False
        self._save_live_state(False)
        self.log("INFO", "Live acquisition stopped")
        return self._live

    # -- survive Android killing/restarting the app: remember "live was running", resume only if it is still sensible
    def _live_state_path(self):
        return self.home / "live_state.json"

    def _save_live_state(self, running):
        try:
            self._live_state_path().write_text(json.dumps({
                "running": bool(running), "symbol": self._live.get("symbol"), "expiry": self._live.get("expiry"),
                "interval": self._live.get("interval"), "saved_at": time.time()}), encoding="utf-8")
        except Exception as exc:
            self.log("WARN", f"could not save live state: {exc}")

    def resume_live(self):
        """Called once when the app process starts. Resumes only if live was running when the app was last
        alive (not stopped by the user), within the last 8 hours, and the expiry has not passed."""
        if not self._settings["auto_resume_live"] or (self._live_thread and self._live_thread.is_alive()):
            return None
        try:
            st = json.loads(self._live_state_path().read_text(encoding="utf-8"))
        except Exception:
            return None
        if not st.get("running") or time.time() - float(st.get("saved_at", 0)) > RESUME_MAX_AGE_S:
            return None
        try:
            if datetime.strptime(str(st["expiry"]), "%d-%b-%Y").date() < datetime.now().date():
                return None
        except Exception:
            pass
        try:
            res = self.start_live(st["symbol"], st["expiry"], st.get("interval") or 3.0)
            self.log("INFO", f"Live matching resumed after the app was restarted ({st['symbol']} / {st['expiry']})")
            return res
        except Exception as exc:
            self.log("WARN", f"could not resume live: {exc}")
            return None

    def _live_loop(self):
        from fetch_health import FetchGovernor
        gov = FetchGovernor(self._live["interval"])
        while not self._live_stop.is_set():
            if gov.try_begin(time.monotonic()):
                try:
                    self.tick_once()
                    gov.end_success()
                    self._live["last_ok"] = datetime.now().isoformat(timespec="seconds")
                    self._live["last_error"] = None
                except Exception as exc:
                    gov.end_failure()
                    self._live["last_error"] = f"{type(exc).__name__}: {exc}"
                    self.log("ERROR", f"Market fetch failed: {exc}")
                    self.log("NET", f"NSE feed problem #{gov.failures}; next poll in {gov.next_interval():.0f}s")
            self._live_stop.wait(gov.next_interval())
        self._live["running"] = False

    def tick_once(self):
        """One acquisition + analysis cycle."""
        from parser import parse_chain
        from models.raw_snapshot import RawSnapshot
        symbol, expiry = self._live["symbol"], self._live["expiry"]
        self.log("FETCH", f"Fetching {symbol} / {expiry}")
        raw_payload = self.nse().fetch_chain(symbol, expiry, False)
        df = parse_chain(raw_payload, symbol=symbol)
        snap = RawSnapshot.from_fetch(symbol, expiry, "INDEX", raw_payload, df)
        stored = self.raw.store_snapshot(snap)
        self.log("STORE", f"Snapshot {stored.get('snapshot_uid', '-')} status={stored.get('status')}")
        if stored.get("status") == "stored":                    # new observation -> decode into forensic tables
            try:
                self.engine.forensic_relationship.process_snapshot(int(stored["snapshot_id"]))
            except Exception as exc:
                self.log("FORENSIC", f"process_snapshot failed for snapshot_id={stored.get('snapshot_id')}: {exc}")
        self._live.update(last_snapshot=stored.get("snapshot_uid"), underlying=snap.underlying_value,
                          market_ts=snap.market_timestamp, ticks=self._live["ticks"] + 1)
        result = self._analyse(symbol, expiry)
        self._live["last_result"] = {k: result.get(k) for k in (
            "best_similarity", "recommended_side", "directional_side", "state", "regime", "flow_state",
            "volatility_state", "liquidity_state") if isinstance(result, dict) and k in result}
        self._scan_new_alerts()
        return result

    def _analyse(self, symbol, expiry):
        """Exactly app.py _run_live_analysis.work(): forensic -> FIX8 -> dual link -> optional fingerprint."""
        self.log("SEQ", f"Evaluating realtime intelligence for {symbol} / {expiry}")
        result = self.engine.evaluate_realtime(symbol, expiry=expiry)
        try:
            fix8_result = self.engine.evaluate_realtime_fix8(symbol, expiry=expiry)
            if fix8_result:
                self.log("FIX8", f"{symbol}/{expiry} stage={fix8_result.get('stage')} score={fix8_result.get('best_score')}")
                fix8_alert = fix8_result.get("live_alert")
                if result and fix8_alert:
                    try:
                        self.engine.link_dual_engine_alerts(result, fix8_alert)
                    except Exception as exc:
                        self.log("FIX8", f"dual-engine link failed for {symbol}/{expiry}: {exc}")
        except Exception as exc:
            self.log("FIX8", f"evaluation failed for {symbol}/{expiry}: {exc}")
        if self._fp_enabled and result:
            try:
                import fingerprint_learning as _fl
                fp_data = _fl.load()
                if fp_data:
                    fp_alert = self.engine.evaluate_realtime_fingerprint(result, fp_data)
                    if fp_alert:
                        self.log("ALERT", f"FINGERPRINT alert #{fp_alert.get('alert_id')} {symbol}/{expiry}")
            except Exception as exc:
                self.log("WARN", f"Fingerprint evaluation failed for {symbol}/{expiry}: {exc}")
        self.log("MATCH", f"Realtime evaluation complete: {json.dumps(result, default=str)[:300]}")
        return result or {}

    def shutdown(self):
        try:
            self.stop_live()
        finally:
            try:
                self.dbm.close_all()
            except Exception:
                pass
