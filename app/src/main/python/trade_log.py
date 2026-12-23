"""Trade log: when an alert became TRADE READY, and where/when it should have been exited.

Pure Python (no Qt) so it is unit-tested.

What is recorded per alert (one record, written when the entry check turns READY):

  ready_time    -- wall-clock moment QuantLens saw arrow + breakout on spot AND option
  event_start   -- time of the spot breakout candle (the EVENT START the entry check reports)
  lead_min      -- minutes from the alert to ready_time
  entry_price   -- the option's live LTP at ready_time
  peak_price / peak_time -- the highest option price seen after ready (best possible exit)
  exit_price / exit_time -- where a simple trailing exit would have got out:
        TRAIL    price fell ``trail_pct`` % below the running peak (the exit is that price)
        WINDOW   still open after ``max_hold_min`` minutes -> exit at the latest price
        SESSION  the trading day ended (or the app was restarted on a later day)
  pnl_pct / peak_pnl_pct -- exit and peak vs entry

Both the exit rule and the peak are stored, so you can compare "what the rule gave" with
"what was available" and tune ``trail_pct`` / ``max_hold_min`` from real data.

Storage: ``trade_log.json`` (source of truth, keyed by alert_id) and a ``trade_log.csv`` mirror
for Excel, in a stable folder (~/QuantLensData, see default_path) plus a csv copy in the app folder;
written only when a trade is entered and when it closes, daily json backups, recovers from the csv if the json is lost. Neither touches the evidence databases.
"""
from __future__ import annotations

import csv
import json
import os
from datetime import datetime
from pathlib import Path

CFG = {
    "trail_pct": 20.0,     # exit when price falls this % below the running peak
    "max_hold_min": 30,    # stop tracking this long after ready
    "session_close": (15, 30),
}

TS_FMT = "%Y-%m-%d %H:%M:%S"

COLUMNS = ["alert_id", "instrument", "expiry", "strike", "side", "alert_time", "event_start",
           "ready_time", "lead_min", "entry_price", "peak_price", "peak_time",
           "exit_price", "exit_time", "exit_reason", "pnl_pct", "peak_pnl_pct", "hedge", "status",
           "event_id", "trail_pct_used", "max_hold_used", "exit_rating", "exit_note", "rated_at"]


def _num(v):
    try:
        if v is None or v == "":
            return None
        f = float(v)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


def _fmt(t):
    return t.strftime(TS_FMT) if isinstance(t, datetime) else (t or None)


def _parse(s):
    if isinstance(s, datetime):
        return s
    try:
        return datetime.strptime(str(s)[:19], TS_FMT)
    except (TypeError, ValueError):
        return None


def _pct(price, entry):
    if price is None or not entry:
        return None
    return round((price - entry) / entry * 100.0, 1)


def default_path(legacy_root=None):
    """Stable home for the log: it must NOT depend on which build folder the app runs from,
    otherwise every new build starts with an empty log. Existing logs next to the app are
    copied in once."""
    base = Path(os.environ.get("QUANTLENS_DATA_DIR") or (Path.home() / "QuantLensData"))
    path = base / "trade_log.json"
    if legacy_root is not None and not path.exists():
        old = Path(legacy_root) / "trade_log.json"
        try:
            if old.exists():
                base.mkdir(parents=True, exist_ok=True)
                path.write_bytes(old.read_bytes())
        except OSError:
            pass
    return path


def lead_event_id(alert):
    """The first (lead) matched Event of an alert, or None."""
    for x in str(alert.get("matched_event_ids") or "").split(","):
        x = x.strip()
        if x:
            return x
    return None


class TradeLog:
    def __init__(self, path, mirror_dir=None):
        self.path = Path(path)
        self.csv_path = self.path.with_suffix(".csv")
        self.mirror_csv = (Path(mirror_dir) / self.csv_path.name) if mirror_dir else None
        self.records = {}
        self._last_save = 0.0
        self.load()

    # ------------------------------------------------------------- persistence
    def _read_csv(self, path):
        out = {}
        try:
            with open(path, newline="", encoding="utf-8-sig") as fh:
                for row in csv.DictReader(fh):
                    if not row.get("alert_id"):
                        continue
                    rec = {k: (v if v != "" else None) for k, v in row.items() if k}
                    for k in ("strike", "lead_min", "entry_price", "peak_price", "exit_price",
                              "pnl_pct", "peak_pnl_pct", "last_price", "trail_pct_used", "max_hold_used"):
                        rec[k] = _num(rec.get(k))
                    out[str(rec["alert_id"])] = rec
        except (OSError, ValueError, csv.Error):
            pass
        return out

    def load(self):
        """Never start empty (and then overwrite) just because one file is missing/damaged."""
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            self.records = {str(k): v for k, v in data.items()} if isinstance(data, dict) else {}
            return
        except FileNotFoundError:
            pass
        except (OSError, ValueError):
            try:                                   # keep the damaged file for inspection
                os.replace(self.path, self.path.with_name(
                    f"trade_log.corrupt-{datetime.now():%Y%m%d-%H%M%S}.json"))
            except OSError:
                pass
        self.records = {}
        for cand in (self.csv_path, self.mirror_csv):      # recover from the csv mirror
            if cand and Path(cand).exists():
                got = self._read_csv(cand)
                if got:
                    self.records = got
                    break

    def _daily_backup(self):
        try:
            d = self.path.parent / "trade_log_backups"
            d.mkdir(parents=True, exist_ok=True)
            b = d / f"trade_log_{datetime.now():%Y-%m-%d}.json"
            if not b.exists() and self.path.exists():
                b.write_bytes(self.path.read_bytes())
        except OSError:
            pass

    def _write_csv(self, target):
        tmp = Path(str(target) + ".tmp")
        with open(tmp, "w", newline="", encoding="utf-8-sig") as fh:
            w = csv.DictWriter(fh, fieldnames=COLUMNS, extrasaction="ignore")
            w.writeheader()
            for r in sorted(self.records.values(), key=lambda r: (str(r.get("ready_time") or ""), _int(r.get("alert_id")))):
                w.writerow(r)
        try:
            os.replace(tmp, target)
        except OSError:                              # csv open in Excel (locked): write a side copy
            os.replace(tmp, Path(target).with_name(Path(target).stem + "_latest.csv"))

    def save(self):
        """Atomic write so a crash mid-save cannot corrupt the log."""
        import time as _time
        ok = True
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._daily_backup()
            tmp = self.path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(self.records, indent=1, default=str), encoding="utf-8")
            os.replace(tmp, self.path)
        except OSError:
            ok = False
        for target in (self.csv_path, self.mirror_csv):
            if target is None:
                continue
            try:
                Path(target).parent.mkdir(parents=True, exist_ok=True)
                self._write_csv(target)
            except OSError:
                ok = False
        self._last_save = _time.monotonic()
        return ok

    # ------------------------------------------------------------------ access
    def get(self, alert_id):
        return self.records.get(str(alert_id))

    def has(self, alert_id):
        return str(alert_id) in self.records

    def open_trades(self):
        return [r for r in self.records.values() if r.get("status") == "OPEN"]

    # ------------------------------------------------------------------ events
    def open_trade(self, alert, ready_time, entry_price, event_start=None, hedge=None, params=None):
        """Record the READY moment. Returns the record, or None if already logged.

        ``params``: the learned exit rule for this trade (exit_learning.compute_exit_params);
        it is stored on the row so the rule a trade really used is always visible."""
        params = params or {}
        aid = str(alert.get("alert_id"))
        if aid in self.records:
            return None
        entry = _num(entry_price)
        alert_time = _parse(alert.get("created_at")) or _parse(alert.get("market_timestamp"))
        rec = {
            "alert_id": alert.get("alert_id"),
            "instrument": alert.get("instrument"),
            "expiry": alert.get("expiry"),
            "strike": alert.get("recommended_strike"),
            "side": str(alert.get("recommended_side") or "").upper(),
            "alert_time": _fmt(alert_time),
            "event_start": _fmt(event_start),
            "ready_time": _fmt(ready_time),
            "lead_min": (round((ready_time - alert_time).total_seconds() / 60.0, 1)
                         if alert_time and isinstance(ready_time, datetime) else None),
            "entry_price": entry,
            "peak_price": entry, "peak_time": _fmt(ready_time),
            "exit_price": None, "exit_time": None, "exit_reason": None,
            "pnl_pct": None, "peak_pnl_pct": 0.0 if entry else None,
            "hedge": hedge,
            "status": "OPEN",
            "event_id": lead_event_id(alert),
            "trail_pct_used": _num(params.get("trail_pct")) or CFG["trail_pct"],
            "max_hold_used": _num(params.get("max_hold_min")) or CFG["max_hold_min"],
            "exit_rating": None, "exit_note": None,
        }
        self.records[aid] = rec
        self.save()
        return rec

    def update(self, alert_id, now, price, wall_now=None):
        """Feed the latest option price. ``now`` is the DATA time of that price (market timestamp);
        ``wall_now`` is the PC clock, used only to notice the session ended while no data arrives.
        Returns the record if it just CLOSED, else None."""
        rec = self.records.get(str(alert_id))
        if not rec or rec.get("status") != "OPEN":
            return None
        ready = _parse(rec.get("ready_time"))
        entry = _num(rec.get("entry_price"))
        price = _num(price)
        changed = False

        if price is not None and price > 0:
            rec["last_price"] = price
            if entry is None:                       # no price at READY: first live price becomes entry
                rec["entry_price"] = entry = price
                rec["peak_price"], rec["peak_time"] = price, _fmt(now)
                changed = True
            peak = _num(rec.get("peak_price")) or entry
            if price > peak:
                rec["peak_price"], rec["peak_time"] = price, _fmt(now)
                rec["peak_pnl_pct"] = _pct(price, entry)
                peak = price
                changed = True
            trail_pct = _num(rec.get("trail_pct_used")) or CFG["trail_pct"]
            if price <= peak * (1.0 - trail_pct / 100.0):
                return self._close(rec, now, price, "TRAIL")

        if price is not None and price > 0:
            rec["last_data_time"] = _fmt(now)       # time of the latest DATA point seen

        if ready is not None:
            held_min = (now - ready).total_seconds() / 60.0
            close_at = _session_close_dt(ready, rec.get("instrument"))
            day_over = (now >= close_at) or (wall_now is not None and wall_now >= close_at)
            if day_over:
                # Exit time comes from the data: the last data point seen, never later than the close.
                last_t = _parse(rec.get("last_data_time")) or ready
                exit_t = min(max(last_t, ready), close_at)
                return self._close(rec, exit_t, _num(rec.get("last_price")) or price, "SESSION")
            if held_min >= (_num(rec.get("max_hold_used")) or CFG["max_hold_min"]):
                last = price if price else _num(rec.get("last_price"))
                return self._close(rec, now, last, "WINDOW")
        return None            # files are written only at entry (open_trade) and exit (_close)

    def rate(self, alert_id, rating, note=""):
        """User verdict on a closed trade's exit: GOOD / TOO_EARLY / TOO_LATE / BAD, or CLEAR.
        Returns the record, or None if there is no closed trade for that alert."""
        import exit_learning as _el
        rec = self.records.get(str(alert_id))
        if not rec or rec.get("status") != "CLOSED":
            return None
        rating = _el.normalize_rating(rating)
        if rating == "CLEAR":
            rec["exit_rating"] = rec["exit_note"] = rec["rated_at"] = None
        else:
            rec["exit_rating"], rec["exit_note"] = rating, (str(note).strip() or None)
            rec["rated_at"] = _fmt(datetime.now())
        self.save()
        return rec

    def _close(self, rec, now, price, reason):
        price = _num(price) or _num(rec.get("last_price")) or _num(rec.get("entry_price"))
        rec.update(status="CLOSED", exit_price=price, exit_time=_fmt(now), exit_reason=reason,
                   pnl_pct=_pct(price, _num(rec.get("entry_price"))))
        self.save()
        return rec


def _session_close_dt(ready, instrument):
    """Close of the trading day the trade was entered, per instrument (NSE 15:30, MCX 23:30)."""
    try:
        import sessions
        h, m = sessions.close_for(instrument)
    except Exception:
        h, m = CFG["session_close"]
    return ready.replace(hour=h, minute=m, second=0, microsecond=0)


def _int(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return 0


# ------------------------------------------------------------------ messages
def _hm(t):
    t = _parse(t) if not isinstance(t, datetime) else t
    return t.strftime("%H:%M:%S") if t else "—"


def ready_lines(alert, ready_time, entry_price, event_start, detail="", hedge_lines=None, params=None):
    """Shared text for the TRADE READY popup and the Telegram push."""
    inst = alert.get("instrument") or "—"
    side = str(alert.get("recommended_side") or "").upper() or "—"
    strike = alert.get("recommended_strike")
    try:
        strike = f"{float(strike):g}"
    except (TypeError, ValueError):
        strike = "—"
    entry = _num(entry_price)
    lines = [f"✅ QuantLens — TRADE READY  (alert #{alert.get('alert_id')})",
             f"🎯 {inst} {strike} {side}",
             f"🕒 Ready time: {_hm(ready_time)}",
             f"📈 Breakout candle (event start): {_hm(event_start)}",
             "💰 Option price now: " + ("—" if entry is None else f"₹{entry:,.2f}")]
    if detail:
        lines.append(f"🔍 {detail}")
    if hedge_lines:
        lines.extend(hedge_lines)
    p = params or {}
    trail = _num(p.get("trail_pct")) or CFG["trail_pct"]
    hold = _num(p.get("max_hold_min")) or CFG["max_hold_min"]
    lines.append(f"⏱ Exit is tracked automatically: trailing {trail:g}% from peak, "
                 f"max {hold:g} min — price & time are logged.")
    if p.get("source") and p.get("source") != "DEFAULT":
        lines.append(f"🧠 Learned exit ({p['source'].lower()}): {p.get('note')}")
    return lines


def format_trade_ready_message(alert, ready_time, entry_price, event_start, detail="", hedge_lines=None, params=None):
    return "\n".join(ready_lines(alert, ready_time, entry_price, event_start, detail, hedge_lines, params))


def format_trade_exit_message(rec):
    ep, xp = _num(rec.get("entry_price")), _num(rec.get("exit_price"))
    pk = _num(rec.get("peak_price"))
    return (f"🏁 Trade #{rec.get('alert_id')} {rec.get('instrument')} {rec.get('strike')} {rec.get('side')} closed "
            f"({rec.get('exit_reason')})\n"
            f"Entry {ep if ep is not None else '—'} @ {_hm(rec.get('ready_time'))}  →  "
            f"Exit {xp if xp is not None else '—'} @ {_hm(rec.get('exit_time'))}  ({rec.get('pnl_pct')}%)\n"
            f"Peak {pk if pk is not None else '—'} @ {_hm(rec.get('peak_time'))}  ({rec.get('peak_pnl_pct')}%)")
