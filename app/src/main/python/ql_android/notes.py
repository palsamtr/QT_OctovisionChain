"""Comments + attachments for events and alerts (signals).

Kept in its own small SQLite file (home/notes/notes.db) and folder (home/notes/files).
Nothing here is read by the matching / analysing engine, and the engine's databases are never written.
Notes are keyed by the event id / alert id, so they show wherever that event or alert is shown.
"""
from __future__ import annotations

import hashlib
import mimetypes
import os
import re
import shutil
import sqlite3
import tempfile
import threading
import zipfile
from contextlib import closing
from datetime import datetime
from pathlib import Path

KINDS = ("alert", "event")
MAX_BYTES = 25 * 1024 * 1024

SCHEMA = """
CREATE TABLE IF NOT EXISTS notes(
  kind TEXT NOT NULL, ref_id INTEGER NOT NULL, text TEXT NOT NULL DEFAULT '', updated_at TEXT,
  PRIMARY KEY(kind, ref_id));
CREATE TABLE IF NOT EXISTS attachments(
  att_id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, ref_id INTEGER NOT NULL,
  name TEXT NOT NULL, stored TEXT NOT NULL, sha1 TEXT NOT NULL, mime TEXT, size INTEGER, added_at TEXT);
CREATE INDEX IF NOT EXISTS ix_att_ref ON attachments(kind, ref_id);
"""


def _now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _safe_name(name):
    n = os.path.basename(str(name or "file")).strip().replace("\x00", "")
    n = re.sub(r"[^\w.\- ()]", "_", n)[:120]
    return n or "file"


def ids_from(text):
    """'[3, 7]' / '3,7' / '3 7' -> [3, 7] (order kept, no duplicates)."""
    seen, out = set(), []
    for m in re.findall(r"\d+", str(text or "")):
        v = int(m)
        if v not in seen:
            seen.add(v)
            out.append(v)
    return out


class NoteStore:
    def __init__(self, home):
        self.dir = Path(home) / "notes"
        self.files = self.dir / "files"
        self.files.mkdir(parents=True, exist_ok=True)
        self.path = self.dir / "notes.db"
        self._lock = threading.RLock()
        with self._conn() as c:
            c.executescript(SCHEMA)

    def _conn(self):
        c = sqlite3.connect(str(self.path), timeout=30)
        c.row_factory = sqlite3.Row
        return c

    @staticmethod
    def _check(kind):
        if kind not in KINDS:
            raise ValueError("kind must be 'alert' or 'event'")

    @staticmethod
    def _att(r):
        return {"att_id": r["att_id"], "name": r["name"], "mime": r["mime"] or "", "size": r["size"] or 0}

    # ------------------------------------------------------------------ read
    def get_many(self, kind, refs):
        self._check(kind)
        refs = [int(r) for r in refs if r is not None]
        out = {}
        if not refs:
            return out
        with self._lock, closing(self._conn()) as c:
            for i in range(0, len(refs), 400):
                part = refs[i:i + 400]
                q = ",".join("?" * len(part))
                for r in c.execute(f"SELECT ref_id,text FROM notes WHERE kind=? AND ref_id IN ({q})", [kind] + part):
                    if r["text"]:
                        out.setdefault(r["ref_id"], {"text": "", "atts": []})["text"] = r["text"]
                for r in c.execute(f"SELECT * FROM attachments WHERE kind=? AND ref_id IN ({q}) ORDER BY att_id", [kind] + part):
                    out.setdefault(r["ref_id"], {"text": "", "atts": []})["atts"].append(self._att(r))
        return out

    def get(self, kind, ref):
        n = self.get_many(kind, [ref]).get(int(ref)) or {"text": "", "atts": []}
        return {"kind": kind, "ref_id": int(ref), "text": n["text"], "atts": n["atts"]}

    # ------------------------------------------------------------------ write
    def set_text(self, kind, ref, text):
        self._check(kind)
        text = str(text or "").strip()[:5000]
        with self._lock, closing(self._conn()) as c:
            if text:
                c.execute("INSERT INTO notes(kind,ref_id,text,updated_at) VALUES(?,?,?,?) "
                          "ON CONFLICT(kind,ref_id) DO UPDATE SET text=excluded.text, updated_at=excluded.updated_at",
                          (kind, int(ref), text, _now()))
            else:
                c.execute("DELETE FROM notes WHERE kind=? AND ref_id=?", (kind, int(ref)))
            c.commit()
        return self.get(kind, ref)

    def add_file(self, kind, ref, name, mime, tmp_path):
        """Take ownership of an uploaded temp file and attach it (same file twice on one item is ignored)."""
        self._check(kind)
        tmp = Path(tmp_path)
        size = tmp.stat().st_size
        if size <= 0:
            raise ValueError("empty file")
        if size > MAX_BYTES:
            raise ValueError("file is over 25 MB")
        h = hashlib.sha1()
        with open(tmp, "rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                h.update(chunk)
        sha = h.hexdigest()
        name = _safe_name(name)
        mime = (mime or mimetypes.guess_type(name)[0] or "application/octet-stream")[:100]
        stored = f"{sha}_{name}"
        with self._lock, closing(self._conn()) as c:
            dup = c.execute("SELECT att_id FROM attachments WHERE kind=? AND ref_id=? AND sha1=?", (kind, int(ref), sha)).fetchone()
            if dup:
                tmp.unlink(missing_ok=True)
                return dup["att_id"]
            dest = self.files / stored
            if dest.exists():
                tmp.unlink(missing_ok=True)
            else:
                shutil.move(str(tmp), str(dest))
            cur = c.execute("INSERT INTO attachments(kind,ref_id,name,stored,sha1,mime,size,added_at) VALUES(?,?,?,?,?,?,?,?)",
                            (kind, int(ref), name, stored, sha, mime, size, _now()))
            c.commit()
            return cur.lastrowid

    def att_info(self, att_id):
        with self._lock, closing(self._conn()) as c:
            r = c.execute("SELECT * FROM attachments WHERE att_id=?", (int(att_id),)).fetchone()
        if not r:
            raise ValueError("attachment not found")
        p = self.files / r["stored"]
        if not p.is_file():
            raise ValueError("attachment file is missing")
        return {"path": str(p), "name": r["name"], "mime": r["mime"] or "application/octet-stream", "size": r["size"]}

    def delete_att(self, att_id):
        with self._lock, closing(self._conn()) as c:
            r = c.execute("SELECT stored FROM attachments WHERE att_id=?", (int(att_id),)).fetchone()
            if not r:
                return {"deleted": False}
            c.execute("DELETE FROM attachments WHERE att_id=?", (int(att_id),))
            left = c.execute("SELECT COUNT(*) FROM attachments WHERE stored=?", (r["stored"],)).fetchone()[0]
            c.commit()
        if not left:
            (self.files / r["stored"]).unlink(missing_ok=True)
        return {"deleted": True}

    def copy(self, kind_from, ref_from, kind_to, ref_to, with_text=False):
        """Copy attachments (and optionally the text when the target has none). The stored file is shared, not duplicated."""
        self._check(kind_from)
        self._check(kind_to)
        with self._lock, closing(self._conn()) as c:
            have = {r["sha1"] for r in c.execute("SELECT sha1 FROM attachments WHERE kind=? AND ref_id=?", (kind_to, int(ref_to)))}
            for r in c.execute("SELECT * FROM attachments WHERE kind=? AND ref_id=? ORDER BY att_id", (kind_from, int(ref_from))).fetchall():
                if r["sha1"] in have:
                    continue
                c.execute("INSERT INTO attachments(kind,ref_id,name,stored,sha1,mime,size,added_at) VALUES(?,?,?,?,?,?,?,?)",
                          (kind_to, int(ref_to), r["name"], r["stored"], r["sha1"], r["mime"], r["size"], _now()))
            if with_text:
                src = c.execute("SELECT text FROM notes WHERE kind=? AND ref_id=?", (kind_from, int(ref_from))).fetchone()
                dst = c.execute("SELECT text FROM notes WHERE kind=? AND ref_id=?", (kind_to, int(ref_to))).fetchone()
                if src and src["text"] and not (dst and dst["text"]):
                    c.execute("INSERT OR REPLACE INTO notes(kind,ref_id,text,updated_at) VALUES(?,?,?,?)",
                              (kind_to, int(ref_to), src["text"], _now()))
            c.commit()

    # ------------------------------------------------------------------ backup bundle (travels with Export / Import)
    def export_bundle(self, dest_zip):
        dest_zip = Path(dest_zip)
        tmp_db = Path(tempfile.mkdtemp(prefix="nb_")) / "notes.db"
        try:
            with self._lock, closing(self._conn()) as src, closing(sqlite3.connect(str(tmp_db))) as dst:
                src.backup(dst)
            with zipfile.ZipFile(dest_zip, "w", zipfile.ZIP_STORED) as z:
                z.write(tmp_db, "notes.db")
                for p in self.files.iterdir():
                    if p.is_file():
                        z.write(p, "files/" + p.name)
        finally:
            shutil.rmtree(tmp_db.parent, ignore_errors=True)
        return str(dest_zip)

    def import_bundle(self, zip_path):
        """Merge a bundle: adds notes where the item has none, adds attachments that are not already there."""
        added_notes = added_files = 0
        tmp = Path(tempfile.mkdtemp(prefix="nb_"))
        try:
            with zipfile.ZipFile(zip_path) as z:
                z.extract("notes.db", tmp)
                for n in z.namelist():
                    if n.startswith("files/") and not n.endswith("/") and ".." not in n:
                        target = self.files / os.path.basename(n)
                        if not target.exists():
                            with z.open(n) as s, open(target, "wb") as d:
                                shutil.copyfileobj(s, d)
            with self._lock, closing(self._conn()) as c, closing(sqlite3.connect(str(tmp / "notes.db"))) as o:
                o.row_factory = sqlite3.Row
                for r in o.execute("SELECT * FROM notes"):
                    cur = c.execute("SELECT text FROM notes WHERE kind=? AND ref_id=?", (r["kind"], r["ref_id"])).fetchone()
                    if not (cur and cur["text"]) and r["text"]:
                        c.execute("INSERT OR REPLACE INTO notes(kind,ref_id,text,updated_at) VALUES(?,?,?,?)",
                                  (r["kind"], r["ref_id"], r["text"], r["updated_at"]))
                        added_notes += 1
                for r in o.execute("SELECT * FROM attachments ORDER BY att_id"):
                    if c.execute("SELECT 1 FROM attachments WHERE kind=? AND ref_id=? AND sha1=?", (r["kind"], r["ref_id"], r["sha1"])).fetchone():
                        continue
                    if not (self.files / r["stored"]).is_file():
                        continue
                    c.execute("INSERT INTO attachments(kind,ref_id,name,stored,sha1,mime,size,added_at) VALUES(?,?,?,?,?,?,?,?)",
                              (r["kind"], r["ref_id"], r["name"], r["stored"], r["sha1"], r["mime"], r["size"], r["added_at"]))
                    added_files += 1
                c.commit()
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
        return {"notes": added_notes, "attachments": added_files}
