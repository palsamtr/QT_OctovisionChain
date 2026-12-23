"""Where QuantLens keeps its files, for both `python app.py` and a frozen .exe.

* app_dir()      -- writable folder holding Database/, app.log, exports, ...
                    Frozen: the folder containing QuantLens.exe (works for both
                    PyInstaller one-folder and one-file builds).
                    Source: the folder containing this file.
* resource_dir() -- read-only bundled files (config/ ...).
                    Frozen: PyInstaller's unpack dir (sys._MEIPASS).
                    Source: same as app_dir().

Never use __file__ for writable data: in a one-file exe it points at a temp
folder that is deleted on exit, which would silently lose every database.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path


def is_frozen() -> bool:
    return bool(getattr(sys, "frozen", False))


def app_dir() -> Path:
    # Android: the app sets QUANTLENS_HOME to its private writable storage.
    _home = os.environ.get("QUANTLENS_HOME")
    if _home:
        return Path(_home)
    if is_frozen():
        return Path(sys.executable).resolve().parent
    return Path(__file__).resolve().parent


def resource_dir() -> Path:
    if is_frozen():
        return Path(getattr(sys, "_MEIPASS", app_dir()))
    return Path(__file__).resolve().parent


def ensure_std_streams() -> None:
    """A windowed (no-console) exe starts with sys.stdout/stderr = None, which
    makes print() and logging's console handler misbehave. Point them at devnull."""
    for name in ("stdout", "stderr"):
        if getattr(sys, name, None) is None:
            setattr(sys, name, open(os.devnull, "w", encoding="utf-8"))


def write_fatal(text: str) -> None:
    """Append a startup/crash report to startup_error.log next to the exe and, on
    Windows, show it in a message box (a windowed exe otherwise dies silently)."""
    try:
        from datetime import datetime
        with open(app_dir() / "startup_error.log", "a", encoding="utf-8") as fh:
            fh.write(f"\n--- {datetime.now():%Y-%m-%d %H:%M:%S} ---\n{text}\n")
    except Exception:
        pass
    try:
        if os.name == "nt":
            import ctypes
            ctypes.windll.user32.MessageBoxW(
                0, text[-1500:] + "\n\n(Saved to startup_error.log next to QuantLens.exe)",
                "QuantLens failed to start", 0x10)
    except Exception:
        pass
