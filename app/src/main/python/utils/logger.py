"""
Simple application logging.

Replaces the old Fetch Manager's queue-based logging system (which fed a
dedicated log popup window). There is now a single "app" logger that
writes to both the console and app.log next to the script. Fetch Now
logs through this logger; there is no separate Fetch Manager log window.

FIX (Session 39): get_logger() existed but nothing in app.py ever called
it, so app.log was never actually created -- every Diagnostics-terminal
message (EVENT/FETCH/SEQ/... progress lines, including the entire Record
Event flow) only ever lived in the in-memory Terminal widget and was lost
on scroll/close. app.py now calls get_logger() at import time and routes
_log()/_job_error()/_report_slot_failure() through it, plus adds explicit
DEBUG-level stage breadcrumbs around every background job (see
Job.run()/_submit() in app.py) and the Record Event flow specifically.
For that to actually reach the file, this logger's (and the file
handler's) level needed to drop from INFO to DEBUG -- console output
stays at INFO so a normal run's stdout isn't flooded with breadcrumbs;
app.log gets everything. %(threadName)s was added to the format too,
since a job's background-thread breadcrumbs and its UI-thread callback's
breadcrumbs need to be told apart at a glance.
"""

import logging
from logging.handlers import RotatingFileHandler
import os

from app_paths import app_dir

APP_FOLDER = str(app_dir())
LOG_FILE_NAME = "app.log"

# Rotation policy: cap app.log at 10MB, keep 5 rotated backups (~50MB max
# on disk total). Bumped up from 5MB/3 backups now that DEBUG-level
# stage breadcrumbs are written on every background job, not just
# INFO+ events -- a busy live session produces meaningfully more volume
# than before. Override via env vars if needed.
LOG_MAX_BYTES = int(os.environ.get("QUANTLENS_LOG_MAX_BYTES", 10 * 1024 * 1024))
LOG_BACKUP_COUNT = int(os.environ.get("QUANTLENS_LOG_BACKUP_COUNT", 5))

_logger = None


def get_logger() -> logging.Logger:
    """Returns the shared application logger, configuring it on first use.

    FIX (Session 39): the handlers used to be attached only to the
    "nse_option_chain" logger this function returns -- but database_manager.py,
    raw_database_engine.py and quantlense_engine.py each do their own plain
    ``logging.getLogger(__name__)`` and were never wired to this one. Since
    none of those set their own handlers either, and the root logger had none
    configured, their records (DatabaseManager insert/update failures,
    forensic-relationship errors, import errors, etc.) went nowhere durable --
    at best Python's default "last resort" handler printed WARNING+ to
    stderr, and DEBUG/INFO simply vanished. Attaching the handlers to the
    *root* logger instead (and setting root's level to DEBUG) means every
    module's logger -- this one included, since it still propagates -- ends
    up in the same app.log without touching those other files at all.
    """
    global _logger
    if _logger is not None:
        return _logger

    root = logging.getLogger()
    root.setLevel(logging.DEBUG)

    if not root.handlers:
        fmt = logging.Formatter(
            "%(asctime)s.%(msecs)03d [%(levelname)-8s] [%(threadName)s] %(name)s: %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )

        console = logging.StreamHandler()
        console.setLevel(logging.INFO)
        console.setFormatter(fmt)
        root.addHandler(console)

        try:
            log_path = os.path.join(APP_FOLDER, LOG_FILE_NAME)
            file_handler = RotatingFileHandler(
                log_path, encoding="utf-8",
                maxBytes=LOG_MAX_BYTES, backupCount=LOG_BACKUP_COUNT,
            )
            file_handler.setLevel(logging.DEBUG)
            file_handler.setFormatter(fmt)
            root.addHandler(file_handler)
        except Exception as e:
            print(f"[warn] could not open log file ({e}); console logging only.")

    logger = logging.getLogger("nse_option_chain")
    logger.setLevel(logging.DEBUG)
    _logger = logger
    return logger
