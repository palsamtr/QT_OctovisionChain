"""
RawSnapshot -- Module 2.1, Raw Database Architecture.

The structured hand-off object between M1 (Fetch Management -- nse_client.py
+ parser.py) and M2 (Raw Database Engine -- raw_database_engine.py):

    NSE -> Fetch (nse_client) -> Parse (parser.parse_chain) -> RawSnapshot
                                                                     |
                                                                     v
                                              Raw Database Engine -> <SYMBOL>.db
                                                                     |
                                                                     v
                                                              Display (unchanged)

This module does not fetch, parse, or store anything itself -- it only
structures what nse_client.py / parser.py already produced (the raw JSON
response and the parsed DataFrame + its `.attrs`) into the shape
raw_database_engine.RawDatabaseEngine.store_snapshot() expects.

Snapshot identity
------------------
A raw observation is identified by exactly:

    (symbol, expiry, market_timestamp)

`content_hash` is not part of identity.

- Same identity + same content hash: exact duplicate, skipped.
- Same identity + changed content hash: data-integrity conflict; the existing
  market observation is immutable and is never overwritten or duplicated.
- Different market timestamp: new sequential observation.

`market_timestamp_sort` (see `derive_market_timestamp_sort` below) is a
separate, storage-only *derived* field used purely for chronological
ordering / time-range queries across trading days -- NSE's own
"%d-%b-%Y %H:%M:%S" display format does not sort correctly as plain text
across different months (e.g. "02-Sep-2026" < "11-Aug-2026"
lexicographically, despite being chronologically later). It never
replaces or alters `market_timestamp`, and plays no part in the
duplicate-identity rule above.

This is the same dedupe key the (now-archived) legacy per-fetch DB
recorder used -- see archive/old_database/legacy_db_recording.py, which
keyed on (symbol, nse_timestamp) -- reused here rather than inventing a
new rule.
"""

from __future__ import annotations

import json
import hashlib
import logging
import math
from decimal import Decimal
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional

_log = logging.getLogger("models.raw_snapshot")
_log.addHandler(logging.NullHandler())

# NSE has published records.timestamp in these shapes historically.
# Canonical parsing for the provider timestamp.  The NSE timestamp is the
# exchange-provided market observation time and must contain both date and time.
# Public (not underscore-prefixed) so raw_database_engine.py's migration and
# range-query bound normalization can reuse the exact same format list
# instead of maintaining a second copy that could drift from this one.
NSE_TIMESTAMP_FORMATS = (
    "%d-%b-%Y %H:%M:%S",
    "%d-%b-%Y %H:%M",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
)



def normalize_market_timestamp(market_timestamp) -> str:
    """Return the NSE market timestamp in one canonical full datetime form.

    The duplicate identity uses the complete provider timestamp (date + time),
    never the local fetch/receive time.  Equivalent NSE representations are
    normalized to ``YYYY-MM-DD HH:MM:SS`` so formatting differences cannot
    create two observations for the same market instant.  A missing or
    unrecognized provider timestamp is rejected rather than silently falling
    back to fetch time; otherwise SQLite's UNIQUE constraint would permit
    multiple NULL identities.
    """
    text = str(market_timestamp or "").strip()
    if not text:
        raise ValueError("NSE market_timestamp is required for raw snapshot identity")
    for fmt in NSE_TIMESTAMP_FORMATS:
        try:
            return datetime.strptime(text, fmt).strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue
    raise ValueError(
        f"Unrecognized NSE market_timestamp {text!r}; expected date + time"
    )

def normalize_expiry(expiry) -> str:
    """Return one canonical NSE expiry representation (DD-Mon-YYYY).

    Expiry is part of raw snapshot identity, so equivalent textual forms must
    not create separate series. This is deliberately separate from the market
    timestamp normalizer because expiry is a contract date, not an observation
    datetime.
    """
    text = str(expiry or "").strip()
    if not text:
        raise ValueError("NSE option-chain expiry is required for raw snapshot identity")
    formats = (
        "%d-%b-%Y", "%d-%B-%Y", "%Y-%m-%d",
        "%d/%m/%Y", "%d-%m-%Y",
    )
    for fmt in formats:
        try:
            return datetime.strptime(text, fmt).strftime("%d-%b-%Y")
        except ValueError:
            continue
    raise ValueError(f"Unrecognized expiry {text!r}; expected an NSE contract date")

def _derive_trading_date(market_timestamp, fallback):
    """Best-effort trading-date (YYYY-MM-DD) derived from NSE's own
    market_timestamp. Falls back to the local fetch date if
    market_timestamp is missing or in a format this app doesn't
    recognize yet -- this NEVER raises, since a snapshot must still be
    storable even when the date can't be confidently derived from it.
    """
    if market_timestamp:
        text = str(market_timestamp).strip()
        for fmt in NSE_TIMESTAMP_FORMATS:
            try:
                return datetime.strptime(text, fmt).strftime("%Y-%m-%d")
            except ValueError:
                continue
    if fallback:
        return str(fallback).strip().split(" ")[0]
    return datetime.now().strftime("%Y-%m-%d")


def derive_market_timestamp_sort(market_timestamp, fallback=None) -> str:
    """Best-effort normalized, lexicographically-sortable representation
    of `market_timestamp` (``YYYY-MM-DD HH:MM:SS``).

    `market_timestamp` itself (NSE's original display string, e.g.
    "11-Aug-2026 10:15:03") is NEVER altered or replaced anywhere in
    this application -- this function only derives a second, storage-
    only value used for chronological ordering and time-range queries,
    because the original "%d-%b-%Y ..." format does not sort correctly
    across different months/years as plain text (e.g. "02-Sep-2026"
    would sort before "11-Aug-2026" as a string, even though it is
    chronologically later).

    Falls back to `_derive_trading_date`'s own fallback (fetch date, or
    local "now") at midnight if `market_timestamp` is missing or in a
    format not yet recognized -- this NEVER raises, for the same reason
    `_derive_trading_date` never does.
    """
    if market_timestamp:
        text = str(market_timestamp).strip()
        for fmt in NSE_TIMESTAMP_FORMATS:
            try:
                return datetime.strptime(text, fmt).strftime("%Y-%m-%d %H:%M:%S")
            except ValueError:
                continue
    return f"{_derive_trading_date(market_timestamp, fallback)} 00:00:00"


@dataclass
class RawSnapshot:
    """One raw market observation, ready for M2 storage.

    `strikes` holds one dict per strike using parser.py's own column
    names (CE_OI, CE_LTP, Strike, PE_OI, ...) -- RawSnapshot does not
    rename or reinterpret them; raw_database_engine.py's field map owns
    that translation to storage-column names.

    `raw_payload` is the untouched original NSE JSON response (the exact
    dict nse_client.fetch_chain() returned), preserved in full alongside
    the normalized `strikes` rows so a source field not yet modeled in
    `strikes` is never lost (M2.1 spec section 8).

    `market_timestamp_sort` is a derived, storage-only sortable form of
    `market_timestamp` (see `derive_market_timestamp_sort`) -- it exists
    purely so cross-date historical queries order correctly; the
    `market_timestamp` is the canonical full datetime and remains the field
    used for duplicate-identity / exact-timestamp lookups.
    """

    symbol: str
    expiry: str
    mode: str
    market_timestamp: Optional[str]
    fetch_timestamp: str
    underlying_value: Optional[float]
    strikes: List[Dict[str, Any]]
    raw_payload: Dict[str, Any]
    source: str = "NSE"
    cycle_id: Optional[str] = None
    schema_version: int = 1
    trading_date: str = field(init=False)
    market_timestamp_sort: str = field(init=False)
    content_hash: str = field(init=False)
    canonical_payload_version: int = field(init=False, default=1)

    def __post_init__(self) -> None:
        # The exchange timestamp is the identity clock.  Normalize it once at
        # the M1 -> M2 boundary so date + time are always present and stable.
        self.symbol = str(self.symbol or "").strip().upper()
        self.expiry = normalize_expiry(self.expiry)
        self.market_timestamp = normalize_market_timestamp(self.market_timestamp)
        self.trading_date = self.market_timestamp[:10]
        self.market_timestamp_sort = self.market_timestamp
        self.content_hash = self.compute_content_hash(self.raw_payload)


    @classmethod
    def from_fetch(cls, symbol, expiry, mode, raw, df):
        """Builds a RawSnapshot from exactly what the existing fetch/parse
        pipeline already produces -- no new parsing. `df` is the
        DataFrame parser.parse_chain() returned (with the `.attrs`
        ui/option_chain_page.py's _render_chain() sets: mode,
        fetched_at, timestamp, underlying_value already carried on the
        DataFrame from parser.py itself).
        """
        fetch_timestamp = df.attrs.get("fetched_at") or datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        return cls(
            symbol=str(symbol).strip().upper(),
            expiry=str(expiry).strip(),
            mode=str(mode or "").strip(),
            market_timestamp=df.attrs.get("timestamp"),
            fetch_timestamp=fetch_timestamp,
            underlying_value=df.attrs.get("underlying_value"),
            strikes=df.to_dict("records"),
            raw_payload=raw if isinstance(raw, dict) else {},
            cycle_id=df.attrs.get("cycle_id"),
        )

    @staticmethod
    def _canonical_number(value):
        """Normalize numeric representation so 1, 1.0 and Decimal('1') hash identically."""
        if isinstance(value, bool):
            return value
        try:
            if isinstance(value, float) and not math.isfinite(value):
                return str(value)
            d = Decimal(str(value))
            if d == 0:
                return "0"
            return format(d.normalize(), "f")
        except Exception as e:
            _log.debug(
                "_canonical_number: could not normalize %r as Decimal, using str() fallback: %s", value, e
            )
            return str(value)

    @classmethod
    def _canonicalize(cls, value, path=()):
        """Create a deterministic JSON-safe canonical representation.

        Object keys are sorted. Numeric values are normalized. NSE option
        records under records.data are sorted by stable market keys while all
        other list ordering is preserved. Application metadata is not part of
        the provider payload and therefore cannot enter the hash.
        """
        if value is None or isinstance(value, (str, bool)):
            return value
        if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
            return cls._canonical_number(value)
        if isinstance(value, dict):
            return {str(k): cls._canonicalize(v, path + (str(k),))
                    for k, v in sorted(value.items(), key=lambda kv: str(kv[0]))}
        if isinstance(value, list):
            items = [cls._canonicalize(v, path + ("[]",)) for v in value]
            if path == ("records", "data"):
                def stable_key(item):
                    if not isinstance(item, dict):
                        return ("", "", "")
                    strike = item.get("strikePrice", "")
                    expiry = item.get("expiryDate", item.get("expiry", ""))
                    has_ce = "CE" if "CE" in item else ""
                    has_pe = "PE" if "PE" in item else ""
                    return (str(expiry), cls._canonical_number(strike) if strike != "" else "", has_ce + has_pe)
                items.sort(key=stable_key)
            return items
        return str(value)

    @classmethod
    def canonical_payload(cls, raw_payload: Dict[str, Any]) -> Dict[str, Any]:
        return cls._canonicalize(raw_payload)

    @classmethod
    def compute_content_hash(cls, raw_payload: Dict[str, Any]) -> str:
        canonical = cls.canonical_payload(raw_payload)
        blob = json.dumps(canonical, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")
        return hashlib.sha256(blob).hexdigest()

    def raw_payload_json(self) -> str:
        """Original source JSON, serialized once for storage (M2.1 spec
        section 8). Never raises -- an unserializable payload (should not
        happen with plain NSE JSON, but this is a permanent historical
        store, not a best-effort export) is captured as a diagnostic
        string instead of blocking the whole snapshot from being saved.
        """
        try:
            return json.dumps(self.raw_payload, default=str)
        except (TypeError, ValueError) as e:
            return json.dumps({"_unserializable": True, "error": str(e)})
