"""
Local parsing of raw NSE option-chain JSON into a ChainTable (pandas-free, Android).

Extracted unchanged (logic-for-logic) from the original monolithic
chain.py. Pure pandas/numpy, no network calls here.
"""

import math

from nse_client import LAST_RAW_RESPONSE_PATH


def _first(d: dict, *keys, default=None):
    """Returns the value of the first key present in d (and not None)."""
    for k in keys:
        if k in d and d[k] is not None:
            return d[k]
    return default


def _flatten_candidates(d: dict, depth: int = 2):
    """Yields (key, value) from d itself and, up to `depth` levels down,
    from any nested dict or list-of-dicts values too -- so a bid/ask pair
    buried inside a generically-named wrapper (e.g. a "marketDept" or
    "depth" object holding {"buy": [...], "sell": [...]}) is still visible
    to the scanner even though the wrapper key itself says nothing about
    bid/ask.
    """
    for k, v in d.items():
        yield k, v
        if depth > 0:
            if isinstance(v, dict):
                yield from _flatten_candidates(v, depth - 1)
            elif isinstance(v, list) and v and isinstance(v[0], dict):
                yield from _flatten_candidates(v[0], depth - 1)


def _extract_side(d: dict, side_terms):
    """Best-effort (price, qty) extraction for a quote side ("bid" or
    "ask"/"offer"), tolerant of whatever exact key-naming scheme NSE is
    using and of the pair being nested inside a depth/order-book-style
    wrapper object. Matches ANY key (at top level or one/two levels down)
    that contains one of side_terms as a substring (case-insensitive).
    Deliberately name-agnostic so it keeps working even if NSE renames
    these fields again.
    """
    price = qty = None
    for k, v in _flatten_candidates(d):
        kl = k.lower()
        if not any(t in kl for t in side_terms):
            continue
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            if "qty" in kl or "quantity" in kl:
                if qty is None:
                    qty = v
            elif price is None:
                price = v
        elif isinstance(v, dict):
            p = _first(v, "price", "Price", "rate", "Rate")
            q = _first(v, "quantity", "qty", "Qty", "Quantity")
            price = price if price is not None else p
            qty = qty if qty is not None else q
        elif isinstance(v, list) and v and isinstance(v[0], dict):
            p = _first(v[0], "price", "Price", "rate", "Rate")
            q = _first(v[0], "quantity", "qty", "Qty", "Quantity")
            price = price if price is not None else p
            qty = qty if qty is not None else q
    return price, qty


# ---------------------------------------------------------------------------
# ChainTable: the small slice of the pandas DataFrame API the rest of
# QuantLens uses (attrs, columns, empty, len, to_dict("records"), df[col].tolist()),
# reproducing pandas' column typing exactly:
#   all ints            -> int
#   numbers + None/NaN  -> float, missing = nan   (ints become floats)
#   all None            -> None kept
#   strings (+ None)    -> str, missing = nan
# Verified against the real pandas parser by tools/parity_check.py.
# ---------------------------------------------------------------------------
_NAN = float("nan")


def _is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _is_missing(v):
    return v is None or (isinstance(v, float) and math.isnan(v))


def _convert_column(vals):
    present = [v for v in vals if not _is_missing(v)]
    if not present:
        if any(v is None for v in vals) and not any(isinstance(v, float) for v in vals):
            return list(vals)                       # all-None object column stays None
        return [_NAN if _is_missing(v) else v for v in vals]
    if all(_is_num(v) for v in present):
        has_missing = len(present) != len(vals)
        has_float = any(isinstance(v, float) for v in present)
        if any(isinstance(v, int) and abs(v) > 2 ** 63 - 1 for v in present):
            return list(vals)
        if has_missing or has_float:
            return [_NAN if _is_missing(v) else float(v) for v in vals]
        return list(vals)
    if all(isinstance(v, str) for v in present):
        return [_NAN if v is None else v for v in vals]
    return list(vals)                               # mixed -> object column, untouched


class _Mask(list):
    def all(self):
        return all(self)

    def any(self):
        return any(self)


class _Column(list):
    def tolist(self):
        return list(self)

    def isna(self):
        return _Mask([_is_missing(v) for v in self])


class ChainTable:
    def __init__(self, columns=None, data=None):
        self.columns = list(columns or [])
        self._data = {c: list(data[c]) for c in self.columns} if data else {c: [] for c in self.columns}
        self.attrs = {}

    def __len__(self):
        return len(next(iter(self._data.values()))) if self._data else 0

    @property
    def empty(self):
        return len(self) == 0 or not self.columns

    def __getitem__(self, col):
        return _Column(self._data[col])

    def copy(self):
        t = ChainTable(self.columns, self._data)
        t.attrs = dict(self.attrs)
        return t

    def to_dict(self, orient="records"):
        if orient != "records":
            raise ValueError("ChainTable only supports orient='records'")
        return [{c: self._data[c][i] for c in self.columns} for i in range(len(self))]


def _table_from_rows(rows):
    if not rows:
        return ChainTable()
    cols = []
    for r in rows:
        for k in r:
            if k not in cols:
                cols.append(k)
    return ChainTable(cols, {c: _convert_column([r.get(c) for r in rows]) for c in cols})


def parse_chain(raw: dict, symbol: str = None) -> ChainTable:
    """Same contract as the pandas version: parses the raw NSE option-chain-v3
    JSON into a table with every NSE Option Chain column plus Symbol,
    Underlying_Value and Timestamp on every row, sorted by Strike."""
    records = raw.get("records", {})
    data = records.get("data", [])
    underlying_value = records.get("underlyingValue") or records.get("underlyingValues")
    timestamp = records.get("timestamp")
    rows = []
    for item in data:
        ce = item.get("CE", {}) or {}
        pe = item.get("PE", {}) or {}
        strike = item.get("strikePrice") or ce.get("strikePrice") or pe.get("strikePrice")
        ce_bid_price, ce_bid_qty = _extract_side(ce, ("bid", "buy"))
        ce_ask_price, ce_ask_qty = _extract_side(ce, ("ask", "offer", "sell"))
        pe_bid_price, pe_bid_qty = _extract_side(pe, ("bid", "buy"))
        pe_ask_price, pe_ask_qty = _extract_side(pe, ("ask", "offer", "sell"))
        rows.append({
            "Symbol": symbol,
            "Underlying_Value": underlying_value,
            "Timestamp": timestamp,
            "CE_OI": ce.get("openInterest", 0) or 0,
            "CE_ChgOI": ce.get("changeinOpenInterest", 0) or 0,
            "CE_Volume": ce.get("totalTradedVolume", 0) or 0,
            "CE_IV": ce.get("impliedVolatility"),
            "CE_LTP": ce.get("lastPrice"),
            "CE_Chng": _first(ce, "change", "netChange", "priceChange"),
            "CE_BidQty": ce_bid_qty or 0,
            "CE_Bid": ce_bid_price,
            "CE_Ask": ce_ask_price,
            "CE_AskQty": ce_ask_qty or 0,
            "Strike": strike,
            "PE_BidQty": pe_bid_qty or 0,
            "PE_Bid": pe_bid_price,
            "PE_Ask": pe_ask_price,
            "PE_AskQty": pe_ask_qty or 0,
            "PE_Chng": _first(pe, "change", "netChange", "priceChange"),
            "PE_LTP": pe.get("lastPrice"),
            "PE_IV": pe.get("impliedVolatility"),
            "PE_Volume": pe.get("totalTradedVolume", 0) or 0,
            "PE_ChgOI": pe.get("changeinOpenInterest", 0) or 0,
            "PE_OI": pe.get("openInterest", 0) or 0,
        })
    df = _table_from_rows(rows)
    if not df.empty:
        keep = [i for i, v in enumerate(df._data["Strike"]) if not _is_missing(v)]
        keep.sort(key=lambda i: float(df._data["Strike"][i]))          # stable
        df = ChainTable(df.columns, {c: [df._data[c][i] for i in keep] for c in df.columns})
    df.attrs["underlying_value"] = underlying_value
    df.attrs["timestamp"] = timestamp

    if data:
        sample_ce = (data[0].get("CE") or {})
        sample_pe = (data[0].get("PE") or {})
        missing = []
        if not df.empty:
            for col in ("CE_Bid", "CE_Ask", "CE_BidQty", "CE_AskQty",
                        "PE_Bid", "PE_Ask", "PE_BidQty", "PE_AskQty"):
                if df[col].isna().all() or all(v == 0 for v in df[col]):
                    missing.append(col)
        if missing:
            print(f"[warn] these columns look empty/zero for every row: {missing}")
            print(f"[warn] sample CE keys from NSE: {sorted(sample_ce.keys())}")
            print(f"[warn] sample PE keys from NSE: {sorted(sample_pe.keys())}")
            print(f"[warn] full raw response saved to: {LAST_RAW_RESPONSE_PATH}")

    return df


# Canonical column order matching the NSE website's own Option Chain table,
# with Symbol/Underlying/Timestamp prepended so every exported row is
# self-describing. Used for the on-screen table and CSV export, so they
# never drift out of sync with each other.
FULL_COL_ORDER = [
    "Symbol", "Underlying_Value", "Timestamp",
    "CE_OI", "CE_ChgOI", "CE_Volume", "CE_IV", "CE_LTP", "CE_Chng",
    "CE_BidQty", "CE_Bid", "CE_Ask", "CE_AskQty",
    "Strike",
    "PE_BidQty", "PE_Bid", "PE_Ask", "PE_AskQty", "PE_Chng",
    "PE_LTP", "PE_IV", "PE_Volume", "PE_ChgOI", "PE_OI",
]
FULL_COL_HEADERS = [
    "Symbol", "Underlying", "Timestamp",
    "CE OI", "CE Chng OI", "CE Volume", "CE IV", "CE LTP", "CE Chng",
    "CE Bid Qty", "CE Bid", "CE Ask", "CE Ask Qty",
    "STRIKE",
    "PE Bid Qty", "PE Bid", "PE Ask", "PE Ask Qty", "PE Chng",
    "PE LTP", "PE IV", "PE Volume", "PE Chng OI", "PE OI",
]
