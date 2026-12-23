from two_expiry_policy import select_two_expiries
"""
NSE networking layer.

Extracted unchanged (logic-for-logic) from the original monolithic
chain.py's NseClient class and endpoint constants. This module is the
only place that talks to nseindia.com.
"""

import json
import os
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
from models.raw_snapshot import normalize_expiry

from utils.logger import get_logger

log = get_logger()

# --------------------------------------------------------------------------
# Verified NSE endpoints (reverse-engineered from the reference exe)
# --------------------------------------------------------------------------

URL_OC_PAGE = "https://www.nseindia.com/option-chain"
URL_SYMBOLS = "https://www.nseindia.com/api/underlying-information"
URL_CONTRACT_INFO = "https://www.nseindia.com/api/option-chain-contract-info?symbol="
URL_CHAIN_INDEX = "https://www.nseindia.com/api/option-chain-v3?type=Indices&symbol={}&expiry={}"
URL_CHAIN_EQUITY = "https://www.nseindia.com/api/option-chain-v3?type=Equity&symbol={}&expiry={}"

HEADERS = {
    "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
    "accept": "application/json, text/plain, */*",
    "accept-language": "en,gu;q=0.9,hi;q=0.8",
    "accept-encoding": "gzip, deflate",
    "referer": "https://www.nseindia.com/option-chain",
}

# --------------------------------------------------------------------------
# Connection stability policy
# --------------------------------------------------------------------------
# NSE sits behind bot protection: its cookies expire/rotate within minutes and
# a stale or blocked session answers with 401/403 or an HTML page instead of
# JSON. The client therefore refreshes cookies proactively, treats those
# answers as "session expired" (refresh + retry), and retries real network
# faults with backoff, so a single hiccup never surfaces as a lost connection.
COOKIE_MAX_AGE_SECONDS = 240          # refresh before NSE's cookies go stale
REQUEST_MAX_ATTEMPTS = 4
REQUEST_RETRY_DELAYS = (0.5, 1.0, 2.0)  # seconds between attempts
REQUEST_TIMEOUT = (5, 10)             # (connect, read) seconds
_RETRYABLE_STATUS = (408, 429)


class _StaleSession(Exception):
    """401/403 or a non-JSON body: cookies expired or the session was blocked."""


class _Retryable(Exception):
    """429 / 5xx: server-side hiccup worth retrying."""


class _NoRetry(Exception):
    """A client error retrying cannot fix (e.g. 404); wraps the original."""
    def __init__(self, original):
        super().__init__(str(original)); self.original = original

# Raw JSON from the most recent fetch is dumped here every time (overwritten
# each fetch) -- useful for diagnosing NSE field-name drift. Same behavior
# as the original app.
from app_paths import app_dir as _app_dir
LAST_RAW_RESPONSE_PATH = os.path.join(str(_app_dir()), "last_raw_response.json")

# --------------------------------------------------------------------------
# Expiry-fetch retry policy (contract-info requests only). Small, bounded
# retry with backoff -- NOT a large-timeout fix. See fetch_expiries().
# --------------------------------------------------------------------------
EXPIRY_MAX_ATTEMPTS = 3
EXPIRY_RETRY_DELAYS = [0.75, 2.0]  # seconds; len == EXPIRY_MAX_ATTEMPTS - 1

# Live acquisition policy: keep only the two nearest available expiries.
# This is symbol-agnostic; NIFTY is only the current ground-test symbol.
NEAREST_EXPIRY_COUNT = 2




def _is_transient_connection_error(exc):
    text=str(exc).lower()
    return any(x in text for x in (
        "10054","connection reset","connection aborted",
        "remote end closed connection","timed out","read timed out"
    ))
class NseClient:
    """Fetches cookies once from the option-chain page, then explicitly
    re-attaches them as a dict on every request. Resets + retries once on 401.
    """

    def __init__(self):
        self.session = requests.Session()
        self.cookies = {}
        self._cookie_lock = threading.RLock()
        self._cookie_time = 0.0
        self._cookie_gen = 0
        self._local = threading.local()
        # Connection diagnostics (requests made, retries, cookie refreshes ...).
        self.stats = {"requests": 0, "retries": 0, "stale_sessions": 0,
                      "cookie_refreshes": 0, "failures": 0}
        # In-memory expiry cache, keyed by symbol exactly as passed in.
        # Lives for the process lifetime (session) and is never persisted
        # to disk/DB. Only ever populated with validated, non-empty
        # expiry lists -- see fetch_expiries().
        self._expiry_cache = {}
        self._expiry_cache_lock = threading.RLock()
        self.startup_online = True
        self.startup_error = None
        try:
            self._refresh_cookies()
        except Exception as exc:
            # Construction must remain safe when NSE/DNS is unavailable.
            # Individual requests will still raise their concrete network
            # exception; the UI owns retry/offline presentation.
            self.startup_online = False
            self.startup_error = str(exc)
            log.warning("[net] NSE unavailable during client initialization: %s", exc)

    def _refresh_cookies(self, seen_generation=None):
        """(Re)acquire NSE cookies. Thread-safe. When ``seen_generation`` is
        given and another thread already refreshed since, this is a no-op, so
        a burst of concurrent failures causes one refresh, not many."""
        with self._cookie_lock:
            if seen_generation is not None and seen_generation != self._cookie_gen:
                return
            log.debug("[net] refreshing cookies from %s", URL_OC_PAGE)
            try:
                self.session.close()
            except Exception:
                pass
            self.session = requests.Session()
            resp = self.session.get(URL_OC_PAGE, headers=HEADERS, timeout=REQUEST_TIMEOUT)
            jar = requests.utils.dict_from_cookiejar(self.session.cookies)
            self.cookies = jar or dict(resp.cookies)
            self._cookie_time = time.time()
            self._cookie_gen += 1
            self.stats["cookie_refreshes"] += 1

    def _ensure_fresh_cookies(self):
        if not self.cookies or (time.time() - self._cookie_time) > COOKIE_MAX_AGE_SECONDS:
            self._refresh_cookies(self._cookie_gen)

    def _thread_session(self):
        """One requests.Session per thread (Session is not guaranteed thread
        safe), rebuilt whenever the shared cookies were refreshed."""
        gen = self._cookie_gen
        sess = getattr(self._local, "session", None)
        if sess is None or getattr(self._local, "gen", None) != gen:
            if sess is not None:
                try:
                    sess.close()
                except Exception:
                    pass
            sess = requests.Session()
            sess.cookies.update(self.cookies)
            self._local.session, self._local.gen = sess, gen
        return sess

    def _request_json(self, url: str) -> dict:
        """GET ``url`` as JSON, surviving the usual NSE failure modes:
        expired cookies (401/403/HTML), throttling (429/5xx) and network
        faults (reset, timeout, DNS, TLS). Only raises after
        REQUEST_MAX_ATTEMPTS genuinely failed attempts."""
        last = None
        for attempt in range(REQUEST_MAX_ATTEMPTS):
            gen = self._cookie_gen
            try:
                self._ensure_fresh_cookies()
                gen = self._cookie_gen
                self.stats["requests"] += 1
                resp = self._thread_session().get(url, headers=HEADERS, timeout=REQUEST_TIMEOUT)
                code = resp.status_code
                if code in (401, 403):
                    raise _StaleSession(f"HTTP {code}")
                if code in _RETRYABLE_STATUS or code >= 500:
                    raise _Retryable(f"HTTP {code}")
                if 400 <= code < 500:
                    try:
                        resp.raise_for_status()
                    except requests.exceptions.HTTPError as exc:
                        raise _NoRetry(exc)
                try:
                    return resp.json()
                except ValueError:
                    raise _StaleSession("non-JSON response (session expired or blocked)")
            except _NoRetry as exc:
                raise exc.original
            except _StaleSession as exc:
                last = exc
                self.stats["stale_sessions"] += 1
                log.warning("[net] %s -- refreshing NSE session (attempt %s/%s)",
                            exc, attempt + 1, REQUEST_MAX_ATTEMPTS)
                try:
                    self._refresh_cookies(gen)
                except Exception as refresh_exc:
                    last = refresh_exc
            except (_Retryable, requests.exceptions.RequestException) as exc:
                last = exc
                self.stats["retries"] += 1
                log.warning("[net] transient failure (%s) -- attempt %s/%s", exc,
                            attempt + 1, REQUEST_MAX_ATTEMPTS)
            if attempt < REQUEST_MAX_ATTEMPTS - 1:
                time.sleep(REQUEST_RETRY_DELAYS[min(attempt, len(REQUEST_RETRY_DELAYS) - 1)])
        self.stats["failures"] += 1
        if isinstance(last, (_StaleSession, _Retryable)):
            raise requests.exceptions.ConnectionError(str(last))
        raise last

    def get_json(self, url: str) -> dict:
        log.debug("[net] GET %s", url)
        return self._request_json(url)

    def _worker_json(self, url: str) -> dict:
        """Concurrent-acquisition fetch: same hardened path as get_json (own
        per-thread session, shared self-healing cookies)."""
        return self._request_json(url)

    @staticmethod
    def _validate_response_expiry(raw: dict, requested_expiry: str) -> None:
        """Fail closed if NSE payload rows are not bound to the requested expiry.

        The provider's ``records.expiryDates`` is an availability list and is
        intentionally NOT used for this check. The authoritative binding is
        each option-chain row's ``expiryDate`` (or ``expiry``). A response with
        rows for a different/mixed expiry must never be stored under the
        requested contract header; doing so creates exactly the cross-expiry
        payload conflicts the raw identity layer is designed to detect.
        """
        expected = normalize_expiry(requested_expiry)
        records = (raw or {}).get("records") or {}
        data = records.get("data") or []
        observed = set()
        for item in data:
            if not isinstance(item, dict):
                continue
            value = item.get("expiryDate", item.get("expiry"))
            if value not in (None, ""):
                observed.add(normalize_expiry(value))
        if observed and observed != {expected}:
            raise ValueError(
                f"EXPIRY_BINDING_MISMATCH: requested {expected}, "
                f"payload rows contain {sorted(observed)}"
            )

    def fetch_chains_concurrent(self, requests_spec, max_workers=10):
        """Fetch multiple option chains concurrently.

        `requests_spec` is an iterable of dicts with symbol, expiry and
        equity. Returns results in the input order; each result contains
        symbol/expiry/equity, raw or error, received_timestamp and cycle_id.
        No parsing or database work happens here.
        """
        specs = list(requests_spec)
        if not specs:
            return []
        cycle_id = time.strftime("%Y%m%dT%H%M%S") + f"-{time.time_ns() % 1000000:06d}"
        workers = max(1, min(int(max_workers or 1), len(specs)))
        results = [None] * len(specs)

        def one(idx, spec):
            symbol = str(spec["symbol"]).strip().upper()
            expiry = str(spec["expiry"]).strip()
            equity = bool(spec.get("equity", False))
            url = (URL_CHAIN_EQUITY if equity else URL_CHAIN_INDEX).format(symbol, expiry)
            started = time.perf_counter()
            received = time.strftime("%Y-%m-%d %H:%M:%S")
            try:
                raw = self._worker_json(url)
                self._validate_response_expiry(raw, expiry)
                return {"index": idx, "symbol": symbol, "expiry": expiry,
                        "equity": equity, "raw": raw, "error": None,
                        "received_timestamp": received,
                        "network_ms": (time.perf_counter()-started)*1000,
                        "cycle_id": cycle_id}
            except Exception as exc:
                return {"index": idx, "symbol": symbol, "expiry": expiry,
                        "equity": equity, "raw": None, "error": str(exc),
                        "received_timestamp": received,
                        "network_ms": (time.perf_counter()-started)*1000,
                        "cycle_id": cycle_id}

        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="nse-fetch") as pool:
            futures = [pool.submit(one, i, spec) for i, spec in enumerate(specs)]
            for fut in as_completed(futures):
                result = fut.result()
                results[result["index"]] = result
        return results

    def fetch_all_available_expiry_chains_concurrent(self, symbols, modes=None, max_workers=10):
        """Fetch every expiry currently exposed by the provider for each symbol.

        No nearest/weekly/monthly assumption is made here. The provider's
        validated expiry list is the source of truth. Each (symbol, expiry)
        response remains a separate raw observation.
        """
        syms = list(dict.fromkeys(str(s).strip().upper()
                                  for s in symbols if str(s).strip()))
        if not syms:
            return []

        mode_map = modes or {}
        expiry_map = self.fetch_expiries_concurrent(
            syms, max_workers=max_workers
        )

        specs = []
        for symbol in syms:
            info = expiry_map.get(symbol, {})
            selected_expiries = self.select_nearest_expiries(info.get("expiries") or [])
            for expiry in selected_expiries:
                specs.append({
                    "symbol": symbol,
                    "expiry": expiry,
                    "equity": mode_map.get(symbol, "Index") == "Stock",
                    "mode": mode_map.get(symbol, "Index"),
                })

        if not specs:
            return []

        return self.fetch_chains_concurrent(
            specs, max_workers=max_workers
        )

    def fetch_expiries_concurrent(self, symbols, max_workers=10):
        """Resolve expiry lists concurrently, using the session cache first."""
        syms = list(dict.fromkeys(str(s).strip().upper() for s in symbols if str(s).strip()))
        if not syms:
            return {}
        out = {}
        missing = []
        with self._expiry_cache_lock:
            for symbol in syms:
                cached = self._expiry_cache.get(symbol)
                if cached:
                    out[symbol] = {"expiries": list(cached), "error": None, "cached": True}
                else:
                    missing.append(symbol)
        workers = max(1, min(int(max_workers or 1), len(missing))) if missing else 1
        def one(symbol):
            url = URL_CONTRACT_INFO + symbol
            try:
                data = self._worker_json(url)
                return symbol, self._extract_expiry_dates(data), None
            except Exception as exc:
                return symbol, [], str(exc)
        if missing:
            with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="nse-expiry") as pool:
                futures = [pool.submit(one, s) for s in missing]
                for fut in as_completed(futures):
                    symbol, expiries, error = fut.result()
                    if expiries:
                        with self._expiry_cache_lock:
                            self._expiry_cache[symbol] = list(expiries)
                    out[symbol] = {"expiries": expiries, "error": error, "cached": False}
        return out

    def fetch_symbols(self):
        data = self.get_json(URL_SYMBOLS)
        indices = [item["symbol"] for item in data["data"]["IndexList"]]
        stocks = [item["symbol"] for item in data["data"]["UnderlyingList"]]
        return indices, stocks

    def clear_expiry_cache(self):
        """Optional manual invalidation. Not wired to any UI control --
        the cache normally just lives for the whole app session and is
        cleared naturally when the process exits."""
        count = len(self._expiry_cache)
        self._expiry_cache.clear()
        log.info("[EXPIRY CACHE] cleared (%s symbol(s) dropped)", count)

    def fetch_expiries(self, symbol: str) -> list:
        """Session-cached expiry lookup for one symbol.

        Cache hit -> return immediately, zero NSE requests (this is what
        stops ANALYSE ALL from re-hitting option-chain-contract-info for
        every symbol on every lap).

        Cache miss -> fetch once from NSE, with a small bounded retry on
        transient network errors. Only a successfully validated,
        non-empty expiry list is cached; timeouts, connection errors,
        HTTP errors, and empty/malformed responses are never cached, so a
        temporary NSE hiccup can't turn into a permanent failure for the
        rest of the session.
        """
        cached = self._expiry_cache.get(symbol)
        if cached is not None:
            log.debug("[EXPIRY CACHE] %s -> cache hit", symbol)
            return cached

        log.debug("[EXPIRY CACHE] %s -> cache miss, requesting NSE", symbol)
        expiries = self._fetch_expiries_from_nse(symbol)

        if expiries:
            self._expiry_cache[symbol] = expiries
            log.debug("[EXPIRY CACHE] %s -> cached %s expiry date(s)", symbol, len(expiries))
        else:
            # Valid response, but genuinely no expiries for this symbol
            # (e.g. not eligible for options) -- this is NOT a network
            # failure, so don't log/treat it like one, and don't cache it
            # (a later NSE correction should be picked up, not masked).
            log.info("[EXPIRY] %s -> NSE returned no expiry dates", symbol)
        return expiries

    def _fetch_expiries_from_nse(self, symbol: str) -> list:
        """Bounded retry with backoff around a single contract-info
        request. Retries only on transient network failures (timeout /
        connection / other request-level errors); a malformed response is
        not retried since retrying won't fix bad data. Never raises more
        than EXPIRY_MAX_ATTEMPTS worth of NSE requests for one call.
        """
        url = URL_CONTRACT_INFO + symbol
        last_exc = None

        for attempt in range(1, EXPIRY_MAX_ATTEMPTS + 1):
            kind = None
            try:
                data = self.get_json(url)
            except requests.exceptions.Timeout as e:
                last_exc, kind = e, "timeout"
            except requests.exceptions.ConnectionError as e:
                last_exc, kind = e, "connection error"
            except requests.exceptions.HTTPError as e:
                last_exc, kind = e, "HTTP error"
            except requests.exceptions.RequestException as e:
                last_exc, kind = e, "request error"
            else:
                # A response came back -- validate its shape before
                # treating this as a success. A malformed/unexpected
                # response is a data problem, not a network timeout, so
                # it fails immediately rather than burning retries.
                try:
                    return self._extract_expiry_dates(data)
                except (KeyError, TypeError) as e:
                    log.error("[EXPIRY] %s -> invalid/malformed response (%r); not retrying", symbol, e)
                    raise

            if attempt < EXPIRY_MAX_ATTEMPTS:
                delay = EXPIRY_RETRY_DELAYS[attempt - 1]
                log.warning("[EXPIRY] %s -> %s on attempt %s/%s, retrying in %ss",
                            symbol, kind, attempt, EXPIRY_MAX_ATTEMPTS, delay)
                time.sleep(delay)
            else:
                log.error("[EXPIRY] %s -> NSE request failed after retry (%s)", symbol, kind)

        raise last_exc
    @staticmethod
    def select_nearest_expiries(expiries, count=2):
        """Return exactly the nearest and next expiries for this app session."""
        return select_two_expiries(expiries)


    @staticmethod
    def _extract_expiry_dates(data: dict) -> list:
        # Same extraction logic as the original implementation --
        # unchanged, just factored out so it can be validated/retried.
        if "expiryDates" in data:
            return data["expiryDates"]
        return data["records"]["expiryDates"]

    def fetch_chain(self, symbol: str, expiry: str, equity: bool) -> dict:
        url = (URL_CHAIN_EQUITY if equity else URL_CHAIN_INDEX).format(symbol, expiry)
        raw = self.get_json(url)
        self._validate_response_expiry(raw, expiry)
        try:
            with open(LAST_RAW_RESPONSE_PATH, "w", encoding="utf-8") as f:
                json.dump(raw, f, indent=2)
        except Exception as e:
            log.warning("[warn] could not write %s: %s", LAST_RAW_RESPONSE_PATH, e)
        return raw
