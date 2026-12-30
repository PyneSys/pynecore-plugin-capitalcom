"""Synchronous + async REST core for the Capital.com plugin.

Carries authentication state (``security_token``, ``cst_token``,
``session_data``), the request dispatcher (``__call__`` runs the actual
HTTP request, ``_call`` offloads it to a worker thread for async
callers), the session creator (``create_session``), the startup auth
probe (``get_balance``), the cached preferences fetch
(``get_preferences``), the account-mode probe
(``_detect_account_mode``), the unauthenticated venue clock read
(``fetch_venue_time``), and the exception mapper that classifies
Capital.com error codes into the broker taxonomy.

State touched: ``security_token``, ``cst_token``, ``session_data``,
``_account_id``, ``_account_preferences``, ``_hedging_enabled``.
"""
import asyncio
import hashlib
import os
import threading
from abc import ABC
from contextlib import contextmanager
from http.cookiejar import CookieJar, DefaultCookiePolicy
from pathlib import Path
from typing import Iterator
from time import monotonic, sleep, time as epoch_time

import httpx

from pynecore.core.broker.exceptions import (
    AuthenticationError,
    BrokerError,
    ExchangeConnectionError,
    ExchangeOrderRejectedError,
    ExchangeRateLimitError,
    InsufficientMarginError,
)
from pynecore.core.broker.clock_guard import CLOCK_SAMPLE_TIMEOUT_S
from pynecore.core.broker.models import VenueTime
from pynecore.lib.log import broker_info

from ._base import _CapitalComBase
from .exceptions import (
    CapitalComApiError,
    CapitalComError,
    CapitalComTransportError,
    ForeignDealBlocksWriteError,
    HistoricalPricesNotFoundError,
    InvalidStopMaxValueError,
    InvalidStopMinValueError,
    InvalidTakeProfitMaxValueError,
    InvalidTakeProfitMinValueError,
    OrderNotFoundError,
    PositionSnapshotUnavailableError,
)
from .helpers import (
    ENDPOINT_PREFIX,
    _AUTH_ERROR_CODES,
    _INVALID_LEVERAGE_CODE,
    _INVALID_STOP_MAX_PREFIX,
    _INVALID_STOP_MIN_PREFIX,
    _INVALID_TP_MAX_PREFIX,
    _INVALID_TP_MIN_PREFIX,
    _is_session_error,
    _NOT_FOUND_DEAL_ID_CODE,
    _NOT_FOUND_DEAL_REF_CODE,
    _extract_error_code,
    _extract_jwt_expiry,
    _extract_numeric_value,
    _wire_id,
    encrypt_password,
    rest_url,
)

# Capital.com session tokens expire ~1h after creation despite the
# documented 10-min "inactivity" TTL — the cap is undocumented but
# observed in practice. We refresh proactively before the cap so the
# trading loop never sees ``error.invalid.session.token``.
_SESSION_REFRESH_FALLBACK_S = 50 * 60
_SESSION_REFRESH_SAFETY_S = 5 * 60
# Hard ceiling on one engine-visible GET read. The sync REST helper can
# chain several 50s-per-phase HTTP calls inside a single read (proactive
# session refresh, re-login retries), and the sync engine serializes
# reads behind the in-flight one: a read that outlives the engine's
# read-stuck grace keeps every exposure-opening dispatch deferred even
# after connectivity returns (measured live: capitalcom cycle 76 — a WS
# keepalive stall left one positions GET in flight for 75s while the
# feed itself recovered after 45s). Reads are idempotent, so abandoning
# the wait and letting the engine park-and-retry is always safe. Must
# stay well below the engine's 30s execute timeout.
_READ_DEADLINE_S = 20.0
# Capital.com permits one ``GET /session/encryptionKey`` and one
# ``POST /session`` per second per API key, counted apart (measured on the demo
# host 2026-12-30: a second key request 0.81 s after the first is refused with
# ``error.too-many.requests``, 1.06 s after it is served; the POST that follows
# its key request at once is served). Broker and provider instances start
# concurrently in one process, and separate processes log in with the same key
# back to back (a bot restart, a history download, a reconcile check), so both
# requests of every process on the host take a start slot from a slot file of
# their own per key. The interval is a little above the venue's second, because
# the slots space the sends and the venue counts the arrivals. A refused login
# is still repeated a bounded number of times: one from another host may have
# consumed the venue slot.
_SESSION_CREATE_MIN_INTERVAL_S = 1.1
_SESSION_CREATE_RETRY_COUNT = 2
_SESSION_CREATE_GUARD = threading.Lock()
_SESSION_CREATE_LOCKS: dict[bytes, threading.Lock] = {}
_ACCOUNT_WRITE_GUARD = threading.Lock()
_ACCOUNT_WRITE_LOCKS: dict[bytes, threading.Lock] = {}
# One pooled HTTP client carries every REST call of the process. The
# module-level ``httpx.get`` / ``httpx.post`` build a throwaway client per
# call: a fresh TCP + TLS handshake and a fresh DNS lookup (A + AAAA) for
# every request, several lookups a second at the REST polling cadence of a
# live run (measured on the live lab: ~1M resolver queries for the demo host
# in a day). Kept-alive connections outlast the poll gaps. httpx documents the
# client as safe to share between threads; it stores no cookies, as the
# per-call clients never carried one from a request to the next.
_HTTP_CLIENT = httpx.Client(
    cookies=CookieJar(policy=DefaultCookiePolicy(allowed_domains=[])),
    limits=httpx.Limits(
        max_connections=100, max_keepalive_connections=20, keepalive_expiry=30.0,
    ),
)


# Capital.com allows 10 REST requests per second per user and answers the
# excess with ``error.too-many.requests``. Serial request loops (a reconcile
# round, the activity poll, a recovery scan) run as fast as the round trip
# allows: a kept-alive request takes ~65 ms against ~160 ms with a fresh
# handshake (measured from the live lab), so one loop alone reaches ~15
# req/s. Every request of every process logged in as the same user takes a
# start slot from one shared slot file, spaced so the user stays at 8 req/s
# whatever the number of processes and threads. The slot file holds the next
# free start time on the system-wide monotonic clock; a value further ahead
# than any real queue can reach comes from before a reboot and is dropped.
_REQUEST_MIN_SPACING_S = 0.125
_REQUEST_SLOT_STALE_S = 60.0
_REQUEST_SLOT_WIDTH = 32
_REQUEST_PACE_GUARD = threading.Lock()
_REQUEST_PACE_SLOTS: dict[str, tuple[threading.Lock, int]] = {}


def _request_pace_key(user_email: str, api_key: str) -> bytes:
    """The venue's rate-limit identity: the login user, or the API key without one."""
    identity = f"user:{user_email.strip().lower()}" if user_email.strip() else f"key:{api_key}"
    return hashlib.sha256(identity.encode('utf-8')).digest()


def _pace_slot(name: str) -> tuple[threading.Lock, int]:
    """The thread lock and slot-file descriptor shared by every caller of one slot."""
    with _REQUEST_PACE_GUARD:
        slot = _REQUEST_PACE_SLOTS.get(name)
        if slot is None:
            path = Path.home() / '.pynecore' / 'locks' / f"{name}.slot"
            path.parent.mkdir(parents=True, exist_ok=True)
            slot = (threading.Lock(), os.open(path, os.O_RDWR | os.O_CREAT, 0o600))
            _REQUEST_PACE_SLOTS[name] = slot
        return slot


def _take_slot(name: str, spacing: float) -> None:
    """Wait for the next start slot of ``name`` across all processes on the host.

    The slot is reserved under the lock and waited for outside it, so
    concurrent callers queue up one spacing apart instead of holding the
    lock through the wait.
    """
    import fcntl

    thread_lock, descriptor = _pace_slot(name)
    with thread_lock:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        try:
            now = monotonic()
            try:
                reserved = float(os.pread(descriptor, _REQUEST_SLOT_WIDTH, 0))
            except ValueError:
                reserved = now
            if reserved - now > _REQUEST_SLOT_STALE_S:
                reserved = now
            start = max(now, reserved)
            os.pwrite(
                descriptor,
                repr(start + spacing).encode('ascii').ljust(_REQUEST_SLOT_WIDTH),
                0,
            )
        finally:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
    if start > now:
        sleep(start - now)


def _pace_request(pace_key: bytes) -> None:
    """Wait for this user's next request slot across all processes on the host."""
    _take_slot(f"capitalcom-requests-{pace_key.hex()}", _REQUEST_MIN_SPACING_S)


def _pace_encryption_key(key_fingerprint: bytes) -> None:
    """Wait for this API key's next ``GET /session/encryptionKey`` slot across all processes."""
    _take_slot(
        f"capitalcom-encryption-keys-{key_fingerprint.hex()}", _SESSION_CREATE_MIN_INTERVAL_S,
    )


def _pace_session_create(key_fingerprint: bytes) -> None:
    """Wait for this API key's next ``POST /session`` slot across all processes."""
    _take_slot(f"capitalcom-sessions-{key_fingerprint.hex()}", _SESSION_CREATE_MIN_INTERVAL_S)


@contextmanager
def _exclusive_account_file_lock(path: Path) -> Iterator[None]:
    """Hold one process-shared account write lock on POSIX."""
    import fcntl

    descriptor = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(descriptor, fcntl.LOCK_UN)
        os.close(descriptor)
# Bootstrap requests — must NOT trigger a proactive refresh (would
# recurse into ``create_session`` itself), MUST go out without auth
# headers, and MUST NOT trigger reactive retry on
# ``error.invalid.session.token``. Keyed on (endpoint, method) so an
# authenticated ``PUT session`` (account switch) is NOT mistaken for
# the unauthenticated bootstrap login — only the encryption-key GET
# and the login POST form the bootstrap pair.
_SESSION_BOOTSTRAP_REQUESTS = frozenset({
    ('session/encryptionKey', 'get'),
    ('session', 'post'),
})

def _body_excerpt(text: str, limit: int = 160) -> str:
    """Whitespace-collapsed head of a response body for an error message."""
    collapsed = ' '.join(text.split())
    return collapsed if len(collapsed) <= limit else collapsed[:limit] + '...'


class _RestSessionMixin(_CapitalComBase, ABC):
    """REST/auth surface: dispatcher, session, balance probe, exception mapper."""

    # --- REST core ----------------------------------------------------------

    def __call__(self, endpoint: str, *, data: dict | None = None,
                 method: str = 'post', _level: int = 0) -> dict:
        """Call a General REST API endpoint (synchronous).

        The broker side wraps every call in :meth:`_call` which offloads
        this method to a worker thread via :func:`asyncio.to_thread`.
        """
        method_lc = method.lower()
        is_bootstrap = (endpoint, method_lc) in _SESSION_BOOTSTRAP_REQUESTS
        # Proactive session refresh: Capital.com tokens have an
        # undocumented hard cap (~1h). Refresh ahead of the deadline so
        # ``watch_orders`` never observes ``error.invalid.session.token``.
        # Skipped during the bootstrap calls themselves to avoid
        # re-entering ``create_session`` from ``__call__``.
        if (_level == 0
                and not is_bootstrap
                and self._capital_config.user_email and self._capital_config.api_password):
            self._refresh_session_if_stale()

        # Snapshot the tokens used for THIS request. Two purposes:
        #   1. Bootstrap endpoints (``session/encryptionKey``/``session``)
        #      must go out without auth headers — sending stale CST/
        #      X-SECURITY-TOKEN there can itself trigger
        #      ``error.invalid.session.token``. We skip auth here rather
        #      than wiping the class state, so a concurrent WebSocket
        #      ``_send`` does not see ``None`` mid-refresh.
        #   2. The post-response rotation handler compares against this
        #      snapshot, not the current attribute, so a slow response
        #      that returns AFTER another worker has refreshed the
        #      session does not roll the freshly-issued tokens back to
        #      the stale pair the server echoed.
        # Atomic snapshot: tokens AND generation must be read together
        # under the session lock — otherwise a ``create_session`` that
        # completes between the token reads and the generation read
        # would tag THIS request (already pointed at the OLD session
        # through its token snapshot) with the NEW generation, and the
        # rotation handler would later accept the response's old-session
        # rotation header as current. Holding the lock here also blocks
        # against an in-progress refresh: the snapshot is consistent in
        # both cases (pre-refresh: old tokens + old gen; post-refresh:
        # new tokens + new gen). The lock is only held across attribute
        # reads, so HTTP I/O is unaffected.
        with self._session_lock:
            req_security_token = self.security_token
            req_cst_token = self.cst_token
            req_generation = self._session_generation

        headers = {'X-CAP-API-KEY': self._capital_config.api_key}
        if not is_bootstrap:
            if req_security_token:
                headers['X-SECURITY-TOKEN'] = req_security_token
            if req_cst_token:
                headers['CST'] = req_cst_token

        params: dict[str, dict | float | None] = dict(headers=headers, timeout=50.0)
        if method_lc == 'get':
            params['params'] = data
        elif method_lc in ('post', 'put'):
            params['json'] = data

        url = rest_url(self._capital_config.demo, self._capital_config.rest_url)
        url += ENDPOINT_PREFIX + endpoint

        _pace_request(_request_pace_key(
            self._capital_config.user_email, self._capital_config.api_key,
        ))

        # Quarantine chokepoint: every non-GET request except the login
        # mutates orders or positions, and every REST path (engine
        # dispatch, background monitors, the serialized partial close and
        # the re-login retry) reaches the venue through here. Checked
        # immediately before the send, after the session refresh, so a
        # quarantine latched while this worker waited on a re-login still
        # stops the write.
        if method_lc != 'get' and not is_bootstrap:
            self.ensure_venue_writes_allowed(f"{method_lc.upper()} {endpoint}")
        res: httpx.Response = getattr(_HTTP_CLIENT, method_lc)(url, **params)
        # A 5xx or a non-JSON body never carries an API verdict: the venue's
        # gateway answered for a backend that did not (measured live: nginx
        # ``504 Gateway Time-out`` HTML on GET /positions during a venue
        # outage — surfaced as a raw provider error, it escaped the sync
        # engine's connection-error handling and killed the run; the same
        # page on the OHLCV download aborted the next start instead of
        # waiting for the venue to come back).
        if res.status_code >= 500:
            raise CapitalComTransportError(
                f"Capital.com gateway error HTTP {res.status_code} on "
                f"{endpoint}: {_body_excerpt(res.text)}"
            )
        try:
            dict_res = res.json()
        except ValueError:
            # ``JSONDecodeError`` for a body that is not JSON, and
            # ``UnicodeDecodeError`` for one that is not valid UTF-8.
            raise CapitalComTransportError(
                f"Capital.com returned a non-JSON body (HTTP {res.status_code}) "
                f"on {endpoint}: {_body_excerpt(res.text)}"
            )
        if not isinstance(dict_res, dict):
            # JSON whose root is not an object carries no API verdict either.
            raise CapitalComTransportError(
                f"Capital.com REST response root schema changed (HTTP {res.status_code}) "
                f"on {endpoint}: {_body_excerpt(res.text)}"
            )

        if res.is_error:
            error_code = dict_res.get('errorCode')
            if error_code == 'error.prices.not-found':
                raise HistoricalPricesNotFoundError(
                    'Capital.com historical price range is empty'
                )
            # Bootstrap endpoints must NOT trigger a re-login retry —
            # ``create_session`` calls them with the default ``_level=0``,
            # so a session-token error there would recurse into another
            # ``create_session`` until ``RecursionError``. Surface the
            # error directly; bootstrap requests already go out without
            # stale auth headers (see snapshot above), so a real auth
            # failure here is terminal and needs operator attention.
            if isinstance(error_code, str) and _is_session_error(error_code) \
                    and not is_bootstrap \
                    and self._capital_config.user_email and self._capital_config.api_password and _level < 3:
                # Coordinate re-creation without holding ``_session_lock``
                # across bootstrap I/O. Workers that lose the race observe the
                # advanced generation and skip a redundant login.
                self._create_session_coordinated(
                    expected_generation=req_generation,
                )
                return self(endpoint=endpoint, data=data, method=method, _level=_level + 1)
            raise CapitalComApiError(
                f"API error occured: {error_code or 'unknown-error'}",
                error_code=error_code or 'unknown-error',
            )

        # Apply rotation under the session lock so a concurrent refresh
        # cannot interleave with this update. If a fresh session was
        # installed since we snapshotted (generation advanced), the
        # rotation header on our response belongs to the OLD session —
        # discarding it keeps the freshly-issued tokens intact. Bootstrap
        # responses are exempt: they ARE the new session being installed,
        # so they always apply and bump the generation. Concurrent
        # *non-bootstrap* responses with the same generation are allowed
        # to apply (last-writer-wins) — the snapshot tokens are NOT
        # compared because two normal requests both rotating from the
        # same starting tokens are equally valid signals to update.
        new_security = res.headers.get('X-SECURITY-TOKEN', req_security_token)
        new_cst = res.headers.get('CST', req_cst_token)
        if new_security == req_security_token and new_cst == req_cst_token:
            return dict_res
        with self._session_lock:
            if not is_bootstrap and self._session_generation != req_generation:
                return dict_res
            now = epoch_time()
            if new_security != req_security_token:
                self.security_token = new_security
                self._security_token_deadline = self._token_deadline(
                    new_security, now,
                )
            if new_cst != req_cst_token:
                self.cst_token = new_cst
                self._cst_token_deadline = self._token_deadline(
                    new_cst, now,
                )
            self._session_token_expiry_ts = self._compute_token_expiry()
            if is_bootstrap:
                self._session_generation += 1

        return dict_res

    @staticmethod
    def _token_deadline(tok: str | None, now: float) -> float:
        """Per-token expiry: JWT ``exp`` if present, else ``now + fallback``.

        Returns ``0.0`` for an empty token so :meth:`_compute_token_expiry`
        can ignore it. Called at issue time so opaque tokens get their
        hard cap anchored to the actual issue moment, not a later recompute.
        """
        if not tok:
            return 0.0
        exp = _extract_jwt_expiry(tok)
        return exp if exp is not None else now + _SESSION_REFRESH_FALLBACK_S

    def _compute_token_expiry(self) -> float:
        """Return the earliest deadline across the two session tokens.

        Reads the per-token deadlines maintained by :meth:`__call__`; the
        session is only as fresh as the earlier-expiring half. Falls back
        to ``epoch_time() + _SESSION_REFRESH_FALLBACK_S`` only when no
        deadline has been registered yet (e.g. tests bypassing the
        rotation handler).
        """
        deadlines = [
            d for d in (self._security_token_deadline, self._cst_token_deadline)
            if d > 0.0
        ]
        if deadlines:
            return min(deadlines)
        return epoch_time() + _SESSION_REFRESH_FALLBACK_S

    def _refresh_session_if_stale(self) -> None:
        """Re-create the session when the current one is within the safety window.

        The fast state snapshot avoids coordinator traffic for fresh sessions.
        The coordinated path repeats the check after any active login finishes,
        without holding the session lock while it waits or performs network I/O.
        """
        with self._session_lock:
            expiry = self._session_token_expiry_ts
        if expiry == 0.0 or epoch_time() < expiry - _SESSION_REFRESH_SAFETY_S:
            return
        self._create_session_coordinated(stale_only=True)

    def create_session(self) -> None:
        """Create a session with the Capital.com API (login).

        Concurrent direct and refresh callers coalesce around one active login.
        If that owner fails, the next queued caller takes ownership and retries.

        Leaves the existing CST / X-SECURITY-TOKEN attributes intact.
        :meth:`__call__` skips auth headers on the bootstrap endpoints,
        so they never see stale CST/X-SECURITY-TOKEN values, and a
        concurrent WebSocket ``_send`` keeps observing valid tokens
        until the response of the ``session`` POST is applied through
        the rotation handler (which atomically swaps both halves).

        Latches the plugin-qualified ``_account_id`` from the session
        response. Session creation is the earliest authenticated call —
        it runs on the provider (OHLCV download) path too, well before
        the broker's ``get_balance`` startup probe. Deferring the latch
        to ``get_balance`` alone left ``account_id`` at the ``"default"``
        sentinel when the run-identity contract validation ran between
        provider authentication and broker startup, aborting the run.
        """
        self._create_session_coordinated()

    def _create_session_coordinated(
            self,
            *,
            expected_generation: int | None = None,
            stale_only: bool = False,
    ) -> None:
        """Run one login owner and coalesce concurrent callers around it."""
        with self._session_refresh_condition:
            observed_completion = self._session_login_completion
            while self._session_login_active:
                self._session_refresh_condition.wait()
            if self._session_login_completion != observed_completion:
                return
            with self._session_lock:
                if (
                    expected_generation is not None
                    and self._session_generation != expected_generation
                ):
                    return
                expiry = self._session_token_expiry_ts
            if (
                stale_only
                and (
                    expiry == 0.0
                    or epoch_time() < expiry - _SESSION_REFRESH_SAFETY_S
                )
            ):
                return
            self._session_login_active = True

        try:
            self._perform_session_login()
        except BaseException:
            with self._session_refresh_condition:
                self._session_login_active = False
                self._session_refresh_condition.notify_all()
            raise
        with self._session_refresh_condition:
            self._session_login_completion += 1
            self._session_login_active = False
            self._session_refresh_condition.notify_all()

    def _perform_session_login(self) -> None:
        """Authenticate and install one complete Capital.com session."""
        key_fingerprint = hashlib.sha256(
            self._capital_config.api_key.encode('utf-8')
        ).digest()
        with _SESSION_CREATE_GUARD:
            bootstrap_lock = _SESSION_CREATE_LOCKS.setdefault(
                key_fingerprint, threading.Lock(),
            )

        with bootstrap_lock:
            for attempt in range(_SESSION_CREATE_RETRY_COUNT + 1):
                _pace_encryption_key(key_fingerprint)
                try:
                    res: dict = self('session/encryptionKey', method='get')
                    encryption_key = res['encryptionKey']
                    timestamp = res['timeStamp']
                    password = encrypt_password(
                        self._capital_config.api_password, encryption_key, timestamp,
                    )
                    _pace_session_create(key_fingerprint)
                    session_data = self('session', data=dict(
                        encryptedPassword=True,
                        identifier=self._capital_config.user_email,
                        password=password,
                    ))
                except CapitalComError as exc:
                    if (_extract_error_code(exc) != 'error.too-many.requests'
                            or attempt >= _SESSION_CREATE_RETRY_COUNT):
                        raise
                    continue
                self.session_data = session_data
                break
        current_account_id = (self.session_data or {}).get('currentAccountId')
        if current_account_id:
            mode = 'demo' if self._capital_config.demo else 'live'
            self._account_id = f"capitalcom-{mode}-{current_account_id}"

    def _call_serialized_write(
            self, endpoint: str, *, data: dict | None = None,
            method: str = 'post',
    ) -> dict:
        """Call REST synchronously while the caller owns the account lock."""
        return self(endpoint, data=data, method=method)

    def _account_write_lock(self) -> tuple[threading.Lock, Path]:
        """Return the shared thread lock and cross-process lock path."""
        account_id = self._account_id
        if not account_id or account_id == 'default':
            raise AuthenticationError(
                "Capital.com account identity must be resolved before a position write",
                reason='account_identity_unresolved',
            )
        lock_key = hashlib.sha256(account_id.encode('utf-8')).digest()
        with _ACCOUNT_WRITE_GUARD:
            write_lock = _ACCOUNT_WRITE_LOCKS.setdefault(
                lock_key, threading.Lock(),
            )
        lock_path = Path.home() / '.pynecore' / 'locks' / (
            f"capitalcom-account-{lock_key.hex()}.lock"
        )
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        return write_lock, lock_path

    def _call_with_account_write_lock(
            self, endpoint: str, *, data: dict | None = None,
            method: str = 'post',
    ) -> dict:
        """Serialize one Pyne-controlled position mutation account-wide."""
        write_lock, lock_path = self._account_write_lock()
        with write_lock, _exclusive_account_file_lock(lock_path):
            return self._call_serialized_write(
                endpoint, data=data, method=method,
            )

    def _locked_positions_snapshot(self, what: str) -> dict:
        """The ``GET /positions`` a netting POST needs first; the caller holds the write lock.

        A read that fails on the transport or on the rate limit sends
        nothing: it raises :class:`PositionSnapshotUnavailableError`, a
        refusal the caller turns into a retry, never an ambiguous dispatch.

        :param what: The write the snapshot guards, for the message.
        """
        try:
            return self._call_serialized_write('positions', method='get')
        except Exception as read_error:
            read_fault = (
                read_error
                if isinstance(read_error, (ExchangeConnectionError, ExchangeRateLimitError))
                else self._map_exception(read_error)
            )
            if isinstance(read_fault, (ExchangeConnectionError, ExchangeRateLimitError)):
                raise PositionSnapshotUnavailableError(
                    f"Capital {what} not sent: the pre-flight positions read "
                    f"failed ({read_fault})",
                ) from read_error
            raise

    async def _submit_exclusive_partial_close(
            self, *, coid: str, symbol: str, expected_direction: str,
            target_deal_ids: frozenset[str], body: dict,
            intent_qty: float, lot_step: float,
    ) -> tuple[dict, list[dict]]:
        """Serialize the final positions snapshot and non-targetable reduce POST.

        The lock is keyed only by resolved account identity, so plugin instances
        using different API keys for the same account share one critical section.
        External manual/API writers remain outside this lock; callers therefore
        reconcile the exact target deal after the POST.

        The venue nets the POST FIFO against the oldest deal of the target's
        direction, and a partial close never takes the whole target. It is
        sent only when the target is the one deal of this run on the epic and
        every other deal there is a deal this run did not open of the same
        direction, strictly younger than the target (never reached). A
        foreign deal as old as the target or older raises
        :class:`ForeignDealBlocksWriteError` (the reduction could consume it);
        any other second deal raises a plain refusal. A snapshot read that
        fails raises :class:`PositionSnapshotUnavailableError`: nothing was
        sent.
        """
        write_lock, lock_path = self._account_write_lock()

        def snapshot_and_post() -> tuple[dict, list[dict]]:
            with write_lock, _exclusive_account_file_lock(lock_path):
                snapshot = self._locked_positions_snapshot(f"partial close {coid}")
                rows = [
                    raw for raw in (snapshot.get('positions') or [])
                    if (raw.get('market') or {}).get('epic') == symbol
                ]
                targets = [
                    raw.get('position') or {} for raw in rows
                    if _wire_id((raw.get('position') or {}).get('dealId')) in target_deal_ids
                ]
                blockers = self._exit_blockers(
                    rows, symbol, expected_direction, target_deal_ids,
                )
                if blockers:
                    raise ForeignDealBlocksWriteError(
                        "Capital partial close refused: the reduction POST "
                        "cannot target a dealId and could net deal(s) "
                        f"{[deal['deal_id'] for deal in blockers]} this run "
                        "did not open",
                        reason='foreign_deal_blocks_partial_close',
                        foreign_deals=blockers,
                    )
                younger_foreign = {
                    str(deal['deal_id'])
                    for deal in self._foreign_deals(rows, symbol, direction=expected_direction)
                }
                others = [
                    raw.get('position') or {} for raw in rows
                    if _wire_id((raw.get('position') or {}).get('dealId'))
                    not in target_deal_ids
                ]
                exclusive_target = (
                    len(target_deal_ids) == 1
                    and len(targets) == 1
                    and (targets[0].get('direction') or '').upper() == expected_direction
                    and all(_wire_id(position.get('dealId')) in younger_foreign
                            for position in others)
                )
                if not exclusive_target:
                    raise ExchangeOrderRejectedError(
                        "Capital partial close requires one exclusive owned "
                        "venue position immediately before dispatch because "
                        "the reduction POST cannot target a dealId"
                    )
                target = targets[0]
                target_deal_id = str(target['dealId'])
                target_direction = (target.get('direction') or '').upper()
                live_size = float(target.get('size', 0.0))
                intent_units = round(intent_qty / lot_step) if lot_step > 0 else 0
                live_units = round(live_size / lot_step) if lot_step > 0 else 0
                if intent_units <= 0 or intent_units >= live_units:
                    raise ExchangeOrderRejectedError(
                        "Capital partial close quantity must be positive and "
                        "smaller than the target's current venue quantity "
                        "immediately before dispatch"
                    )
                store_ctx = self.store_ctx
                if store_ctx is not None:
                    existing = store_ctx.get_order(coid)
                    merged_extras = dict((existing.extras or {}) if existing else {})
                    merged_extras.update({
                        'target_deal_id': target_deal_id,
                        'target_direction': target_direction,
                        'pre_target_units': live_units,
                        'intent_units': intent_units,
                    })
                    store_ctx.upsert_order(coid, extras=merged_extras)
                response = self._call_serialized_write(
                    'positions', data=body, method='post',
                )
                return response, rows

        try:
            return await asyncio.to_thread(snapshot_and_post)
        except Exception as exc:
            mapped = self._map_exception(exc)
            if mapped is not None:
                raise mapped from exc
            raise

    async def _submit_netting_safe_entry(
            self, *, coid: str, symbol: str, side: str, body: dict,
    ) -> dict:
        """POST a netting-account market entry only if it cannot net a foreign deal.

        Under the account write lock: a final ``GET /positions``, then the
        POST. An entry nets the oldest deal of the opposite direction FIFO, so
        a deal of that direction this run did not open raises
        :class:`ForeignDealBlocksWriteError` and nothing is sent. Own opposite
        deals do not block: netting them is the strategy's own business.

        :param coid: The entry's client order id (audit only).
        :param symbol: The epic.
        :param side: The entry side (``'buy'`` / ``'sell'``).
        :param body: The ``POST /positions`` body, exactly as sent.
        :raises ForeignDealBlocksWriteError: A foreign deal is on the netted side.
        :raises PositionSnapshotUnavailableError: The snapshot read failed;
            nothing was sent.
        """
        write_lock, lock_path = self._account_write_lock()
        netted_direction = 'SELL' if side == 'buy' else 'BUY'

        def snapshot_and_post() -> dict:
            with write_lock, _exclusive_account_file_lock(lock_path):
                snapshot = self._locked_positions_snapshot(f"entry {coid}")
                foreign = self._foreign_deals(
                    snapshot.get('positions') or [], symbol, direction=netted_direction,
                )
                if foreign:
                    raise ForeignDealBlocksWriteError(
                        f"Capital {side} market entry {coid} refused: it would net "
                        f"deal(s) {[deal['deal_id'] for deal in foreign]} this run "
                        "did not open",
                        reason='foreign_deal_blocks_opposite_entry',
                        foreign_deals=foreign,
                    )
                return self._call_serialized_write('positions', data=body, method='post')

        try:
            return await asyncio.to_thread(snapshot_and_post)
        except Exception as exc:
            mapped = self._map_exception(exc)
            if mapped is not None:
                raise mapped from exc
            raise

    async def _call(self, endpoint: str, *, data: dict | None = None,
                    method: str = 'post') -> dict:
        """Async wrapper around the sync REST helper.

        ``httpx`` exposes a separate async client, but wiring it in would
        duplicate the auth / re-session logic that :meth:`__call__`
        already handles. Offloading to a thread keeps the network call
        off the event loop without that duplication — the REST request
        rate from a single broker is orders of magnitude below what
        :func:`asyncio.to_thread` can sustain.
        """
        try:
            method_lc = method.lower()
            position_write = (
                endpoint == 'positions' and method_lc == 'post'
                or endpoint.startswith('positions/')
                and method_lc in {'put', 'delete'}
            )
            caller = (
                self._call_with_account_write_lock
                if position_write else self
            )
            worker = asyncio.to_thread(
                caller, endpoint, data=data, method=method,
            )
            if method_lc != 'get':
                return await worker
            # Bound the WHOLE read chain (see ``_READ_DEADLINE_S``): the
            # orphaned worker thread finishes on its own — token rotation
            # is lock-protected and a concurrent fresh GET is safe.
            try:
                return await asyncio.wait_for(worker, _READ_DEADLINE_S)
            except TimeoutError:
                raise ExchangeConnectionError(
                    f"Capital.com read '{endpoint}' did not complete "
                    f"within {_READ_DEADLINE_S:.0f}s",
                )
        except Exception as e:
            mapped = self._map_exception(e)
            if mapped is not None:
                raise mapped from e
            raise

    # --- venue clock --------------------------------------------------------

    async def fetch_venue_time(self) -> VenueTime:
        """Read the venue's clock with one ``GET /time`` of the configured REST host.

        The endpoint answers ``{"serverTime": <epoch ms>}`` on the live and the
        demo host without a session, at millisecond resolution (both measured).
        The request goes out on the pooled client but not through
        :meth:`__call__`: it carries no credentials and never refreshes,
        re-creates or rotates the session, so it also works with a skewed local
        clock. It skips the per-user request pacing too: the venue's rate limit
        counts a user's requests and this one carries no user, while a pacing
        wait would fall inside the round trip the core times.

        Called by the core per the
        :meth:`~BrokerPlugin.fetch_venue_time` contract: one request per call,
        no retry.

        :return: The venue time, ``resolution_ms=1``.
        :raises ExchangeConnectionError: On a transport fault or timeout, a
            gateway error (HTTP 5xx) or a throttled request (HTTP 429).
        :raises CapitalComError: On any other answer without a valid time.
        """
        url = (rest_url(self._capital_config.demo, self._capital_config.rest_url)
               + ENDPOINT_PREFIX + 'time')
        try:
            res = await asyncio.to_thread(_HTTP_CLIENT.get, url, timeout=CLOCK_SAMPLE_TIMEOUT_S)
        except httpx.RequestError as exc:
            raise ExchangeConnectionError(f"Capital.com GET /time failed: {exc!r}") from exc
        if res.status_code >= 500 or res.status_code == 429:
            raise ExchangeConnectionError(
                f"Capital.com GET /time answered HTTP {res.status_code}: "
                f"{_body_excerpt(res.text)}"
            )
        try:
            body = res.json()
        except ValueError:
            body = None
        server_ms = body.get('serverTime') if isinstance(body, dict) else None
        if res.is_error or type(server_ms) is not int or server_ms <= 0:
            raise CapitalComError(
                f"Capital.com GET /time gave no valid serverTime (HTTP {res.status_code}): "
                f"{_body_excerpt(res.text)}"
            )
        return VenueTime(server_ms=server_ms, resolution_ms=1)

    # --- balance / preferences --------------------------------------------

    async def get_balance(self) -> dict[str, float]:
        """Return ``{currency: available}`` for the active account.

        The :class:`~pynecore.core.plugin.broker.BrokerPlugin` contract
        uses this method as the startup auth probe — a failed call
        surfaces :class:`AuthenticationError` (terminal) or
        :class:`ExchangeConnectionError` (retryable).
        """
        res = await self._call('accounts', method='get')
        accounts = res.get('accounts') or []
        for acc in accounts:
            if acc.get('preferred'):
                balance = acc.get('balance') or {}
                currency = acc.get('currency') or balance.get('currency') or 'USD'
                available = float(balance.get('available', 0.0))
                # Latch the plugin-qualified account_id for the unified
                # broker storage.  ``mode`` is sticky per host (demo vs live);
                # the preferred accountId is the stable durable id.
                account_id = acc.get('accountId')
                if account_id:
                    mode = 'demo' if self._capital_config.demo else 'live'
                    self._account_id = f"capitalcom-{mode}-{account_id}"
                return {currency: available}
        raise BrokerError("No preferred account returned by GET /accounts")

    async def get_preferences(self) -> dict:
        """Fetch ``GET /accounts/preferences``.

        Result is cached on the instance because the hedging-mode check
        only needs to re-run on account switch (``PUT /session``), which
        the plugin forbids at runtime.
        """
        prefs = self._account_preferences
        if prefs is None:
            prefs = await self._call('accounts/preferences', method='get')
            self._account_preferences = prefs
        return prefs

    async def _detect_account_mode(self) -> None:
        """Probe the account's position mode and wire the one-way emulation.

        A hedging-mode account opts into core one-way emulation: the Order
        Sync Engine reroutes close/reversal/bracket through the
        :class:`~pynecore.core.broker.one_way_emulator.OneWayEmulator` via
        this plugin's :class:`~pynecore.core.plugin.broker.PositionPort`
        primitives, presenting Pine one-way semantics over the multi-row
        book. A one-way (netting) account leaves ``position_port`` ``None``
        and keeps the direct execute path. ``get_preferences`` is
        instance-cached, so a reconnect re-entry is free and the
        assignment is idempotent; every new process probes afresh.

        The mode decides which external changes are interventions (an
        opposite POST of someone else reduces the bot's deal only on a
        netting account), so a process start logs it and writes an
        ``account_mode_detected`` audit event.
        """
        prefs = await self.get_preferences()
        self._hedging_enabled = bool(prefs.get('hedgingMode'))
        if self._hedging_enabled:
            self.position_port = self
        if self._connection_generation == 0:
            mode = 'hedging' if self._hedging_enabled else 'netting'
            broker_info("Capital.com account position mode: %s", mode)
            if self.store_ctx is not None:
                self.store_ctx.log_event(
                    'account_mode_detected',
                    payload={'hedging': self._hedging_enabled, 'mode': mode},
                )

    # --- exception mapping ------------------------------------------------

    def _map_exception(self, raw: Exception) -> BrokerError | None:
        """Translate Capital.com / stdlib exceptions into the broker taxonomy.

        The classification follows the research dossier §8 terminal-vs-
        retryable partition, layered with specific subtypes so the risk
        layer can pattern-match without string-parsing:

        * ``error.not-found.dealId`` / ``.dealReference`` →
          :class:`OrderNotFoundError` — definitive not-exists, cancel/
          modify downgrade to noop, recovery falls back to snapshot.
        * ``error.invalid.stoploss.minvalue: X`` /
          ``error.invalid.takeprofit.minvalue: X`` →
          :class:`InvalidStopMinValueError` /
          :class:`InvalidTakeProfitMinValueError` carrying the lowest
          level (price, not distance) the exchange would have accepted.
        * ``error.invalid.stoploss.maxvalue: X`` /
          ``error.invalid.takeprofit.maxvalue: X`` →
          :class:`InvalidStopMaxValueError` /
          :class:`InvalidTakeProfitMaxValueError` carrying the boundary
          level (price, not distance) the exchange would have accepted.
          Triggered when a fresh fill has already moved the spread past
          the requested SL/TP level by the time the bracket attach hits.
        * ``error.invalid.leverage.value`` → :class:`InsufficientMarginError`
          (margin/leverage are semantically the same from the script's
          viewpoint — both mean "can't afford this size").
        * Network-layer timeouts / request errors from ``httpx`` →
          :class:`ExchangeConnectionError`; the Order Sync Engine reconnects
          and re-reconciles. Intentionally *not*
          :class:`~pynecore.core.broker.exceptions.OrderDispositionUnknownError`:
          dispatch-site code maps
          a mid-flight POST timeout to that one after persist-first,
          where we actually know a dispatch was in-flight.
        """
        if isinstance(raw, (httpx.TimeoutException, httpx.RequestError)):
            return ExchangeConnectionError(str(raw) or "Capital.com HTTP transport error")

        if isinstance(raw, CapitalComTransportError):
            return ExchangeConnectionError(str(raw))

        if isinstance(raw, CapitalComError):
            code = _extract_error_code(raw)
            if code in _AUTH_ERROR_CODES:
                return AuthenticationError(str(raw), reason=code)
            if code == 'error.too-many.requests':
                return ExchangeRateLimitError(str(raw), retry_after=1.0)
            if code == _NOT_FOUND_DEAL_ID_CODE:
                return OrderNotFoundError(str(raw), ref_type='deal_id')
            if code == _NOT_FOUND_DEAL_REF_CODE:
                return OrderNotFoundError(str(raw), ref_type='deal_reference')
            if code.startswith(_INVALID_STOP_MIN_PREFIX):
                return InvalidStopMinValueError(
                    str(raw), min_value=_extract_numeric_value(raw),
                )
            if code.startswith(_INVALID_STOP_MAX_PREFIX):
                return InvalidStopMaxValueError(
                    str(raw), max_value=_extract_numeric_value(raw),
                )
            if code.startswith(_INVALID_TP_MIN_PREFIX):
                return InvalidTakeProfitMinValueError(
                    str(raw), min_value=_extract_numeric_value(raw),
                )
            if code.startswith(_INVALID_TP_MAX_PREFIX):
                return InvalidTakeProfitMaxValueError(
                    str(raw), max_value=_extract_numeric_value(raw),
                )
            if code == _INVALID_LEVERAGE_CODE:
                return InsufficientMarginError(str(raw))
            # Must precede the generic ``error.invalid.`` branch so
            # ``error.invalid.session.token`` (a session-expiry signal,
            # not an order-rejection) routes here instead of falling
            # through to ``ExchangeOrderRejectedError``.
            if _is_session_error(code):
                return ExchangeConnectionError(str(raw))
            # The venue's gateway sometimes leaks a raw Java exception class
            # name as the errorCode when its own backend times out (live
            # incident: ``java.util.concurrent.TimeoutException`` on GET
            # /positions). A backend timeout is a transient venue fault, not
            # a verdict on the request — classify it as retryable so the
            # read/reconcile paths degrade to a warning instead of the raw
            # provider error crashing the whole run.
            if code and code.endswith('TimeoutException'):
                return ExchangeConnectionError(str(raw))
            if code and code.startswith('error.invalid.') and 'margin' in code:
                return InsufficientMarginError(str(raw))
            if code and code.startswith('error.invalid.'):
                return ExchangeOrderRejectedError(str(raw))
            # ``error.validation.*`` is the venue's synchronous request-
            # validation family (``error.validation.stop.price`` on a stop
            # entry whose trigger the quote already crossed, size / level
            # variants alike) — a definitive refusal of the order,
            # exactly like ``error.invalid.*``. Left unmapped it escaped as
            # a raw provider error and the engine's generic dispatch net
            # killed the whole run over one rejected entry signal.
            if code and code.startswith('error.validation.') and 'margin' in code:
                return InsufficientMarginError(str(raw))
            if code and code.startswith('error.validation.'):
                return ExchangeOrderRejectedError(str(raw))
        return super()._map_exception(raw)
