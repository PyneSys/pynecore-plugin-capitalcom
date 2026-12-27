"""Type-only shared base class for the Capital.com plugin's mix-ins.

Every mix-in inherits from :class:`_CapitalComBase` so static analysers
(PyCharm, pyright) can resolve ``self.<attr>`` and Capital.com–private
cross-mix-in method calls without warnings. The class declares:

* Every instance attribute the constructor sets, as a class-level type
  annotation. The runtime ``__init__`` of the final
  :class:`~pynecore_capitalcom.plugin.CapitalCom` class assigns concrete
  values; the annotations exist purely for the type system.

* Capital.com–private method signatures that one mix-in calls on another
  (with ``...`` body). The implementation lives in whichever mix-in owns
  the concern; this class declares the surface so call sites type-check
  cleanly.

Methods inherited from :class:`BrokerPlugin` /
:class:`~pynecore.core.plugin.live_provider.LiveProviderPlugin` /
:class:`~pynecore.core.plugin.provider.ProviderPlugin` (``execute_entry``, ``watch_ohlcv``,
``connect``, ``update_symbol_info``, etc.) are intentionally *not* re-
declared here — the parent classes already define them, and re-declaring
with a slightly different signature would trigger ``reportInvalidOverride``
warnings.

Final MRO:
``CapitalCom → <every mix-in> → _CapitalComBase → BrokerPlugin →
LiveProviderPlugin → ProviderPlugin → Plugin → object``.
"""
import asyncio
import collections
import threading
from abc import ABC
from collections.abc import Container, Iterable, Iterator, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any, AsyncIterator, Callable, Protocol, cast

from pynecore.core.broker.exceptions import OrderSkippedByPlugin
from pynecore.core.broker.models import (
    CancelDispositionOutcome,
    EntryIntent,
    ExchangeOrder,
    ExitIntent,
    OrderEvent,
    Quote,
)
from pynecore.core.plugin.broker import BrokerPlugin
from pynecore.core.syminfo import SymInfo
from pynecore.types.ohlcv import OHLCV

from .config import CapitalComConfig
from .grid import SessionGrid
from .helpers import _size_from_units
from .models import (
    _ActivityCursor,
    _DealVerdict,
    _ForeignExitBlock,
    _HeldEditVerdict,
    _InstrumentRules,
    _OwnCloseHandle,
    _ProtectionWrite,
)

if TYPE_CHECKING:
    from pynecore.core.broker.disappearance import DisappearanceTracker
    from pynecore.core.broker.parked_dispatch import ParkedDispatchResolver, ParkedVerdict
    from pynecore.core.broker.protection_guard import ProtectionLevelGuard, ProtectionLevels
    from pynecore.core.broker.models import DispatchEnvelope, PositionLeg
    from pynecore.core.broker.storage import OrderRow, RunContext


@dataclass(frozen=True, slots=True)
class _QuoteSnapshot:
    """Immutable per-frame quote state carried through both FIFO queues."""

    bar_open_s: int | None
    cumulative_volume: int
    bid: float | None
    ask: float | None


class CapitalComHookCollaborator(Protocol):
    """Public collaborator surface used by standalone dispatch/recovery hooks."""

    store_ctx: 'RunContext | None'

    async def call_api(
            self, endpoint: str, *, data: dict | None = None,
            method: str = 'post',
    ) -> dict: ...

    async def submit_exclusive_partial_close(
            self, *, coid: str, symbol: str, expected_direction: str,
            target_deal_ids: frozenset[str], body: dict,
            intent_qty: float, lot_step: float,
    ) -> tuple[dict, list[dict]]: ...

    async def submit_market_entry(
            self, *, coid: str, symbol: str, side: str, body: dict,
    ) -> dict: ...

    async def instrument_rules(self, epic: str) -> _InstrumentRules: ...

    def quantize_size(self, qty: float, rules: _InstrumentRules) -> float: ...

    def mark_bracket_legs_disposition_unknown(
            self, *, intent: ExitIntent, parent_coid: str, deal_id: str,
            tp_coid: str | None, sl_coid: str | None, reason: str,
            stage: str, deal_reference: str | None = None,
    ) -> None: ...

    def protection_write(
            self, deal_id: str, body: dict,
    ) -> AbstractContextManager[_ProtectionWrite]: ...

    def own_close(
            self, deal_ids: Iterable[str], *, full: bool, size: float | None,
            coid: str | None = None, leg_size: float | None = None,
    ) -> AbstractContextManager[_OwnCloseHandle]: ...

    def working_order_write(
            self, row: 'OrderRow', level: float, *, previous_level: float | None,
    ) -> AbstractContextManager[_ProtectionWrite]: ...

    def report_unattributed_opposite(
            self, *, coid: str, intent_key: str, symbol: str,
            opposite_deal_ids: list[str], attributable: bool, context: dict,
    ) -> None: ...

    def stamp_own_cancel_accepted(self, coid: str, sent_at: float) -> None: ...

    def own_cancel_accepted(self, coid: str) -> bool: ...

    def own_cancel(self, coid: str) -> AbstractContextManager[float]: ...

    def hold_take_over_dispatch(self, row: 'OrderRow', action: str) -> None: ...

    def hold_unproven_take_over(self, row: 'OrderRow') -> None: ...

    async def classify_cancel_via_activity(self, deal_id: str) -> CancelDispositionOutcome: ...

    def execution_in_history(
            self, row: 'OrderRow', order_id: str, activities: list[dict],
    ) -> tuple[str, dict, list[dict]] | None: ...

    async def resolve_own_deal(
            self, row: 'OrderRow', deal_id: str,
    ) -> tuple[_DealVerdict, str]: ...

    def park_after_venue_write(self, key: str, write: Callable[[], None]) -> None: ...

    def park_unsettled_modify_exit(
            self, command: 'OrderRow', deal_reference: str | None,
    ) -> bool: ...


class _CapitalComBase(BrokerPlugin[CapitalComConfig], ABC):
    """Shared instance state + Capital.com–private cross-mix-in surface.

    See module docstring. Every Capital.com mix-in derives from this
    class so the type checker resolves ``self.<x>`` references uniformly.
    """

    plugin_name = "Capital.com"
    Config = CapitalComConfig

    # Fills come from the polled activity feed (every 1.5 s). The journal shows
    # a healthy worst case of about 15 s, but the venue has stamped an activity
    # row 61 s after its deal (demo, 2026-07-10), and a rate-limited poll backs
    # off up to 30 s on top of that.
    fill_report_grace_s: float = 120.0
    timezone = 'US/Eastern'

    @property
    def _capital_config(self) -> CapitalComConfig:
        """Return the configuration validated by the final plugin constructor."""
        return cast(CapitalComConfig, self.config)

    async def call_api(
            self, endpoint: str, *, data: dict | None = None,
            method: str = 'post',
    ) -> dict:
        """Call the Capital.com REST transport for a standalone hook."""
        return await self._call(endpoint, data=data, method=method)

    async def submit_exclusive_partial_close(
            self, *, coid: str, symbol: str, expected_direction: str,
            target_deal_ids: frozenset[str], body: dict,
            intent_qty: float, lot_step: float,
    ) -> tuple[dict, list[dict]]:
        """Submit one account-serialized partial close after a final snapshot."""
        return await self._submit_exclusive_partial_close(
            coid=coid,
            symbol=symbol,
            expected_direction=expected_direction,
            target_deal_ids=target_deal_ids,
            body=body,
            intent_qty=intent_qty,
            lot_step=lot_step,
        )

    async def submit_market_entry(
            self, *, coid: str, symbol: str, side: str, body: dict,
    ) -> dict:
        """POST one market entry; on a netting account never against a foreign deal.

        A hedging account opens every POST as its own deal, so it goes out
        as is. On a netting account an opposite deal is netted FIFO, so the
        POST is sent only after a final snapshot under the account write lock
        shows no foreign deal on the side it would reduce.
        """
        if self._hedging_enabled or self.store_ctx is None:
            return await self._call('positions', data=body, method='post')
        return await self._submit_netting_safe_entry(
            coid=coid, symbol=symbol, side=side, body=body,
        )

    async def instrument_rules(self, epic: str) -> _InstrumentRules:
        """Return cached or freshly fetched instrument rules for a hook."""
        return await self._get_instrument_rules(epic)

    @staticmethod
    def quantize_size(qty: float, rules: _InstrumentRules) -> float:
        """Quantize a hook quantity on the venue lot grid."""
        if rules.lot_step <= 0.0:
            return qty
        units = round(qty / rules.lot_step)
        return _size_from_units(units, rules.lot_step)

    def mark_bracket_legs_disposition_unknown(
            self, *, intent: ExitIntent, parent_coid: str, deal_id: str,
            tp_coid: str | None, sl_coid: str | None, reason: str,
            stage: str, deal_reference: str | None = None,
    ) -> None:
        """Expose bracket ambiguity bookkeeping to standalone hooks."""
        self._mark_bracket_legs_disposition_unknown(
            intent=intent,
            parent_coid=parent_coid,
            deal_id=deal_id,
            tp_coid=tp_coid,
            sl_coid=sl_coid,
            reason=reason,
            stage=stage,
            deal_reference=deal_reference,
        )

    def protection_write(
            self, deal_id: str, body: dict,
    ) -> AbstractContextManager[_ProtectionWrite]:
        """Record one own ``PUT /positions/{deal_id}`` for a standalone hook."""
        return self._protection_write(deal_id, body)

    def own_close(
            self, deal_ids: Iterable[str], *, full: bool, size: float | None,
            coid: str | None = None, leg_size: float | None = None,
    ) -> AbstractContextManager[_OwnCloseHandle]:
        """Record an own close of ``deal_ids`` for a standalone hook.

        ``coid`` and ``leg_size`` are the client order id the close's fill
        reports and the whole deal's venue size, for a close whose fill
        carries the core's id (a ``held_execution_close``); see
        :meth:`~pynecore_capitalcom.intervention._InterventionMixin._own_close`.
        """
        return self._own_close(deal_ids, full=full, size=size, coid=coid, leg_size=leg_size)

    def working_order_write(
            self, row: 'OrderRow', level: float, *, previous_level: float | None,
    ) -> AbstractContextManager[_ProtectionWrite]:
        """Record one own ``PUT /workingorders/{dealId}`` for a standalone hook."""
        return self._working_order_write(row, level, previous_level=previous_level)

    def report_unattributed_opposite(
            self, *, coid: str, intent_key: str, symbol: str,
            opposite_deal_ids: list[str], attributable: bool, context: dict,
    ) -> None:
        """Report opposite deals an own partial close cannot be shown to own, for a hook."""
        self._report_unattributed_opposite(
            coid=coid, intent_key=intent_key, symbol=symbol,
            opposite_deal_ids=opposite_deal_ids, attributable=attributable,
            context=context,
        )

    def stamp_own_cancel_accepted(self, coid: str, sent_at: float) -> None:
        """Record an accepted own working-order ``DELETE`` for a standalone hook."""
        self._stamp_own_cancel_accepted(coid, sent_at)

    def own_cancel_accepted(self, coid: str) -> bool:
        """Whether the venue accepted an own DELETE of the working order ``coid``, for a hook."""
        return self._own_cancel_accepted(coid)

    def own_cancel(self, coid: str) -> AbstractContextManager[float]:
        """Record an own working-order ``DELETE`` before it leaves, for a standalone hook."""
        return self._own_cancel(coid)

    def hold_take_over_dispatch(self, row: 'OrderRow', action: str) -> None:
        """Report a cancel or amend of a held take-over not settled, for a standalone hook."""
        self._hold_take_over_dispatch(row, action)

    def hold_unproven_take_over(self, row: 'OrderRow') -> None:
        """Report a held take-over recovery left as it is, for a standalone hook."""
        self._hold_unproven_take_over(row)

    async def classify_cancel_via_activity(self, deal_id: str) -> CancelDispositionOutcome:
        """Classify a working order gone on its DELETE by its activity, for a hook."""
        return await self._classify_cancel_via_activity(deal_id)

    def execution_in_history(
            self, row: 'OrderRow', order_id: str, activities: list[dict],
    ) -> tuple[str, dict, list[dict]] | None:
        """The deal an own entry's order executed into, from a history read, for a hook."""
        return self._execution_in_history(row, order_id, activities)

    async def resolve_own_deal(
            self, row: 'OrderRow', deal_id: str,
    ) -> tuple[_DealVerdict, str]:
        """Judge an own entry's deal after a not-found on ``deal_id``, for a hook."""
        return await self._resolve_own_deal(row, deal_id)

    def park_after_venue_write(self, key: str, write: Callable[[], None]) -> None:
        """Commit the park of a write the venue accepted, or retry it each poll, for a hook."""
        self._park_after_venue_write(key, write)

    def park_unsettled_modify_exit(
            self, command: 'OrderRow', deal_reference: str | None,
    ) -> bool:
        """Hand a restart's unsettled bracket amend to the positions snapshot, for a hook."""
        return self._park_unsettled_modify_exit(command, deal_reference)

    if TYPE_CHECKING:
        def __call__(
                self,
                endpoint: str,
                *,
                data: dict | None = None,
                method: str = 'post',
                _level: int = 0,
        ) -> dict: ...

        def get_historical_prices(
                self,
                time_from: datetime | None = None,
                time_to: datetime | None = None,
                limit: int = 1000,
                resolution: str | None = None,
        ) -> dict: ...

    # --- REST/auth state ---
    security_token: str | None
    cst_token: str | None
    session_data: dict
    # Wall-clock when the current session tokens are estimated to expire
    # (unix seconds; 0.0 = no session yet). Set from the JWT ``exp`` claim
    # if the tokens parse as JWTs, else from a hardcoded fallback interval.
    _session_token_expiry_ts: float
    # Per-token deadlines. Recorded at the moment a token is issued so an
    # opaque token's hard cap survives partial rotations of the other
    # header — recomputing on every response would slide an unchanged
    # opaque deadline forward and let proactive refresh wait past expiry.
    _security_token_deadline: float
    _cst_token_deadline: float
    # Protects token, expiry, and generation snapshots and updates. Network
    # calls and bootstrap-lock acquisition must never happen while held.
    _session_lock: threading.RLock
    # Coordinates direct, proactive, and reactive login attempts. The
    # condition lets queued callers wait without holding ``_session_lock``;
    # the completion counter distinguishes a successful preceding login from
    # a failed attempt that the next caller must retry.
    _session_refresh_lock: threading.RLock
    _session_refresh_condition: threading.Condition
    _session_login_active: bool
    _session_login_completion: int
    # Monotonic counter incremented by each successful bootstrap login —
    # see the long ``__init__`` comment in ``plugin.py``.
    _session_generation: int

    # --- WebSocket state ---
    # ``_ws`` holds the active ``websockets`` client connection. The
    # concrete type changed between websockets 11 and 12 (legacy
    # ``WebSocketClientProtocol`` → ``asyncio.client.ClientConnection``);
    # ``Any`` keeps the annotation portable across versions.
    _ws: Any
    _ws_session_invalid: bool
    # Bar OPEN of the most recent emitted closed bar (or the warmup
    # tail), in epoch SECONDS — the axis every REST call and
    # session-calendar check in this plugin runs on. The emitted
    # :class:`~pynecore.types.ohlcv.OHLCV` carries the same instant in
    # milliseconds, so the two must never be compared directly.
    _last_bar_timestamp: int | None
    _last_bar_ohlcv: OHLCV | None
    _update_queue: asyncio.Queue | None
    _listen_task: asyncio.Task | None
    _ping_task: asyncio.Task | None
    _feed_watchdog_task: asyncio.Task | None
    _volume_backfill_task: asyncio.Task | None
    _raw_ohlc_queue: asyncio.Queue | None
    _last_bid: float | None
    _last_ask: float | None
    _last_payload_ts: float

    # --- WS-primary volume state ---
    # Per-bar quote tick buckets keyed by bar OPEN time (seconds, UTC).
    # The listener increments a bucket on every ``quote`` event using the
    # event's own ``timestamp`` (ms) so reconnects do not contaminate
    # already-closed bars.
    _ws_quote_buckets: dict[int, int]
    # Wallclock (epoch seconds) at the most recent successful WS handshake.
    # Bars whose OPEN predates this stamp are partial-coverage and MUST
    # fall back to REST instead of contributing to the rolling baseline.
    _ws_coverage_started_at: float
    # Rolling history of the last N "good" full-coverage WS quote counts.
    # Used to compute a median for the low-ratio fallback trigger AND for
    # the REST-failed estimate. REST-substituted bars are NOT appended.
    _ws_volume_baseline: collections.deque[int]
    # Consecutive count of full-coverage bars where REST confirmed the WS
    # value was bogus (zero or <low_ratio * median). At the configured
    # threshold the worker closes the WS so live_runner reconnects.
    _ws_bad_bar_streak: int
    # One-shot flag for the missing-``timestamp``-on-quote warning so the
    # log is not flooded if Capital.com regresses the payload shape.
    # Reset on every successful ``connect()``.
    _ws_quote_timestamp_warned: bool

    # --- Caches & cursors ---
    _account_preferences: dict | None
    _activity_cursor: _ActivityCursor
    _instrument_rules_cache: dict[str, _InstrumentRules]
    _current_poll_id: int
    # Epoch time the last successful activity read was issued, set once its
    # whole batch is processed; the next poll's ``lastPeriod`` reaches back
    # past it (``_activity_lookback_s``).
    _activity_polled_at: float
    # Lazily-built core disappearance tracker (reconcile.py owns it).
    _disappearance: 'DisappearanceTracker | None'
    # Lazily-built protection-level guard (intervention.py owns it).
    _protection: 'ProtectionLevelGuard | None'
    # Last ``/positions`` size seen per guarded position key; a change marks
    # a partial close whose effect on the bracket is re-baselined.
    _protection_sizes: dict[str, float]
    # Own protection writes per guarded position key: how many are in flight
    # and when the last one was sent or settled (wall clock). A size-change
    # adoption only takes a snapshot read after both.
    _protection_in_flight: dict[str, int]
    _protection_written_at: dict[str, float]
    # Own writes per guard key (position or resting order) whose outcome is
    # not back yet: a verdict held on the key waits for them to settle.
    _own_writes_in_flight: dict[str, int]
    # Deals whose stop the core native fail-safe manager writes.
    _failsafe_deal_ids: set[str]
    # Manual-close report ids this process already sent to the policy.
    _manual_close_reports_sent: set[str]
    # Lower-bound samples of the venue clock minus the local clock, one per
    # activity read: ``(local wall read time, monotonic read time,
    # newest dateUTC - local wall read time)``.
    _venue_clock_samples: collections.deque[tuple[float, float, float]]
    # Own close requests this process sent: wall-clock send time -> monotonic
    # send time.
    _own_close_sends: dict[float, float]
    # Accepted level-edit activities (``EDIT_STOP_AND_LIMIT``, ``WORKING_ORDER``
    # ``MODIFIED``) per deal: ``dealId`` -> ``{edit identity: (venue time,
    # source, wall time first seen, wall time last served by a read)}``.
    _level_edits: dict[str, dict[str, tuple[float, str, float, float]]]
    # Closes only a resting own working order could explain, waiting for a
    # later working-order read: close identity -> (wall time queued, record).
    _netting_pending: dict[str, tuple[float, dict]]
    # Attributes the bot never sets seen once on its resting order (a second
    # read decides): ``dealId`` -> attribute signature; and the edits already
    # reported, ``(dealId, signature)``.
    _working_attributes_seen: dict[str, tuple]
    _working_attributes_reported: set[tuple[str, tuple]]
    # Confirmed changes of the bot's levels whose author the activity feed
    # may not show yet, by change identity; and how long after a change an
    # activity read must start before it is trusted to show the author.
    _held_edit_verdicts: dict[str, _HeldEditVerdict]
    _level_edit_settle_s: float
    # Snapshots of a key whose levels verdict is held, read after the change
    # was confirmed: the start of the newest read, and levels other than the
    # verdict's that reads showed in a row (levels, consecutive reads).
    _held_level_views: dict[str, float]
    _held_level_changes: dict[str, tuple['ProtectionLevels', int]]
    # Start of the snapshot read the guard is judging, for its report hook.
    _judged_read_started_at: float | None

    # --- Foreign exposure (foreign.py) ---
    # Foreign deals already logged once.
    _foreign_deals_logged: set[str]
    # ``(reason, key, foreign deal ids)`` refusals already reported.
    _foreign_blocks_reported: set[tuple]
    # The last poll's ``/positions`` rows by ``dealId`` and its read start.
    _positions_snapshot: tuple[float, dict[str, dict]] | None
    # Every deal a ``/positions`` read showed recently: ``dealId`` ->
    # ``(createdDateUTC epoch, direction, last seen at)``.
    _seen_position_deals: dict[str, tuple[float, str, float]]
    # Entry fills this process booked whose deal no ``/positions`` read listed
    # yet, by client order id: wall time the fill was booked (see
    # ``identity.py``).
    _unlisted_fills: dict[str, float]
    # Own partial exits deals this run did not open block, by intent key; and
    # the ones whose block latched.
    _foreign_exit_blocks: dict[str, _ForeignExitBlock]
    _foreign_exit_latched: set[str]
    # Own working orders retired because their execution only netted a
    # foreign deal, by the order's ``dealId`` (loaded lazily from the audit
    # events, see ``activity.py``); and the deals such an order opened with
    # the rest of its size that were already reported.
    _netting_retired_orders: dict[str, dict] | None
    _residual_deals_reported: set[str]
    # The ``ENTRY_BLOCK`` causes this process latched for the bot's own
    # trouble, by cause key: the latch message (see ``foreign.py``,
    # ``_latch_own_trouble``). Each is released by its producer once the
    # condition is gone.
    _own_trouble_causes: dict[str, str]
    # Own-trouble repairs (see ``order_history.py``): when a residual deal's
    # close was last sent, by ``dealId``; when the venue history was last
    # read to prove a held take-over's fill (epoch seconds); and, per held
    # take-over whose opening is older than the history, the deal size first
    # seen and since when, by client order id.
    _residual_close_sent_at: dict[str, float]
    _take_over_proof_read_at: float
    _take_over_size_seen: dict[str, tuple[float, float]]
    # When a held take-over's deal was first missed from ``/positions``, and
    # when a landed submission's closed deal was last looked up in the
    # history, per client order id (``order_history.py``).
    _take_over_absent_since: dict[str, float]
    _closed_deal_read_at: dict[str, float]
    # Own entry rows whose deal ``/positions`` lists while their confirmed
    # fill is still unbooked, by client order id: first seen at (see
    # ``reconcile.py``, ``_unannounced_entry_fill``).
    _unannounced_fills_seen: dict[str, float]
    # Park writes of venue writes the venue accepted whose journal write
    # failed, retried at the start of every poll until they commit, by the
    # parked row's client order id (see ``reconcile.py``,
    # ``_park_after_venue_write``).
    _deferred_parks: dict[str, Callable[[], None]]
    # Resolver of the entry submissions an earlier process left pending, the
    # deal sets already reported as more than the pending submissions explain,
    # and the submissions of those groups (see ``reconcile.py``,
    # ``_resolve_inherited_submissions``, and ``recovery.py``,
    # ``_report_inherited_surplus``).
    _inherited_resolver: 'ParkedDispatchResolver'
    _inherited_surplus_reported: set[frozenset[str]]
    _inherited_surplus_rows: set[str]
    # Inherited submissions older than the activity history that the open
    # book alone judged absent, already logged and audited as such (see
    # ``recovery.py``, ``_inherited_submission_verdict``).
    _absent_without_history_reported: set[str]
    # Fills of closes an earlier process journaled and the engine holds no
    # receipt of, delivered flagged ``journaled_before_restart`` ahead of
    # every other event of the stream (see ``recovery.py``,
    # ``_queue_restart_held_closes``).
    _restart_held_closes: list[OrderEvent]
    # Take-overs stamped ``take_over_unproven`` that a recovery pass already
    # reported as held (see ``recovery.py``, ``_hold_unproven_take_over``).
    _take_over_held_reported: set[str]
    # Such take-overs whose cancel or amend was already reported as not sent,
    # by ``(client order id, action)`` (see ``execution.py``,
    # ``_hold_take_over_dispatch``).
    _take_over_dispatch_held_reported: set[tuple[str, str]]

    # --- Account mode ---
    # ``True`` once ``connect()`` reads ``hedgingMode`` from the account
    # preferences. Drives the one-way emulation path: ``connect()`` sets
    # ``position_port = self`` so the core OneWayEmulator decomposes
    # close/reversal/bracket over the per-dealId rows; state reads
    # aggregate through the core emulator helpers. A one-way (netting)
    # account keeps the direct execute path unchanged.
    _hedging_enabled: bool

    # --- Session calendar cache ---
    # Latest ``SymInfo`` returned by ``update_symbol_info``. Used by the
    # feed-staleness watchdog to suppress its active WS close while the
    # market is in a known-closed window, and by the intervention path.
    # ``None`` until ``update_symbol_info`` has run at least once — the
    # watchdog treats that as 24/7 fallback during early init or for
    # plugins that never call it.
    _sym_info: SymInfo | None
    #: The grid of the plugin's bars and the symbol info it was made from
    _session_grid: tuple[SymInfo, SessionGrid] | None

    # ------------------------------------------------------------------
    # Capital.com–private cross-mix-in method surface.
    # Implementation lives in one of the mix-ins; declared here so other
    # mix-ins can call ``self.<name>(...)`` without analyser warnings.
    # ------------------------------------------------------------------

    # --- REST core (rest.py) ---
    async def _call(self, endpoint: str, *, data: dict | None = None,
                    method: str = 'post') -> dict: ...

    def _call_serialized_write(
            self, endpoint: str, *, data: dict | None = None,
            method: str = 'post',
    ) -> dict: ...

    async def _submit_exclusive_partial_close(
            self, *, coid: str, symbol: str, expected_direction: str,
            target_deal_ids: frozenset[str], body: dict,
            intent_qty: float, lot_step: float,
    ) -> tuple[dict, list[dict]]: ...

    async def _submit_netting_safe_entry(
            self, *, coid: str, symbol: str, side: str, body: dict,
    ) -> dict: ...

    def create_session(self) -> None: ...

    def _perform_session_login(self) -> None: ...

    async def get_preferences(self) -> dict: ...

    async def _detect_account_mode(self) -> None: ...

    # --- Provider / market data (provider.py) ---
    def get_market_details(self, search_term: str | None = None,
                           symbols: list[str] | None = None) -> dict: ...

    def get_single_market_details(self) -> dict: ...

    async def _fetch_market(self, epic: str) -> tuple[_InstrumentRules, Quote | None]: ...

    async def _get_instrument_rules(self, epic: str) -> _InstrumentRules: ...

    async def _get_current_mid_price(self, epic: str) -> float | None: ...

    # --- Streaming (streaming.py) ---
    async def _send(self, destination: str, payload: dict | None = None,
                    correlation_id: str = "1") -> None: ...

    async def _listen_loop(self) -> None: ...

    async def _ping_loop(self) -> None: ...

    async def _feed_watchdog_loop(self) -> None: ...

    def _on_ohlc_event(self, payload: dict) -> OHLCV | None: ...

    def _synth_from_quote(self, quote: _QuoteSnapshot) -> OHLCV | None: ...

    def _extra_fields(self) -> dict[str, float] | None: ...

    # --- Execution (execution.py) ---
    def _park_unsettled_modify_exit(
            self, command: 'OrderRow', deal_reference: str | None,
    ) -> bool: ...

    # PositionPort transport surface — real bodies on the execution mix-in;
    # declared here so the assembled plugin structurally satisfies the
    # protocol and ``_detect_account_mode`` can assign
    # ``self.position_port = self`` on a hedging-mode account.
    async def fetch_raw_positions(self, symbol: str) -> 'list[PositionLeg]': ...

    async def get_volume_quantizer(
            self, symbol: str,
    ) -> 'Callable[[float], int]': ...

    async def close_leg(
            self, symbol: str, leg_id: str, volume: int, coid: str,
    ) -> None: ...

    async def close_leg_executed(
            self, symbol: str, leg_id: str, coids: 'Sequence[str]', since_ms: int,
    ) -> int | None: ...

    async def reject_out_of_range(
            self, envelope: 'DispatchEnvelope', qty: float,
    ) -> None: ...

    async def place_leg(
            self, envelope: 'DispatchEnvelope', qty: float,
    ) -> list[ExchangeOrder]: ...

    async def amend_bracket(
            self, symbol: str, leg_id: str, *,
            side: str, tp_price: float | None, sl_price: float | None,
            trail_offset: float | None, qty: float, coid: str,
    ) -> bool | None: ...

    async def bracket_matches(
            self, symbol: str, leg_id: str, *,
            side: str, tp_price: float | None, sl_price: float | None,
            trail_offset: float | None, qty: float,
    ) -> bool | None: ...

    async def _execute_close_partial(self, *args: Any, **kwargs: Any) -> ExchangeOrder: ...

    def _hold_take_over_dispatch(self, row: 'OrderRow', action: str) -> None: ...

    def _hold_unproven_take_over(self, row: 'OrderRow') -> None: ...

    async def _classify_cancel_via_activity(self, deal_id: str) -> CancelDispositionOutcome: ...

    @staticmethod
    def _row_to_exchange_order(
            row: 'OrderRow', intent: EntryIntent,
    ) -> ExchangeOrder: ...

    # --- Activity polling (activity.py) ---
    def _poll_once(self) -> AsyncIterator[OrderEvent]: ...

    def _process_activity(
            self,
            *args: Any,
            **kwargs: Any,
    ) -> AsyncIterator[OrderEvent]: ...

    def _activity_to_event(self, *args: Any, **kwargs: Any) -> OrderEvent | None: ...

    def _find_active_entry_rows(self, *args: Any, **kwargs: Any) -> list['OrderRow']: ...

    def _find_bracket_leg_row(self, *args: Any, **kwargs: Any) -> 'OrderRow | None': ...

    def _retire_netted_journal_exposure(
            self, closed_row: 'OrderRow', retired_exposure: float,
    ) -> None: ...

    def _tear_down_natural_close(self, row: 'OrderRow') -> None: ...

    def _find_promoted_deal_id(
            self, *args: Any, **kwargs: Any,
    ) -> str | None: ...

    def _promote_working_row_to_position(
            self, *args: Any, **kwargs: Any,
    ) -> None: ...

    def _settle_netted_residual_from_snapshot(
            self, row: 'OrderRow', pos: dict, *, now_ts: float, read_started_at: float,
    ) -> OrderEvent | None: ...

    def _note_residual_after_netting_retirement(
            self, wo_id: str, deal_id: str, activity_ts: float,
            positions_by_deal: dict[str, dict] | None, details: dict,
    ) -> bool: ...

    def _netting_retirements(self) -> dict[str, dict]: ...

    # --- Order history and own-trouble repairs (order_history.py) ---
    async def _read_order_history(self) -> list[dict]: ...

    def _engine_booked_entry_qty(self, row: 'OrderRow') -> float: ...

    def _resolve_unproven_take_overs(
            self, positions_by_deal: dict[str, dict],
    ) -> AsyncIterator[OrderEvent]: ...

    async def _settle_own_troubles(self, positions_by_deal: dict[str, dict]) -> None: ...

    async def _hand_over_if_closed(self, row: 'OrderRow', deal_id: str,
                                   positions_by_deal: dict[str, dict]) -> bool: ...

    async def _hand_over_if_executed(self, row: 'OrderRow') -> bool: ...

    def _execution_in_history(
            self, row: 'OrderRow', order_id: str, activities: list[dict],
    ) -> tuple[str, dict, list[dict]] | None: ...

    def _closed_execution_evidence(
            self, row: 'OrderRow', activities: list[dict], listed: dict[str, dict],
    ) -> tuple[str, dict, list[dict]] | None: ...

    def _hand_over_offline_executions(
            self, executed: list[tuple['OrderRow', str, dict | None, list[dict]]], *,
            proof: str = 'executed_while_offline', engine_adopts_closes: bool = True,
    ) -> set[str]: ...

    # --- Bracket lifecycle (bracket.py) ---
    def _close_bracket_after_natural_close(self, entry_row: 'OrderRow') -> None: ...

    def _rollback_bracket_legs(self, *args: Any, **kwargs: Any) -> None: ...

    def _mark_bracket_legs_disposition_unknown(self, *args: Any, **kwargs: Any) -> None: ...

    @staticmethod
    def _levels_match(
            expected: object, actual: object, tol: float = 1e-6,
    ) -> bool: ...

    def _resolve_bracket_leg_disposition(self, *args: Any, **kwargs: Any) -> None: ...

    def _record_bracket_resolution(self, *args: Any, **kwargs: Any) -> None: ...

    async def _trailing_activation_monitor(self, *args: Any, **kwargs: Any) -> Any: ...

    # --- External intervention (intervention.py) ---
    def _protection_write(
            self, deal_id: str, body: dict,
    ) -> AbstractContextManager[_ProtectionWrite]: ...

    def _own_close(
            self, deal_ids: Iterable[str], *, full: bool, size: float | None,
            coid: str | None = None, leg_size: float | None = None,
    ) -> AbstractContextManager[_OwnCloseHandle]: ...

    def _own_close_earliest(self, sent_at: float) -> float: ...

    def _unconfirmed_reverse_leg(
            self, positions: Iterable[dict], *, coid: str, intent_key: str | None, symbol: str,
            direction: str, target_deal_id: str, size: float, lot_step: float,
            sent_at: float, done_at: float | None,
    ) -> str | None: ...

    def _forget_protection(self, deal_id: str) -> None: ...

    def _held_protection(self, deal_id: str) -> 'ProtectionLevels | None': ...

    @staticmethod
    def _levels_from_put_body(body: dict) -> 'ProtectionLevels': ...

    @staticmethod
    def _levels_from_position(pos: dict) -> 'ProtectionLevels': ...

    def _claim_failsafe_protection(self, deal_ids: Iterable[str]) -> None: ...

    async def _observe_protection(
            self, positions_by_deal: dict[str, dict],
            read_started_at: float | None,
    ) -> None: ...

    def _stamp_protection_adopt(self, coid: str, after: float) -> None: ...

    async def _venue_protection_is_own(self, deal_id: str, pos: dict) -> bool: ...

    def _rewrite_extras(self, coid: str, mutate: Callable[[dict], Any]) -> None: ...

    def _stamp_own_cancel_accepted(self, coid: str, sent_at: float) -> None: ...

    def _own_cancel_accepted(self, coid: str) -> bool: ...

    def _own_cancel(self, coid: str) -> AbstractContextManager[float]: ...

    @staticmethod
    def _own_cancel_explains(row: 'OrderRow', activity_ts: float) -> bool: ...

    @staticmethod
    def _venue_end_of_working_order(activity: dict) -> str | None: ...

    def _note_working_order_end(self, row: 'OrderRow', activity: dict) -> bool: ...

    def _own_close_cursor_retired(self, row: 'OrderRow', activity: dict) -> bool: ...

    def _own_close_leg_coid(self, row: 'OrderRow', activity: dict) -> str | None: ...

    def _fitting_own_closes(self, row: 'OrderRow', activity: dict) -> Iterator[dict]: ...

    def _note_outlived_leg_closes(
            self, positions_by_deal: dict[str, dict], read_started_at: float | None,
    ) -> None: ...

    def _unresolved_leg_close(self, row: 'OrderRow') -> bool: ...

    def _latch_intervention_durably(self, message: str, context: dict) -> bool: ...

    def _attribute_close_activity(
            self, row: 'OrderRow', activity: dict,
            positions_by_deal: dict[str, dict] | None = None,
    ) -> str: ...

    def _report_manual_close(self, row: 'OrderRow', activity: dict) -> None: ...

    def _foreign_consumption_report(
            self, row: 'OrderRow', activities: Iterable[dict], *,
            earliest: float, latest: float,
    ) -> dict | None: ...

    def _send_manual_close_report(self, report: dict) -> None: ...

    def _send_pending_manual_close_reports(self) -> None: ...

    def _reload_netting_pending(self) -> None: ...

    def _resolve_netting_pending(
            self, working_by_deal: dict[str, dict], read_started_at: float | None,
    ) -> None: ...

    def _note_venue_clock(self, activities: Iterable[dict], read_at: float) -> None: ...

    def _note_level_edit(self, activity: dict) -> None: ...

    def _resolve_held_edit_verdicts(self) -> None: ...

    def _reload_held_edit_verdicts(self) -> None: ...

    def _defer_protection_write(self, deal_id: str, *, intent_key: str, symbol: str) -> None: ...

    def _note_own_protection_write(self, deal_id: str, sent_at: float, done_at: float) -> None: ...

    def _own_write_in_flight(self, key: str) -> AbstractContextManager[None]: ...

    def _venue_time_floor(self, local_ts: float) -> float: ...

    def _venue_time_ceiling(self, local_ts: float) -> float: ...

    def _working_order_write(
            self, row: 'OrderRow', level: float, *, previous_level: float | None,
    ) -> AbstractContextManager[_ProtectionWrite]: ...

    def _forget_working_order_guard(self, deal_id: str | None) -> None: ...

    async def _observe_working_orders(
            self, working_by_deal: dict[str, dict],
            read_started_at: float | None,
    ) -> None: ...

    # --- Deal identity (identity.py) ---
    def _note_entry_fill_unlisted(self, coid: str) -> None: ...

    def _materialising(self, row: 'OrderRow', listed: Container[str] = ()) -> bool: ...

    def _materialising_position_rows(
            self, positions: Iterable[dict], symbol: str,
    ) -> list[dict]: ...

    async def _resolve_own_deal(
            self, row: 'OrderRow', deal_id: str,
    ) -> tuple[_DealVerdict, str]: ...

    # --- Foreign exposure (foreign.py) ---
    def _owned_deal_ids(self, positions: Iterable[dict]) -> set[str] | None: ...

    def _owned_deal_entries(self, positions: Iterable[dict]) -> dict[str, str | None] | None: ...

    def _foreign_deals(
            self, positions: Iterable[dict], symbol: str, *, direction: str | None = None,
    ) -> list[dict]: ...

    def _unconfirmed_own_entries(self) -> list[tuple[str, float]]: ...

    def _held_execution_order_ids(self) -> set[str]: ...

    def _held_take_over_refs(self) -> set[str]: ...

    def _note_foreign_deals(self, positions: Iterable[dict], symbol: str) -> None: ...

    def _remember_positions_snapshot(
            self, positions_by_deal: dict[str, dict], read_started_at: float,
    ) -> None: ...

    def _cached_foreign_deals(self, symbol: str, direction: str) -> list[dict]: ...

    def _exit_blockers(
            self, positions: Iterable[dict], symbol: str, direction: str,
            target_deal_ids: Iterable[str],
    ) -> list[dict]: ...

    def _cached_exit_blockers(
            self, symbol: str, direction: str, target_deal_ids: Iterable[str],
    ) -> list[dict]: ...

    def _cached_deal_units(self, deal_ids: set[str], lot_step: float) -> int | None: ...

    def _other_run_deal_ids(self, deal_ids: Iterable[str]) -> list[str]: ...

    @staticmethod
    def _partial_close_block(foreign: list[dict]) -> str: ...

    def _foreign_block_reported(self, reason: str, key: str, foreign: list[dict]) -> bool: ...

    def _foreign_exit_cached_refusal(
            self, reason: str, key: str, foreign: list[dict],
    ) -> bool: ...

    def _foreign_exit_latch_due(self, intent_key: str) -> bool: ...

    def _foreign_exit_unblocked(self, intent_key: str) -> None: ...

    def _foreign_exit_skip(
            self, *, reason: str, intent_key: str, symbol: str, foreign: list[dict],
            write: dict, fresh: bool, direction: str, targets: Iterable[str],
    ) -> OrderSkippedByPlugin: ...

    def _promotion_conflict(
            self, side: str, deal_id: str, activity_ts: float,
            positions_by_deal: dict[str, dict] | None,
    ) -> str | None: ...

    def _report_own_order_netted_foreign_deal(
            self, wo_row: 'OrderRow', wo_id: str, deal_id: str, conflict: str,
            positions_by_deal: dict[str, dict] | None,
    ) -> None: ...

    def _report_foreign_block(
            self, *, reason: str, key: str, symbol: str, foreign: list[dict],
            write: dict, latch: bool, cause: str | None = None,
    ) -> str: ...

    def _latch_own_trouble(self, message: str, context: dict, cause: str) -> None: ...

    def _release_own_trouble(self, cause: str, resolution: str) -> None: ...

    def _foreign_block_skip(
            self, *, reason: str, intent_key: str, symbol: str, foreign: list[dict],
            write: dict, latch: bool,
    ) -> OrderSkippedByPlugin: ...

    def _report_unattributed_opposite(
            self, *, coid: str, intent_key: str, symbol: str,
            opposite_deal_ids: list[str], attributable: bool, context: dict,
    ) -> None: ...

    # --- Reconcile (reconcile.py) ---
    def _park_after_venue_write(self, key: str, write: Callable[[], None]) -> None: ...

    def _parked_partial_close_record(self, command: 'OrderRow') -> dict | None: ...

    def _modify_exit_legs_refused(self, command: 'OrderRow') -> bool: ...

    def _reconcile_snapshot(
            self,
            *args: Any,
            **kwargs: Any,
    ) -> AsyncIterator[OrderEvent]: ...

    def _missing_pending_tracker(
            self,
            *args: Any,
            **kwargs: Any,
    ) -> AsyncIterator[OrderEvent]: ...

    def _disappearance_tracker(self) -> 'DisappearanceTracker': ...

    _connection_generation: int

    # --- Bars cut by the trading day (provider.py) ---
    def session_grid(self) -> SessionGrid | None: ...

    def closed_session_bars(self, grid: SessionGrid, since_ms: int, now_ms: float) -> list[OHLCV]: ...

    def forming_session_bar(self, grid: SessionGrid, now_ms: float) -> OHLCV | None: ...

    # --- Recovery (recovery.py) ---
    async def _load_activity_cursor_from_events(self) -> None: ...

    async def _recover_in_flight_submissions(self) -> None: ...

    async def _inherited_submission_verdict(self, row: 'OrderRow') -> 'ParkedVerdict': ...

    async def _recover_submitted_row(self, *args: Any, **kwargs: Any) -> None: ...

    async def _recover_server_ref_seen_row(self, *args: Any, **kwargs: Any) -> None: ...

    def _retire_startup_orphans(self, *args: Any, **kwargs: Any) -> None: ...
