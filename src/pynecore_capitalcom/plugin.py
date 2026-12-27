"""Capital.com integration for PyneCore over the REST v1 API.

Historical and live market data, plus live order execution, share one
REST session and one credential block. The execute path follows the
defensive-reconcile architecture described in
``docs/pynecore/plugin-system/broker/capitalcom-broker-research.md``:
every state transition is PERSIST-FIRST (BrokerStore write before the
REST call), so a process crash mid-dispatch leaves an auditable trail
that ``_recover_in_flight_submissions`` can replay on restart.

This module is the facade — the :class:`CapitalCom` class is composed
from concern-scoped mix-ins (``rest.py``, ``provider.py``,
``streaming.py``, ``execution.py``, ``activity.py``, ``bracket.py``,
``reconcile.py``, ``recovery.py``) plus a shared :class:`_CapitalComBase`
that declares the cross-mix-in surface for static analysers. The
``__init__`` body lives here because it is the only place that owns
*all* the instance state.
"""
import asyncio
import collections
import logging
import threading
from pathlib import Path
from typing import TYPE_CHECKING, Callable

from pynecore.core.broker.models import OrderEvent
from pynecore.core.broker.parked_dispatch import ParkedDispatchResolver
from pynecore.core.broker.protection_guard import ProtectionLevels
from pynecore.types.ohlcv import OHLCV

from ._base import _CapitalComBase
from .activity import _ActivityMixin
from .bracket import _BracketMixin
from .config import CapitalComConfig
from .exceptions import (
    CapitalComError,
    InvalidStopDistanceError,
    InvalidStopMaxValueError,
    InvalidStopMinValueError,
    InvalidTakeProfitDistanceError,
    InvalidTakeProfitMaxValueError,
    InvalidTakeProfitMinValueError,
    OrderNotFoundError,
)
from .execution import _ExecutionMixin
from .foreign import _ForeignExposureMixin
from .identity import _DealIdentityMixin
from .intervention import _LEVEL_EDIT_SETTLE_S, _InterventionMixin
from .helpers import (
    _INHERITED_LOOKUP_INTERVAL_S,
    _UNANNOUNCED_FILL_GRACE_S,
    _WS_VOLUME_BASELINE_BARS,
    _parse_opening_hours_segment,
)
from .models import (
    _ActivityCursor,
    _ForeignExitBlock,
    _HeldEditVerdict,
    _InstrumentRules,
    _activity_fingerprint,
)
from .order_history import _OrderHistoryMixin
from .provider import _ProviderMixin
from .reconcile import _ReconcileMixin
from .recovery import _RecoveryMixin
from .rest import _RestSessionMixin
from .streaming import _StreamingMixin

if TYPE_CHECKING:
    pass

logger = logging.getLogger(__name__)

__all__ = [
    'CapitalCom',
    'CapitalComConfig',
    'CapitalComError',
    'InvalidStopDistanceError',
    'InvalidStopMaxValueError',
    'InvalidStopMinValueError',
    'InvalidTakeProfitDistanceError',
    'InvalidTakeProfitMaxValueError',
    'InvalidTakeProfitMinValueError',
    'OrderNotFoundError',
    # Re-exported for backwards compat with tests that import private
    # helpers from this module path:
    #   ``from pynecore_capitalcom.plugin import _activity_fingerprint``
    #   ``from pynecore_capitalcom.plugin import _parse_opening_hours_segment``
    '_activity_fingerprint',
    '_parse_opening_hours_segment',
]


class CapitalCom(
    _OrderHistoryMixin,
    _RecoveryMixin,
    _InterventionMixin,
    _ForeignExposureMixin,
    _DealIdentityMixin,
    _ReconcileMixin,
    _BracketMixin,
    _ActivityMixin,
    _ExecutionMixin,
    _StreamingMixin,
    _ProviderMixin,
    _RestSessionMixin,
    _CapitalComBase,
):
    """Capital.com plugin for PyneCore.

    Provides historical OHLCV and live WebSocket market data, and live
    order execution over the Capital.com REST v1 API. Data ingest and
    trading share a single REST session, so one credential block serves
    both roles.

    Both account position modes are supported. A one-way (netting)
    account uses the direct execute path; on a hedging-mode account
    ``connect()`` opts into core one-way emulation (``position_port =
    self``) and the Order Sync Engine drives close/reversal/bracket
    through the :class:`~pynecore.core.plugin.broker.PositionPort`
    primitives, presenting Pine one-way semantics over the multi-row
    book. Stop orders and server-side trailing stops are supported. A
    Pine stop-limit order (``limit`` and ``stop``) has no venue
    counterpart: the sync engine watches its stop in software and sends
    the LIMIT when the stop triggers, so the plugin only ever sees plain
    market / limit / stop entries. Partial
    closes are emulated via opposite-direction posts on a netting
    account; on a hedging account a close that asks for part of a row closes
    that row in full, with a warning naming the asked and the closed quantity
    (``DELETE /positions/{dealId}`` is full-row only, see
    :attr:`~CapitalCom.supports_partial_leg_close`). Size changes
    require cancel-and-recreate — order size is not amendable.

    Idempotency is software-upheld via the unified
    :class:`~pynecore.core.broker.storage.BrokerStore` — the generic
    ``order_refs`` table indexes each server-side ``dealReference`` /
    ``dealId`` so the plugin can resolve an activity tail entry back to
    the originating ``client_order_id`` with a single indexed SELECT.
    Execution events are polled from REST (``/positions``,
    ``/workingorders``, ``/history/activity``) since there is no
    WebSocket order channel.
    """

    def __init__(self, *, symbol: str | None = None, timeframe: str | None = None,
                 ohlcv_dir: Path | None = None, config: CapitalComConfig | None = None):
        """
        :param symbol: The symbol to get data for.
        :param timeframe: The timeframe in TradingView format.
        :param ohlcv_dir: The directory to save OHLCV data.
        :param config: Pre-loaded :class:`CapitalComConfig` instance.
        """
        super().__init__(symbol=symbol, timeframe=timeframe,
                         ohlcv_dir=ohlcv_dir, config=config)
        # Explicit raise instead of ``assert``: the check is a startup
        # config-contract gate and must survive ``python -O``.
        if not isinstance(self.config, CapitalComConfig):
            raise TypeError(
                f"CapitalComConfig is required, got {type(self.config).__name__}"
            )

        # REST session state
        self.security_token: str | None = None
        self.cst_token: str | None = None
        self.session_data: dict = {}
        self._session_token_expiry_ts: float = 0.0
        self._security_token_deadline: float = 0.0
        self._cst_token_deadline: float = 0.0
        self._session_lock = threading.RLock()
        # Coordinates login ownership without holding ``_session_lock`` across
        # bootstrap I/O. Waiting callers sleep on the condition and coalesce
        # after a successful owner, while a failed owner leaves the next caller
        # eligible to retry.
        self._session_refresh_lock = threading.RLock()
        self._session_refresh_condition = threading.Condition(
            self._session_refresh_lock
        )
        self._session_login_active = False
        self._session_login_completion = 0
        # Bumped by every successful bootstrap login. The rotation handler
        # uses it to tell apart "another worker rotated tokens via a normal
        # response" (same generation — keep both rotations, last writer
        # wins) from "another worker created a fresh session" (generation
        # advanced — discard our late response, its rotation header
        # belongs to a now-dead session). A snapshot-token comparison
        # cannot distinguish those two cases.
        self._session_generation: int = 0

        # Live WebSocket streaming state
        self._ws = None
        # Set by the WS listener when the server rejects a frame with a
        # session-invalid error code (e.g. a second run on the same account
        # rotated the session out from under this one). ``connect()`` reads
        # it on the next reconnect and forces a fresh login before
        # re-subscribing, so a session collision self-heals instead of
        # looping forever on stale tokens.
        self._ws_session_invalid: bool = False
        self._last_bar_timestamp: int | None = None
        self._last_bar_ohlcv: OHLCV | None = None
        self._update_queue: asyncio.Queue | None = None
        self._listen_task: asyncio.Task | None = None
        self._ping_task: asyncio.Task | None = None
        self._feed_watchdog_task: asyncio.Task | None = None
        # Worker that resolves authoritative REST volume off the
        # listener path and enqueues bars in FIFO order on
        # ``_update_queue``. See :meth:`_volume_backfill_worker_loop`.
        self._volume_backfill_task: asyncio.Task | None = None
        # Internal queue between the listener (``_listen_loop``, the sole
        # producer of raw bid-side ``ohlc.event`` payloads and quote
        # snapshots) and the backfill worker (sole consumer; adds REST
        # volume where it is missing and forwards to ``_update_queue`` in
        # FIFO order).
        self._raw_ohlc_queue: asyncio.Queue | None = None
        # Latest tick quote snapshot, updated by each ``quote`` event and
        # attached to every OHLCV emitted by ``watch_ohlcv`` so the spinner
        # and the per-bar OHLCV log can show ``bid``, ``ask`` and ``spread``.
        self._last_bid: float | None = None
        self._last_ask: float | None = None
        # Wall-clock of the last received WS payload (any destination —
        # ohlc.event, quote, ping pong, etc.). Used by the stale-feed
        # watchdog: when the connection is TCP-alive but the server stops
        # streaming market data, this stamp is the only signal we have.
        self._last_payload_ts: float = 0.0

        # WS-primary volume state. The listener buckets every ``quote``
        # event into ``_ws_quote_buckets`` keyed by the quote's own bar
        # OPEN (derived from its ``timestamp``). The backfill worker
        # consumes the bucket at bar close; REST is only consulted for
        # partial coverage, zero quotes, or values far below the
        # rolling baseline. See :meth:`_volume_backfill_worker_loop`.
        self._ws_quote_buckets: dict[int, int] = {}
        self._ws_coverage_started_at: float = 0.0
        self._ws_volume_baseline: collections.deque[int] = collections.deque(
            maxlen=_WS_VOLUME_BASELINE_BARS,
        )
        self._ws_bad_bar_streak: int = 0
        self._ws_quote_timestamp_warned: bool = False

        # Session calendar cache (populated by ``update_symbol_info``).
        # Until the first call lands a ``SymInfo``, watchdogs treat
        # ``None`` as 24/7 fallback so legacy behaviour is preserved
        # during early init.
        self._sym_info = None
        self._session_grid = None

        # Broker state
        self._account_preferences: dict | None = None
        self._activity_cursor = _ActivityCursor()
        # ``True`` once ``connect()`` reads ``hedgingMode`` from the account
        # preferences; drives the core one-way emulation path (see
        # ``_CapitalComBase._hedging_enabled``).
        self._hedging_enabled: bool = False
        # Per-epic dealing-rules cache.  Capital.com rules are effectively
        # static during a trading session (lot step, min size); the plugin
        # refetches on explicit cache invalidation only.
        self._instrument_rules_cache: dict[str, _InstrumentRules] = {}
        # Monotonic counter bumped at the start of every :meth:`_poll_once`.
        # ``_process_activity`` stamps it alongside ``close_event_yielded_at``
        # so :meth:`_reconcile_snapshot` can tell apart the poll that
        # *created* the breadcrumb (must keep — same stale snapshot is
        # what observed the deal alive while ``/history/activity`` had
        # already reported its close) from a *later* poll where the deal
        # is still observed alive against a freshly fetched snapshot
        # (safe to clear — race did not resolve as a full close). Without
        # this gating the clear runs in the same poll that stamped, which
        # then routes the next-poll disappearance through
        # ``missing_pending_since`` and raises a false
        # :class:`UnexpectedCancelError`.
        self._current_poll_id: int = 0
        self._activity_polled_at: float = 0.0
        # Core disappearance state machine (stamp / clear / grace /
        # dual-signal). Built lazily by :meth:`_disappearance_tracker` —
        # construction reads ``store_ctx``, ``on_unexpected_cancel`` and
        # ``quarantine_sink``, all injected by the runner / CLI after
        # ``__init__``.
        self._disappearance = None
        # Protection-level guard (moved / removed SL/TP detection). Built
        # lazily for the same reason as the disappearance tracker.
        self._protection = None
        self._protection_sizes: dict[str, float] = {}
        self._protection_in_flight: dict[str, int] = {}
        self._protection_written_at: dict[str, float] = {}
        self._own_writes_in_flight: dict[str, int] = {}
        self._failsafe_deal_ids: set[str] = set()
        self._manual_close_reports_sent: set[str] = set()
        self._venue_clock_samples: collections.deque[tuple[float, float, float]] = (
            collections.deque())
        self._own_close_sends: dict[float, float] = {}
        self._level_edits: dict[str, dict[str, tuple[float, str, float, float]]] = {}
        self._netting_pending: dict[str, tuple[float, dict]] = {}
        self._working_attributes_seen: dict[str, tuple] = {}
        self._working_attributes_reported: set[tuple[str, tuple]] = set()
        self._held_edit_verdicts: dict[str, _HeldEditVerdict] = {}
        self._level_edit_settle_s: float = _LEVEL_EDIT_SETTLE_S
        self._held_level_views: dict[str, float] = {}
        self._held_level_changes: dict[str, tuple[ProtectionLevels, int]] = {}
        self._judged_read_started_at: float | None = None
        # Foreign exposure on the run's epic (see ``foreign.py``).
        self._foreign_deals_logged: set[str] = set()
        self._foreign_blocks_reported: set[tuple] = set()
        self._positions_snapshot: tuple[float, dict[str, dict]] | None = None
        self._seen_position_deals: dict[str, tuple[float, str, float]] = {}
        # Deal identity of own entries (see ``identity.py``).
        self._unlisted_fills: dict[str, float] = {}
        self._foreign_exit_blocks: dict[str, _ForeignExitBlock] = {}
        self._foreign_exit_latched: set[str] = set()
        self._netting_retired_orders: dict[str, dict] | None = None
        self._residual_deals_reported: set[str] = set()
        # The bot's own ENTRY_BLOCK causes and their repairs (see
        # ``foreign.py`` and ``order_history.py``).
        self._own_trouble_causes: dict[str, str] = {}
        self._residual_close_sent_at: dict[str, float] = {}
        self._take_over_proof_read_at: float = 0.0
        self._take_over_size_seen: dict[str, tuple[float, float]] = {}
        self._take_over_absent_since: dict[str, float] = {}
        self._closed_deal_read_at: dict[str, float] = {}
        self._unannounced_fills_seen: dict[str, float] = {}
        self._deferred_parks: dict[str, Callable[[], None]] = {}
        # Resolves the entry submissions an earlier process left pending; the
        # engine holds their intents' entries meanwhile (see ``reconcile.py``,
        # ``_resolve_inherited_submissions``). A conclusive absence rejects a
        # row only once it is older than ``fill_report_grace_s``: the venue
        # has published an activity 61 s after its deal, so a younger read
        # may not show the POST's trace yet.
        self._inherited_resolver = ParkedDispatchResolver(
            venue=self.plugin_name, log=logger,
            grace_s=_UNANNOUNCED_FILL_GRACE_S,
            absent_after_s=self.fill_report_grace_s,
            lookup_interval_s=_INHERITED_LOOKUP_INTERVAL_S,
        )
        self._inherited_surplus_reported: set[frozenset[str]] = set()
        self._inherited_surplus_rows: set[str] = set()
        self._absent_without_history_reported: set[str] = set()
        self._restart_held_closes: list[OrderEvent] = []
        self._take_over_held_reported: set[str] = set()
        self._take_over_dispatch_held_reported: set[tuple[str, str]] = set()
