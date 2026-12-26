"""
@pyne
"""
import asyncio
import json
import logging
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone

import httpx
import pytest

import pynecore_capitalcom.activity as activity_module
import pynecore_capitalcom.streaming as streaming_module
from pynecore.core.broker.exceptions import (
    AuthenticationError,
    BracketAttachAfterFillRejectedError,
    BrokerError,
    ExchangeConnectionError,
    ExchangeRateLimitError,
    ExchangeOrderRejectedError,
    VenueWritesQuarantinedError,
)
from pynecore.core.broker.models import (
    CapabilityLevel, DispatchEnvelope, EntryIntent, OrderType, QuarantineKind, Quote,
)
from pynecore.core.broker.native_failsafe_manager import FailsafeHealth, NativeBracketSnapshot
from pynecore.core.broker.one_way_emulator import OneWayEmulator
from pynecore.core.broker.run_identity import RunIdentity
from pynecore.core.broker.storage import BrokerStore
from pynecore.core.broker.idempotency import KIND_MODIFY_EXIT
from pynecore.types.strategy import ADOPTED_STARTUP_EXTRA_KEY

from pynecore_capitalcom import (
    CapitalCom,
    CapitalComConfig,
    CapitalComError,
)
from pynecore_capitalcom.delivery import book_entry
from pynecore_capitalcom.exceptions import CapitalComApiError, HistoricalPricesNotFoundError
from pynecore_capitalcom.helpers import (
    EXTRAS_KEY_DEFERRED_CLOSES,
    EXTRAS_KEY_ENTRY_EXECUTED_UTC,
    EXTRAS_KEY_ENTRY_PRICE_PENDING,
    EXTRAS_KEY_OWN_CLOSES,
    OWN_CLOSE_LEG_OUTLIVED,
    _UNANNOUNCED_FILL_GRACE_S,
    _WS_VOLUME_BASELINE_BARS,
    _is_session_error,
    _parse_iso_timestamp,
)
from pynecore_capitalcom.models import _close_identity
from pynecore_capitalcom.plugin import _activity_fingerprint
from pynecore_capitalcom.rest import _HTTP_CLIENT, _RestSessionMixin


def main():
    pass


class _FakeBroker(CapitalCom):
    """Broker subclass that bypasses the real REST helper.

    The production ``CapitalCom._call`` delegates to ``self(...)``
    (inherited from :class:`CapitalComProvider`) which issues a live HTTP
    request via ``httpx``. Overriding ``_call`` lets the tests inject
    pre-canned responses per endpoint without touching the network layer.
    """

    def __init__(self, *, symbol=None, timeframe=None, ohlcv_dir=None,
                 config=None, responses=None):
        super().__init__(symbol=symbol, timeframe=timeframe,
                         ohlcv_dir=ohlcv_dir, config=config)
        self._responses: dict = responses or {}
        self._calls: list = []

    def _fake_response(self, endpoint, *, data=None, method='post'):
        self._calls.append((endpoint, method, data))
        err = self._responses.get(('error', endpoint, method))
        if err is not None:
            raise err
        value = self._responses.get((endpoint, method), {})
        if isinstance(value, list):
            if not value:
                return {}
            return value.pop(0)
        return value

    def _call_serialized_write(self, endpoint, *, data=None, method='post'):
        return self._fake_response(endpoint, data=data, method=method)

    async def _call(self, endpoint, *, data=None, method='post'):
        return self._fake_response(endpoint, data=data, method=method)


class _LockProbeBroker(CapitalCom):
    def __init__(self, *, config=None):
        super().__init__(config=config)
        self.locked_calls: list[tuple[str, str, dict | None]] = []
        self.raw_calls: list[tuple[str, str, dict | None]] = []

    def _call_with_account_write_lock(
            self, endpoint, *, data=None, method='post',
    ):
        self.locked_calls.append((endpoint, method, data))
        return {'path': 'locked'}

    def __call__(self, endpoint, *, data=None, method='post', _level=0):
        del _level
        self.raw_calls.append((endpoint, method, data))
        return {'path': 'raw'}


def _make_config(**overrides) -> CapitalComConfig:
    defaults = dict(
        demo=True,
        user_email="test@example.com",
        api_key="test-key",
        api_password="test-password",
    )
    defaults.update(overrides)
    return CapitalComConfig(**defaults)


def _open_store_ctx(tmp_path, broker: CapitalCom, *, account_id="test-account"):
    """Helper: open a BrokerStore + RunContext for a broker instance.

    Used by tests that exercise alias-lookup paths (``get_open_orders``).
    The caller is responsible for closing the returned (store, ctx) pair.
    """
    store = BrokerStore(
        tmp_path / "broker.sqlite",
        plugin_name=broker.plugin_name,
    )
    identity = RunIdentity(
        strategy_id="test", symbol="EURUSD", timeframe="60",
        account_id=account_id, label=None,
    )
    ctx = store.open_run(identity, script_source="// test")
    broker.store_ctx = ctx
    return store, ctx


def __test_account_write_lock_identity_ignores_api_key__():
    first = _FakeBroker(config=_make_config(api_key='first-key'))
    second = _FakeBroker(config=_make_config(api_key='second-key'))
    first._account_id = 'capitalcom-demo-shared-account'
    second._account_id = 'capitalcom-demo-shared-account'

    first_lock, first_path = first._account_write_lock()
    second_lock, second_path = second._account_write_lock()

    assert first_lock is second_lock
    assert first_path == second_path


def __test_account_write_lock_requires_resolved_identity__():
    broker = _FakeBroker(config=_make_config())

    with pytest.raises(AuthenticationError, match='identity must be resolved'):
        broker._account_write_lock()


def __test_position_mutations_share_account_write_lock__():
    broker = _LockProbeBroker(config=_make_config())
    broker._account_id = 'capitalcom-demo-account'

    assert asyncio.run(
        _RestSessionMixin._call(
            broker, 'positions', data={'size': 1.0}, method='post',
        )
    ) == {'path': 'locked'}
    assert asyncio.run(
        _RestSessionMixin._call(
            broker, 'positions/deal-1', data={'stopLevel': 1.0}, method='put',
        )
    ) == {'path': 'locked'}
    assert asyncio.run(
        _RestSessionMixin._call(
            broker, 'positions/deal-1', method='delete',
        )
    ) == {'path': 'locked'}
    assert asyncio.run(
        _RestSessionMixin._call(broker, 'positions', method='get')
    ) == {'path': 'raw'}

    assert broker.locked_calls == [
        ('positions', 'post', {'size': 1.0}),
        ('positions/deal-1', 'put', {'stopLevel': 1.0}),
        ('positions/deal-1', 'delete', None),
    ]
    assert broker.raw_calls == [('positions', 'get', None)]


def __test_broker_capabilities_match_dossier__():
    """Capability struct mirrors the research dossier §3."""
    broker = _FakeBroker(config=_make_config())
    caps = broker.get_capabilities()
    assert caps.stop_order is CapabilityLevel.NATIVE
    assert caps.trailing_stop is CapabilityLevel.NATIVE
    assert caps.tp_sl_bracket is CapabilityLevel.NATIVE
    assert caps.partial_qty_bracket_exit is CapabilityLevel.SOFTWARE
    assert caps.partial_qty_bracket_exit_pyramiding is CapabilityLevel.SOFTWARE
    assert caps.oca_cancel is CapabilityLevel.SOFTWARE
    assert caps.amend_order is CapabilityLevel.PARTIAL_NATIVE
    assert caps.cancel_all is CapabilityLevel.SOFTWARE
    assert caps.reduce_only is CapabilityLevel.SOFTWARE
    assert caps.watch_orders is CapabilityLevel.SOFTWARE
    assert caps.fetch_position is CapabilityLevel.NATIVE
    assert caps.idempotency is CapabilityLevel.SOFTWARE


def __test_broker_get_balance_selects_preferred_account__():
    broker = _FakeBroker(config=_make_config(), responses={
        ('accounts', 'get'): {
            'accounts': [
                {'preferred': False, 'currency': 'EUR',
                 'balance': {'available': 1.0}},
                {'preferred': True, 'currency': 'USD',
                 'balance': {'available': 12345.67}},
            ],
        },
    })
    result = asyncio.run(broker.get_balance())
    assert result == {'USD': 12345.67}


def __test_create_session_latches_account_id__(monkeypatch):
    """create_session must populate account_id from the session response.

    The provider-side OHLCV download authenticates via create_session
    well before the broker's get_balance startup probe. The run-identity
    contract validation runs in between, so account_id has to be resolved
    already or the run aborts on the "default" sentinel.
    """
    import pynecore_capitalcom.rest as rest_mod
    monkeypatch.setattr(rest_mod, 'encrypt_password',
                        lambda *a, **kw: 'encrypted')

    sync_responses = {
        ('session/encryptionKey', 'get'): {
            'encryptionKey': 'key', 'timeStamp': 1,
        },
        ('session', 'post'): {'currentAccountId': '9374'},
    }

    class _SyncFakeBroker(CapitalCom):
        def __call__(self, endpoint, *, data=None, method='post'):
            return sync_responses[(endpoint, method.lower())]

    broker = _SyncFakeBroker(config=_make_config())
    assert broker.account_id == 'default'
    broker.create_session()
    assert broker.account_id == 'capitalcom-demo-9374'


def __test_create_session_latches_live_account_id__(monkeypatch):
    """Live host qualifies the account_id with the ``live`` mode tag."""
    import pynecore_capitalcom.rest as rest_mod
    monkeypatch.setattr(rest_mod, 'encrypt_password',
                        lambda *a, **kw: 'encrypted')

    sync_responses = {
        ('session/encryptionKey', 'get'): {
            'encryptionKey': 'key', 'timeStamp': 1,
        },
        ('session', 'post'): {'currentAccountId': '9374'},
    }

    class _SyncFakeBroker(CapitalCom):
        def __call__(self, endpoint, *, data=None, method='post'):
            return sync_responses[(endpoint, method.lower())]

    broker = _SyncFakeBroker(config=_make_config(demo=False))
    broker.create_session()
    assert broker.account_id == 'capitalcom-live-9374'


def __test_broker_get_position_aggregates_same_direction_rows__():
    """Pyramiding creates multiple BUY rows; get_position averages them."""
    broker = _FakeBroker(config=_make_config(), responses={
        ('positions', 'get'): {
            'positions': [
                {'market': {'epic': 'EURUSD'},
                 'position': {'direction': 'BUY', 'size': 1.0,
                              'level': 1.10, 'upl': 5.0, 'leverage': 30}},
                {'market': {'epic': 'EURUSD'},
                 'position': {'direction': 'BUY', 'size': 2.0,
                              'level': 1.12, 'upl': 3.0, 'leverage': 30}},
                {'market': {'epic': 'GBPUSD'},
                 'position': {'direction': 'SELL', 'size': 1.0,
                              'level': 1.25, 'upl': 0.0}},
            ],
        },
    })
    pos = asyncio.run(broker.get_position('EURUSD'))
    assert pos is not None
    assert pos.side == 'long'
    assert pos.size == 3.0
    assert abs(pos.entry_price - (1.10 + 2 * 1.12) / 3) < 1e-9
    assert pos.unrealized_pnl == 8.0


def __test_broker_get_position_returns_none_when_no_row__():
    broker = _FakeBroker(config=_make_config(), responses={
        ('positions', 'get'): {'positions': []},
    })
    assert asyncio.run(broker.get_position('EURUSD')) is None


def __test_broker_get_open_orders_parses_working_orders__(tmp_path):
    """Working orders map to ExchangeOrder; BrokerStore deal_id ref → client_order_id."""
    broker = _FakeBroker(config=_make_config(), responses={
        ('workingorders', 'get'): {
            'workingOrders': [
                {'market': {'epic': 'EURUSD'},
                 'workingOrderData': {
                     'dealId': 'deal_42',
                     'direction': 'BUY',
                     'orderType': 'LIMIT',
                     'orderLevel': 1.0800,
                     'orderSize': 1.5,
                     'createdDateUTC': '2026-04-20T10:00:00',
                 }},
            ],
        },
    })
    store, ctx = _open_store_ctx(tmp_path, broker)
    try:
        ctx.upsert_order(
            'coid-xyz', symbol='EURUSD', side='buy', qty=1.5,
            state='confirmed',
        )
        ctx.add_ref('coid-xyz', 'deal_id', 'deal_42')

        orders = asyncio.run(broker.get_open_orders(symbol='EURUSD'))
    finally:
        ctx.close()
        store.close()
    assert len(orders) == 1
    o = orders[0]
    assert o.id == 'deal_42'
    assert o.side == 'buy'
    assert o.order_type == OrderType.LIMIT
    assert o.qty == 1.5
    assert o.price == 1.08
    assert o.client_order_id == 'coid-xyz'


def __test_broker_hedging_mode_wires_position_port__():
    broker = _FakeBroker(config=_make_config(), responses={
        ('accounts/preferences', 'get'): {'hedgingMode': True},
    })
    asyncio.run(broker._detect_account_mode())
    assert broker._hedging_enabled is True
    assert broker.position_port is broker
    # Reconnect re-entry is idempotent (prefs cached, same wiring).
    asyncio.run(broker._detect_account_mode())
    assert broker.position_port is broker


def __test_broker_one_way_mode_leaves_position_port_none__():
    broker = _FakeBroker(config=_make_config(), responses={
        ('accounts/preferences', 'get'): {'hedgingMode': False},
    })
    asyncio.run(broker._detect_account_mode())
    assert broker._hedging_enabled is False
    assert broker.position_port is None


# noinspection PyProtectedMember
def __test_broker_map_exception_classifies_codes__():
    broker = _FakeBroker(config=_make_config())
    assert isinstance(
        broker._map_exception(
            CapitalComError("API error occured: error.null.api.key"),
        ),
        AuthenticationError,
    )
    assert isinstance(
        broker._map_exception(
            CapitalComError("API error occured: error.too-many.requests"),
        ),
        ExchangeRateLimitError,
    )
    assert isinstance(
        broker._map_exception(
            CapitalComError(
                "API error occured: error.invalid.stoploss.minvalue: 17.146",
            ),
        ),
        ExchangeOrderRejectedError,
    )


# noinspection PyProtectedMember
def __test_map_exception_validation_codes_are_order_rejections__():
    """``error.validation.*`` must classify as an order rejection.

    The venue's synchronous request-validation family (live incident:
    ``error.validation.stop.price`` on a stop entry whose trigger the quote
    already crossed) is a definitive refusal exactly like ``error.invalid.*``.
    Unmapped it escaped as a raw provider error and the engine's generic
    dispatch net killed the whole run over one rejected entry signal.
    """
    broker = _FakeBroker(config=_make_config())
    mapped = broker._map_exception(
        CapitalComError("API error occured: error.validation.stop.price"),
    )
    assert isinstance(mapped, ExchangeOrderRejectedError)
    margin = broker._map_exception(
        CapitalComError("API error occured: error.validation.margin"),
    )
    assert isinstance(margin, InsufficientMarginError)


# noinspection PyProtectedMember
def __test_map_exception_session_token_routes_to_connection_error__():
    """``error.invalid.session.token`` must NOT surface as an order rejection.

    The reactive retry in ``__call__`` recreates the session and retries,
    but if retries are exhausted (or the failure was on a bootstrap
    endpoint the retry path skips), the error reaches ``_map_exception``.
    The code starts with ``error.invalid.``, so the generic prefix branch
    would historically classify it as :class:`ExchangeOrderRejectedError`
    — falsely reporting a dead REST session as a rejected trade. The fix
    is to route session-recreate codes through the retryable branch
    (``ExchangeConnectionError``) before the prefix fallthrough.
    """
    from pynecore.core.broker.exceptions import ExchangeConnectionError

    broker = _FakeBroker(config=_make_config())
    mapped = broker._map_exception(
        CapitalComError("API error occured: error.invalid.session.token"),
    )
    assert isinstance(mapped, ExchangeConnectionError)
    assert not isinstance(mapped, ExchangeOrderRejectedError)


# noinspection PyProtectedMember
def __test_map_exception_venue_backend_timeout_is_a_connection_error__():
    """A leaked Java timeout errorCode must classify as retryable.

    The venue's gateway sometimes surfaces its own backend timeout as a
    raw Java exception class in the errorCode field (live incident:
    ``java.util.concurrent.TimeoutException`` on GET /positions during a
    periodic reconcile). Unmapped it escaped as a raw provider error the
    engine's ``except ExchangeConnectionError`` reconcile guard could not
    catch — one slow venue read crashed the whole run.
    """
    from pynecore.core.broker.exceptions import ExchangeConnectionError

    broker = _FakeBroker(config=_make_config())
    mapped = broker._map_exception(
        CapitalComError(
            "API error occured: java.util.concurrent.TimeoutException",
        ),
    )
    assert isinstance(mapped, ExchangeConnectionError)
    assert not isinstance(mapped, ExchangeOrderRejectedError)


# noinspection PyProtectedMember
def __test_broker_map_exception_falls_through_to_broker_base__():
    """Stdlib ``ConnectionError`` must be mapped by ``BrokerPlugin._map_exception``.

    Capital.com's ``_map_exception`` only handles ``httpx`` transport errors
    and ``CapitalComError`` payloads itself; everything else falls through
    via ``super()``. The MRO from the Capital.com mix-in must reach the
    ``BrokerPlugin`` base — any intermediate class declaring an ``...``
    stub for ``_map_exception`` would silently break this fallthrough and
    classify a connection drop as ``None`` (re-raise as-is) instead of
    :class:`ExchangeConnectionError`.
    """
    from pynecore.core.broker.exceptions import ExchangeConnectionError

    broker = _FakeBroker(config=_make_config())
    mapped = broker._map_exception(ConnectionError("peer reset"))
    assert isinstance(mapped, ExchangeConnectionError)


def __test_watch_orders_is_async_iterator__():
    """watch_orders is advertised as True in capabilities, so it must exist as
    an async generator callable — not a NotImplementedError stub."""
    broker = _FakeBroker(config=_make_config())
    import inspect
    assert inspect.isasyncgenfunction(broker.watch_orders)


# =======================================================================
# Execute-path unit tests — exercise every ``execute_*`` method against a
# mocked ``_call`` to verify PERSIST-FIRST ordering, state transitions,
# and error taxonomy.
# =======================================================================

from pynecore.core.broker.exceptions import (  # noqa: E402
    OrderDispositionUnknownError,
    UnexpectedCancelError,
    InsufficientMarginError,
)
from pynecore.core.broker.models import (  # noqa: E402
    CancelDispositionOutcome,
    CancelIntent, CloseIntent, ExitIntent, LegType, OrderStatus,
)
from pynecore_capitalcom import (  # noqa: E402
    InvalidStopDistanceError,
    InvalidStopMaxValueError,
    InvalidStopMinValueError,
    InvalidTakeProfitDistanceError,
    InvalidTakeProfitMaxValueError,
    InvalidTakeProfitMinValueError,
    OrderNotFoundError,
)

_RULES_RESP = {
    'dealingRules': {
        'minStepDistance': {'value': 0.01},
        'minSizeIncrement': {'value': 0.01},
        'minDealSize': {'value': 0.01},
        'minNormalStopOrLimitDistance': {'value': 0.0001},
    },
    'instrument': {'lotSize': 0.01},
}


def _make_broker(tmp_path, *, responses=None, config=None):
    """Construct a _FakeBroker with an opened BrokerStore and a pre-seeded
    ``markets/EURUSD`` response so :meth:`_get_instrument_rules` always has
    something to return without every test re-declaring the fixture."""
    resp: dict = {('markets/EURUSD', 'get'): _RULES_RESP}
    if responses:
        resp.update(responses)
    broker = _FakeBroker(config=config or _make_config(), responses=resp)
    broker._account_id = 'capitalcom-demo-test-account'
    store, ctx = _open_store_ctx(tmp_path, broker)
    return broker, store, ctx


def _entry_envelope(symbol='EURUSD', qty=1.0,
                    order_type=OrderType.MARKET,
                    limit=None, stop=None, pine_id='Long', side='buy'):
    return DispatchEnvelope(
        intent=EntryIntent(
            pine_id=pine_id, symbol=symbol, side=side, qty=qty,
            order_type=order_type, limit=limit, stop=stop,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )


def __test_execute_entry_market_happy_path__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'post'): {'dealReference': 'o-ref'},
        ('confirms/o-ref', 'get'): {
            'dealStatus': 'ACCEPTED', 'status': 'OPEN',
            'dealId': 'deal42', 'level': 1.1005, 'size': 1.0,
        },
    })
    env = _entry_envelope()
    result = asyncio.run(broker.execute_entry(env))
    assert len(result) == 1
    eo = result[0]
    assert eo.id == 'deal42'
    assert eo.status == OrderStatus.FILLED
    assert eo.filled_qty == 1.0
    assert eo.average_fill_price == 1.1005
    row = ctx.get_order(eo.client_order_id)
    assert row is not None
    assert row.state == 'confirmed'
    assert row.exchange_order_id == 'deal42'
    assert ctx.find_by_ref('deal_id', 'deal42') is not None
    store.close()


def __test_execute_entry_limit_creates_working_order__(tmp_path):
    broker, store, _ = _make_broker(tmp_path, responses={
        ('workingorders', 'post'): {'dealReference': 'wo-ref'},
        ('confirms/wo-ref', 'get'): {
            'dealStatus': 'ACCEPTED', 'status': 'OPEN', 'dealId': 'w1',
        },
    })
    env = _entry_envelope(order_type=OrderType.LIMIT, limit=1.2000)
    result = asyncio.run(broker.execute_entry(env))
    assert result[0].order_type == OrderType.LIMIT
    assert result[0].status == OrderStatus.OPEN  # working order, not filled
    # POST body must carry level + type
    call = [c for c in broker._calls if c[0] == 'workingorders' and c[1] == 'post'][0]
    assert call[2]['level'] == 1.2000
    assert call[2]['type'] == 'LIMIT'
    store.close()


def __test_execute_entry_no_deal_reference_parks_as_unknown__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'post'): {},  # no dealReference
    })
    env = _entry_envelope()
    with pytest.raises(OrderDispositionUnknownError) as exc:
        asyncio.run(broker.execute_entry(env))
    assert exc.value.client_order_id.startswith('test-')
    row = ctx.get_order(exc.value.client_order_id)
    assert row is not None and row.state == 'disposition_unknown'
    store.close()


def __test_execute_entry_rejected_margin_maps_to_margin_error__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'post'): {'dealReference': 'ref'},
        ('confirms/ref', 'get'): {
            'dealStatus': 'REJECTED', 'reason': 'Insufficient margin',
        },
    })
    env = _entry_envelope()
    with pytest.raises(InsufficientMarginError):
        asyncio.run(broker.execute_entry(env))
    # The row is persisted as rejected and closed: no live order remains.
    assert list(ctx.iter_live_orders()) == []
    rows = ctx._store._conn.execute(
        "SELECT state, closed_ts_ms FROM orders",
    ).fetchall()
    assert [(row['state'], row['closed_ts_ms'] is not None) for row in rows] == [
        ('rejected', True),
    ]
    store.close()


def __test_execute_entry_synchronous_api_reject_is_not_a_crash__(tmp_path):
    """A parsed API error on the entry POST is a definitive reject.

    The venue evaluated and refused the request synchronously — nothing
    landed — so the hook must surface :class:`ExchangeOrderRejectedError`
    (the engine turns an ENTRY reject into a non-halting skip) instead of
    letting the raw provider error escape into the generic dispatch net,
    which kills the run.
    """
    from pynecore_capitalcom.exceptions import CapitalComApiError

    broker, store, _ = _make_broker(tmp_path, responses={
        ('error', 'workingorders', 'post'): CapitalComApiError(
            "API error occured: error.validation.stop.price",
            error_code='error.validation.stop.price',
        ),
    })
    env = _entry_envelope(order_type=OrderType.STOP, stop=1.2050)
    with pytest.raises(ExchangeOrderRejectedError) as exc:
        asyncio.run(broker.execute_entry(env))
    assert isinstance(exc.value.__cause__, CapitalComApiError)
    store.close()


@pytest.mark.parametrize(("order_type", "levels", "code", "crossed"), [
    (OrderType.STOP, {'stop': 1.2050}, 'error.validation.stop.price', True),
    (OrderType.LIMIT, {'limit': 1.2050}, 'error.validation.limit.price', True),
    (OrderType.LIMIT, {'limit': 1.2050}, 'error.validation.stop.price', False),
    (OrderType.STOP, {'stop': 1.2050}, 'error.validation.size', False),
])
def __test_execute_entry_crossed_working_order_reject_flags_level_crossed__(
        tmp_path, order_type, levels, code, crossed,
):
    """A working-order entry refused for its crossed level carries ``level_crossed``.

    Measured on the demo: a STOP on the triggered side of the quote is
    refused with ``error.validation.stop.price``, a marketable LIMIT with
    ``error.validation.limit.price``. The flag lets the engine send the entry
    at market, as Pine fills a crossed entry at once; any other code, or the
    code of the other order type, is a plain reject.
    """
    from pynecore_capitalcom.exceptions import CapitalComApiError

    broker, store, _ = _make_broker(tmp_path, responses={
        ('error', 'workingorders', 'post'): CapitalComApiError(
            f"API error occured: {code}", error_code=code,
        ),
    })
    env = _entry_envelope(order_type=order_type, **levels)
    with pytest.raises(ExchangeOrderRejectedError) as exc:
        asyncio.run(broker.execute_entry(env))
    assert exc.value.level_crossed is crossed
    store.close()


def __test_execute_entry_unparseable_response_parks_as_unknown__(tmp_path):
    """An unparseable POST response body leaves the disposition unknown.

    The request may have landed (only the body was unreadable), so the hook
    must park the dispatch for recovery, never classify it as a reject.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions', 'post'): CapitalComError(
            "JSON Error: <html>gateway hiccup</html>",
        ),
    })
    env = _entry_envelope()
    with pytest.raises(OrderDispositionUnknownError) as exc:
        asyncio.run(broker.execute_entry(env))
    row = ctx.get_order(exc.value.client_order_id)
    assert row is not None and row.state == 'disposition_unknown'
    store.close()


def __test_execute_entry_confirms_api_error_parks_as_unknown__(tmp_path):
    """A provider error on the confirms READ must not crash the run.

    The POST already went out, so the outcome is unverified — park for
    recovery exactly like a transport failure on the same read.
    """
    from pynecore_capitalcom.exceptions import CapitalComApiError

    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'post'): {'dealReference': 'ref-x'},
        ('error', 'confirms/ref-x', 'get'): CapitalComApiError(
            "API error occured: error.service.unavailable",
            error_code='error.service.unavailable',
        ),
    })
    env = _entry_envelope()
    with pytest.raises(OrderDispositionUnknownError) as exc:
        asyncio.run(broker.execute_entry(env))
    row = ctx.get_order(exc.value.client_order_id)
    assert row is not None and row.state == 'disposition_unknown'
    store.close()


def __test_execute_entry_confirms_not_found_parks_as_unknown__(tmp_path):
    """A 404 dealReference on the confirms READ is ambiguous, not a reject.

    The POST already went out and the venue may well have executed it —
    the confirm ledger just has not indexed the reference yet (observed
    live: the deal filled while the GET 404ed, and treating the miss as a
    terminal reject retried the entry into a duplicate). Park for
    recovery like every other ambiguous confirms READ.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'post'): {'dealReference': 'ref-nf'},
        ('error', 'confirms/ref-nf', 'get'): OrderNotFoundError(
            "API error occured: error.not-found.dealReference",
            ref_type='deal_reference',
        ),
    })
    env = _entry_envelope()
    with pytest.raises(OrderDispositionUnknownError) as exc:
        asyncio.run(broker.execute_entry(env))
    row = ctx.get_order(exc.value.client_order_id)
    assert row is not None and row.state == 'disposition_unknown'
    store.close()


def __test_execute_entry_quantizes_qty_to_lot_step__(tmp_path):
    broker, store, _ = _make_broker(tmp_path, responses={
        ('positions', 'post'): {'dealReference': 'r'},
        ('confirms/r', 'get'): {
            'dealStatus': 'ACCEPTED', 'status': 'OPEN',
            'dealId': 'd', 'level': 1.0, 'size': 1.24,
        },
    })
    env = _entry_envelope(qty=1.237)  # lot_step=0.01 → 1.24
    asyncio.run(broker.execute_entry(env))
    call = [c for c in broker._calls if c[0] == 'positions' and c[1] == 'post'][0]
    assert abs(call[2]['size'] - 1.24) < 1e-9
    store.close()


def __test_execute_exit_full_bracket_returns_two_legs__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'attach'},
        ('confirms/attach', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    # Seed: confirmed entry row for Long
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L',
                     extras={'kind': 'position'})
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='TP_SL', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.2, sl_price=1.05,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    legs = asyncio.run(broker.execute_exit(env))
    assert len(legs) == 2
    assert legs[0].id.endswith(':tp') and legs[1].id.endswith(':sl')
    assert legs[0].reduce_only is True and legs[1].reduce_only is True
    store.close()


def _venue_positions(*rows):
    return {'positions': [
        {'market': {'epic': 'EURUSD'}, 'position': dict(row)} for row in rows
    ]}


def __test_execute_exit_inside_a_deal_protects_the_whole_deal__(tmp_path):
    """An exit that ends inside a deal never halts the run.

    A whole-row exit smaller than the deal the venue holds cannot be
    expressed on a whole-deal bracket. It only arises while the Pine book
    lags the venue, so the deal is protected whole rather than left bare,
    and the shortfall is journaled.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'get'): _venue_positions(
            {'dealId': 'deal-L', 'size': 2.0, 'direction': 'BUY'},
        ),
        ('positions/deal-L', 'put'): {'dealReference': 'attach'},
        ('confirms/attach', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=2.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L', extras={'kind': 'position'})
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Partial', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.2,  # qty < live row size
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    legs = asyncio.run(broker.execute_exit(env))
    assert [leg.id for leg in legs] == ['deal-L:tp']
    assert [c[0] for c in broker._calls if c[1] == 'put'] == ['positions/deal-L']
    kinds = [row['kind'] for row in ctx._store._conn.execute(
        "SELECT kind FROM events").fetchall()]
    assert 'bracket_covers_more_than_intent' in kinds
    store.close()


def __test_execute_exit_after_a_netting_reversal_attaches_the_bracket__(tmp_path):
    """A reversal's order size is not the size the venue kept.

    Flipping long 2.0 to short 1.0 posts one ``SELL 3.0``; the netting
    account closes the old row and opens a 1.0-unit one. The exit that
    protects it covers the whole row, so it must go out — comparing it
    against the submitted 3.0 halted the bot on a script core had cleared.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'get'): _venue_positions(
            {'dealId': 'deal-S', 'size': 1.0, 'direction': 'SELL'},
        ),
        ('positions/deal-S', 'put'): {'dealReference': 'attach'},
        ('confirms/attach', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='sell', qty=3.0,
                     state='confirmed', pine_entry_id='Short',
                     exchange_order_id='deal-S', extras={'kind': 'position'})
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Short-X', from_entry='Short', symbol='EURUSD',
            side='buy', qty=1.0, tp_price=1.05, sl_price=1.2,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    legs = asyncio.run(broker.execute_exit(env))
    assert len(legs) == 2
    assert [call for call in broker._calls
            if call[0] == 'positions/deal-S' and call[1] == 'put']
    store.close()


def __test_execute_exit_does_not_reject_when_the_venue_lost_the_row__(tmp_path):
    """An absent row proves nothing about partiality.

    Halting here would turn a stale dealId — which the PUT reports as a
    not-found with its own recovery — into a manual-intervention stop.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'get'): _venue_positions(),
        ('positions/deal-L', 'put'): {'dealReference': 'attach'},
        ('confirms/attach', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=2.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L', extras={'kind': 'position'})
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Long-X', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.2, sl_price=1.05,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    assert len(asyncio.run(broker.execute_exit(env))) == 2
    store.close()


def __test_execute_exit_trailing_with_activation_defers_put__(tmp_path):
    # body stays empty (trail_price present, no tp/sl), so no PUT is issued.
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L', extras={'kind': 'position'})
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Trail', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, trail_offset=0.0050, trail_price=1.15,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    legs = asyncio.run(broker.execute_exit(env))
    assert len(legs) == 1  # only SL leg synthesized
    # No PUT issued since body empty
    assert not any(c[0] == 'positions/deal-L' and c[1] == 'put'
                   for c in broker._calls)
    # SL row carries pending trail_state
    sl_row = ctx.get_order(legs[0].client_order_id)
    assert sl_row.extras.get('trail_state') == 'pending'
    store.close()


def __test_get_instrument_rules_ttl_expiry_refetches__(tmp_path, monkeypatch):
    """Cache honours the TTL: a stale entry forces a re-fetch instead of
    indefinite reuse."""
    broker, store, _ = _make_broker(tmp_path)
    monkeypatch.setattr(
        'pynecore_capitalcom.provider._INSTRUMENT_RULES_TTL_S', 30.0,
    )
    fake_now = {'t': 1_000_000.0}
    monkeypatch.setattr(
        'pynecore_capitalcom.provider.epoch_time', lambda: fake_now['t'],
    )
    asyncio.run(broker._get_instrument_rules('EURUSD'))
    fetch_calls = [c for c in broker._calls if c[0] == 'markets/EURUSD']
    assert len(fetch_calls) == 1
    fake_now['t'] += 5.0
    asyncio.run(broker._get_instrument_rules('EURUSD'))
    assert len([c for c in broker._calls if c[0] == 'markets/EURUSD']) == 1
    fake_now['t'] += 60.0
    asyncio.run(broker._get_instrument_rules('EURUSD'))
    assert len([c for c in broker._calls if c[0] == 'markets/EURUSD']) == 2
    store.close()


def _rules_resp_with_snapshot(bid: float, offer: float) -> dict:
    """Variant of :data:`_RULES_RESP` carrying a ``snapshot`` block so the
    plugin's pre-check can read a live mid quote during pre-validation tests."""
    return {**_RULES_RESP, 'snapshot': {'bid': bid, 'offer': offer}}


def __test_get_quote_reads_a_fresh_snapshot__(tmp_path):
    """``get_quote`` returns the market snapshot's bid and offer, read fresh
    on every call (never a cached or streamed value)."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.10000, 1.10002),
    })
    assert asyncio.run(broker.get_quote('EURUSD')) == Quote(bid=1.10000, ask=1.10002)
    assert asyncio.run(broker.get_quote('EURUSD')) == Quote(bid=1.10000, ask=1.10002)
    assert len([c for c in broker._calls if c[0] == 'markets/EURUSD']) == 2
    assert broker.get_capabilities().stop_limit_order is CapabilityLevel.SOFTWARE


def __test_get_quote_without_a_snapshot_is_unknown__(tmp_path):
    """A market reply without a tradable snapshot gives no quote."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _RULES_RESP,
    })
    assert asyncio.run(broker.get_quote('EURUSD')) is None


def __test_execute_exit_pre_validates_sl_distance__(tmp_path):
    """SL closer than ``minNormalStopOrLimitDistance`` from the live mid
    raises before any PUT is issued."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.10000, 1.10002),
        ('positions/deal-L', 'put'): {'dealReference': 'attach'},
        ('confirms/attach', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    # min_stop_or_limit_distance from _RULES_RESP = 0.0001; mid = 1.10001;
    # SL at 1.10005 → distance 0.00004 < 0.0001 ⇒ rejected.
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L',
                     extras={'kind': 'position'})
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='SL', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.10005,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    # The parent position is already open, so the pre-check reject must
    # surface as a bracket-attach reject (defensive-close contract), not a
    # raw distance error which the engine treats as fatal on the exit path.
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(broker.execute_exit(env))
    assert exc.value.position_deal_id == 'deal-L'
    cause = exc.value.__cause__
    assert isinstance(cause, InvalidStopDistanceError)
    assert abs(cause.min_distance - 0.0001) < 1e-9
    # The long's SL sits ABOVE the live mid: already triggered, so the
    # defensive close is Pine's immediate stop exit.
    assert exc.value.level_crossed is True
    assert not any(
        c[0] == 'positions/deal-L' and c[1] == 'put' for c in broker._calls
    ), "PUT must not be issued when pre-check rejects"
    store.close()


def __test_execute_exit_pre_validates_tp_distance__(tmp_path):
    """TP closer than the symmetric minimum raises
    :class:`InvalidTakeProfitDistanceError` before any PUT."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.10000, 1.10002),
        ('positions/deal-L', 'put'): {'dealReference': 'attach'},
        ('confirms/attach', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L',
                     extras={'kind': 'position'})
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='TP', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.10003,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(broker.execute_exit(env))
    assert exc.value.position_deal_id == 'deal-L'
    cause = exc.value.__cause__
    assert isinstance(cause, InvalidTakeProfitDistanceError)
    assert abs(cause.min_distance - 0.0001) < 1e-9
    # A long's TP above the mid is merely too close, not triggered.
    assert exc.value.level_crossed is False
    assert not any(
        c[0] == 'positions/deal-L' and c[1] == 'put' for c in broker._calls
    )
    store.close()


def __test_execute_exit_pre_check_uses_live_mid_not_entry_fill__(tmp_path):
    """When price has drifted away from the entry, a valid SL near current
    mid must NOT be rejected on the basis of distance to ``confirm_level``."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        # Entry filled at 1.10000, market now at 1.11000 — SL at 1.10900
        # is 100 pips from the entry but only 10 pips from the live mid;
        # min distance is 0.0001 so this is well above the floor.
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.10999, 1.11001),
        ('positions/deal-L', 'put'): {'dealReference': 'attach'},
        ('confirms/attach', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L',
                     extras={'kind': 'position', 'confirm_level': 1.10000})
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='SL', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.10900,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    legs = asyncio.run(broker.execute_exit(env))
    assert any(leg.id.endswith(':sl') for leg in legs)
    assert any(
        c[0] == 'positions/deal-L' and c[1] == 'put' for c in broker._calls
    ), "PUT must be issued when SL distance is valid against live mid"
    store.close()


def __test_modify_exit_pre_validates_distance__(tmp_path):
    """``modify_exit`` runs the same proactive distance check before PUT."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.20000, 1.20002),
        ('positions/deal-L', 'put'): {'dealReference': 'amend'},
        ('confirms/amend', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L',
                     extras={'kind': 'position'})
    # mid = 1.20001; new SL = 1.19996 → distance 0.00005 < 0.0001 ⇒ rejected.
    old_intent = ExitIntent(
        pine_id='Br', from_entry='Long', symbol='EURUSD',
        side='sell', qty=1.0, sl_price=1.19500, tp_price=1.20800,
    )
    new_intent = ExitIntent(
        pine_id='Br', from_entry='Long', symbol='EURUSD',
        side='sell', qty=1.0, sl_price=1.19996, tp_price=1.20800,
    )
    old_env = DispatchEnvelope(
        intent=old_intent, run_tag='test', bar_ts_ms=1700000000000,
    )
    new_env = DispatchEnvelope(
        intent=new_intent, run_tag='test', bar_ts_ms=1700000000000,
    )
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(broker.modify_exit(old_env, new_env))
    assert isinstance(exc.value.__cause__, InvalidStopDistanceError)
    assert exc.value.level_crossed is False
    assert not any(
        c[0] == 'positions/deal-L' and c[1] == 'put' for c in broker._calls
    )
    store.close()


def __test_modify_exit_pre_check_triggered_stop_is_level_crossed__(tmp_path):
    """An amend that moves a long's SL just above the live mid is already
    triggered: the bracket-amend reject carries ``level_crossed``."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.20000, 1.20002),
        ('positions/deal-L', 'put'): {'dealReference': 'amend'},
        ('confirms/amend', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L',
                     extras={'kind': 'position'})
    old_env = DispatchEnvelope(intent=ExitIntent(
        pine_id='Br', from_entry='Long', symbol='EURUSD',
        side='sell', qty=1.0, sl_price=1.19500, tp_price=1.20800,
    ), run_tag='test', bar_ts_ms=1700000000000)
    new_env = DispatchEnvelope(intent=ExitIntent(
        pine_id='Br', from_entry='Long', symbol='EURUSD',
        side='sell', qty=1.0, sl_price=1.20004, tp_price=1.20800,
    ), run_tag='test', bar_ts_ms=1700000000000)
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(broker.modify_exit(old_env, new_env))
    assert isinstance(exc.value.__cause__, InvalidStopDistanceError)
    assert exc.value.level_crossed is True
    store.close()


def __test_get_instrument_rules_prefers_normal_distance_over_controlled_risk__(tmp_path):
    """Capital.com brackets are normal stops; the wider guaranteed-stop
    minimums (``minControlledRiskStopDistance`` / ``minGuaranteedStopDistance``)
    must NOT shadow ``minNormalStopOrLimitDistance``, and must not be used
    as a fallback either — pre-rejecting a valid normal bracket would skip
    a live SL/TP attach."""
    broker, store, _ = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): {
            'dealingRules': {
                'minStepDistance': {'value': 0.01},
                'minSizeIncrement': {'value': 0.01},
                'minDealSize': {'value': 0.01},
                'minNormalStopOrLimitDistance': {'value': 0.0001},
                'minControlledRiskStopDistance': {'value': 0.0050},
            },
            'instrument': {'lotSize': 0.01},
        },
    })
    rules = asyncio.run(broker._get_instrument_rules('EURUSD'))
    assert abs(rules.min_stop_or_limit_distance - 0.0001) < 1e-12
    store.close()


def __test_get_instrument_rules_parses_percentage_distance_unit__(tmp_path):
    """The venue quotes ``minStopOrProfitDistance`` with a PERCENTAGE unit
    on every observed market (BTCUSD/EURUSD/GOLD/US500, measured live);
    the value+unit pair must be parsed together and converted to a
    price-space distance against the reference price."""
    broker, store, _ = _make_broker(tmp_path, responses={
        ('markets/BTCUSD', 'get'): {
            'dealingRules': {
                'minStepDistance': {'value': 0.05, 'unit': 'POINTS'},
                'minSizeIncrement': {'value': 0.0001},
                'minDealSize': {'value': 0.0001},
                'minStopOrProfitDistance': {'value': 0.01, 'unit': 'PERCENTAGE'},
                'minGuaranteedStopDistance': {'value': 0.5, 'unit': 'PERCENTAGE'},
            },
            'instrument': {'lotSize': 0.0001},
        },
    })
    rules = asyncio.run(broker._get_instrument_rules('BTCUSD'))
    assert abs(rules.min_stop_or_limit_distance - 0.01) < 1e-12
    assert rules.min_stop_or_limit_distance_unit == 'PERCENTAGE'
    # 0.01% of a 100_000 reference = 10.0 price units.
    assert abs(rules.min_bracket_distance_at(100_000.0) - 10.0) < 1e-9
    store.close()


def __test_get_instrument_rules_ignores_guaranteed_stop_only_market__(tmp_path):
    """A market quoting ONLY guaranteed-stop minimums yields a 0.0 distance
    (pre-check no-op) — the REST round-trip stays the authoritative gate
    instead of the much wider guaranteed minimum skipping valid brackets."""
    broker, store, _ = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): {
            'dealingRules': {
                'minStepDistance': {'value': 0.01},
                'minSizeIncrement': {'value': 0.01},
                'minDealSize': {'value': 0.01},
                'minGuaranteedStopDistance': {'value': 0.25, 'unit': 'PERCENTAGE'},
                'minControlledRiskStopDistance': {'value': 0.0050},
            },
            'instrument': {'lotSize': 0.01},
        },
    })
    rules = asyncio.run(broker._get_instrument_rules('EURUSD'))
    assert rules.min_stop_or_limit_distance == 0.0
    assert rules.min_bracket_distance_at(1.1) == 0.0
    store.close()


def __test_execute_exit_pre_validates_percentage_distance__(tmp_path):
    """PERCENTAGE minimum converts against the live mid: on a BTC-like
    market (min 0.01%, mid 100_000 → 10.0) an SL 5.0 away is pre-rejected
    with the converted price-space minimum on the error."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): {
            'dealingRules': {
                'minStepDistance': {'value': 0.05, 'unit': 'POINTS'},
                'minSizeIncrement': {'value': 0.0001},
                'minDealSize': {'value': 0.0001},
                'minStopOrProfitDistance': {'value': 0.01, 'unit': 'PERCENTAGE'},
            },
            'instrument': {'lotSize': 0.0001},
            'snapshot': {'bid': 99_999.0, 'offer': 100_001.0},
        },
        ('positions/deal-L', 'put'): {'dealReference': 'attach'},
        ('confirms/attach', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L',
                     extras={'kind': 'position'})
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='SL', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=99_995.0,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(broker.execute_exit(env))
    cause = exc.value.__cause__
    assert isinstance(cause, InvalidStopDistanceError)
    assert abs(cause.min_distance - 10.0) < 1e-9
    assert not any(
        c[0] == 'positions/deal-L' and c[1] == 'put' for c in broker._calls
    ), "PUT must not be issued when the percentage pre-check rejects"
    store.close()


def __test_execute_close_full_deletes_position__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'delete'): {},
    })
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L', extras={'kind': 'position'})
    env = DispatchEnvelope(
        intent=CloseIntent(
            pine_id='Long', symbol='EURUSD', side='sell', qty=1.0,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    result = asyncio.run(broker.execute_close(env))
    assert result.id == 'deal-L'
    # DELETE called
    assert any(c[0] == 'positions/deal-L' and c[1] == 'delete'
               for c in broker._calls)
    store.close()


def __test_execute_close_over_an_in_flight_delete_is_a_skip_not_a_reject__(tmp_path):
    """A close finding only ``closing`` rows declines instead of rejecting.

    A DELETE mirrors its target row to ``closing`` until the activity
    confirm lands (~a minute on Capital.com). A close re-issued inside
    that window (the engine's stale-sync reversal redispatch, or a keyed
    close racing the settle) must not report a venue reject — the whole
    owned exposure is already being flattened, so the plugin declines
    with a non-counting skip and no venue call.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={})
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='closing', pine_entry_id='Long',
                     exchange_order_id='deal-L', extras={'kind': 'position'})
    env = DispatchEnvelope(
        intent=CloseIntent(
            pine_id='__pyne_reversal_close__S', symbol='EURUSD',
            side='sell', qty=1.0, synthetic_kind='reversal_close',
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(broker.execute_close(env))
    assert exc.value.reason == 'close_already_in_flight'
    assert not any(c[1] == 'delete' for c in broker._calls)
    store.close()


def __test_execute_close_scoped_to_another_entry_still_rejects__(tmp_path):
    """The in-flight decline honours keyed-close ownership scope.

    A ``closing`` row belonging to a DIFFERENT Pine entry must not
    satisfy a keyed close: that close owns no exposure at all. It
    declines as ``nothing_to_close`` (non-halting; the book is flat for
    that key) — the scope property is that the other entry's row is
    never touched.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={})
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='closing', pine_entry_id='Long',
                     exchange_order_id='deal-L', extras={'kind': 'position'})
    env = DispatchEnvelope(
        intent=CloseIntent(
            pine_id='Other', symbol='EURUSD', side='sell', qty=1.0,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    with pytest.raises(OrderSkippedByPlugin, match='nothing to close'):
        asyncio.run(broker.execute_close(env))
    assert not any(call[1] in {'delete', 'post'} for call in broker._calls)
    other = ctx.get_order('coid-entry')
    assert other is not None and other.state == 'closing'
    store.close()


def __test_synthetic_partial_bracket_close_routes_through_execute_close__(tmp_path):
    """The engine's synthetic partial-bracket close key survives execute_close.

    The Slice B WATCH-phase dispatch (_dispatch_partial_bracket_close in
    the sync engine) synthesises a CloseIntent whose ``pine_id`` is
    ``__pyne_partial_trigger__{exit_id}\\0{from_entry}\\0{leg_kind}`` — the
    NUL delimiter makes it collision-free against the script's own keys.
    The plugin's execute_close must handle that key transparently: the
    target-resolve is symbol-scoped (``iter_live_orders(symbol=...)``), not
    pine_id-scoped, and the NUL-bearing pine_id must not break COID
    construction (``envelope.client_order_id(KIND_CLOSE)``). This pins that
    the synthetic close reaches the broker and flattens the position.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'delete'): {},
    })
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L', extras={'kind': 'position'})
    synthetic_pine_id = '__pyne_partial_trigger__exit_tp\x00Long\x00tp_partial'
    env = DispatchEnvelope(
        intent=CloseIntent(
            pine_id=synthetic_pine_id, symbol='EURUSD', side='sell', qty=1.0,
            synthetic_kind='partial_trigger', target_entry_id='Long',
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    result = asyncio.run(broker.execute_close(env))
    assert result.id == 'deal-L'
    assert any(c[0] == 'positions/deal-L' and c[1] == 'delete'
               for c in broker._calls)
    store.close()


# === §2.6.7 native fail-safe dispatcher (publish_native_failsafe_sl) ===
#
# Capital.com PUT /positions/{dealId} is full-replacement (verified on demo
# 2026-05-29): an omitted bracket field is cleared. The body-builder always
# sends an explicit stopLevel (float or null) so the body is never empty.

def _failsafe_snapshot(*, stop_level=1.0900, profit_level=None,
                       trailing_stop=None, ref='coid-entry', generation=1):
    return NativeBracketSnapshot(
        parent_entry_dispatch_ref=ref, symbol='EURUSD', parent_side='long',
        stop_level=stop_level, profit_level=profit_level,
        trailing_stop=trailing_stop, generation=generation,
    )


def _seed_failsafe_entry(ctx, *, exchange_order_id='deal-L'):
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=2.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id=exchange_order_id,
                     extras={'kind': 'position'})


def __test_failsafe_sl_puts_stop_on_resolved_dealid__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'r1'},
        ('confirms/r1', 'get'): {'dealStatus': 'ACCEPTED', 'status': 'AMENDED'},
    })
    _seed_failsafe_entry(ctx)
    asyncio.run(broker.publish_native_failsafe_sl(_failsafe_snapshot(stop_level=1.09)))
    put = next(c for c in broker._calls
               if c[0] == 'positions/deal-L' and c[1] == 'put')
    assert put[2] == {'stopLevel': 1.09}
    store.close()


def __test_failsafe_sl_clear_sends_explicit_null_not_empty_body__(tmp_path):
    # stop_level=None means "remove the SL"; the body must still be non-empty
    # (an empty body is a SKIP, not a clear) so stopLevel is sent as null.
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'r1'},
        ('confirms/r1', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    _seed_failsafe_entry(ctx)
    asyncio.run(broker.publish_native_failsafe_sl(
        _failsafe_snapshot(stop_level=None, profit_level=1.20)))
    put = next(c for c in broker._calls
               if c[0] == 'positions/deal-L' and c[1] == 'put')
    assert put[2] == {'stopLevel': None, 'profitLevel': 1.20}
    store.close()


def __test_failsafe_sl_full_replacement_carries_tp_and_trailing__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'r1'},
        ('confirms/r1', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    _seed_failsafe_entry(ctx)
    asyncio.run(broker.publish_native_failsafe_sl(
        _failsafe_snapshot(stop_level=1.09, profit_level=1.20, trailing_stop=50.0)))
    put = next(c for c in broker._calls
               if c[0] == 'positions/deal-L' and c[1] == 'put')
    assert put[2] == {'stopLevel': 1.09, 'profitLevel': 1.20,
                      'trailingStop': True, 'stopDistance': 50.0}
    store.close()


def __test_failsafe_sl_unresolved_dealid_raises_without_put__(tmp_path):
    # No entry row -> get_order returns None -> raise, and NEVER PUT against
    # a guessed position (the engine then records a failure and degrades).
    broker, store, ctx = _make_broker(tmp_path)
    with pytest.raises(CapitalComError):
        asyncio.run(broker.publish_native_failsafe_sl(_failsafe_snapshot()))
    assert not any(c[1] == 'put' for c in broker._calls)
    store.close()


def __test_failsafe_sl_missing_exchange_id_raises_without_put__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path)
    _seed_failsafe_entry(ctx, exchange_order_id=None)  # entry not confirmed yet
    with pytest.raises(CapitalComError):
        asyncio.run(broker.publish_native_failsafe_sl(_failsafe_snapshot()))
    assert not any(c[1] == 'put' for c in broker._calls)
    store.close()


def __test_failsafe_sl_rejected_confirm_raises__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'r1'},
        ('confirms/r1', 'get'): {'dealStatus': 'REJECTED', 'reason': 'error.x'},
    })
    _seed_failsafe_entry(ctx)
    with pytest.raises(CapitalComError):
        asyncio.run(broker.publish_native_failsafe_sl(_failsafe_snapshot()))
    store.close()


def __test_failsafe_sl_confirm_without_a_verdict_raises__(tmp_path):
    """A confirm that is neither ACCEPTED nor REJECTED does not prove the stop
    landed: the PUT is reported as failed, so the engine keeps it pending and
    puts it again instead of believing the position is protected."""
    for case, confirm in enumerate(({}, {'dealStatus': None}, {'dealStatus': 'PENDING'})):
        broker, store, ctx = _make_broker(tmp_path / str(case), responses={
            ('positions/deal-L', 'put'): {'dealReference': 'r1'},
            ('confirms/r1', 'get'): confirm,
        })
        _seed_failsafe_entry(ctx)
        with pytest.raises(CapitalComError, match="no verdict"):
            asyncio.run(broker.publish_native_failsafe_sl(_failsafe_snapshot()))
        store.close()


# === §2.6.7 native fail-safe observed recovery feed (reconcile) ===
#
# The reconcile pass forwards the broker-observed bracket triple per live
# position into ``native_failsafe_observed_sink`` (installed by the runner).
# The plugin maps Capital.com's static ``stopLevel`` vs trailing
# ``trailingStop`` + ``stopDistance`` onto the engine's (stop_level,
# trailing_stop) split, and feeds positions only — never working orders.

async def _drain_agen(agen):
    out = []
    async for ev in agen:
        out.append(ev)
    return out


def _capture_observed_sink(broker):
    """Install a recording fake sink, returning its call log."""
    calls: list = []

    def _sink(ref, *, stop_level, profit_level, trailing_stop):
        calls.append((ref, stop_level, profit_level, trailing_stop))

    broker.native_failsafe_observed_sink = _sink
    return calls


def _live_position(deal_id='deal-L', *, size=2.0, stop_level=None,
                   profit_level=None, trailing=False, stop_distance=None):
    pos: dict = {'dealId': deal_id, 'direction': 'BUY', 'size': size}
    if stop_level is not None:
        pos['stopLevel'] = stop_level
    if profit_level is not None:
        pos['profitLevel'] = profit_level
    if trailing:
        pos['trailingStop'] = True
        pos['stopDistance'] = stop_distance
    return {'market': {'epic': 'EURUSD'}, 'position': pos}


def _capture_quarantine(broker):
    """Install a recording quarantine sink, returning its call log.

    Like the engine's sink, it stores an external-intervention latch in the
    broker's store, so a caller that waits for the stored latch proceeds.
    """
    latched: list = []

    def sink(reason, context, *, kind, cause=None):
        latched.append((reason, context, kind))
        _store_test_latch(broker, reason, context, kind)

    broker.quarantine_sink = sink
    return latched


def _store_test_latch(broker, reason, context, kind):
    """Store a test sink's external-intervention latch the way the engine does."""
    if kind is QuarantineKind.EXTERNAL_INTERVENTION and broker.store_ctx is not None:
        broker.store_ctx.record_quarantine(
            'q-test', kind=str(kind), reason=reason, intent_key=None,
            context=context, entered_ts_ms=int(time.time() * 1000))


def _recording_sink(broker, latched):
    """A quarantine sink appending each request's kind to ``latched``, storing its latch."""

    def sink(reason, context, *, kind, cause=None):
        latched.append(kind)
        _store_test_latch(broker, reason, context, kind)

    return sink


def _seed_own_close(ctx, coid, activity, *, full=True, size=None):
    """Record the own close that produced ``activity`` on its entry row.

    Mirrors what :meth:`CapitalCom._own_close` writes before the DELETE /
    reduce POST leaves, stamped at the activity's venue time.
    """
    sent_at = _parse_iso_timestamp(activity['dateUTC'])
    row = ctx.get_order(coid)
    extras = dict(row.extras or {})
    extras['own_close_expected'] = [{
        'full': full, 'size': size, 'sent_at': sent_at,
        'done_at': sent_at, 'matched': [],
    }]
    ctx.upsert_order(coid, extras=extras)


def __test_reconcile_feeds_observed_static_stop__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path)
    _seed_failsafe_entry(ctx)  # coid-entry -> deal-L, kind=position, qty=2.0
    calls = _capture_observed_sink(broker)
    asyncio.run(_drain_agen(broker._reconcile_snapshot(
        {'deal-L': _live_position(stop_level=1.0900, profit_level=1.2000)},
        {},
    )))
    # Fed once, keyed on the entry dispatch COID, with the static stop + TP.
    assert calls == [('coid-entry', 1.0900, 1.2000, None)]
    store.close()


def __test_reconcile_feeds_observed_trailing_stop__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path)
    _seed_failsafe_entry(ctx)
    calls = _capture_observed_sink(broker)
    asyncio.run(_drain_agen(broker._reconcile_snapshot(
        {'deal-L': _live_position(trailing=True, stop_distance=50.0,
                                  stop_level=1.0900)},
        {},
    )))
    # Trailing active: distance surfaces as trailing_stop; the absolute
    # stopLevel slot is suppressed (the engine keys trailing on
    # desired_trailing_stop, not desired_level).
    assert calls == [('coid-entry', None, None, 50.0)]
    store.close()


def _seed_closing_position(ctx, *, close_ref=None, side='buy', state='closing',
                           extras_patch=None):
    """A filled position row whose full-close DELETE already landed."""
    extras: dict = {'kind': 'position', 'entry_filled_at': 1.0}
    if close_ref is not None:
        extras['close_deal_reference'] = close_ref
    if extras_patch:
        extras.update(extras_patch)
    ctx.upsert_order('coid-entry', symbol='EURUSD', side=side, qty=2.0,
                     filled_qty=2.0, state=state, pine_entry_id='Long',
                     exchange_order_id='deal-L', extras=extras)
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')


def _event_payloads(ctx, kind: str) -> list[dict]:
    import json as _json
    rows = ctx._store._conn.execute(
        "SELECT payload FROM events WHERE run_instance_id = ? AND kind = ? "
        "ORDER BY id", (ctx.run_instance_id, kind),
    ).fetchall()
    return [_json.loads(r['payload'] or '{}') for r in rows]


def __test_vanished_closing_row_yields_the_close_fill_priced_from_the_confirm__(tmp_path):
    """A ``closing`` row gone from ``/positions`` IS the close confirmation.

    The venue does not always publish the POSITION activity for a DELETE
    (measured 2026-09-05, cycle 122); the snapshot reconcile must deliver
    the close fill itself — priced from the DELETE's confirm — and tear
    the row down like the activity path would, instead of leaving it to
    the grace tracker's silent retire.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('confirms/c-ref', 'get'): {
            'dealStatus': 'ACCEPTED', 'status': 'CLOSED', 'level': 1.2345,
            'size': 2.0, 'direction': 'SELL',
            'affectedDeals': [{'dealId': 'deal-L', 'status': 'CLOSED'}],
        },
    })
    _seed_closing_position(ctx, close_ref='c-ref')

    events = asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))
    assert len(events) == 1
    ev = events[0]
    assert ev.event_type == 'filled'
    assert ev.leg_type == LegType.CLOSE
    assert ev.order.side == 'sell'
    assert ev.fill_qty == 2.0
    assert ev.fill_price == 1.2345
    assert ev.fill_id == 'c-ref'
    assert ev.pine_id == 'Long'
    assert ev.order.id == 'deal-L'

    row = ctx.get_order('coid-entry')
    assert row is not None
    assert row.filled_qty == 0.0
    assert (row.extras or {}).get('natural_close_at') is not None
    assert (row.extras or {}).get('missing_pending_since') is None
    payloads = _event_payloads(ctx, 'closing_row_vanished_close_yielded')
    assert payloads == [{'close_deal_reference': 'c-ref',
                         'price_source': 'close_confirm',
                         'fill_price': 1.2345, 'fill_qty': 2.0}]
    store.close()


def __test_vanished_closing_row_falls_back_to_the_live_mid_without_a_confirm__(tmp_path):
    """No usable confirm (reference missing or expired) → live mid proxy."""
    market = dict(_RULES_RESP)
    market['snapshot'] = {'bid': 1.2000, 'offer': 1.2002}
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): market,
        ('error', 'confirms/c-ref', 'get'): OrderNotFoundError('expired', ref_type='deal_reference'),
    })
    _seed_closing_position(ctx, close_ref='c-ref')

    events = asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))
    assert len(events) == 1
    assert events[0].leg_type == LegType.CLOSE
    assert events[0].fill_price == pytest.approx(1.2001)
    assert events[0].fill_id == 'c-ref'
    payloads = _event_payloads(ctx, 'closing_row_vanished_close_yielded')
    assert len(payloads) == 1
    assert payloads[0]['price_source'] == 'mid_proxy'
    row = ctx.get_order('coid-entry')
    assert row is not None
    assert row.filled_qty == 0.0
    assert (row.extras or {}).get('natural_close_at') is not None
    store.close()


def __test_vanished_closing_row_without_any_price_is_left_to_the_tracker__(tmp_path):
    """Unpriceable → no fill is fabricated; the row keeps its tracker path."""
    broker, store, ctx = _make_broker(tmp_path)
    _seed_closing_position(ctx)

    events = asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))
    assert events == []
    row = ctx.get_order('coid-entry')
    assert row is not None
    assert row.state == 'closing'
    assert row.filled_qty == 2.0
    assert (row.extras or {}).get('natural_close_at') is None
    assert len(_event_payloads(ctx, 'closing_row_vanished_unpriced')) == 1
    store.close()


def __test_vanished_confirmed_row_is_not_treated_as_a_close__(tmp_path):
    """Only a row whose DELETE landed reads its disappearance as a close."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('confirms/c-ref', 'get'): {'dealStatus': 'ACCEPTED', 'level': 1.2345},
    })
    _seed_closing_position(ctx, close_ref='c-ref', state='confirmed')

    events = asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))
    assert events == []
    row = ctx.get_order('coid-entry')
    assert row is not None
    assert row.filled_qty == 2.0
    assert (row.extras or {}).get('natural_close_at') is None
    assert _event_payloads(ctx, 'closing_row_vanished_close_yielded') == []
    store.close()


def __test_late_close_activity_on_a_retired_row_is_suppressed__(tmp_path):
    """The venue's late close activity must not double the delivered fill."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('confirms/c-ref', 'get'): {'dealStatus': 'ACCEPTED', 'level': 1.2345},
    })
    _seed_closing_position(ctx, close_ref='c-ref')
    first = asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))
    assert len(first) == 1

    late_close = {
        'dateUTC': '2026-09-05T19:28:30.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        'details': {'direction': 'SELL', 'size': 2.0, 'level': 1.2340},
    }
    replay = asyncio.run(_drain_agen(broker._process_activity([late_close])))
    assert replay == []
    payloads = _event_payloads(ctx, 'close_fill_replay_suppressed')
    assert len(payloads) == 1
    assert payloads[0]['reason'] == 'close_already_accounted'
    # Durable: the replayed activity is deduped, not re-evaluated next poll.
    assert _activity_fingerprint(late_close) in broker._activity_cursor.seen_fingerprints
    store.close()


def __test_reconcile_resolves_partial_close_exact_target_residual__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order(
        'partial-cmd', symbol='EURUSD', side='sell', qty=1.0,
        state='disposition_unknown', pine_entry_id='Long',
        extras={
            'kind': 'partial_close_emulated',
            'target_deal_id': 'deal-L',
            'target_direction': 'BUY',
            'pre_target_units': 200,
            'intent_units': 100,
        },
    )
    ctx.record_park(coid='partial-cmd', key='Long', kind='new')

    asyncio.run(_drain_agen(broker._reconcile_snapshot(
        {'deal-L': _live_position(size=1.0)}, {},
    )))

    row = ctx.get_order('partial-cmd')
    assert row is not None and row.state == 'confirmed'
    assert row.closed_ts_ms is not None
    resolution = ctx.replay()[1]['partial-cmd']
    assert resolution.resolution == 'attached'
    store.close()


def __test_reconcile_rejects_corrected_reverse_with_unchanged_target__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order(
        'partial-cmd', symbol='EURUSD', side='sell', qty=1.0,
        state='disposition_unknown', pine_entry_id='Long',
        extras={
            'kind': 'partial_close_emulated',
            'target_deal_id': 'deal-L',
            'target_direction': 'BUY',
            'pre_target_units': 200,
            'intent_units': 100,
            'corrected_reverse_deal_id': 'reverse',
        },
    )
    ctx.record_park(coid='partial-cmd', key='Long', kind='new')

    asyncio.run(_drain_agen(broker._reconcile_snapshot(
        {'deal-L': _live_position(size=2.0)}, {},
    )))

    row = ctx.get_order('partial-cmd')
    assert row is not None and row.state == 'rejected'
    resolution = ctx.replay()[1]['partial-cmd']
    assert resolution.resolution == 'rejected'
    store.close()


def _parked_working_row(ctx, coid='coid-parked', *, deal_ref='o-ref-p',
                        cancel_requested=False):
    """Seed a parked (``disposition_unknown``) stop entry with only a deal reference."""
    from pynecore_capitalcom.helpers import EXTRAS_KEY_CANCEL_REQUESTED
    extras = {'kind': 'working', 'order_type': 'stop', 'deal_reference': deal_ref}
    if cancel_requested:
        extras[EXTRAS_KEY_CANCEL_REQUESTED] = {'cancel_coid': 'x0', 'intent_key': 'L'}
    ctx.upsert_order(coid, symbol='EURUSD', side='buy', qty=1.0,
                     state='disposition_unknown', pine_entry_id='L', extras=extras)
    ctx.add_ref(coid, 'deal_reference', deal_ref)
    ctx.record_park(coid=coid, key='L', kind='new')


def _event_kinds(ctx, coid):
    return [r['kind'] for r in ctx._store._conn.execute(
        "SELECT kind FROM events WHERE client_order_id = ? ORDER BY id", (coid,),
    )]


def __test_cancel_of_a_parked_submission_is_deferred_not_lost__(tmp_path):
    """A cancel reaching a parked entry is stamped on the row, not dropped.

    Measured live (Capital.com resting lane, cycle 136): a stop entry POSTed
    into a 504 outage stayed ``disposition_unknown`` (no deal id); Pine's
    cancel three bars later found nothing to DELETE and resolved ``noop``,
    the confirm retry then learned the id and the order filled anyway.
    """
    from pynecore.core.broker.models import CancelIntent
    from pynecore_capitalcom.helpers import EXTRAS_KEY_CANCEL_REQUESTED

    broker, store, ctx = _make_broker(tmp_path)
    _parked_working_row(ctx)
    env = DispatchEnvelope(
        intent=CancelIntent(pine_id='L', symbol='EURUSD'),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    assert asyncio.run(broker.execute_cancel(env)) is True

    assert not any(c[1] == 'delete' for c in broker._calls), \
        "nothing to DELETE yet — the row has no deal id"
    row = ctx.get_order('coid-parked')
    assert row is not None and row.state == 'disposition_unknown'
    assert row.exchange_order_id is None
    requested = (row.extras or {})[EXTRAS_KEY_CANCEL_REQUESTED]
    assert requested['cancel_coid'] == env.client_order_id('x')
    assert requested['intent_key'] == 'L'
    assert 'cancel_deferred_parked' in _event_kinds(ctx, 'coid-parked')
    store.close()


def __test_parked_working_order_with_a_deferred_cancel_is_deleted_when_its_id_lands__(tmp_path):
    """The confirm retry DELETEs the order instead of promoting it live."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('confirms/o-ref-p', 'get'): {
            'dealStatus': 'ACCEPTED',
            'affectedDeals': [{'dealId': 'deal-P1'}],
        },
        ('workingorders/deal-P1', 'delete'): {},
    })
    _parked_working_row(ctx, cancel_requested=True)

    events = asyncio.run(_drain_agen(broker._reconcile_snapshot(
        {}, {'deal-P1': {'workingOrderData': {'dealId': 'deal-P1'}}},
    )))

    assert events == []
    assert any(c[0] == 'workingorders/deal-P1' and c[1] == 'delete'
               for c in broker._calls)
    row = ctx.get_order('coid-parked')
    assert row is not None and row.closed_ts_ms is not None
    assert row.exchange_order_id == 'deal-P1'
    assert not any(r.client_order_id == 'coid-parked'
                   for r in ctx.iter_live_orders())
    assert ctx.replay()[1]['coid-parked'].resolution == 'rejected'
    kinds = _event_kinds(ctx, 'coid-parked')
    assert 'cancelled' in kinds
    assert 'parked_submission_confirmed_on_retry' not in kinds
    store.close()


def __test_parked_working_order_deferred_cancel_already_gone_promotes_the_id__(tmp_path):
    """A 404 on the deferred DELETE means filled or cancelled venue-side.

    The id is still persisted so the ordinary machinery settles the row:
    a fill promotes through the activity stream, a vanished order retires
    through the snapshot loop.
    """
    from pynecore_capitalcom.exceptions import OrderNotFoundError

    broker, store, ctx = _make_broker(tmp_path, responses={
        ('confirms/o-ref-p', 'get'): {
            'dealStatus': 'ACCEPTED',
            'affectedDeals': [{'dealId': 'deal-P2'}],
        },
        ('error', 'workingorders/deal-P2', 'delete'): OrderNotFoundError(
            'API error occured: error.not-found.dealId', ref_type='deal_id'),
    })
    _parked_working_row(ctx, cancel_requested=True)

    events = asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))

    assert events == []
    row = ctx.get_order('coid-parked')
    assert row is not None and row.state == 'confirmed'
    assert row.exchange_order_id == 'deal-P2'
    assert ctx.replay()[1]['coid-parked'].resolution is None
    kinds = _event_kinds(ctx, 'coid-parked')
    assert 'cancel_already_gone' in kinds
    assert 'parked_submission_confirmed_on_retry' in kinds
    store.close()


def __test_parked_working_order_deferred_cancel_journal_failure_stays_parked__(tmp_path):
    """The deferred DELETE landed but its settlement cannot be journaled: the
    poll does not abort, the row stays parked, and the next poll's not-found
    DELETE persists the id for the ordinary settlement."""
    from pynecore_capitalcom.exceptions import OrderNotFoundError

    broker, store, ctx = _make_broker(tmp_path, responses={
        ('confirms/o-ref-p', 'get'): {
            'dealStatus': 'ACCEPTED',
            'affectedDeals': [{'dealId': 'deal-P4'}],
        },
        ('workingorders/deal-P4', 'delete'): {},
    })
    _parked_working_row(ctx, cancel_requested=True)
    record_resolution = ctx.record_resolution

    def failing(*_args, **_kwargs):
        del ctx.record_resolution
        raise sqlite3.OperationalError("disk I/O error")

    ctx.record_resolution = failing
    assert asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {}))) == []
    assert ctx.record_resolution == record_resolution
    row = ctx.get_order('coid-parked')
    assert row is not None and row.state == 'disposition_unknown'
    assert row.exchange_order_id is None and row.closed_ts_ms is None

    del broker._responses[('workingorders/deal-P4', 'delete')]
    broker._responses[('error', 'workingorders/deal-P4', 'delete')] = OrderNotFoundError(
        'API error occured: error.not-found.dealId', ref_type='deal_id')
    assert asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {}))) == []
    row = ctx.get_order('coid-parked')
    assert row is not None and row.exchange_order_id == 'deal-P4'
    assert 'cancel_already_gone' in _event_kinds(ctx, 'coid-parked')
    store.close()


def __test_parked_working_order_deferred_cancel_retries_after_a_transport_error__(tmp_path):
    """A DELETE that cannot reach the venue leaves the row parked for the next poll."""
    from pynecore.core.broker.exceptions import ExchangeConnectionError

    broker, store, ctx = _make_broker(tmp_path, responses={
        ('confirms/o-ref-p', 'get'): {
            'dealStatus': 'ACCEPTED',
            'affectedDeals': [{'dealId': 'deal-P3'}],
        },
        ('error', 'workingorders/deal-P3', 'delete'): ExchangeConnectionError(
            'gateway timeout'),
    })
    _parked_working_row(ctx, cancel_requested=True)

    assert asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {}))) == []
    row = ctx.get_order('coid-parked')
    assert row is not None and row.state == 'disposition_unknown'
    assert row.exchange_order_id is None

    # The venue is back: the same poll path confirms and DELETEs.
    del broker._responses[('error', 'workingorders/deal-P3', 'delete')]
    broker._responses[('workingorders/deal-P3', 'delete')] = {}
    assert asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {}))) == []
    row = ctx.get_order('coid-parked')
    assert row is not None and row.closed_ts_ms is not None
    assert 'cancelled' in _event_kinds(ctx, 'coid-parked')
    store.close()


def __test_parked_market_entry_with_a_deferred_cancel_still_reports_its_fill__(tmp_path):
    """A market entry that executed while parked: the cancel is a no-op, the fill is real."""
    from pynecore_capitalcom.helpers import EXTRAS_KEY_CANCEL_REQUESTED

    broker, store, ctx = _make_broker(tmp_path, responses={
        ('confirms/o-ref-m', 'get'): {
            'dealStatus': 'ACCEPTED',
            'affectedDeals': [{'dealId': 'deal-M9'}],
        },
    })
    ctx.upsert_order('coid-mkt', symbol='EURUSD', side='buy', qty=1.0,
                     state='disposition_unknown', pine_entry_id='L',
                     extras={'kind': 'position', 'order_type': 'market',
                             'deal_reference': 'o-ref-m',
                             EXTRAS_KEY_CANCEL_REQUESTED: {
                                 'cancel_coid': 'x0', 'intent_key': 'L'}})
    ctx.record_park(coid='coid-mkt', key='L', kind='new')

    events = asyncio.run(_drain_agen(broker._reconcile_snapshot(
        {'deal-M9': {'market': {'epic': 'EURUSD'},
                     'position': {'dealId': 'deal-M9', 'direction': 'BUY',
                                  'size': 1.0, 'level': 1.1}}}, {},
    )))

    fills = [ev for ev in events if ev.event_type == 'filled'
             and ev.order.client_order_id == 'coid-mkt']
    assert len(fills) == 1
    assert not any(c[1] == 'delete' for c in broker._calls)
    assert 'cancel_noop' in _event_kinds(ctx, 'coid-mkt')
    assert ctx.replay()[1]['coid-mkt'].resolution == 'attached'
    store.close()


def __test_parked_limit_submission_learns_its_deal_id_on_confirms_retry__(tmp_path):
    # confirm_submission parked the limit entry on a confirms glitch: the
    # row has a deal_reference but no dealId, so get_open_orders cannot map
    # it back and the engine's park would never clear. The reconcile pass
    # must retry the confirms GET and persist the learned deal id.
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('confirms/o-ref-1', 'get'): {
            'dealStatus': 'ACCEPTED',
            'affectedDeals': [{'dealId': 'deal-W1'}],
        },
    })
    ctx.upsert_order('coid-limit', symbol='EURUSD', side='sell', qty=1.0,
                     state='disposition_unknown', pine_entry_id='S-OCA',
                     extras={'kind': 'working', 'order_type': 'limit',
                             'deal_reference': 'o-ref-1'})
    ctx.add_ref('coid-limit', 'deal_reference', 'o-ref-1')
    ctx.record_park(coid='coid-limit', key='S-OCA', kind='new')

    events = asyncio.run(_drain_agen(broker._reconcile_snapshot(
        {}, {'deal-W1': {'workingOrderData': {'dealId': 'deal-W1'}}},
    )))

    assert events == []
    row = ctx.get_order('coid-limit')
    assert row is not None and row.state == 'confirmed'
    assert row.exchange_order_id == 'deal-W1'
    mapped = ctx.find_by_ref('deal_id', 'deal-W1')
    assert mapped is not None and mapped.client_order_id == 'coid-limit'
    store.close()


def __test_parked_market_submission_emits_the_fill_from_the_snapshot__(tmp_path):
    # A parked MARKET entry that actually executed: by recovery time the
    # fill activity is past Capital.com's 60s history window, so the
    # resolver itself must emit the ENTRY fill from the /positions snapshot
    # and write the 'attached' resolution that clears the engine's park.
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('confirms/o-ref-2', 'get'): {
            'dealStatus': 'ACCEPTED',
            'affectedDeals': [{'dealId': 'deal-M1'}],
        },
    })
    ctx.upsert_order('coid-mkt', symbol='EURUSD', side='buy', qty=1.0,
                     state='disposition_unknown', pine_entry_id='L',
                     extras={'kind': 'position', 'order_type': 'market',
                             'deal_reference': 'o-ref-2'})
    ctx.record_park(coid='coid-mkt', key='L', kind='new')

    events = asyncio.run(_drain_agen(broker._reconcile_snapshot(
        {'deal-M1': {'market': {'epic': 'EURUSD'},
                     'position': {'dealId': 'deal-M1', 'direction': 'BUY',
                                  'size': 1.0, 'level': 1.1}}}, {},
    )))

    fills = [ev for ev in events if ev.event_type == 'filled'
             and ev.order.client_order_id == 'coid-mkt']
    assert len(fills) == 1
    assert fills[0].fill_qty == 1.0 and fills[0].fill_price == 1.1
    row = ctx.get_order('coid-mkt')
    assert row is not None and row.state == 'confirmed'
    assert row.exchange_order_id == 'deal-M1' and row.filled_qty == 1.0
    assert ctx.replay()[1]['coid-mkt'].resolution == 'attached'
    store.close()


def __test_parked_market_submission_without_its_position_stays_parked__(tmp_path):
    # Accepted confirm but the deal is absent from the snapshot: fill-then-
    # close inside the glitch window is indistinguishable from a
    # confirms/positions race, so the row must stay parked for a later poll.
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('confirms/o-ref-3', 'get'): {
            'dealStatus': 'ACCEPTED',
            'affectedDeals': [{'dealId': 'deal-M2'}],
        },
    })
    ctx.upsert_order('coid-race', symbol='EURUSD', side='buy', qty=1.0,
                     state='disposition_unknown', pine_entry_id='L',
                     extras={'kind': 'position', 'order_type': 'market',
                             'deal_reference': 'o-ref-3'})
    ctx.record_park(coid='coid-race', key='L', kind='new')

    events = asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))

    assert events == []
    row = ctx.get_order('coid-race')
    assert row is not None and row.state == 'disposition_unknown'
    assert row.exchange_order_id is None
    assert ctx.replay()[1]['coid-race'].resolution is None
    store.close()


def __test_parked_submission_still_not_found_stays_parked__(tmp_path):
    # The confirms glitch persists: no state change, no resolution — the
    # next poll retries.
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'confirms/o-ref-4', 'get'): OrderNotFoundError(
            'API error occured: error.not-found.dealReference',
            ref_type='deal_reference'),
    })
    ctx.upsert_order('coid-nf', symbol='EURUSD', side='sell', qty=1.0,
                     state='disposition_unknown', pine_entry_id='S',
                     extras={'kind': 'working', 'order_type': 'limit',
                             'deal_reference': 'o-ref-4'})
    ctx.record_park(coid='coid-nf', key='S', kind='new')

    events = asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))

    assert events == []
    row = ctx.get_order('coid-nf')
    assert row is not None and row.state == 'disposition_unknown'
    assert row.exchange_order_id is None
    assert ctx.replay()[1]['coid-nf'].resolution is None
    store.close()


def __test_parked_submission_rejected_on_retry_redispatches__(tmp_path):
    # A definitive REJECTED confirm on the retry: terminal row + 'rejected'
    # resolution so the engine re-dispatches the Pine intent.
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('confirms/o-ref-5', 'get'): {
            'dealStatus': 'REJECTED',
            'rejectReason': 'RISK_CHECK',
        },
    })
    ctx.upsert_order('coid-rej', symbol='EURUSD', side='sell', qty=1.0,
                     state='disposition_unknown', pine_entry_id='S',
                     extras={'kind': 'working', 'order_type': 'limit',
                             'deal_reference': 'o-ref-5'})
    ctx.record_park(coid='coid-rej', key='S', kind='new')

    events = asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))

    assert events == []
    row = ctx.get_order('coid-rej')
    assert row is not None and row.state == 'rejected'
    assert ctx.replay()[1]['coid-rej'].resolution == 'rejected'
    store.close()


def __test_reconcile_skips_observed_for_working_only_row__(tmp_path):
    # A working order carries no position-level bracket yet (pos is None), so
    # the feed must not fire — guarding the engine against a phantom confirm.
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-work', symbol='EURUSD', side='buy', qty=1.0,
                     state='server_ref_seen', pine_entry_id='Long',
                     exchange_order_id='deal-W', extras={'kind': 'working'})
    calls = _capture_observed_sink(broker)
    asyncio.run(_drain_agen(broker._reconcile_snapshot(
        {}, {'deal-W': {'workingOrderData': {'dealId': 'deal-W'}}},
    )))
    assert calls == []
    store.close()


def __test_feed_observed_no_sink_is_silent__(tmp_path):
    # Runner may not have wired the sink (persistence off / state-only path):
    # the helper must be a silent no-op, never raising.
    broker, store, _ = _make_broker(tmp_path)
    assert broker.native_failsafe_observed_sink is None
    broker._feed_native_failsafe_observed('coid-entry',
                                          _live_position(stop_level=1.09))
    store.close()


def __test_execute_close_partial_race_unattributed_opposite_parks__(tmp_path):
    # Pre-snapshot = 1 row size=2.0. POST partial close size=1.0.
    # Post-snapshot = 2 rows (original + fresh opposite) — expected 1 unit,
    # and the confirm names no deal: the opposite row may be the bot's own
    # reverse leg or someone else's. Never deleted, the process is not halted
    # and nothing is latched: the close parks for activity attribution.
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'get'): [
            {'positions': [
                {'market': {'epic': 'EURUSD'},
                 'position': {'dealId': 'orig', 'direction': 'BUY', 'size': 2.0}},
            ]},
            {'positions': [
                {'market': {'epic': 'EURUSD'},
                 'position': {'dealId': 'orig', 'direction': 'BUY', 'size': 2.0}},
            ]},
            {'positions': [
                {'market': {'epic': 'EURUSD'},
                 'position': {'dealId': 'orig', 'direction': 'BUY', 'size': 2.0}},
                {'market': {'epic': 'EURUSD'},
                 'position': {'dealId': 'fresh', 'direction': 'SELL', 'size': 1.0,
                              'createdDateUTC': '1970-01-01T00:00:00.000'}},
            ]},
        ],
        ('positions', 'post'): {'dealReference': 'x'},
        ('confirms/x', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    latched: list = []
    broker.quarantine_sink = lambda reason, context, *, kind, cause=None: latched.append(kind)
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=2.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='orig', extras={'kind': 'position'})
    env = DispatchEnvelope(
        intent=CloseIntent(
            pine_id='Long', symbol='EURUSD', side='sell', qty=1.0,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.execute_close(env))
    assert not any(c[1] == 'delete' for c in broker._calls)
    assert latched == []
    store.close()


def __test_execute_cancel_working_order_deletes__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('workingorders/w1', 'delete'): {},
    })
    ctx.upsert_order('coid-w', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='w1', extras={'kind': 'working'})
    env = DispatchEnvelope(
        intent=CancelIntent(pine_id='Long', symbol='EURUSD'),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    ok = asyncio.run(broker.execute_cancel(env))
    assert ok is True
    assert any(c[0] == 'workingorders/w1' and c[1] == 'delete'
               for c in broker._calls)
    store.close()


def __test_execute_cancel_no_match_is_noop__(tmp_path):
    broker, store, _ = _make_broker(tmp_path)
    env = DispatchEnvelope(
        intent=CancelIntent(pine_id='DoesNotExist', symbol='EURUSD'),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    ok = asyncio.run(broker.execute_cancel(env))
    assert ok is True
    store.close()


def __test_execute_cancel_filled_position_is_noop__(tmp_path):
    """Cancel after the entry has filled must NOT close the position.

    TV-verified ``strategy.cancel(entry_id)`` semantics: once the entry
    has filled, the cancel is a no-op. The plugin guards against a stale
    cancel intent slipping through and turning into a market close via
    ``DELETE /positions/{dealId}``.
    """
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-p', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L',
                     extras={'kind': 'position'})
    env = DispatchEnvelope(
        intent=CancelIntent(pine_id='Long', symbol='EURUSD'),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    ok = asyncio.run(broker.execute_cancel(env))
    assert ok is True
    # No DELETE on /positions or /workingorders must be issued.
    assert not any(c[1] == 'delete' for c in broker._calls), (
        f"cancel of filled position must not DELETE, calls={broker._calls}"
    )
    store.close()


def __test_execute_cancel_bracket_leg_clears_via_put__(tmp_path):
    """Bracket leg cancel sends ``PUT /positions`` with one level cleared.

    The bracket TP/SL row carries no ``exchange_order_id`` (the level is
    a position attribute, not a separate order); a DELETE on the row id
    is meaningless. The plugin must instead clear the leg's level via
    PUT, leaving the sister leg untouched.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'cxl-ref'},
        ('confirms/cxl-ref', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order('coid-tp', symbol='EURUSD', side='sell', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     from_entry='Long',
                     extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L'})
    env = DispatchEnvelope(
        intent=CancelIntent(pine_id='Long', symbol='EURUSD',
                            from_entry='Long'),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    ok = asyncio.run(broker.execute_cancel(env))
    assert ok is True
    put_calls = [c for c in broker._calls if c[1] == 'put']
    assert len(put_calls) == 1, f"expected one PUT, got {broker._calls}"
    endpoint, _, body = put_calls[0]
    assert endpoint == 'positions/deal-L'
    # TP cancel with no live SL sister → the body clears the TP only.
    assert body == {'profitLevel': None}
    # Mirror the execute_exit/modify_exit minta: a confirm round-trip on
    # the returned dealReference must follow the bracket PUT (TTL-bounded
    # endpoint, also seeds activity stream).
    assert any(c[0] == 'confirms/cxl-ref' and c[1] == 'get'
               for c in broker._calls), (
        f"bracket cancel must confirm dealReference, calls={broker._calls}"
    )
    store.close()


def __test_execute_cancel_entry_does_not_clear_brackets__(tmp_path):
    """Entry-side ``cancel(entry_id)`` must NOT remove protective brackets.

    Bracket rows store ``pine_entry_id == entry_id`` (so subsequent
    ``execute_exit`` lookups find them). A ``CancelIntent`` with
    ``from_entry=None`` therefore matches the bracket row by
    ``pine_entry_id``. The plugin must skip those bracket rows on entry
    cancels — otherwise an intended-no-op cancel of a filled entry would
    clear TP/SL on a live position.
    """
    broker, store, ctx = _make_broker(tmp_path)
    # Filled entry plus its TP and SL bracket rows.
    ctx.upsert_order('coid-e', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L',
                     extras={'kind': 'position'})
    ctx.upsert_order('coid-tp', symbol='EURUSD', side='sell', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     from_entry='Long', tp_level=1.20,
                     extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L'})
    ctx.upsert_order('coid-sl', symbol='EURUSD', side='sell', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     from_entry='Long', sl_level=1.10,
                     extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L'})
    env = DispatchEnvelope(
        intent=CancelIntent(pine_id='Long', symbol='EURUSD'),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    ok = asyncio.run(broker.execute_cancel(env))
    assert ok is True
    # No PUT, no DELETE — the cancel of a filled entry is a complete no-op
    # on the broker side; brackets must remain.
    assert not any(c[1] in ('put', 'delete') for c in broker._calls), (
        f"entry cancel must not touch brackets, calls={broker._calls}"
    )
    # Bracket rows still live in the store.
    assert ctx.get_order('coid-tp') is not None
    assert ctx.get_order('coid-sl') is not None
    store.close()


def __test_execute_cancel_trailing_sl_disables_native_trailing__(tmp_path):
    """Trailing SL cancel must send ``trailingStop: False`` not just ``stopLevel: None``.

    A native trailing stop on Capital.com is gated by the ``trailingStop``
    flag plus ``stopDistance``. Clearing only ``stopLevel`` would close
    the local row but leave the broker still managing a trailing stop on
    the position.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {},
    })
    ctx.upsert_order('coid-sl', symbol='EURUSD', side='sell', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     from_entry='Long', trailing_distance=0.0050,
                     trailing_stop=True,
                     extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L'})
    env = DispatchEnvelope(
        intent=CancelIntent(pine_id='SL', symbol='EURUSD',
                            from_entry='Long'),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    ok = asyncio.run(broker.execute_cancel(env))
    assert ok is True
    put_calls = [c for c in broker._calls if c[1] == 'put']
    assert len(put_calls) == 1, f"expected one PUT, got {broker._calls}"
    _, _, body = put_calls[0]
    assert body.get('trailingStop') is False, (
        f"trailing SL cancel must disable trailingStop, body={body}"
    )
    assert body.get('stopLevel') is None
    store.close()


def __test_execute_cancel_does_not_sweep_unrelated_entries__(tmp_path):
    """``intent.from_entry=None`` must not sweep other entries with no from_entry.

    Two pending working orders sit on the same symbol with different
    ``pine_entry_id``s and no ``from_entry``. A cancel for one ID must
    DELETE only that order — the previous matching predicate
    ``row.from_entry == intent.from_entry`` falsely treated
    ``None == None`` as a match for every other entry.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('workingorders/w-L1', 'delete'): {},
        ('workingorders/w-L2', 'delete'): {},
    })
    ctx.upsert_order('coid-w1', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long1',
                     exchange_order_id='w-L1',
                     extras={'kind': 'working'})
    ctx.upsert_order('coid-w2', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long2',
                     exchange_order_id='w-L2',
                     extras={'kind': 'working'})
    env = DispatchEnvelope(
        intent=CancelIntent(pine_id='Long1', symbol='EURUSD'),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    ok = asyncio.run(broker.execute_cancel(env))
    assert ok is True
    deleted = [c[0] for c in broker._calls if c[1] == 'delete']
    assert deleted == ['workingorders/w-L1'], (
        f"only Long1 should be deleted, got {deleted}"
    )
    store.close()


@pytest.mark.parametrize('executed', ['entry_queued', 'entry_booked'])
def __test_cancel_sweep_never_retires_an_executed_working_order_row__(tmp_path, executed):
    """A working-order row whose execution the activity read already saw is never cancelled.

    Before its promotion onto the deal it opened, a working-order row can
    carry its execution: queued for its price (no source priced the
    ``WORKING_ORDER EXECUTED`` activity yet) or booked with the promotion
    deferred (no clean position ``dealId`` in that poll). The DELETE of a
    later ``strategy.cancel`` then answers 404, exactly as for a cancelled
    order: closing the row with a ``cancelled`` verdict would settle the
    owed entry unbooked, or drop the engine's booked fill, and leave the
    live deal unowned.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'workingorders/w1', 'delete'):
            OrderNotFoundError('gone', ref_type='deal_id'),
    })
    executed_at = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.000')
    extras = ({'kind': 'working', EXTRAS_KEY_ENTRY_PRICE_PENDING: executed_at}
              if executed == 'entry_queued'
              else {'kind': 'working', 'entry_filled_at': time.time()})
    ctx.upsert_order('coid-w', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='w1', extras=extras)

    assert asyncio.run(broker.execute_cancel(_cancel_outcome_env())) is True

    row = ctx.get_order('coid-w')
    assert row is not None and row.closed_ts_ms is None
    assert 'cancelled' not in _event_kinds(ctx, 'coid-w')
    assert 'cancel_noop' in _event_kinds(ctx, 'coid-w')
    store.close()


def __test_helper_executed_working_extras(executed):
    """The ``extras`` of a working-order row whose execution was queued or booked."""
    if executed == 'entry_queued':
        executed_at = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.000')
        return {'kind': 'working', EXTRAS_KEY_ENTRY_PRICE_PENDING: executed_at}
    return {'kind': 'working', 'entry_filled_at': time.time()}


@pytest.mark.parametrize('executed', ['entry_queued', 'entry_booked'])
def __test_cancel_sends_no_delete_for_an_executed_working_order_row__(tmp_path, executed):
    """A cancel of a working-order row whose execution was read sends no DELETE.

    The order is gone because it executed: both cancel paths (the sweep and
    the cancel-with-outcome probe) treat the row as the filled position it
    is, log ``cancel_noop`` and keep it live; the probe reports
    ``ALREADY_FILLED`` without a venue write.
    """
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-w', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='w1',
                     extras=__test_helper_executed_working_extras(executed))

    assert asyncio.run(broker.execute_cancel(_cancel_outcome_env())) is True
    outcome = asyncio.run(broker.execute_cancel_with_outcome(_cancel_outcome_env()))

    assert outcome == CancelDispositionOutcome.ALREADY_FILLED
    assert [c[0] for c in broker._calls if c[1] == 'delete'] == []
    row = ctx.get_order('coid-w')
    assert row is not None and row.closed_ts_ms is None
    assert 'cancelled' not in _event_kinds(ctx, 'coid-w')
    assert _event_kinds(ctx, 'coid-w').count('cancel_noop') == 2
    store.close()


def __test_cancel_sweep_keeps_a_working_row_executed_while_its_delete_was_in_flight__(tmp_path):
    """The poll reads the working order's execution, queued for its price, while
    the sweep's DELETE is in flight, and the DELETE answers 404: the 404 is that
    execution, so the sweep keeps the row live as the filled position it is."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'workingorders/w1', 'delete'): OrderNotFoundError(
            "API error occured: error.not-found.dealId", ref_type='deal_id',
        ),
    })
    _seed_working_order(ctx)
    fake_response = broker._fake_response

    def executed_meanwhile(endpoint, *, data=None, method='post'):
        if (endpoint, method) == ('workingorders/w1', 'delete'):
            ctx.upsert_order('coid-w', symbol='EURUSD', side='buy', qty=1.0,
                             state='confirmed', pine_entry_id='Long',
                             exchange_order_id='w1',
                             extras=__test_helper_executed_working_extras('entry_queued'))
        return fake_response(endpoint, data=data, method=method)

    broker._fake_response = executed_meanwhile
    assert asyncio.run(broker.execute_cancel(_cancel_outcome_env())) is True

    assert [c[0] for c in broker._calls if c[1] == 'delete'] == ['workingorders/w1']
    row = ctx.get_order('coid-w')
    assert row is not None and row.closed_ts_ms is None
    kinds = _event_kinds(ctx, 'coid-w')
    assert 'cancelled' not in kinds
    assert 'cancel_noop' in kinds
    store.close()


def __test_cancel_reports_a_closed_queued_working_execution_as_filled_and_closed__(tmp_path):
    """The entry's last order is a closed working-order row whose execution was
    queued for its price: it filled, so the cancel probe reports
    ``FILLED_AND_CLOSED``, never a confirmed cancel of an unfilled order."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-w', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='w1',
                     extras=__test_helper_executed_working_extras('entry_queued'))
    ctx.close_order('coid-w')

    outcome = asyncio.run(broker.execute_cancel_with_outcome(_cancel_outcome_env()))

    assert outcome == CancelDispositionOutcome.FILLED_AND_CLOSED
    assert [c[0] for c in broker._calls if c[1] == 'delete'] == []
    store.close()


def _cancel_outcome_env(pine_id='Long', symbol='EURUSD', from_entry=None):
    return DispatchEnvelope(
        intent=CancelIntent(pine_id=pine_id, symbol=symbol,
                            from_entry=from_entry),
        run_tag='test', bar_ts_ms=1700000000000,
    )


def _seed_working_order(ctx, *, coid='coid-w', pine_id='Long',
                        exchange_order_id='w1'):
    ctx.upsert_order(coid, symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id=pine_id,
                     exchange_order_id=exchange_order_id,
                     extras={'kind': 'working'})


def __test_cancel_with_outcome_delete_success_confirms__(tmp_path):
    """A clean DELETE resolves the cancel-tentative as CANCEL_CONFIRMED."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('workingorders/w1', 'delete'): {},
    })
    _seed_working_order(ctx)
    outcome = asyncio.run(
        broker.execute_cancel_with_outcome(_cancel_outcome_env()))
    assert outcome == CancelDispositionOutcome.CANCEL_CONFIRMED
    store.close()


def __test_cancel_with_outcome_404_filled_is_already_filled__(tmp_path):
    """A 404 whose activity shows a fill resolves as ALREADY_FILLED.

    The engine must restore the bracket legs onto the freshly opened
    position, so this branch requires positive fill evidence.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'workingorders/w1', 'delete'):
            OrderNotFoundError('gone', ref_type='deal_id'),
        ('history/activity', 'get'): {'activities': [
            {'epic': 'EURUSD', 'dateUTC': '2026-04-21T10:00:00.000',
             'dealId': 'w1', 'type': 'POSITION', 'status': 'EXECUTED'},
        ]},
    })
    _seed_working_order(ctx)
    outcome = asyncio.run(
        broker.execute_cancel_with_outcome(_cancel_outcome_env()))
    assert outcome == CancelDispositionOutcome.ALREADY_FILLED
    store.close()


def __test_cancel_with_outcome_404_cancelled_confirms__(tmp_path):
    """A 404 whose activity shows a prior cancel is idempotent CANCEL_CONFIRMED."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'workingorders/w1', 'delete'):
            OrderNotFoundError('gone', ref_type='deal_id'),
        ('history/activity', 'get'): {'activities': [
            {'epic': 'EURUSD', 'dateUTC': '2026-04-21T10:00:00.000',
             'dealId': 'w1', 'type': 'WORKING_ORDER', 'status': 'DELETED'},
        ]},
    })
    _seed_working_order(ctx)
    outcome = asyncio.run(
        broker.execute_cancel_with_outcome(_cancel_outcome_env()))
    assert outcome == CancelDispositionOutcome.CANCEL_CONFIRMED
    store.close()


def __test_cancel_with_outcome_404_rejected_too_late__(tmp_path):
    """A 404 whose activity shows expiry / rejection without fill is
    TOO_LATE_TO_CANCEL (terminal non-fill — engine treats it as a
    confirmed cancel, must NOT restore legs)."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'workingorders/w1', 'delete'):
            OrderNotFoundError('gone', ref_type='deal_id'),
        ('history/activity', 'get'): {'activities': [
            {'epic': 'EURUSD', 'dateUTC': '2026-04-21T10:00:00.000',
             'dealId': 'w1', 'type': 'WORKING_ORDER', 'status': 'REJECTED'},
        ]},
    })
    _seed_working_order(ctx)
    outcome = asyncio.run(
        broker.execute_cancel_with_outcome(_cancel_outcome_env()))
    assert outcome == CancelDispositionOutcome.TOO_LATE_TO_CANCEL
    store.close()


def __test_cancel_with_outcome_404_no_activity_unknown__(tmp_path):
    """A 404 with no terminal activity row for the dealId stays UNKNOWN so
    the reconcile loop retries (never fabricate a resolution)."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'workingorders/w1', 'delete'):
            OrderNotFoundError('gone', ref_type='deal_id'),
        ('history/activity', 'get'): {'activities': [
            {'epic': 'EURUSD', 'dateUTC': '2026-04-21T10:00:00.000',
             'dealId': 'other-deal', 'type': 'POSITION',
             'status': 'EXECUTED'},
        ]},
    })
    _seed_working_order(ctx)
    outcome = asyncio.run(
        broker.execute_cancel_with_outcome(_cancel_outcome_env()))
    assert outcome == CancelDispositionOutcome.UNKNOWN
    store.close()


def __test_cancel_with_outcome_network_error_raises_unknown__(tmp_path):
    """A transient DELETE failure is a transport fault, not a venue answer.

    The row stays live for the retry loop, but the probe is reported by
    raising so the sync engine does not count it as venue evidence."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'workingorders/w1', 'delete'):
            httpx.ConnectError('boom'),
    })
    _seed_working_order(ctx)
    with pytest.raises(OrderDispositionUnknownError) as exc:
        asyncio.run(broker.execute_cancel_with_outcome(_cancel_outcome_env()))
    assert isinstance(exc.value.__cause__, httpx.ConnectError)
    assert len(list(ctx.iter_live_orders())) == 1
    store.close()


def __test_cancel_with_outcome_no_working_target_unknown__(tmp_path):
    """No live working-order target → UNKNOWN (a filled position is not a
    cancel-tentative subject; the reconcile loop must not resolve it)."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-p', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L',
                     extras={'kind': 'position'})
    outcome = asyncio.run(
        broker.execute_cancel_with_outcome(_cancel_outcome_env()))
    assert outcome == CancelDispositionOutcome.UNKNOWN
    assert not any(c[1] == 'delete' for c in broker._calls)
    store.close()


@pytest.mark.parametrize('activities', [
    [],
    [{'epic': 'EURUSD', 'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'w1',
      'type': 'WORKING_ORDER', 'status': 'DELETED'}],
], ids=['history_without_it', 'history_with_it'])
def __test_cancel_with_outcome_whose_booking_failed_is_confirmed_on_the_retry__(
        tmp_path, activities):
    """The venue accepted the DELETE, but closing the row could not be
    journaled: the probe raises (the engine counts it as no answer), and the
    engine's retry, whose DELETE now answers 404, confirms the cancel from the
    accepted DELETE, whether or not the activity history still lists the
    cancel. The row is closed and audited exactly once."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('workingorders/w1', 'delete'): {},
    })
    _seed_working_order(ctx)
    close_order = ctx.close_order

    def failing(*args, **kwargs):
        del ctx.close_order
        raise sqlite3.OperationalError("disk I/O error")

    ctx.close_order = failing
    with pytest.raises(sqlite3.OperationalError):
        asyncio.run(broker.execute_cancel_with_outcome(_cancel_outcome_env()))
    assert ctx.close_order == close_order
    row = ctx.get_order('coid-w')
    assert row is not None and row.closed_ts_ms is None

    broker._responses[('error', 'workingorders/w1', 'delete')] = OrderNotFoundError(
        'gone', ref_type='deal_id')
    broker._responses[('history/activity', 'get')] = {'activities': activities}
    outcome = asyncio.run(broker.execute_cancel_with_outcome(_cancel_outcome_env()))
    assert outcome == CancelDispositionOutcome.CANCEL_CONFIRMED
    assert list(ctx.iter_live_orders()) == []
    assert _event_kinds(ctx, 'coid-w').count('cancelled') == 1
    store.close()


@pytest.mark.parametrize('close_fails', [False, True], ids=['stamp', 'stamp_and_close'])
def __test_cancel_with_outcome_whose_accepted_stamp_failed_still_settles__(
        tmp_path, close_fails):
    """The venue accepted the DELETE, but its accepted-cancel stamp cannot be
    written. The booking of the cancel still runs: with ``stamp`` the cancel
    is confirmed at once; with ``stamp_and_close`` the probe raises and the
    retry, whose DELETE answers 404 with no history row, is confirmed from
    the stamp still waiting to commit. The next poll retires the stamp's
    pending write."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('workingorders/w1', 'delete'): {},
    })
    _seed_working_order(ctx)
    upsert_order = ctx.upsert_order
    close_order = ctx.close_order

    def failing_stamp(coid, **fields):
        if 'own_cancel_accepted_sent_at' in (fields.get('extras') or {}):
            del ctx.upsert_order
            raise sqlite3.OperationalError("disk I/O error")
        return upsert_order(coid, **fields)

    def failing_close(*_args, **_kwargs):
        del ctx.close_order
        raise sqlite3.OperationalError("disk I/O error")

    ctx.upsert_order = failing_stamp
    if close_fails:
        ctx.close_order = failing_close
        with pytest.raises(sqlite3.OperationalError):
            asyncio.run(broker.execute_cancel_with_outcome(_cancel_outcome_env()))
        broker._responses[('error', 'workingorders/w1', 'delete')] = OrderNotFoundError(
            'gone', ref_type='deal_id')
        broker._responses[('history/activity', 'get')] = {'activities': []}
    assert ctx.close_order == close_order
    outcome = asyncio.run(broker.execute_cancel_with_outcome(_cancel_outcome_env()))
    assert outcome == CancelDispositionOutcome.CANCEL_CONFIRMED
    assert list(ctx.iter_live_orders()) == []
    assert _event_kinds(ctx, 'coid-w').count('cancelled') == 1

    asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))
    assert broker._deferred_parks == {}
    store.close()


@pytest.mark.parametrize('history', ['cancel_listed', 'cancel_aged_out'])
def __test_accepted_cancel_whose_stamp_never_committed_is_settled_after_a_restart__(
        tmp_path, history):
    """The venue accepted the DELETE of a resting entry order, but neither its
    accepted-cancel stamp nor the row's close could be journaled, and the
    process dies with the stamp still deferred. The restart sees the order
    gone from ``/workingorders``; with ``cancel_listed`` the day's activity
    still shows the cancel, with ``cancel_aged_out`` it shows nothing. The
    restart must neither book a fill nor leave the row live, and the
    engine's re-armed cancel probe gets a definite answer."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('workingorders/w1', 'delete'): {},
    })
    _seed_working_order(ctx)
    ctx.add_ref('coid-w', 'deal_id', 'w1')
    upsert_order = ctx.upsert_order

    def failing_stamp(coid, **fields):
        if 'own_cancel_accepted_sent_at' in (fields.get('extras') or {}):
            raise sqlite3.OperationalError("disk I/O error")
        return upsert_order(coid, **fields)

    def failing_close(*_args, **_kwargs):
        raise sqlite3.OperationalError("disk I/O error")

    ctx.upsert_order = failing_stamp
    ctx.close_order = failing_close
    with pytest.raises(sqlite3.OperationalError):
        asyncio.run(broker.execute_cancel_with_outcome(_cancel_outcome_env()))
    assert list(broker._deferred_parks) == ['own-cancel-accepted:coid-w']
    del ctx.upsert_order
    del ctx.close_order
    ctx.close()

    cancelled_at = datetime.fromtimestamp(time.time() - 5.0, tz=timezone.utc).strftime(
        '%Y-%m-%dT%H:%M:%S.%f')[:-3]
    activities = ([{
        'epic': 'EURUSD', 'dealId': 'w1', 'type': 'WORKING_ORDER', 'status': 'DELETED',
        'source': 'USER', 'dateUTC': cancelled_at,
        'details': {'direction': 'BUY', 'size': 1.0},
    }] if history == 'cancel_listed' else [])
    restarted = _FakeBroker(config=_make_config(), responses={
        ('markets/EURUSD', 'get'): _RULES_RESP,
        ('positions', 'get'): {'positions': []},
        ('workingorders', 'get'): {'workingOrders': []},
        ('history/activity', 'get'): {'activities': activities},
        ('error', 'workingorders/w1', 'delete'): OrderNotFoundError('gone', ref_type='deal_id'),
    })
    restarted._account_id = 'capitalcom-demo-test-account'
    restarted.store_ctx = ctx = store.open_run(
        RunIdentity(strategy_id="test", symbol="EURUSD", timeframe="60",
                    account_id="test-account", label=None),
        script_source="// test",
    )
    latched = _capture_quarantine(restarted)
    asyncio.run(restarted._recover_in_flight_submissions())
    events = asyncio.run(_drain_agen(restarted._reconcile_snapshot({}, {})))
    assert [e for e in events if e.event_type == 'filled'] == []
    outcome = asyncio.run(restarted.execute_cancel_with_outcome(_cancel_outcome_env()))
    assert outcome != CancelDispositionOutcome.UNKNOWN, outcome
    assert outcome != CancelDispositionOutcome.ALREADY_FILLED
    assert [r.client_order_id for r in ctx.iter_live_orders()] == []
    assert latched == []
    store.close()


def __test_cancel_probe_with_a_live_entry_row_ignores_an_older_ended_order__(tmp_path):
    """An earlier order of the same entry ended unfilled, but the entry has a
    live row again (its new order is still being placed): the ended order
    says nothing about the live one, so the probe stays unknown."""
    broker, store, ctx = _make_broker(tmp_path)
    _seed_working_order(ctx, coid='coid-old', exchange_order_id='w0')
    ctx.close_order('coid-old')
    ctx.upsert_order('coid-new', symbol='EURUSD', side='buy', qty=1.0,
                     state='submitted', pine_entry_id='Long',
                     extras={'kind': 'working'})
    outcome = asyncio.run(broker.execute_cancel_with_outcome(_cancel_outcome_env()))
    assert outcome == CancelDispositionOutcome.UNKNOWN
    ctx.close_order('coid-new')
    outcome = asyncio.run(broker.execute_cancel_with_outcome(_cancel_outcome_env()))
    assert outcome == CancelDispositionOutcome.CANCEL_CONFIRMED
    store.close()


def __test_modify_entry_size_change_falls_back_to_super__(tmp_path):
    # With size change the override delegates to super().modify_entry,
    # which is cancel+execute. We assert that by verifying a DELETE was
    # attempted (base class cancel path).
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('workingorders/w1', 'delete'): {},
        ('workingorders', 'post'): {'dealReference': 'newref'},
        ('confirms/newref', 'get'): {
            'dealStatus': 'ACCEPTED', 'status': 'OPEN', 'dealId': 'w2',
        },
    })
    ctx.upsert_order('coid-w', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='w1',
                     extras={'kind': 'working', 'order_type': 'limit'})
    old = _entry_envelope(qty=1.0, order_type=OrderType.LIMIT, limit=1.2)
    new = _entry_envelope(qty=2.0, order_type=OrderType.LIMIT, limit=1.2)
    asyncio.run(broker.modify_entry(old, new))
    # super().modify_entry → cancel path → DELETE working order
    assert any(c[0] == 'workingorders/w1' and c[1] == 'delete'
               for c in broker._calls)
    store.close()


def __test_process_activity_external_is_logged_and_skipped__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path)
    events_before = 0
    events = list(ctx._store._conn.execute(
        "SELECT id FROM events WHERE run_instance_id = ?",
        (ctx.run_instance_id,),
    ))
    events_before = len(events)
    activities = [{
        'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'external-deal',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'DEALER',
        'epic': 'EURUSD', 'direction': 'BUY', 'size': 1.0,
    }]

    async def drain():
        out = []
        async for ev in broker._process_activity(activities):
            out.append(ev)
        return out

    emitted = asyncio.run(drain())
    assert emitted == []  # external, not emitted
    events_after = list(ctx._store._conn.execute(
        "SELECT kind FROM events WHERE run_instance_id = ?",
        (ctx.run_instance_id,),
    ))
    kinds = [r['kind'] for r in events_after]
    assert 'external_activity_ignored' in kinds
    store.close()


def __test_process_activity_unmatched_then_matched_emits_on_second_poll__(tmp_path):
    """Race: ``execute_entry``'s confirm step has not yet attached the
    deal_id when the watch_orders poller first sees the EXECUTED activity.
    The first poll classifies it as external (logged once, fingerprint NOT
    cached). The bot then runs ``add_ref('deal_id', …)``. The second poll
    re-evaluates the same activity, finds the row, and emits the fill.
    """
    broker, store, ctx = _make_broker(tmp_path)
    # Bot has dispatched the entry but not yet attached the deal_id ref.
    ctx.upsert_order('coid', symbol='EURUSD', side='buy', qty=1.0,
                     state='server_ref_seen', pine_entry_id='Long',
                     extras={'kind': 'position'})
    activity = {
        'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'd-late',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'DEALER',
        'size': 1.0, 'level': 1.10,
    }

    async def drain(acts):
        out = []
        async for ev in broker._process_activity(acts):
            out.append(ev)
        return out

    first = asyncio.run(drain([activity]))
    assert first == []  # row not yet linked to deal_id

    # Bot's confirm step lands.
    ctx.add_ref('coid', 'deal_id', 'd-late')
    ctx.set_exchange_id('coid', 'd-late')
    ctx.set_order_state('coid', 'confirmed')

    second = asyncio.run(drain([activity]))
    assert len(second) == 1
    assert second[0].event_type == 'filled'
    assert second[0].pine_id == 'Long'

    # And a third poll should NOT re-emit (now in seen_fingerprints).
    third = asyncio.run(drain([activity]))
    assert third == []

    # external_activity_ignored logged exactly once across the three polls.
    kinds = [
        r['kind'] for r in ctx._store._conn.execute(
            "SELECT kind FROM events WHERE run_instance_id = ?",
            (ctx.run_instance_id,),
        )
    ]
    assert kinds.count('external_activity_ignored') == 1
    assert kinds.count('activity_processed') == 1
    store.close()


def __test_process_activity_prunes_dedup_state_behind_watermark__(tmp_path):
    """The per-poll dedup structures stay bounded by the rolling window.

    ``seen_fingerprints`` drops entries whose ``dateUTC`` fell behind the
    ``last_date_utc`` watermark (the watermark guard skips such rows
    before their fingerprint is consulted, so the entries are
    unreachable), and ``external_logged_fingerprints`` retains only
    fingerprints still present in the current batch. Guards the
    session-long memory-leak fix.
    """
    broker, store, ctx = _make_broker(tmp_path)
    quarantined = _capture_quarantine(broker)
    ctx.upsert_order('coid', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     extras={'kind': 'position'})
    ctx.add_ref('coid', 'deal_id', 'd-1')
    ctx.set_exchange_id('coid', 'd-1')
    entry = {
        'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'd-1',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'DEALER',
        'size': 1.0, 'level': 1.10,
    }
    external = {
        'dateUTC': '2026-04-21T10:00:01.000', 'dealId': 'ext-deal',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'DEALER',
        'size': 2.0, 'level': 1.20,
    }

    async def drain(acts):
        out = []
        async for ev in broker._process_activity(acts):
            out.append(ev)
        return out

    cursor = broker._activity_cursor
    asyncio.run(drain([entry, external]))
    entry_fp = _activity_fingerprint(entry)
    external_fp = _activity_fingerprint(external)
    assert entry_fp in cursor.seen_fingerprints
    assert external_fp in cursor.external_logged_fingerprints

    # Next poll: the entry activity rolled out of the venue's window and a
    # newer row advanced the watermark past it; the external row is gone.
    later = {
        'dateUTC': '2026-04-21T10:02:00.000', 'dealId': 'd-1',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        'size': 1.0, 'level': 1.15,
    }
    asyncio.run(drain([later]))
    assert entry_fp not in cursor.seen_fingerprints
    assert _activity_fingerprint(later) in cursor.seen_fingerprints
    assert cursor.external_logged_fingerprints == set()
    # No own close explains the USER close: it is booked, then reported.
    assert len(quarantined) == 1
    store.close()


def _seed_entry_row(ctx, coid: str, deal_id: str) -> None:
    ctx.upsert_order(coid, symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id=coid,
                     extras={'kind': 'position'})
    ctx.add_ref(coid, 'deal_id', deal_id)
    ctx.set_exchange_id(coid, deal_id)


def _entry_activity(date_utc: str, deal_id: str) -> dict:
    return {
        'dateUTC': date_utc, 'dealId': deal_id,
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        'details': {'size': 1.0, 'level': 1.10, 'direction': 'BUY'},
    }


def __test_process_activity_keeps_an_unmatched_row_behind_the_watermark__(tmp_path):
    """An activity whose deal reference is not stored yet stays retryable.

    A later matched row in the same batch must not move the watermark past
    it: once ``execute_entry`` stores the reference, the next poll has to
    deliver the fill.
    """
    broker, store, ctx = _make_broker(tmp_path)
    _seed_entry_row(ctx, 'late-ref', 'd-late')
    first = _entry_activity('2026-04-21T10:00:00.000', 'd-race')
    second = _entry_activity('2026-04-21T10:00:05.000', 'd-late')

    async def drain(acts):
        return [ev async for ev in broker._process_activity(acts)]

    assert [ev.order.id for ev in asyncio.run(drain([first, second]))] == ['d-late']
    _seed_entry_row(ctx, 'race-ref', 'd-race')
    replayed = asyncio.run(drain([first, second]))
    assert [ev.order.id for ev in replayed] == ['d-race']
    store.close()


def __test_reconnect_keeps_the_watermark_behind_an_unmatched_row__(tmp_path):
    """A reconnect must not rebuild the watermark past a retryable row.

    The unmatched row leaves no persisted constraint, so rebuilding the
    cursor from ``activity_processed`` events would jump to the newer
    matched row — beyond the publication-lag band — and the date guard
    would drop the earlier fill once its reference lands.
    """
    broker, store, ctx = _make_broker(tmp_path)
    _seed_entry_row(ctx, 'late-ref', 'd-late')
    first = _entry_activity('2026-04-21T10:00:00.000', 'd-race')
    second = _entry_activity('2026-04-21T10:01:30.000', 'd-late')

    async def drain(acts):
        return [ev async for ev in broker._process_activity(acts)]

    assert [ev.order.id for ev in asyncio.run(drain([first, second]))] == ['d-late']
    broker._connection_generation = 1
    asyncio.run(broker._load_activity_cursor_from_events())
    _seed_entry_row(ctx, 'race-ref', 'd-race')
    replayed = asyncio.run(drain([first, second]))
    assert [ev.order.id for ev in replayed] == ['d-race']
    store.close()


def __test_process_activity_delivers_a_row_published_after_a_newer_one__(tmp_path):
    """The venue publishes a row up to a minute after the deal it stamps.

    A row stamped before the watermark but within that lag is still a fill
    the engine has not seen; only rows older than the lag band are skipped.
    """
    broker, store, ctx = _make_broker(tmp_path)
    _seed_entry_row(ctx, 'newer', 'd-newer')
    _seed_entry_row(ctx, 'late', 'd-late')
    _seed_entry_row(ctx, 'stale', 'd-stale')
    newer = _entry_activity('2026-04-21T10:00:30.000', 'd-newer')
    late = _entry_activity('2026-04-21T10:00:00.000', 'd-late')
    stale = _entry_activity('2026-04-21T09:59:00.000', 'd-stale')

    async def drain(acts):
        return [ev async for ev in broker._process_activity(acts)]

    assert [ev.order.id for ev in asyncio.run(drain([newer]))] == ['d-newer']
    delivered = asyncio.run(drain([stale, late, newer]))
    assert [ev.order.id for ev in delivered] == ['d-late']
    assert asyncio.run(drain([stale, late, newer])) == []
    store.close()


def __test_process_activity_fills_zero_level_from_position_snapshot__(tmp_path):
    """Capital.com sometimes returns a market-entry activity row with an
    empty/zero ``level`` field.  The fill price must be back-filled from
    the same poll cycle's ``GET /positions`` snapshot — otherwise the
    resulting :class:`OrderEvent` carries ``fill_price=0.0`` and
    :meth:`BrokerPosition.record_fill` silently drops it, stranding
    ``position.size`` at zero.
    """
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='d1', extras={'kind': 'position'})
    ctx.add_ref('coid', 'deal_id', 'd1')
    activity = {
        'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'd1',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'DEALER',
        'size': 1.0, 'level': 0.0,
    }
    positions_by_deal = {'d1': {'position': {'dealId': 'd1', 'level': 1.17341}}}

    async def drain(acts, snap):
        out = []
        async for ev in broker._process_activity(acts, snap):
            out.append(ev)
        return out

    events = asyncio.run(drain([activity], positions_by_deal))
    assert len(events) == 1
    assert events[0].event_type == 'filled'
    assert events[0].fill_price == 1.17341
    # The content-addressed activity fingerprint is stamped as the canonical
    # fill_id so the engine's duplicate-fill gate can drop a redelivered copy.
    assert events[0].fill_id == _activity_fingerprint(activity)
    store.close()


def __test_process_activity_fills_zero_level_from_extras_confirm_level__(tmp_path):
    """Poll-cycle race: the fill lands *between* the same poll's
    ``/positions`` and ``/history/activity`` fetches, so the activity
    row reports ``level=0`` AND the snapshot has no row for this
    ``dealId`` either. The price is recovered from
    ``row.extras['confirm_level']`` — persisted by :meth:`execute_entry`
    after the synchronous confirm step. Without this fallback the
    resulting :class:`OrderEvent` carries ``fill_price=0.0``, the
    sync engine emits a broker-warning, and ``position.size`` strands
    at zero.
    """
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='d1',
                     extras={'kind': 'position', 'confirm_level': 1.17350})
    ctx.add_ref('coid', 'deal_id', 'd1')
    activity = {
        'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'd1',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'DEALER',
        'size': 1.0, 'level': 0.0,
    }
    # Empty positions snapshot — the race scenario this fallback covers.
    positions_by_deal: dict[str, dict] = {}

    async def drain(acts, snap):
        out = []
        async for ev in broker._process_activity(acts, snap):
            out.append(ev)
        return out

    events = asyncio.run(drain([activity], positions_by_deal))
    assert len(events) == 1
    assert events[0].event_type == 'filled'
    assert events[0].fill_price == 1.17350
    store.close()


def __test_process_activity_fingerprint_dedups_in_session__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path)
    # Seed an owned row
    ctx.upsert_order('coid', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='d1', extras={'kind': 'position'})
    ctx.add_ref('coid', 'deal_id', 'd1')
    activity = {
        'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'd1',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'DEALER',
        'size': 1.0, 'level': 1.10,
    }

    async def drain(acts):
        out = []
        async for ev in broker._process_activity(acts):
            out.append(ev)
        return out

    first = asyncio.run(drain([activity]))
    second = asyncio.run(drain([activity]))
    assert len(first) == 1
    assert second == []  # dedup'd via fingerprint
    store.close()


def _seed_working_order_row(ctx, *, coid='coid-wo', deal_id='wo-1'):
    """A confirmed stop-entry working order awaiting its trigger."""
    ctx.upsert_order(coid, symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L',
                     exchange_order_id=deal_id,
                     extras={'kind': 'working',
                             'missing_pending_since': 123.0})
    ctx.add_ref(coid, 'deal_id', deal_id)
    return coid


def _wo_fill_activities():
    """The measured working-order fill pair (2026-08-16, order ...c2ab ->
    position ...c471): a POSITION activity under the NEW dealId whose
    ``details.workingOrderId`` back-links the order, plus the
    WORKING_ORDER EXECUTED activity under the OLD dealId — same instant.
    """
    position_act = {
        'dateUTC': '2026-08-16T22:15:11.350', 'dealId': 'pos-1',
        'epic': 'BTCUSD', 'type': 'POSITION', 'status': 'ACCEPTED',
        'source': 'USER',
        'details': {'workingOrderId': 'wo-1', 'size': 1.0,
                    'direction': 'BUY', 'level': 62895.55},
    }
    executed_act = {
        'dateUTC': '2026-08-16T22:15:11.350', 'dealId': 'wo-1',
        'epic': 'BTCUSD', 'type': 'WORKING_ORDER', 'status': 'EXECUTED',
        'source': 'USER',
        'details': {'size': 1.0, 'direction': 'BUY', 'level': 62894.3},
    }
    return position_act, executed_act


def _assert_promoted(ctx, coid, new_deal_id):
    row = ctx.get_order(coid)
    assert row is not None
    assert row.exchange_order_id == new_deal_id, (
        f"the row must follow the position's dealId — a stale "
        f"working-order ref is invisible to the disappearance tracker "
        f"and ends in a false unexpected-cancel quarantine. "
        f"Got {row.exchange_order_id!r}"
    )
    by_ref = ctx.find_by_ref('deal_id', new_deal_id)
    assert by_ref is not None and by_ref.client_order_id == coid
    extras = row.extras or {}
    assert extras.get('kind') == 'position'
    assert extras.get('promoted_from_working_order_id') == 'wo-1'
    assert extras.get('entry_filled_at') is not None
    assert extras.get('missing_pending_since') is None, (
        "the fill disproves the missing-pending premise; a surviving "
        "stamp lets the grace-expiry pass confirm a false cancel on a "
        "filled entry"
    )
    assert row.filled_qty == pytest.approx(1.0), (
        "the activity-path entry fill must stamp the journal exposure "
        "cursor — once the row is kind='position' the snapshot's "
        "working→position stamp can never run, so a zero cursor "
        "would understate the cycle-end book forever (cycle 51: "
        f"venue -0.01 vs journal 0). Got {row.filled_qty!r}"
    )


@pytest.mark.parametrize('entry', ['working_order', 'working_order_executed_only', 'position'])
def __test_entry_booked_from_its_activity_keeps_the_venue_execution_time__(tmp_path, entry):
    """Booking an entry from its execution activity, a working order's
    promotion or a position's first fill, keeps the activity's ``dateUTC``
    beside the local booking stamp: the execution is judged by when the venue
    executed it, however late the activity was read."""
    broker, store, ctx = _make_broker(tmp_path)
    position_act, executed_act = _wo_fill_activities()
    if entry == 'working_order':
        coid = _seed_working_order_row(ctx)
        activities = [position_act, executed_act]
    elif entry == 'working_order_executed_only':
        coid = _seed_working_order_row(ctx)
        activities = [executed_act]
        snapshot = {'pos-1': {'position': {'dealId': 'pos-1', 'workingOrderId': 'wo-1',
                                           'size': 1.0, 'direction': 'BUY',
                                           'level': 62895.55},
                              'market': {'epic': 'BTCUSD'}}}
    else:
        coid = 'coid-p'
        ctx.upsert_order(coid, symbol='BTCUSD', side='buy', qty=1.0, filled_qty=1.0,
                         state='confirmed', pine_entry_id='L', exchange_order_id='pos-1',
                         extras={'kind': 'position', 'confirm_level': 62895.55})
        ctx.add_ref(coid, 'deal_id', 'pos-1')
        activities = [{**position_act, 'status': 'EXECUTED',
                       'size': 1.0, 'direction': 'BUY', 'level': 62895.55}]

    async def drain(acts):
        positions = snapshot if entry == 'working_order_executed_only' else None
        return [ev async for ev in broker._process_activity(acts, positions)]

    events = asyncio.run(drain(activities))
    assert [e.event_type for e in events if e.event_type == 'filled'] == ['filled']
    row = ctx.get_order(coid)
    assert row is not None
    extras = row.extras or {}
    assert extras.get('entry_filled_at') is not None
    assert extras.get(EXTRAS_KEY_ENTRY_EXECUTED_UTC) == '2026-08-16T22:15:11.350'
    store.close()


def __test_working_order_fill_migrates_the_row_to_the_position_deal__(tmp_path):
    """The measured pair (POSITION first, as the venue returns it) yields
    exactly ONE entry fill and migrates the row onto the new dealId.
    """
    broker, store, ctx = _make_broker(tmp_path)
    coid = _seed_working_order_row(ctx)
    position_act, executed_act = _wo_fill_activities()

    async def drain(acts, snap=None):
        out = []
        async for ev in broker._process_activity(acts, snap):
            out.append(ev)
        return out

    events = asyncio.run(drain([position_act, executed_act]))
    fills = [e for e in events if e.event_type == 'filled']
    assert len(fills) == 1, (
        f"the working-order fill must be booked exactly once — got "
        f"{[(e.event_type, e.leg_type) for e in events]!r}"
    )
    assert fills[0].pine_id == 'L'
    _assert_promoted(ctx, coid, 'pos-1')

    # Replays of either activity must not re-emit the fill.
    assert asyncio.run(drain([position_act, executed_act])) == []
    store.close()


@pytest.mark.parametrize('restart', [False, True], ids=['running', 'restart'])
def __test_cancel_probe_of_an_order_that_filled_into_its_position_answers_filled__(
        tmp_path, restart):
    """The cancel's DELETE times out, so the engine probes the cancel again.
    Meanwhile the order executed: the activity poll books its fill and moves
    the row onto the position deal, in this process or, with ``restart``, in
    the next one. The entry has no working order left to DELETE, and its
    live row is the order that filled, so the probe answers that the order
    filled before the cancel instead of an unknown the engine would halt on.
    An unrelated position of the entry still decides nothing."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'workingorders/wo-1', 'delete'): httpx.TimeoutException("read timeout"),
    })
    coid = _seed_working_order_row(ctx)
    cancel = _cancel_outcome_env(pine_id='L', symbol='BTCUSD')
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.execute_cancel_with_outcome(cancel))
    if restart:
        ctx.close()
        broker = _FakeBroker(config=_make_config(), responses={})
        broker._account_id = 'capitalcom-demo-test-account'
        broker.store_ctx = ctx = store.open_run(
            RunIdentity(strategy_id="test", symbol="EURUSD", timeframe="60",
                        account_id="test-account", label=None),
            script_source="// test",
        )

    async def drain(acts):
        return [ev async for ev in broker._process_activity(acts, None)]

    fills = [e for e in asyncio.run(drain(list(_wo_fill_activities())))
             if e.event_type == 'filled']
    assert len(fills) == 1
    _assert_promoted(ctx, coid, 'pos-1')
    outcome = asyncio.run(broker.execute_cancel_with_outcome(cancel))
    assert outcome == CancelDispositionOutcome.ALREADY_FILLED
    assert [c[:2] for c in broker._calls].count(('workingorders/wo-1', 'delete')) == (
        0 if restart else 1)

    ctx.upsert_order('coid-market', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L', exchange_order_id='pos-2',
                     extras={'kind': 'position'})
    outcome = asyncio.run(broker.execute_cancel_with_outcome(cancel))
    assert outcome == CancelDispositionOutcome.UNKNOWN
    store.close()


@pytest.mark.parametrize('restart', [False, True], ids=['running', 'restart'])
def __test_cancel_probe_of_an_order_whose_position_closed_never_answers_filled__(
        tmp_path, restart):
    """The order whose cancel timed out filled into its position, and the
    position's bracket then closed it: the row stays live, stamped
    ``natural_close_at``. The probe must not answer that the order filled
    into an open position, where the engine would restore protection onto a
    position that no longer exists."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'workingorders/wo-1', 'delete'): httpx.TimeoutException("read timeout"),
    })
    coid = _seed_working_order_row(ctx)
    cancel = _cancel_outcome_env(pine_id='L', symbol='BTCUSD')
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.execute_cancel_with_outcome(cancel))
    fills = [e for e in asyncio.run(_drain_agen(broker._process_activity(
        list(_wo_fill_activities()), None))) if e.event_type == 'filled']
    assert len(fills) == 1
    _assert_promoted(ctx, coid, 'pos-1')
    entry = ctx.get_order(coid)
    assert entry is not None
    broker._close_bracket_after_natural_close(entry)
    if restart:
        ctx.close()
        broker = _FakeBroker(config=_make_config(), responses={})
        broker._account_id = 'capitalcom-demo-test-account'
        broker.store_ctx = ctx = store.open_run(
            RunIdentity(strategy_id="test", symbol="EURUSD", timeframe="60",
                        account_id="test-account", label=None),
            script_source="// test",
        )
    outcome = asyncio.run(broker.execute_cancel_with_outcome(cancel))
    assert outcome != CancelDispositionOutcome.ALREADY_FILLED
    assert [c[:2] for c in broker._calls].count(('workingorders/wo-1', 'delete')) == (
        0 if restart else 1)
    store.close()


def _swept_cancel_probe(tmp_path, venue: str, restart: bool) -> tuple:
    """Probe a cancel again after its first attempt left it unsettled, with the venue at ``venue``.

    ``working``: the DELETE never reached the venue and the order still
    rests; ``cancelled``: the DELETE landed; ``rejected``: the venue ended the
    order without a fill meanwhile; ``filled_open``: the order executed into
    its position, which is still open; ``filled_closed``: it executed, and the
    position's bracket then closed it; ``filled_closed_row``: the same, and the
    position's row is closed as well; ``never_reached``: the order's own
    submission never reached the venue (the cancel was stamped on the parked
    row, and its confirm reports the order rejected). The running process or
    a restart polls the venue once, then the engine probes the cancel again.

    :return: The probe's answer, the live rows left and the quarantines latched.
    """
    tmp_path.mkdir()
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'workingorders/w1', 'delete'): httpx.TimeoutException("read timeout"),
    })
    if venue == 'never_reached':
        _parked_working_row(ctx, coid='coid-w', deal_ref='ref-w')
        cancel = _cancel_outcome_env(pine_id='L')
        assert asyncio.run(broker.execute_cancel(cancel)) is True
    else:
        _seed_working_order(ctx)
        ctx.add_ref('coid-w', 'deal_id', 'w1')
        cancel = _cancel_outcome_env()
        with pytest.raises(OrderDispositionUnknownError):
            asyncio.run(broker.execute_cancel_with_outcome(cancel))
    ended_at = datetime.fromtimestamp(time.time() - 5.0, tz=timezone.utc).strftime(
        '%Y-%m-%dT%H:%M:%S.%f')[:-3]
    activities: list[dict] = []
    positions: list[dict] = []
    if venue in ('cancelled', 'rejected'):
        activities = [{
            'epic': 'EURUSD', 'dealId': 'w1', 'type': 'WORKING_ORDER',
            'status': 'DELETED' if venue == 'cancelled' else 'REJECTED',
            'source': 'USER', 'dateUTC': ended_at,
            'details': {'direction': 'BUY', 'size': 1.0},
        }]
    elif venue in ('filled_open', 'filled_closed', 'filled_closed_row'):
        activities = [{
            'dateUTC': ended_at, 'dealId': 'pos-1', 'epic': 'EURUSD', 'type': 'POSITION',
            'status': 'ACCEPTED', 'source': 'USER',
            'details': {'workingOrderId': 'w1', 'size': 1.0, 'direction': 'BUY',
                        'level': 1.17500},
        }, {
            'dateUTC': ended_at, 'dealId': 'w1', 'epic': 'EURUSD', 'type': 'WORKING_ORDER',
            'status': 'EXECUTED', 'source': 'USER',
            'details': {'size': 1.0, 'direction': 'BUY', 'level': 1.17500},
        }]
        positions = [{'position': {'dealId': 'pos-1', 'workingOrderId': 'w1', 'size': 1.0,
                                   'direction': 'BUY', 'level': 1.17500},
                      'market': {'epic': 'EURUSD', 'bid': 1.17500, 'offer': 1.17502}}]
    working = ([{'workingOrderData': {'dealId': 'w1', 'epic': 'EURUSD'}}]
               if venue == 'working' else [])
    responses = {
        ('markets/EURUSD', 'get'): _RULES_RESP,
        ('positions', 'get'): {'positions': positions},
        ('workingorders', 'get'): {'workingOrders': working},
        ('history/activity', 'get'): {'activities': activities},
        ('confirms/ref-w', 'get'): {'dealStatus': 'REJECTED', 'reason': 'error.x'},
        **({('workingorders/w1', 'delete'): {}} if venue == 'working' else
           {('error', 'workingorders/w1', 'delete'): OrderNotFoundError(
               'gone', ref_type='deal_id')}),
    }
    if venue in ('filled_closed', 'filled_closed_row'):
        # The fill and the bracket's close both reach the process the cancel
        # started in; only the probe comes after the restart.
        broker._responses = responses
        asyncio.run(_drain_agen(broker._poll_once()))
        entry = ctx.get_order('coid-w')
        assert entry is not None and entry.exchange_order_id == 'pos-1'
        broker._close_bracket_after_natural_close(entry)
        if venue == 'filled_closed_row':
            ctx.close_order('coid-w')
        responses = {**responses, ('positions', 'get'): {'positions': []},
                     ('history/activity', 'get'): {'activities': []}}
    if restart:
        ctx.close()
        broker = _FakeBroker(config=_make_config(), responses=responses)
        broker._account_id = 'capitalcom-demo-test-account'
        broker.store_ctx = ctx = store.open_run(
            RunIdentity(strategy_id="test", symbol="EURUSD", timeframe="60",
                        account_id="test-account", label=None),
            script_source="// test",
        )
        asyncio.run(broker._recover_in_flight_submissions())
    else:
        broker._responses = responses
    latched = _capture_quarantine(broker)
    events = asyncio.run(_drain_agen(broker._poll_once()))
    assert [e for e in events if e.event_type == 'filled'
            and venue != 'filled_open'] == []
    outcome = asyncio.run(broker.execute_cancel_with_outcome(cancel))
    live = [r.client_order_id for r in ctx.iter_live_orders()]
    store.close()
    return outcome, live, latched


#: What the engine's probe of an unsettled cancel answers, by what the venue
#: did with the order: the probe's answer and whether the order's row stays
#: live (``None``: a filled order whose position closed stays live, stamped
#: ``natural_close_at``, in the running process, and a restart that finds the
#: position gone retires it). A filled order whose position closed answers
#: ``UNKNOWN``: the Core's
#: cancel outcomes have no terminal "filled, position since closed" answer
#: (ALREADY_FILLED would restore protection onto a position that is gone), so
#: the engine halts once its cancel-tentative grace expires. Update this entry
#: when the Core gains that outcome.
_CANCEL_PROBE_EXPECTED = {
    'working': ({CancelDispositionOutcome.CANCEL_CONFIRMED}, False),
    'cancelled': ({CancelDispositionOutcome.CANCEL_CONFIRMED,
                   CancelDispositionOutcome.TOO_LATE_TO_CANCEL}, False),
    'rejected': ({CancelDispositionOutcome.CANCEL_CONFIRMED,
                  CancelDispositionOutcome.TOO_LATE_TO_CANCEL}, False),
    'filled_open': ({CancelDispositionOutcome.ALREADY_FILLED}, True),
    'filled_closed': ({CancelDispositionOutcome.FILLED_AND_CLOSED}, None),
    'filled_closed_row': ({CancelDispositionOutcome.FILLED_AND_CLOSED}, False),
    'never_reached': ({CancelDispositionOutcome.CANCEL_CONFIRMED,
                       CancelDispositionOutcome.TOO_LATE_TO_CANCEL}, False),
}


@pytest.mark.parametrize('venue', list(_CANCEL_PROBE_EXPECTED))
def __test_cancel_probe_reaches_the_same_answer_running_and_after_a_restart__(
        tmp_path, venue):
    """The cancel of an entry order did not settle at once. Whatever the venue
    did with the order meanwhile, the running process and a restart give the
    engine's next probe the same answer (:data:`_CANCEL_PROBE_EXPECTED`): an
    order the venue no longer holds unfilled is cancelled (an order it ended
    unfilled, or one that never reached it, counts the same way) and no row of
    it stays live; an order that filled into its open position answers filled
    and stays live as that position; an order that filled into a position
    closed since answers filled and closed. No quarantine latches."""
    answers, stays_live = _CANCEL_PROBE_EXPECTED[venue]
    for restart in (False, True):
        outcome, live, latched = _swept_cancel_probe(
            tmp_path / ('restart' if restart else 'running'), venue, restart)
        assert outcome in answers, (restart, outcome)
        if stays_live is not None:
            assert live == (['coid-w'] if stays_live else []), (restart, live)
        assert latched == [], (restart, latched)


def __test_working_order_fill_migrates_when_executed_arrives_first__(tmp_path):
    """Same pair, WORKING_ORDER EXECUTED sorted first: the promotion runs
    on the executed branch (batch lookup) and the POSITION activity's own
    entry fill is suppressed as a replay.
    """
    broker, store, ctx = _make_broker(tmp_path)
    coid = _seed_working_order_row(ctx)
    position_act, executed_act = _wo_fill_activities()
    executed_act = dict(executed_act, dateUTC='2026-08-16T22:15:11.100')
    position_act = dict(position_act, dateUTC='2026-08-16T22:15:11.200')

    async def drain(acts):
        out = []
        async for ev in broker._process_activity(acts):
            out.append(ev)
        return out

    events = asyncio.run(drain([executed_act, position_act]))
    fills = [e for e in events if e.event_type == 'filled']
    assert len(fills) == 1
    _assert_promoted(ctx, coid, 'pos-1')
    store.close()


def __test_working_order_fill_migrates_from_the_positions_snapshot__(tmp_path):
    """No POSITION activity in the batch (rolled out of the 60s window):
    the same-poll ``/positions`` snapshot's ``workingOrderId`` back-link
    still completes the migration.
    """
    broker, store, ctx = _make_broker(tmp_path)
    coid = _seed_working_order_row(ctx)
    _position_act, executed_act = _wo_fill_activities()
    snapshot = {
        'pos-1': {'position': {'dealId': 'pos-1', 'workingOrderId': 'wo-1',
                               'size': 1.0, 'direction': 'BUY',
                               'level': 62895.55}},
    }

    async def drain(acts, snap):
        out = []
        async for ev in broker._process_activity(acts, snap):
            out.append(ev)
        return out

    events = asyncio.run(drain([executed_act], snapshot))
    fills = [e for e in events if e.event_type == 'filled']
    assert len(fills) == 1
    _assert_promoted(ctx, coid, 'pos-1')
    store.close()


def __test_working_order_promotion_rejects_another_rows_deal__(tmp_path):
    """A promotion candidate owned by ANOTHER row is venue noise.

    Measured 2026-08-23 (cycle 61): a same-instant POSITION activity of an
    unrelated, just-TP-closed deal matched the ``workingOrderId`` back-link
    and the promote rewrote the working row onto that DEAD dealId — never
    present in ``/positions`` again, so the disappearance tracker
    confirmed a false unexpected cancel and quarantined the run. The
    promote must defer instead, and the next poll's snapshot back-link
    (the REAL position dealId) completes the migration.
    """
    broker, store, ctx = _make_broker(tmp_path)
    coid = _seed_working_order_row(ctx)
    # The unrelated row that owns the poison dealId (the just-closed 'S').
    ctx.upsert_order('coid-s', symbol='BTCUSD', side='sell', qty=1.0,
                     state='confirmed', pine_entry_id='S',
                     exchange_order_id='dead-1',
                     extras={'kind': 'position', 'entry_filled_at': 123.0})
    ctx.add_ref('coid-s', 'deal_id', 'dead-1')
    _position_act, executed_act = _wo_fill_activities()
    poison_act = {
        'dateUTC': '2026-08-16T22:15:11.350', 'dealId': 'dead-1',
        'epic': 'BTCUSD', 'type': 'POSITION', 'status': 'ACCEPTED',
        'source': 'USER',
        'details': {'workingOrderId': 'wo-1', 'size': 1.0,
                    'direction': 'BUY', 'level': 62895.55},
    }

    async def drain(acts, snap=None):
        out = []
        async for ev in broker._process_activity(acts, snap):
            out.append(ev)
        return out

    asyncio.run(drain([poison_act, executed_act]))
    row = ctx.get_order(coid)
    assert row is not None
    assert row.exchange_order_id == 'wo-1', (
        f"the promote must never steal another row's dealId — got "
        f"{row.exchange_order_id!r}"
    )
    extras = row.extras or {}
    assert extras.get('entry_filled_at') is not None
    assert extras.get('missing_pending_since') is None
    other = ctx.find_by_ref('deal_id', 'dead-1')
    assert other is not None and other.client_order_id == 'coid-s'

    # Next poll: the REAL position surfaces in /positions with the
    # back-link; the snapshot pass completes the deferred migration.
    snapshot = {
        'pos-2': {'position': {'dealId': 'pos-2', 'workingOrderId': 'wo-1',
                               'size': 1.0, 'direction': 'BUY',
                               'level': 62895.55}},
    }
    asyncio.run(_drain_agen(broker._reconcile_snapshot(snapshot, {})))
    _assert_promoted(ctx, coid, 'pos-2')
    store.close()


def __test_position_bridge_alone_emits_the_fill_and_migrates__(tmp_path):
    """Only the POSITION activity survives (the EXECUTED one rolled out of
    the window before the poll): the ``details.workingOrderId`` bridge
    must both migrate the row AND emit the entry fill itself.
    """
    broker, store, ctx = _make_broker(tmp_path)
    coid = _seed_working_order_row(ctx)
    position_act, _executed_act = _wo_fill_activities()

    async def drain(acts):
        out = []
        async for ev in broker._process_activity(acts):
            out.append(ev)
        return out

    events = asyncio.run(drain([position_act]))
    fills = [e for e in events if e.event_type == 'filled']
    assert len(fills) == 1, (
        f"with only the POSITION activity available, the bridge must "
        f"still emit the fill — got {events!r}"
    )
    assert fills[0].pine_id == 'L'
    _assert_promoted(ctx, coid, 'pos-1')
    store.close()


def __test_recover_submitted_row_single_activity_match_promotes__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'get'): {'positions': []},
        ('workingorders', 'get'): {'workingOrders': []},
        ('history/activity', 'get'): {'activities': [
            {'epic': 'EURUSD', 'details': {'direction': 'BUY', 'size': 1.0},
             'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'matched',
             'type': 'POSITION', 'status': 'EXECUTED'},
        ]},
    })
    # Submitted row whose created_ts aligns with activity dateUTC
    import datetime as _dt
    ts_ms = int(_dt.datetime(2026, 4, 21, 10, 0, 0,
                             tzinfo=_dt.UTC).timestamp() * 1000)
    ctx.upsert_order('lost-coid', symbol='EURUSD', side='buy', qty=1.0,
                     state='submitted', pine_entry_id='Long',
                     intent_key='Long')
    ctx._store._conn.execute(
        "UPDATE orders SET created_ts_ms = ? WHERE client_order_id = ?",
        (ts_ms, 'lost-coid'),
    )
    asyncio.run(broker._recover_in_flight_submissions())
    row = ctx.get_order('lost-coid')
    assert row.state == 'confirmed'
    assert row.exchange_order_id == 'matched'
    store.close()


def __test_recover_disposition_unknown_promotes_via_activity_match__(tmp_path):
    """Rows left in ``disposition_unknown`` after a POST timeout are
    treated as a superset of ``submitted`` by the recovery loop — the
    POST may or may not have landed, so an activity-match resolution is
    the same call the dossier §5.1 #3 prescribes for the pre-ref case.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'get'): {'positions': []},
        ('workingorders', 'get'): {'workingOrders': []},
        ('history/activity', 'get'): {'activities': [
            {'epic': 'EURUSD', 'details': {'direction': 'BUY', 'size': 1.0},
             'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'recovered',
             'type': 'POSITION', 'status': 'EXECUTED'},
        ]},
    })
    import datetime as _dt
    ts_ms = int(_dt.datetime(2026, 4, 21, 10, 0, 0,
                             tzinfo=_dt.UTC).timestamp() * 1000)
    ctx.upsert_order('parked-coid', symbol='EURUSD', side='buy', qty=1.0,
                     state='disposition_unknown', pine_entry_id='Long',
                     intent_key='Long')
    ctx._store._conn.execute(
        "UPDATE orders SET created_ts_ms = ? WHERE client_order_id = ?",
        (ts_ms, 'parked-coid'),
    )
    asyncio.run(broker._recover_in_flight_submissions())
    row = ctx.get_order('parked-coid')
    assert row.state == 'confirmed'
    assert row.exchange_order_id == 'recovered'
    store.close()


def __test_recover_submitted_row_multi_match_leaves_row_pending__(tmp_path):
    """Two deals match one inherited submission: recovery neither guesses nor stops.

    The row stays pending (its entry held, never sent twice) for the in-run
    lookup to settle, and the process keeps running.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'get'): {'positions': []},
        ('workingorders', 'get'): {'workingOrders': []},
        ('history/activity', 'get'): {'activities': [
            {'epic': 'EURUSD', 'details': {'direction': 'BUY', 'size': 1.0},
             'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'm1',
             'type': 'POSITION', 'status': 'EXECUTED'},
            {'epic': 'EURUSD', 'details': {'direction': 'BUY', 'size': 1.0},
             'dateUTC': '2026-04-21T10:00:00.500', 'dealId': 'm2',
             'type': 'POSITION', 'status': 'EXECUTED'},
        ]},
    })
    import datetime as _dt
    ts_ms = int(_dt.datetime(2026, 4, 21, 10, 0, 0,
                             tzinfo=_dt.UTC).timestamp() * 1000)
    ctx.upsert_order('ambiguous', symbol='EURUSD', side='buy', qty=1.0,
                     state='submitted', pine_entry_id='Long',
                     intent_key='Long')
    ctx._store._conn.execute(
        "UPDATE orders SET created_ts_ms = ? WHERE client_order_id = ?",
        (ts_ms, 'ambiguous'),
    )
    asyncio.run(broker._recover_in_flight_submissions())
    row = ctx.get_order('ambiguous')
    assert row is not None
    assert row.closed_ts_ms is None
    assert row.state == 'submitted'
    assert row.exchange_order_id is None
    assert ctx.find_by_ref('deal_id', 'm1') is None and ctx.find_by_ref('deal_id', 'm2') is None
    store.close()


def __test_trailing_monitor_pending_crosses_activation__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'putref'},
    })
    # SL leg on a long entry activates when mid rises above trail_price.
    ctx.upsert_order('sl-coid', symbol='EURUSD', side='sell', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     from_entry='Long',
                     trailing_distance=0.0050,
                     extras={'leg_kind': 'sl',
                             'parent_deal_id': 'deal-L',
                             'trail_state': 'pending',
                             'trail_activation_price': 1.15})
    positions = {'deal-L': {
        'market': {'epic': 'EURUSD', 'bid': 1.1502, 'offer': 1.1504},
        'position': {'trailingStop': False},
    }}

    asyncio.run(broker._trailing_activation_monitor(positions))
    row = ctx.get_order('sl-coid')
    assert row.extras.get('trail_state') == 'activating'
    assert any(c[0] == 'positions/deal-L' and c[1] == 'put'
               for c in broker._calls)
    store.close()


def __test_trailing_monitor_activation_journal_failure_retries_next_tick__(tmp_path):
    """The activation PUT landed but ``activating`` cannot be journaled: the
    monitor does not abort the poll, the row stays ``pending`` without a
    half-written audit, and the next poll journals the activation the venue
    took instead of sending it again."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'putref'},
    })
    ctx.upsert_order('sl-coid', symbol='EURUSD', side='sell', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     from_entry='Long', trailing_distance=0.005,
                     extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                             'trail_state': 'pending',
                             'trail_activation_price': 1.15})
    positions = {'deal-L': {
        'market': {'epic': 'EURUSD', 'bid': 1.1502, 'offer': 1.1504},
        'position': {'trailingStop': False},
    }}
    log_event = ctx.log_event

    def failing(kind, *args, **kwargs):
        if kind == 'trailing_activation_triggered':
            ctx.log_event = log_event
            raise sqlite3.OperationalError("disk I/O error")
        return log_event(kind, *args, **kwargs)

    ctx.log_event = failing
    asyncio.run(broker._trailing_activation_monitor(positions))
    row = ctx.get_order('sl-coid')
    assert row is not None and row.extras.get('trail_state') == 'pending'

    asyncio.run(broker._trailing_activation_monitor(positions))
    row = ctx.get_order('sl-coid')
    assert row is not None and row.extras.get('trail_state') == 'pending'
    asyncio.run(_drain_agen(broker._reconcile_snapshot(positions, {})))
    asyncio.run(broker._trailing_activation_monitor(positions))
    row = ctx.get_order('sl-coid')
    assert row is not None and row.extras.get('trail_state') == 'activating'
    assert [kind for kind, *_ in ctx.iter_events_by_kind_for_run_id(
        'trailing_activation_triggered')] != []
    puts = [c for c in broker._calls if c[0] == 'positions/deal-L' and c[1] == 'put']
    assert len(puts) == 1
    store.close()


def __test_trailing_monitor_own_write_record_failure_still_activates__(tmp_path):
    """The record of the bot's own protection write cannot be journaled after
    the venue took the PUT: the failure is logged, and the activation the
    monitor journals after the request still goes through."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'putref'},
    })
    ctx.upsert_order('sl-coid', symbol='EURUSD', side='sell', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     from_entry='Long', trailing_distance=0.005,
                     extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                             'trail_state': 'pending',
                             'trail_activation_price': 1.15})
    positions = {'deal-L': {
        'market': {'epic': 'EURUSD', 'bid': 1.1502, 'offer': 1.1504},
        'position': {'trailingStop': False},
    }}
    recorded: list[str] = []

    def failing(*_args, **_kwargs):
        recorded.append('own_write')
        raise sqlite3.OperationalError("disk I/O error")

    broker._note_own_level_write = failing
    broker._note_own_protection_write = failing
    asyncio.run(broker._trailing_activation_monitor(positions))
    assert recorded == ['own_write']
    row = ctx.get_order('sl-coid')
    assert row is not None and row.extras.get('trail_state') == 'activating'
    store.close()


def __test_trailing_monitor_pending_stays_pending_on_put_failure__(tmp_path):
    """Transient PUT failure must not advance the row past ``pending``.

    If the first activation PUT raises a ``BrokerError``, the row must
    stay in ``pending`` so the next tick re-enters the send path.
    Previously the row flipped to ``activating`` *before* the PUT, so a
    failed PUT left the protective trailing stop inactive forever.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/deal-L', 'put'): BrokerError("transient"),
    })
    ctx.upsert_order('sl-coid', symbol='EURUSD', side='sell', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     from_entry='Long', trailing_distance=0.005,
                     extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                             'trail_state': 'pending',
                             'trail_activation_price': 1.15})
    positions = {'deal-L': {
        'market': {'epic': 'EURUSD', 'bid': 1.1502, 'offer': 1.1504},
        'position': {'trailingStop': False},
    }}

    asyncio.run(broker._trailing_activation_monitor(positions))
    row = ctx.get_order('sl-coid')
    assert row.extras.get('trail_state') == 'pending', (
        f"failed PUT must leave trail_state pending, got "
        f"{row.extras.get('trail_state')!r}"
    )
    # The PUT was attempted exactly once this tick.
    put_calls = [c for c in broker._calls if c[1] == 'put']
    assert len(put_calls) == 1
    store.close()


def __test_trailing_monitor_activating_to_active_on_snapshot__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('sl-coid', symbol='EURUSD', side='sell', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     from_entry='Long', trailing_distance=0.005,
                     extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                             'trail_state': 'activating',
                             'trail_activation_price': 1.15})
    positions = {'deal-L': {
        'market': {'epic': 'EURUSD', 'bid': 1.16, 'offer': 1.1602},
        'position': {'trailingStop': True},  # exchange confirms
    }}

    asyncio.run(broker._trailing_activation_monitor(positions))
    row = ctx.get_order('sl-coid')
    assert 'trail_state' not in (row.extras or {})
    assert row.trailing_stop is True
    store.close()


def __test_missing_pending_tracker_fires_unexpected_cancel__(tmp_path):
    # stop policy (BrokerPlugin default) → UnexpectedCancelError bubbles up.
    # The grace-expiry verdict probes the deal directly; the venue answers
    # not-found for the vanished position, confirming the cancel.
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/gone', 'get'): OrderNotFoundError(
            "API error occured: error.not-found.dealId", ref_type='deal_id',
        ),
    })
    # 120s in the past easily exceeds the internal grace window
    # (max(5s, _POLL_INTERVAL_S * 5) = 7.5s).
    old_ts = epoch_time_compat = __import__('time').time() - 120.0
    ctx.upsert_order('lost', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='gone',
                     extras={'missing_pending_since': old_ts,
                             'kind': 'position'})

    async def drain():
        events = []
        async for ev in broker._missing_pending_tracker({}, {}):
            events.append(ev)
        return events

    with pytest.raises(UnexpectedCancelError):
        asyncio.run(drain())
    store.close()


def __test_missing_pending_tracker_stop_with_sink_quarantines__(tmp_path):
    # With the runner-wired quarantine sink present, the default 'stop' policy
    # latches the engine quarantine instead of raising: the poll loop (and the
    # process) stays alive while trading is stopped engine-side.
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/gone', 'get'): OrderNotFoundError(
            "API error occured: error.not-found.dealId", ref_type='deal_id',
        ),
    })
    latched = _capture_quarantine(broker)
    old_ts = __import__('time').time() - 120.0
    ctx.upsert_order('lost', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='gone',
                     extras={'missing_pending_since': old_ts,
                             'kind': 'position'})

    async def drain():
        events = []
        async for ev in broker._missing_pending_tracker({}, {}):
            events.append(ev)
        return events

    events = asyncio.run(drain())   # no raise: the process stays alive
    assert len(events) == 1 and events[0].event_type == 'cancelled'
    assert len(latched) == 1
    reason, context, kind = latched[0]
    assert 'lost' in reason
    assert context['policy'] == 'stop'
    assert kind is QuarantineKind.EXTERNAL_INTERVENTION
    row = ctx.get_order('lost')
    assert row is not None and row.closed_ts_ms is not None
    store.close()


def __test_presence_diff_exempts_a_zero_retained_fold_row__(tmp_path):
    """A zero-retained fold row must never be stamped as missing.

    Covers the crash window between the fold rebase (cursor -> 0.0) and the
    row's close: the deal provably no longer exists on the venue (its whole
    volume netted opposite deals), so its absence from both namespaces is
    expected. A normal position row missing from both namespaces must still
    be stamped — the exemption is scoped to the proven case only.
    """
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('fold-flat', symbol='EURUSD', side='buy', qty=2.0,
                     state='confirmed', pine_entry_id='L',
                     exchange_order_id='deal-fold', filled_qty=0.0,
                     extras={'kind': 'position',
                             'fold_rebased_filled_at': 1700000000.0})
    ctx.upsert_order('lost', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='gone',
                     filled_qty=1.0, extras={'kind': 'position'})
    broker._disappearance_tracker().observe_presence(
        {'positions': set(), 'working': set()}, 1700000100.0,
    )
    fold_row = ctx.get_order('fold-flat')
    assert fold_row is not None
    assert 'missing_pending_since' not in (fold_row.extras or {}), (
        "a zero-retained fold row is exempt from the disappearance stamp"
    )
    lost_row = ctx.get_order('lost')
    assert lost_row is not None
    assert 'missing_pending_since' in (lost_row.extras or {}), (
        "a genuinely missing position row must still be stamped"
    )
    store.close()


def __test_natural_close_exemption_is_time_bounded__(tmp_path):
    """The ``natural_close_at`` disappearance exemption expires.

    Within :data:`_NATURAL_CLOSE_RETIRE_AFTER_S` the activity-poll close
    ingestion owns the row's retirement, so the tracker must not stamp
    it. AFTER the window the row re-enters tracking: a close activity
    that never arrives (a deal netted into an opposite entry is reported
    on the consuming deal only) would otherwise leave the row live
    forever and the run's closing reconcile counting phantom
    journal-owned exposure (cycle 70 K3 MISMATCH).
    """
    broker, store, ctx = _make_broker(tmp_path)
    now = __import__('time').time()
    ctx.upsert_order('fresh-nc', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-fresh', filled_qty=1.0,
                     extras={'kind': 'position',
                             'natural_close_at': now - 5.0})
    ctx.upsert_order('stale-nc', symbol='EURUSD', side='buy', qty=1.0,
                     state='closing', pine_entry_id='Long2',
                     exchange_order_id='deal-stale', filled_qty=1.0,
                     extras={'kind': 'position',
                             'natural_close_at': now - 120.0})
    broker._disappearance_tracker().observe_presence(
        {'positions': set(), 'working': set()}, now,
    )
    fresh = ctx.get_order('fresh-nc')
    assert fresh is not None
    assert 'missing_pending_since' not in (fresh.extras or {}), (
        "a freshly natural-closed row stays exempt — the activity poll "
        "owns its retirement"
    )
    stale = ctx.get_order('stale-nc')
    assert stale is not None
    assert 'missing_pending_since' in (stale.extras or {}), (
        "past the follow-up window the row must re-enter tracking"
    )
    store.close()


def __test_stale_natural_close_row_retired_as_closed_without_policy__(tmp_path):
    """Grace expiry on a ``natural_close_at`` row is a confirmed natural
    close, never an external cancel: the row is journal-retired as
    ``closed`` with NO cancelled event and NO quarantine. This is the
    cycle 70 residual — an entry deal netted into an opposite deal's
    close gets no close activity of its own, so without the retire the
    ``closing`` row survives to the run's final reconcile as phantom
    book-owned exposure (venue 0 vs journal 0.01, lane stop).
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/deal-gone', 'get'): OrderNotFoundError(
            "API error occured: error.not-found.dealId", ref_type='deal_id',
        ),
    })
    latched = []
    broker.quarantine_sink = lambda reason, context, *, kind, cause=None: latched.append(reason)
    now = __import__('time').time()
    ctx.upsert_order('stuck', symbol='EURUSD', side='buy', qty=0.01,
                     state='closing', pine_entry_id='Long',
                     exchange_order_id='deal-gone', filled_qty=0.01,
                     extras={'kind': 'position',
                             'natural_close_at': now - 120.0,
                             'missing_pending_since': now - 60.0})

    async def drain():
        return [ev async for ev in broker._missing_pending_tracker({}, {})]

    events = asyncio.run(drain())
    assert events == [], "a confirmed natural close must not synthesise a cancelled event"
    assert latched == [], "no quarantine for a confirmed natural close"
    row = ctx.get_order('stuck')
    assert row is not None
    assert row.closed_ts_ms is not None, "the residual row must be journal-retired"
    assert row.state == 'closed'
    # The verdict must be the natural-close follow-up (CLOSED), not the
    # core's generic fully-filled cancel fallback: the audit trail has to
    # say WHY the row was retired.
    kinds = [r['kind'] for r in ctx._store._conn.execute(  # noqa: SLF001
        "SELECT kind FROM events WHERE client_order_id = ?", ('stuck',),
    ).fetchall()]
    assert 'reconcile_filled_then_closed_retired' in kinds, kinds
    store.close()


def __test_partial_fill_detector_skips_partial_close_retired_row__(tmp_path):
    """A partially-closed row's lowered cursor is not an unfinished fill.

    After an emulated partial close the row's ``filled_qty`` is the
    remaining exposure (< ``qty``, ``partial_close_retired_at`` stamped).
    A later size change of the deal — here a further reduction to 0.5 —
    makes ``qty - size`` exceed the cursor; without the exclusion the
    snapshot reconcile would fabricate a partial ENTRY fill on exposure
    the venue never added.
    """
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('partial-entry', symbol='EURUSD', side='buy', qty=2.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-P', filled_qty=1.0,
                     extras={'kind': 'position',
                             'partial_close_retired_at': 1700000000.0})
    positions = {'deal-P': {
        'market': {'epic': 'EURUSD'},
        'position': {'dealId': 'deal-P', 'direction': 'BUY', 'size': 0.5},
    }}

    async def drain():
        out = []
        async for ev in broker._reconcile_snapshot(positions, {}):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert events == [], (
        "no partial-fill event may be fabricated for a retired cursor"
    )
    row = ctx.get_order('partial-entry')
    assert row is not None
    assert abs(row.filled_qty - 1.0) < 1e-9, (
        "the retired exposure cursor must stay untouched"
    )
    store.close()


def __test_missing_pending_tracker_ignore_policy_suppresses__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/gone', 'get'): OrderNotFoundError(
            "API error occured: error.not-found.dealId", ref_type='deal_id',
        ),
    })
    # The CLI normally injects the runtime policy from brokers.toml; in tests
    # we set it directly on the plugin instance, which is what reconcile reads.
    broker.on_unexpected_cancel = 'ignore'
    old_ts = __import__('time').time() - 120.0
    ctx.upsert_order('lost', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='gone',
                     extras={'missing_pending_since': old_ts,
                             'kind': 'position'})

    async def drain():
        out = []
        async for ev in broker._missing_pending_tracker({}, {}):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    # Event is still emitted (cancelled), but the policy does NOT raise.
    assert len(events) == 1
    store.close()


@pytest.mark.parametrize('leg, expected', [
    ('stoploss', InvalidStopMinValueError),
    ('takeprofit', InvalidTakeProfitMinValueError),
])
def __test_map_exception_minvalue_carries_the_price_boundary__(leg, expected):
    """A ``minvalue`` refusal names an absolute price, never a distance."""
    broker = _FakeBroker(config=_make_config())
    mapped = broker._map_exception(CapitalComError(
        f"API error occured: error.invalid.{leg}.minvalue: 49201.85",
    ))
    assert isinstance(mapped, expected)
    assert mapped.min_value == 49201.85
    assert mapped.level_crossed is False


def __test_map_exception_invalid_stop_maxvalue_carries_max_value__():
    """``error.invalid.stoploss.maxvalue: X`` — a fresh fill moved the
    spread past the requested SL level. Must map to
    :class:`InvalidStopMaxValueError` (NOT the distance variant — semantics
    differ: ``X`` here is an absolute price level boundary, not a
    distance) and preserve the boundary level.
    """
    broker = _FakeBroker(config=_make_config())
    err = CapitalComError(
        "API error occured: error.invalid.stoploss.maxvalue: 1.17517",
    )
    mapped = broker._map_exception(err)
    assert isinstance(mapped, InvalidStopMaxValueError)
    assert abs(mapped.max_value - 1.17517) < 1e-9
    assert not isinstance(mapped, InvalidStopDistanceError)
    assert mapped.level_crossed is True


def __test_map_exception_invalid_takeprofit_maxvalue_carries_max_value__():
    """Twin of the stop-loss maxvalue test for the TP leg."""
    broker = _FakeBroker(config=_make_config())
    err = CapitalComError(
        "API error occured: error.invalid.takeprofit.maxvalue: 1.18000",
    )
    mapped = broker._map_exception(err)
    assert isinstance(mapped, InvalidTakeProfitMaxValueError)
    assert abs(mapped.max_value - 1.18000) < 1e-9
    assert not isinstance(mapped, InvalidTakeProfitDistanceError)
    assert mapped.level_crossed is True


def __test_map_exception_not_found_deal_id__():
    broker = _FakeBroker(config=_make_config())
    err = CapitalComError("API error occured: error.not-found.dealId")
    mapped = broker._map_exception(err)
    assert isinstance(mapped, OrderNotFoundError)
    assert mapped.ref_type == 'deal_id'


def __test_map_exception_httpx_timeout_becomes_connection_error__():
    import httpx
    broker = _FakeBroker(config=_make_config())
    err = httpx.TimeoutException("read timeout")
    from pynecore.core.broker.exceptions import ExchangeConnectionError
    mapped = broker._map_exception(err)
    assert isinstance(mapped, ExchangeConnectionError)


def __test_call_maps_httpx_connect_error_to_exchange_connection_error__(monkeypatch):
    from pynecore.core.broker.exceptions import ExchangeConnectionError

    broker = CapitalCom(config=_make_config())

    def fake_get(_url, **_kwargs):
        raise httpx.ConnectError(
            "[Errno 8] nodename nor servname provided, or not known",
        )

    monkeypatch.setattr(_HTTP_CLIENT, 'get', fake_get)

    with pytest.raises(ExchangeConnectionError):
        asyncio.run(broker._call('positions', method='get'))


def __test_hung_read_resolves_as_connection_error_within_deadline__(monkeypatch):
    """A transport-hung GET must resolve as a retryable connection error.

    The sync engine serializes reads behind the in-flight one, so a read
    that outlives the read-stuck grace forces a manual-intervention halt
    even after connectivity returns (measured live: capitalcom cycle 76 —
    a WS keepalive stall left one positions GET in flight for 75s while
    the feed recovered after 45s). The ``_READ_DEADLINE_S`` bound must
    abandon the wait and surface :class:`ExchangeConnectionError` so the
    engine parks the cycle and retries with a fresh read.
    """
    from pynecore.core.broker.exceptions import ExchangeConnectionError
    from pynecore_capitalcom import rest as rest_mod

    broker = CapitalCom(config=_make_config())
    release = threading.Event()

    def hung_get(_url, **_kwargs):
        release.wait(1.0)
        raise httpx.ConnectError("released after the deadline fired")

    monkeypatch.setattr(_HTTP_CLIENT, 'get', hung_get)
    monkeypatch.setattr(rest_mod, '_READ_DEADLINE_S', 0.1)
    try:
        with pytest.raises(ExchangeConnectionError,
                           match="did not complete"):
            asyncio.run(broker._call('positions', method='get'))
    finally:
        release.set()


def __test_write_call_is_not_deadline_bounded__(monkeypatch):
    """Writes must NOT inherit the read deadline.

    Abandoning a slow POST mid-flight manufactures disposition-unknown
    ambiguity; the dispatch sites own write timeouts. A POST slower than
    ``_READ_DEADLINE_S`` must still complete normally.
    """
    from pynecore_capitalcom import rest as rest_mod

    broker = CapitalCom(config=_make_config())

    class _Res:
        is_error = False
        status_code = 200
        headers: dict[str, str] = {}

        @staticmethod
        def json():
            return {'dealReference': 'ref-1'}

    def slow_post(_url, **_kwargs):
        time.sleep(0.3)
        return _Res()

    monkeypatch.setattr(_HTTP_CLIENT, 'post', slow_post)
    monkeypatch.setattr(rest_mod, '_READ_DEADLINE_S', 0.05)
    res = asyncio.run(broker._call('workingorders', method='post'))
    assert res == {'dealReference': 'ref-1'}


# =======================================================================
# Natural-close regression tests — TP/SL fill on a bracket-attached entry.
# Three structural bugs are covered:
#   (A) Entry + bracket rows must be closed in BrokerStore so
#       ``_reconcile_snapshot`` does not stamp ``missing_pending_since``
#       and ``_missing_pending_tracker`` does not raise a false
#       ``UnexpectedCancelError`` after the grace window.
#   (B) The emitted ``OrderEvent.order.side`` for a closing leg must come
#       from the activity's ``direction`` field (opposite of the entry's
#       side), not from the matched entry row's side. Otherwise
#       ``BrokerPosition.record_fill`` adds to the position instead of
#       reducing it, doubling the local Pine-side size on every TP/SL
#       fill while the exchange already closed the position.
#   (C) The fill-price ``level<=0`` fallback must NOT use the entry row's
#       ``extras['confirm_level']`` for a closing leg — that is the
#       entry price, not the close price. For closing legs the bracket
#       leg row's ``tp_level`` / ``sl_level`` is the right source.
# =======================================================================


def _seed_bracket_setup(ctx, *, entry_side='buy', tp_price=1.17699,
                        sl_price=1.17636, confirm_level=1.17667,
                        deal_id='deal-L', entry_coid='coid-entry',
                        tp_coid='coid-tp', sl_coid='coid-sl',
                        symbol='EURUSD', qty=1.0, pine_id='Long'):
    """Seed a confirmed entry row + bracket TP/SL rows mirroring what
    :meth:`execute_entry` + :meth:`execute_exit` would produce.

    Returns the entry / TP / SL CO-IDs so the caller can assert on them.
    """
    ctx.upsert_order(
        entry_coid, symbol=symbol, side=entry_side, qty=qty,
        state='confirmed', pine_entry_id=pine_id,
        exchange_order_id=deal_id,
        extras={'kind': 'position', 'confirm_level': confirm_level},
    )
    ctx.add_ref(entry_coid, 'deal_id', deal_id)
    exit_side = 'sell' if entry_side == 'buy' else 'buy'
    ctx.upsert_order(
        tp_coid, symbol=symbol, side=exit_side, qty=qty,
        state='confirmed', pine_entry_id=pine_id, from_entry=pine_id,
        tp_level=tp_price,
        extras={
            'leg_kind': 'tp', 'parent_deal_id': deal_id,
            'parent_coid': entry_coid,
        },
    )
    ctx.upsert_order(
        sl_coid, symbol=symbol, side=exit_side, qty=qty,
        state='confirmed', pine_entry_id=pine_id, from_entry=pine_id,
        sl_level=sl_price,
        extras={
            'leg_kind': 'sl', 'parent_deal_id': deal_id,
            'parent_coid': entry_coid,
        },
    )
    return entry_coid, tp_coid, sl_coid


def __test_process_activity_tp_fill_flags_entry_and_bracket_rows__(tmp_path):
    """Bug A: a TP fill on a Capital.com native bracket closes the
    position and auto-cancels the OCA partner leg. The plugin must
    stamp the entry + both bracket rows with ``extras['natural_close_at']``
    so the next ``_reconcile_snapshot`` poll does not mistake the
    now-vanished ``dealId`` for a missing protective order.

    The rows are kept LIVE in BrokerStore on purpose: subsequent
    ``execute_exit`` / ``modify_exit`` calls (Pine re-emits
    ``strategy.exit`` on every bar even after a close) need to find
    the entry row by ``pine_entry_id`` until Pine's next entry
    replaces it. Closing the row physically would break that lookup.
    """
    broker, store, ctx = _make_broker(tmp_path)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx)
    activity = {
        'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'TP',
        'epic': 'EURUSD', 'direction': 'SELL',
        'size': 1.0, 'level': 1.17700,
    }

    async def drain():
        out = []
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1
    assert events[0].leg_type == LegType.TAKE_PROFIT
    assert events[0].event_type == 'filled'

    # All three rows stay live, but each carries the natural_close_at flag.
    for coid in (e_coid, tp_coid, sl_coid):
        row = ctx.get_order(coid)
        assert row is not None, f"row {coid!r} must remain live in BrokerStore"
        assert row.closed_ts_ms is None, (
            f"row {coid!r} must NOT be physically closed — "
            "execute_exit/modify_exit need to find it"
        )
        assert (row.extras or {}).get('natural_close_at') is not None, (
            f"row {coid!r} must carry the natural_close_at flag so "
            "_reconcile_snapshot skips its missing-pending accounting"
        )
    store.close()


def __test_execute_exit_skips_natural_close_flagged_row_picks_new_entry__(tmp_path):
    """Re-entry after natural close: the OLD entry row stays live in
    BrokerStore but flagged with ``natural_close_at`` (so prior
    ``modify_exit`` lookups keep working until Pine actually re-emits
    a new bracket). Once Pine opens a NEW entry under the same
    ``pine_entry_id``, two rows match the search. The plugin must
    pick the new (active, unflagged) row and PUT against its dealId,
    NOT the old one — otherwise Capital.com returns
    ``error.not-found.dealId`` (404) and the dispatch crashes.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-NEW', 'put'): {'dealReference': 'attach-new'},
        ('confirms/attach-new', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    # Old entry row, naturally closed (TP/SL fired earlier).
    ctx.upsert_order(
        'coid-old', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-OLD',
        extras={'kind': 'position',
                'confirm_level': 1.17500,
                'natural_close_at': 1700000000.0},
    )
    ctx.add_ref('coid-old', 'deal_id', 'deal-OLD')
    # New entry row from Pine's re-entry on a later bar.
    ctx.upsert_order(
        'coid-new', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-NEW',
        extras={'kind': 'position', 'confirm_level': 1.17800},
    )
    ctx.add_ref('coid-new', 'deal_id', 'deal-NEW')

    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17750,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    legs = asyncio.run(broker.execute_exit(env))
    assert len(legs) == 2

    # The PUT must target the NEW dealId, not the flagged OLD one.
    puts = [c for c in broker._calls
            if c[0].startswith('positions/') and c[1] == 'put']
    assert len(puts) == 1
    assert puts[0][0] == 'positions/deal-NEW', (
        f"PUT must target the active entry (deal-NEW), got {puts[0][0]!r}"
    )
    store.close()


def __test_execute_exit_skips_when_only_flagged_entry_exists__(tmp_path):
    """Counterpart to the re-entry test: when the ONLY entry row for
    the requested ``pine_entry_id`` is flagged with ``natural_close_at``
    (the position closed on the broker, no new entry yet), the plugin
    must NOT PUT against the closed dealId — and must not raise a raw
    reject either: on the engine's exit contract that is a fatal halt,
    while this state is just a same-bar race (the sync engine's
    ``_cleanup_closed_position`` normally clears the exit intent first).
    Nothing is open on the venue, so the exit skips and the next bar
    re-evaluates against the cleaned book.
    """
    broker, store, ctx = _make_broker(tmp_path)
    _seed_bracket_setup(ctx)
    activity = {
        'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'SL',
        'epic': 'EURUSD', 'direction': 'BUY', 'size': 1.0, 'level': 1.17630,
    }

    async def feed_close():
        async for _ in broker._process_activity([activity]):
            pass

    asyncio.run(feed_close())

    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000, sl_price=1.17000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(broker.execute_exit(new_env))
    assert exc.value.reason == 'no_position_to_protect'
    store.close()


def __test_execute_exit_no_entry_row_but_open_position_raises_bracket_attach__(
        tmp_path,
):
    """Defense-in-depth path for the startup-orphan-race crash.

    Reproduces the live scenario where, on a fresh bar after the
    plugin retired stale orphan rows, ``_find_active_entry_rows``
    returns no row (no live entry row remains) but the exchange
    still reports an OPEN position. Without this fix the bot raised
    a plain :class:`ExchangeOrderRejectedError` and halted, leaving
    the unprotected position exposed indefinitely.

    The fix probes ``get_position`` and, when a position is open,
    raises :class:`BracketAttachAfterFillRejectedError` so the sync
    engine's defensive-close path fires and flattens the position.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'get'): {
            'positions': [{
                'market': {'epic': 'EURUSD'},
                'position': {
                    'dealId': 'deal-orphan',
                    'direction': 'BUY', 'size': 1.0,
                    'level': 1.17600, 'upl': 0.0,
                },
            }],
        },
    })
    # NB: deliberately seed NO entry row in BrokerStore — that is the
    # whole point of the race we are testing.
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000, sl_price=1.17000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(broker.execute_exit(env))
    err = exc.value
    assert err.symbol == 'EURUSD'
    assert err.position_side == 'buy'
    assert err.qty == 1.0
    assert err.from_entry == 'Long'
    # Surrogate ids must be deterministic across retries so a follow-up
    # cycle converges on the same defensive CloseIntent envelope.
    assert err.position_coid == '__pyne_orphan__EURUSD__Long'
    assert err.position_deal_id == 'deal-orphan'
    store.close()


def __test_execute_exit_no_entry_row_no_open_position_skips__(
        tmp_path,
):
    """With NO entry row AND NO open position the exit must SKIP, not reject.

    Nothing is exposed on the exchange, so there is nothing to protect —
    and the engine's exit contract treats a raw
    :class:`ExchangeOrderRejectedError` as a fatal halt. The live incident
    (2026-08-15, trend bot): the pre-check reject triggered a defensive
    close, the script re-dispatched the exit on the next bar before the
    close fill was booked, and the raw reject killed the run — the venue
    was flat while the journal still owned -0.01 (K3 MISMATCH). A
    non-halting :class:`OrderSkippedByPlugin` lets the next sync book the
    close and re-evaluate freely.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'get'): {'positions': []},
    })
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000, sl_price=1.17000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(broker.execute_exit(env))
    assert exc.value.reason == 'no_position_to_protect'
    store.close()


def __test_execute_exit_skips_while_own_close_is_in_flight__(tmp_path):
    """An exit re-dispatched while its entry row is ``closing`` must skip.

    The defensive close (or a ``strategy.close``) moved the entry row to
    ``closing``; until its fill is booked the Pine book still shows the
    position and the script legitimately re-sends the exit. The plugin
    must answer with a non-halting skip — no venue call — instead of the
    raw reject that killed the live run.
    """
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='sell', qty=1.0,
                     state='closing', pine_entry_id='S',
                     exchange_order_id='deal-S', filled_qty=1.0,
                     extras={'kind': 'position'})
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='S-X', from_entry='S', symbol='EURUSD',
            side='buy', qty=1.0, tp_price=1.17000, sl_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(broker.execute_exit(env))
    assert exc.value.reason == 'close_in_flight'
    # The instrument-rules fetch may run before the target lookup; no
    # order-path call (positions read/PUT) may be made though.
    assert not any(c[0].startswith('positions') for c in broker._calls), (
        "no positions call while the close is in flight"
    )
    store.close()


def __test_process_activity_closing_leg_side_is_opposite_of_entry__(tmp_path):
    """Bug B (corrected): Capital.com's ``direction`` field on a TP/SL
    close activity reports the POSITION direction (``'BUY'`` for a long
    being closed), NOT the closing trade direction. So ``side`` cannot
    be read off ``direction`` alone — the closing-leg side must be the
    opposite of ``row.side`` (the matched entry row's open direction).

    Without this flip ``BrokerPosition.record_fill`` reads
    ``side='buy'`` on a long-closing fill, computes a positive
    ``signed_delta``, and ADDS to the existing long instead of
    reducing it — doubling the local Pine-side size while the
    exchange already closed the position.

    The test feeds the realistic Capital.com payload — ``direction='BUY'``
    on a long position's SL fill — and asserts the emitted event side
    is ``'sell'``.
    """
    broker, store, ctx = _make_broker(tmp_path)
    _seed_bracket_setup(ctx)  # long entry, side='buy'
    activity = {
        'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'SL',
        'epic': 'EURUSD', 'direction': 'BUY',  # position direction, not trade
        'size': 1.0, 'level': 1.17630,
    }

    async def drain():
        out = []
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1
    assert events[0].leg_type == LegType.STOP_LOSS
    assert events[0].order.side == 'sell', (
        "closing-leg side must be the opposite of the entry's side; "
        f"got {events[0].order.side!r} (record_fill would add to the "
        "position instead of reducing it)"
    )
    store.close()


def __test_process_activity_short_closing_leg_side_is_buy__(tmp_path):
    """Mirror of the long-close case: a short entry (``side='sell'``)
    closing via TP fill emits ``side='buy'`` regardless of what
    Capital.com puts in ``direction``.
    """
    broker, store, ctx = _make_broker(tmp_path)
    _seed_bracket_setup(ctx, entry_side='sell')
    activity = {
        'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'TP',
        'epic': 'EURUSD', 'direction': 'SELL',  # position direction
        'size': 1.0, 'level': 1.17699,
    }

    async def drain():
        out = []
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1
    assert events[0].leg_type == LegType.TAKE_PROFIT
    assert events[0].order.side == 'buy'
    store.close()


def __test_process_activity_tp_fill_uses_leg_tp_level_not_entry_confirm__(tmp_path):
    """Bug C: ``level=0`` fallback chain must NOT use the entry's
    ``extras['confirm_level']`` for a closing leg — that is the entry
    price, not the close price. The bracket TP row's ``tp_level`` is
    the correct fallback when Capital.com leaves the activity row's
    ``level`` blank on a TP fill.
    """
    broker, store, ctx = _make_broker(tmp_path)
    _seed_bracket_setup(
        ctx,
        confirm_level=1.17667,  # entry price — must NOT be reused for TP
        tp_price=1.17699,        # bracket TP — this is the correct fallback
    )
    activity = {
        'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'TP',
        'epic': 'EURUSD', 'direction': 'SELL',
        'size': 1.0, 'level': 0.0,   # the offending Capital.com gap
    }

    async def drain():
        out = []
        async for ev in broker._process_activity([activity], None):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1
    assert events[0].fill_price == 1.17699, (
        f"TP fill price must fall back to bracket TP row's tp_level, "
        f"got {events[0].fill_price!r} (likely entry's confirm_level — wrong)"
    )
    store.close()


def __test_natural_close_does_not_stamp_missing_pending__(tmp_path):
    """Integration: full TP fill sequence must not stamp the entry row
    with ``missing_pending_since``, so the grace-window watchdog does
    not later raise a false ``UnexpectedCancelError``.

    Arranges the same poll cycle the production code runs:
      1. ``_process_activity`` consumes the TP fill (and must close all
         three bracket rows as a side-effect).
      2. ``_reconcile_snapshot`` runs against empty positions / working
         maps (the position is gone — that is what triggers the bug
         today). With the rows already closed, the snapshot must NOT
         see them in ``iter_live_orders`` and therefore must NOT stamp
         ``missing_pending_since``.
      3. ``_missing_pending_tracker`` must not raise.
    """
    broker, store, ctx = _make_broker(tmp_path)
    e_coid, _, _ = _seed_bracket_setup(ctx)
    activity = {
        'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'SL',
        'epic': 'EURUSD', 'direction': 'SELL',
        'size': 1.0, 'level': 1.17630,
    }

    async def run_poll():
        async for _ in broker._process_activity([activity]):
            pass
        # /positions and /workingorders are now empty (position closed).
        async for _ in broker._reconcile_snapshot({}, {}):
            pass
        async for _ in broker._missing_pending_tracker({}, {}):
            pass

    asyncio.run(run_poll())  # must not raise

    row = ctx.get_order(e_coid)
    assert row is None or 'missing_pending_since' not in (row.extras or {}), (
        f"entry row must not be stamped missing — extras={row.extras!r}"
    )


# =======================================================================
# Bracket failure / modify_exit / manual-close regression tests:
#   * Bracket attach failure — synchronous reject must roll back the
#     persisted TP/SL leg rows; network timeout must flip them to
#     ``disposition_unknown`` and raise OrderDispositionUnknownError.
#   * modify_exit — the bracket leg rows' ``tp_level`` / ``sl_level``
#     must be mirrored alongside the entry row's ``set_risk``, otherwise
#     a Capital.com close activity with ``level=0`` would surface the
#     OLD level via the closing-leg fallback in ``_activity_to_event``.
#   * Manual-close activity (``USER`` / ``DEALER`` source on an entry
#     row whose entry-fill activity has already been processed) must
#     route as ``LegType.CLOSE`` with the side flipped — the previous
#     branch returned ``LegType.ENTRY`` and ``BrokerPosition.record_fill``
#     would ADD to the position instead of reducing it.
# =======================================================================


def __test_execute_exit_bracket_attach_rejected_rolls_back_legs__(tmp_path):
    """REJECTED confirm on the bracket PUT leaves no protective leg
    on the exchange. The TP/SL rows persisted before the PUT must be
    physically closed in BrokerStore (state='rejected', closed_ts_ms
    set), so a process restart's recovery path does not see stale
    'submitted' protective legs the exchange has no record of.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'attach-bad'},
        ('confirms/attach-bad', 'get'): {
            'dealStatus': 'REJECTED', 'reason': 'min stop distance violated',
        },
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid = env.client_order_id('t')
    sl_coid = env.client_order_id('s')

    with pytest.raises(ExchangeOrderRejectedError):
        asyncio.run(broker.execute_exit(env))

    # Both leg rows physically retired (NOT live anymore).
    live_coids = {r.client_order_id for r in ctx.iter_live_orders()}
    assert tp_coid not in live_coids, (
        "TP leg row must be closed after rejected attach"
    )
    assert sl_coid not in live_coids, (
        "SL leg row must be closed after rejected attach"
    )
    tp_row = ctx.get_order(tp_coid)
    sl_row = ctx.get_order(sl_coid)
    assert tp_row is not None and tp_row.closed_ts_ms is not None
    assert sl_row is not None and sl_row.closed_ts_ms is not None
    assert tp_row.state == 'rejected' and sl_row.state == 'rejected'
    store.close()


def __test_execute_exit_bracket_attach_mapped_reject_rolls_back_legs__(tmp_path):
    """In production ``_call`` runs ``_map_exception`` and re-raises 4xx
    rejects as mapped subclasses (``InvalidStopDistanceError`` etc.) — NOT
    raw ``CapitalComError``. The rollback handler must catch those too,
    otherwise the just-persisted TP/SL leg rows linger as ``submitted``
    even though the broker definitely did not attach the bracket.

    Once the rollback succeeds, the parent fill is open AND unprotected;
    the plugin must surface
    :class:`BracketAttachAfterFillRejectedError` (carrying the parent
    deal/coid/side/qty so the sync engine can issue a defensive close)
    rather than the raw mapped reject — halting on the mapped reject
    would leave the unprotected position exposed.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/deal-L', 'put'):
            InvalidStopDistanceError(
                "error.invalid.stoploss.minvalue: 5", min_distance=5.0,
            ),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid = env.client_order_id('t')
    sl_coid = env.client_order_id('s')

    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(broker.execute_exit(env))

    # Cause chain preserves the original mapped reject for log
    # correlation / risk-layer pattern matching.
    assert isinstance(exc.value.__cause__, InvalidStopDistanceError)
    assert exc.value.level_crossed is False

    # The error carries the parent-position context the sync engine
    # needs to build a defensive CloseIntent.
    assert exc.value.position_deal_id == 'deal-L'
    assert exc.value.position_coid == 'coid-entry'
    assert exc.value.symbol == 'EURUSD'
    assert exc.value.position_side == 'buy'
    assert exc.value.qty == 1.0
    assert exc.value.from_entry == 'Long'

    # Both leg rows physically retired (state='rejected', closed_ts_ms set).
    live_coids = {r.client_order_id for r in ctx.iter_live_orders()}
    assert tp_coid not in live_coids
    assert sl_coid not in live_coids
    tp_row = ctx.get_order(tp_coid)
    sl_row = ctx.get_order(sl_coid)
    assert tp_row is not None and tp_row.closed_ts_ms is not None
    assert sl_row is not None and sl_row.closed_ts_ms is not None
    assert tp_row.state == 'rejected' and sl_row.state == 'rejected'
    store.close()


def __test_execute_exit_bracket_attach_maxvalue_reject_is_level_crossed__(tmp_path):
    """``error.invalid.stoploss.maxvalue`` on the attach PUT means the market
    already traded through the stop (live: capitalcom c380, a long's SL
    75702.3 against a 75636.25 boundary). The bracket-attach reject must
    carry ``level_crossed`` so the engine books Pine's crossed-level exit
    instead of logging a failed protection."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/deal-L', 'put'): _FakeBroker(
            config=_make_config(),
        )._map_exception(CapitalComError(
            "API error occured: error.invalid.stoploss.maxvalue: 1.17380",
        )),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(broker.execute_exit(env))
    assert isinstance(exc.value.__cause__, InvalidStopMaxValueError)
    assert exc.value.level_crossed is True
    assert exc.value.position_deal_id == 'deal-L'
    store.close()


@pytest.mark.parametrize('path', ['attach', 'modify', 'amend'])
@pytest.mark.parametrize('leg, level, crossed', [
    ('stoploss', 1.17600, True),
    ('stoploss', 1.17615, False),
    ('takeprofit', 1.17600, True),
    ('takeprofit', 1.17615, False),
])
def __test_minvalue_reject_is_judged_against_the_quote__(tmp_path, path, leg, level, crossed):
    """A refused level is crossed only at or below the quote, not inside the minimum distance.

    The boundary 1.17620 less the 0.0001 minimum puts the quote at 1.17610.
    """
    stop = leg == 'stoploss'
    side, exit_side = ('sell', 'buy') if stop else ('buy', 'sell')
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/deal-P', 'put'): _FakeBroker(
            config=_make_config(),
        )._map_exception(CapitalComError(
            f"API error occured: error.invalid.{leg}.minvalue: 1.17620",
        )),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side=side, qty=1.0,
        state='confirmed', pine_entry_id='P', exchange_order_id='deal-P',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )

    def envelope(price: float) -> DispatchEnvelope:
        return DispatchEnvelope(intent=ExitIntent(
            pine_id='Br', from_entry='P', symbol='EURUSD', side=exit_side, qty=1.0,
            sl_price=price if stop else None, tp_price=None if stop else price,
        ), run_tag='test', bar_ts_ms=1700000000000)

    with pytest.raises(ExchangeOrderRejectedError) as exc:
        if path == 'attach':
            asyncio.run(broker.execute_exit(envelope(level)))
        elif path == 'modify':
            asyncio.run(broker.modify_exit(envelope(1.19000), envelope(level)))
        else:
            asyncio.run(broker.amend_bracket(
                'EURUSD', 'deal-P', side=exit_side, tp_price=None if stop else level,
                sl_price=level if stop else None, trail_offset=None, qty=1.0, coid='c1',
            ))
    assert any(call[0] == 'positions/deal-P' for call in broker._calls)
    assert isinstance(exc.value, BracketAttachAfterFillRejectedError) is (path == 'attach')
    assert exc.value.level_crossed is crossed
    store.close()


def __test_amend_bracket_pre_check_marks_triggered_stop_level_crossed__(tmp_path):
    """The one-way port's pre-check gets the EXIT side: a long's (exit side
    ``sell``) stop above the live mid is already triggered, a short's
    (exit side ``buy``) same stop is merely too close."""
    for exit_side, crossed in (('sell', True), ('buy', False)):
        broker, store, _ = _make_broker(tmp_path / exit_side, responses={
            ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.10000, 1.10002),
            ('positions/L1', 'put'): {},
        })
        with pytest.raises(InvalidStopDistanceError) as exc:
            asyncio.run(broker.amend_bracket(
                'EURUSD', 'L1', side=exit_side,
                tp_price=None, sl_price=1.10005, trail_offset=None, qty=1.0, coid='c1',
            ))
        assert exc.value.level_crossed is crossed
        assert not any(c[0] == 'positions/L1' for c in broker._calls)
        store.close()


def __test_level_on_triggered_side_covers_both_legs_and_sides__():
    """Long: SL at/above the quote and TP at/below it are triggered; a
    short mirrors both; an unknown side is never triggered."""
    f = _FakeBroker._level_on_triggered_side
    assert f('buy', 100.0, 100.0, stop=True)
    assert f('buy', 100.0, 101.0, stop=True)
    assert not f('buy', 100.0, 99.0, stop=True)
    assert f('buy', 100.0, 99.0, stop=False)
    assert not f('buy', 100.0, 101.0, stop=False)
    assert f('sell', 100.0, 99.0, stop=True)
    assert not f('sell', 100.0, 101.0, stop=True)
    assert f('sell', 100.0, 101.0, stop=False)
    assert not f('sell', 100.0, 99.0, stop=False)
    assert not f(None, 100.0, 101.0, stop=True)


def __test_execute_exit_bracket_put_stale_notfound_retries_once__(tmp_path):
    """A stale ``error.not-found.dealId`` on the bracket PUT must NOT cost
    the position: when the follow-up ``/positions`` read proves the deal is
    live, the PUT is retried once and the bracket attaches normally.

    Measured (cycle 65, pyramid, 3 events): the PUT issued immediately
    after the entry fill 404'd while the deal demonstrably existed — the
    defensive close's DELETE on the same id landed seconds later. The
    eventual-consistency 404 is venue noise, not a missing position.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'attach-ok'},
        ('confirms/attach-ok', 'get'): {
            'dealStatus': 'ACCEPTED', 'status': 'OPEN', 'dealId': 'deal-L',
        },
        ('positions', 'get'): {'positions': [
            {'position': {'dealId': 'deal-L', 'size': 1.0,
                          'direction': 'BUY', 'level': 1.17500}},
        ]},
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    original_call = broker._call
    state = {'first_put': True}

    async def flaky_call(endpoint, *, data=None, method='post'):
        if (endpoint == 'positions/deal-L' and method == 'put'
                and state['first_put']):
            state['first_put'] = False
            broker._calls.append((endpoint, method, data))
            raise OrderNotFoundError("error.not-found.dealId", ref_type='deal_id')
        return await original_call(endpoint, data=data, method=method)

    broker._call = flaky_call
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid = env.client_order_id('t')
    sl_coid = env.client_order_id('s')

    asyncio.run(broker.execute_exit(env))

    # The retried PUT attached the bracket — both legs live and confirmed.
    tp_row = ctx.get_order(tp_coid)
    sl_row = ctx.get_order(sl_coid)
    assert tp_row is not None and tp_row.closed_ts_ms is None
    assert sl_row is not None and sl_row.closed_ts_ms is None
    assert tp_row.state == 'confirmed' and sl_row.state == 'confirmed'
    # Two PUT attempts hit the venue and the retry left an audit trail.
    puts = [c for c in broker._calls
            if c[0] == 'positions/deal-L' and c[1] == 'put']
    assert len(puts) == 2
    event_kinds = [
        r['kind'] for r in ctx._store._conn.execute(
            "SELECT kind FROM events WHERE run_instance_id = ?",
            (ctx.run_instance_id,),
        )
    ]
    assert 'bracket_put_notfound_retried' in event_kinds
    store.close()


def __test_execute_exit_bracket_put_notfound_with_absent_deal_still_rejects__(tmp_path):
    """The not-found retry is gated on the deal being LISTED in the fresh
    ``/positions`` snapshot. When the venue genuinely does not hold the
    position, the 404 is authoritative: no retry, legs rolled back, and
    the defensive-close contract
    (:class:`BracketAttachAfterFillRejectedError`) fires as before.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/deal-L', 'put'):
            OrderNotFoundError("error.not-found.dealId", ref_type='deal_id'),
        ('positions', 'get'): {'positions': []},
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )

    with pytest.raises(BracketAttachAfterFillRejectedError) as exc:
        asyncio.run(broker.execute_exit(env))

    assert isinstance(exc.value.__cause__, OrderNotFoundError)
    # Exactly ONE PUT attempt — an absent deal earns no retry.
    puts = [c for c in broker._calls
            if c[0] == 'positions/deal-L' and c[1] == 'put']
    assert len(puts) == 1
    store.close()


def __test_execute_exit_bracket_put_timeout_flips_legs_to_unknown__(tmp_path):
    """A timeout on the bracket PUT leaves the bracket state opaque on
    the exchange — neither rolled back nor confirmed. The leg rows
    must stay live but flip to ``disposition_unknown`` so the next
    ``_reconcile_snapshot`` poll can promote them, and the caller
    receives :class:`OrderDispositionUnknownError` so the engine parks
    the intent rather than treating it as a hard failure.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/deal-L', 'put'):
            httpx.TimeoutException("read timeout"),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid = env.client_order_id('t')
    sl_coid = env.client_order_id('s')

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.execute_exit(env))

    # Leg rows still LIVE (closed_ts_ms is None) but state flipped.
    tp_row = ctx.get_order(tp_coid)
    sl_row = ctx.get_order(sl_coid)
    assert tp_row is not None and tp_row.closed_ts_ms is None
    assert sl_row is not None and sl_row.closed_ts_ms is None
    assert tp_row.state == 'disposition_unknown'
    assert sl_row.state == 'disposition_unknown'
    store.close()


def __test_execute_exit_bracket_confirm_mapped_error_flips_legs_to_unknown__(tmp_path):
    """The bracket PUT succeeded (returned ``dealReference``) but the
    follow-up confirm GET hit a mapped broker error
    (e.g. ``ExchangeRateLimitError`` 429, ``OrderNotFoundError`` 404)
    instead of a network/timeout class. The bracket may already be
    attached on the exchange, so this is just as ambiguous as a
    network timeout — the leg rows must flip to
    ``disposition_unknown`` and the caller must receive
    :class:`OrderDispositionUnknownError` so the engine parks the
    intent and :meth:`_resolve_bracket_leg_disposition` gets a chance
    to promote-or-reject from the next ``/positions`` snapshot.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'attach-pending'},
        ('error', 'confirms/attach-pending', 'get'):
            ExchangeRateLimitError(
                "error.too-many.requests", retry_after=1.0,
            ),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid = env.client_order_id('t')
    sl_coid = env.client_order_id('s')

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.execute_exit(env))

    # Leg rows must NOT be rolled back (the PUT may already have
    # attached the bracket) — they must end up in disposition_unknown
    # so the next snapshot reconcile can resolve them deterministically.
    tp_row = ctx.get_order(tp_coid)
    sl_row = ctx.get_order(sl_coid)
    assert tp_row is not None and tp_row.closed_ts_ms is None
    assert sl_row is not None and sl_row.closed_ts_ms is None
    assert tp_row.state == 'disposition_unknown', (
        f"confirm GET mapped-broker-error must flip TP leg to "
        f"disposition_unknown, got {tp_row.state!r}; without this the "
        f"row stays in 'submitted' and the snapshot resolver never "
        f"sees it"
    )
    assert sl_row.state == 'disposition_unknown'
    store.close()


def __test_reconcile_snapshot_promotes_disposition_unknown_when_bracket_attached__(tmp_path):
    """When ``_mark_bracket_legs_disposition_unknown`` flips a TP/SL row
    after a bracket PUT/confirm timeout, the row has no
    ``exchange_order_id`` (Capital.com brackets share the parent
    position's deal_id). The standard snapshot loop keys off
    ``exchange_order_id`` and would skip it forever. This recovery
    consults the parent position's ``profitLevel`` / ``stopLevel``: if
    they match what the row asked for, the bracket landed despite the
    timeout and the row is promoted to ``confirmed``. The persisted
    park resolution (keyed on the *parent* entry COID — the same id the
    engine parked under) is set to ``'attached'`` so
    :meth:`OrderSyncEngine._verify_pending_dispatches` clears the parked
    envelope on the next sync without dropping the active ExitIntent.
    """
    broker, store, ctx = _make_broker(tmp_path)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx)
    # Simulate the post-timeout state. Engine parks under the entry COID,
    # the same id ``execute_exit`` passed via ``OrderDispositionUnknownError``.
    ctx.set_order_state(tp_coid, 'disposition_unknown')
    ctx.set_order_state(sl_coid, 'disposition_unknown')
    ctx.record_park(e_coid, 'Bracket\x00Long')

    positions_by_deal = {
        'deal-L': {
            'position': {
                'dealId': 'deal-L',
                'profitLevel': 1.17699,  # matches tp_price seeded
                'stopLevel': 1.17636,    # matches sl_price seeded
                'size': 1.0,
                'level': 1.17667,
            },
        },
    }

    async def drain():
        out = []
        async for ev in broker._reconcile_snapshot(positions_by_deal, {}):
            out.append(ev)
        return out

    asyncio.run(drain())

    tp_row = ctx.get_order(tp_coid)
    sl_row = ctx.get_order(sl_coid)
    assert tp_row is not None and tp_row.state == 'confirmed', (
        "matching profitLevel must promote the leg row to confirmed"
    )
    assert sl_row is not None and sl_row.state == 'confirmed'
    # Rows stay live (still protect the position).
    assert tp_row.closed_ts_ms is None
    assert sl_row.closed_ts_ms is None
    # Parent COID's parked dispatch must be marked ``attached`` so the
    # engine clears the park but keeps the ExitIntent active.
    pending = ctx.iter_pending_resolutions()
    parent_resolutions = {p.coid: p.resolution for p in pending}
    assert parent_resolutions.get(e_coid) == 'attached', (
        f"expected parent COID {e_coid!r} to be resolved as 'attached', "
        f"got {parent_resolutions!r}"
    )
    store.close()


def __test_reconcile_snapshot_rejects_disposition_unknown_when_bracket_absent__(tmp_path):
    """If the parent position is open but does NOT carry the bracket
    levels we asked for, the original PUT did not take effect. The
    leg row is rolled back like a synchronous reject — state='rejected',
    ``closed_ts_ms`` set — and the parent entry COID's parked dispatch
    is marked ``'rejected'`` so the engine drops the active ExitIntent
    on the next sync, allowing the next ``_diff_and_dispatch`` to send
    the bracket out again instead of leaving the position unprotected.
    """
    broker, store, ctx = _make_broker(tmp_path)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx)
    ctx.set_order_state(tp_coid, 'disposition_unknown')
    ctx.set_order_state(sl_coid, 'disposition_unknown')
    ctx.record_park(e_coid, 'Bracket\x00Long')

    positions_by_deal = {
        'deal-L': {
            'position': {
                'dealId': 'deal-L',
                'profitLevel': None,  # bracket NOT attached
                'stopLevel': None,
                'size': 1.0,
                'level': 1.17667,
            },
        },
    }

    async def drain():
        out = []
        async for ev in broker._reconcile_snapshot(positions_by_deal, {}):
            out.append(ev)
        return out

    asyncio.run(drain())

    tp_row = ctx.get_order(tp_coid)
    sl_row = ctx.get_order(sl_coid)
    assert tp_row is not None and tp_row.state == 'rejected'
    assert sl_row is not None and sl_row.state == 'rejected'
    assert tp_row.closed_ts_ms is not None
    assert sl_row.closed_ts_ms is not None
    pending = ctx.iter_pending_resolutions()
    parent_resolutions = {p.coid: p.resolution for p in pending}
    assert parent_resolutions.get(e_coid) == 'rejected', (
        f"expected parent COID {e_coid!r} to be resolved as 'rejected', "
        f"got {parent_resolutions!r}"
    )
    store.close()


def __test_reconcile_snapshot_closes_disposition_unknown_when_parent_gone__(tmp_path):
    """If the parent position has vanished from the snapshot, the
    bracket has nothing left to protect — close the leg row regardless
    of whether the original PUT ever attached, and resolve the parent
    COID's parked dispatch as ``'rejected'`` so the engine clears the
    stale ExitIntent (no parent → nothing to amend on the next sync).
    """
    broker, store, ctx = _make_broker(tmp_path)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx)
    ctx.set_order_state(tp_coid, 'disposition_unknown')
    ctx.set_order_state(sl_coid, 'disposition_unknown')
    ctx.record_park(e_coid, 'Bracket\x00Long')

    async def drain():
        out = []
        async for ev in broker._reconcile_snapshot({}, {}):
            out.append(ev)
        return out

    asyncio.run(drain())

    tp_row = ctx.get_order(tp_coid)
    sl_row = ctx.get_order(sl_coid)
    assert tp_row is not None and tp_row.state == 'rejected'
    assert sl_row is not None and sl_row.state == 'rejected'
    assert tp_row.closed_ts_ms is not None
    assert sl_row.closed_ts_ms is not None
    pending = ctx.iter_pending_resolutions()
    parent_resolutions = {p.coid: p.resolution for p in pending}
    assert parent_resolutions.get(e_coid) == 'rejected'
    store.close()


def __test_reconcile_snapshot_resolves_trailing_stop_leg__(tmp_path):
    """Trailing-stop SL legs cannot be verified by ``stopLevel`` — the
    server-side level moves with price. The resolver checks
    ``trailingStop`` + ``stopDistance`` instead. When both flags match,
    the leg is ``confirmed`` and the parent COID's park is resolved
    ``'attached'``; when the position is open without trailing
    activated, the leg is ``'rejected'`` so the engine re-dispatches.
    """
    broker, store, ctx = _make_broker(tmp_path)

    e_coid = 'coid-entry'
    sl_coid = 'coid-sl'
    deal_id = 'deal-L'
    pine_id = 'Long'
    ctx.upsert_order(
        e_coid, symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id=pine_id,
        exchange_order_id=deal_id,
        extras={'kind': 'position', 'confirm_level': 1.17600},
    )
    ctx.add_ref(e_coid, 'deal_id', deal_id)
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0,
        state='disposition_unknown', pine_entry_id=pine_id,
        from_entry=pine_id,
        trailing_distance=0.0010,
        trailing_stop=True,
        extras={
            'leg_kind': 'sl',
            'parent_deal_id': deal_id,
            'parent_coid': e_coid,
            'trail_offset': 0.0010,
        },
    )
    ctx.record_park(e_coid, 'Bracket\x00Long')

    async def drain(positions):
        async for _ev in broker._reconcile_snapshot(positions, {}):
            pass

    # Case 1: trailing is active server-side and stopDistance matches → attached.
    asyncio.run(drain({
        'deal-L': {
            'position': {
                'dealId': 'deal-L',
                'trailingStop': True,
                'stopDistance': 0.0010,
                'size': 1.0,
                'level': 1.17600,
            },
        },
    }))
    sl_row = ctx.get_order(sl_coid)
    assert sl_row is not None and sl_row.state == 'confirmed'
    assert sl_row.closed_ts_ms is None
    pending = ctx.iter_pending_resolutions()
    assert {p.coid: p.resolution for p in pending}.get(e_coid) == 'attached'

    # Reset for case 2: position open but trailing NOT active → rejected.
    ctx.set_order_state(sl_coid, 'disposition_unknown')
    ctx.record_park(e_coid, 'Bracket\x00Long')
    asyncio.run(drain({
        'deal-L': {
            'position': {
                'dealId': 'deal-L',
                'trailingStop': False,
                'stopDistance': None,
                'size': 1.0,
                'level': 1.17600,
            },
        },
    }))
    sl_row = ctx.get_order(sl_coid)
    assert sl_row is not None and sl_row.state == 'rejected'
    assert sl_row.closed_ts_ms is not None
    pending = ctx.iter_pending_resolutions()
    assert {p.coid: p.resolution for p in pending}.get(e_coid) == 'rejected'
    store.close()


def __test_reconcile_snapshot_split_bracket_aggregates_to_single_rejected_write__(tmp_path):
    """Mixed bracket (TP attached, SL rejected) must produce ONE
    aggregated ``record_resolution`` call per parent COID — not one
    per leg.

    Per-leg writes race the engine's ``_consume_plugin_resolutions``:
    if the engine sync runs between the early ``'attached'`` write and
    the later ``'rejected'`` write, it deletes the
    ``pending_verifications`` row, and the late ``UPDATE ... WHERE
    coid = ?`` finds zero rows. The sticky-rejected SQL in
    :meth:`record_resolution` cannot help once the row is gone — the
    engine never learns SL is missing and the bracket stays half-open
    forever. The aggregator collapses both legs' results within the
    same poll cycle, then writes once after the loop.
    """
    broker, store, ctx = _make_broker(tmp_path)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx)
    ctx.set_order_state(tp_coid, 'disposition_unknown')
    ctx.set_order_state(sl_coid, 'disposition_unknown')
    ctx.record_park(e_coid, 'Bracket\x00Long')

    # Spy: capture every record_resolution call so we can count writes
    # per parent COID. The race the aggregator closes is invisible to
    # the resolution column itself (sticky-rejected makes either order
    # converge to 'rejected'); the cardinality of writes is what matters.
    calls: list[tuple[str, str]] = []
    real = ctx.record_resolution

    def spy(coid, resolution):
        calls.append((coid, resolution))
        return real(coid, resolution)

    ctx.record_resolution = spy  # type: ignore[method-assign]

    # TP profitLevel matches seeded tp_price (1.17699) → leg attached.
    # SL stopLevel deliberately diverges from seeded sl_price (1.17636)
    # → leg rejected. Both leg rows are visible in the same
    # ``iter_live_orders`` pass.
    positions_by_deal = {
        'deal-L': {
            'position': {
                'dealId': 'deal-L',
                'profitLevel': 1.17699,
                'stopLevel': 1.50000,
                'size': 1.0,
                'level': 1.17667,
            },
        },
    }

    async def drain():
        async for _ev in broker._reconcile_snapshot(positions_by_deal, {}):
            pass

    asyncio.run(drain())

    parent_calls = [c for c in calls if c[0] == e_coid]
    assert len(parent_calls) == 1, (
        f"expected exactly ONE record_resolution per parent COID "
        f"(aggregator must collapse both leg outcomes into a single "
        f"write to close the engine-consumer race), got {parent_calls!r}"
    )
    assert parent_calls[0] == (e_coid, 'rejected'), (
        f"any rejected leg must win — aggregate must be 'rejected', "
        f"got {parent_calls[0]!r}"
    )
    # Leg-level state changes: SL is naturally rejected by the
    # level mismatch, and the aggregate-flush sibling retirement
    # also retires the TP that was promoted to ``confirmed`` earlier
    # in this batch — otherwise the engine's modify-rejected branch
    # below would drop the parent dispatch's mapping and re-dispatch
    # with fresh COIDs, leaving the confirmed TP row alongside the
    # new dispatch's TP row as a duplicate bracket leg under the
    # same parent_deal_id.
    tp_row = ctx.get_order(tp_coid)
    sl_row = ctx.get_order(sl_coid)
    assert tp_row is not None and tp_row.state == 'rejected', (
        f"mixed bracket rejection: the TP that was promoted to "
        f"'confirmed' in this batch must be retired by the aggregate "
        f"flush so the engine's re-dispatch (with new COIDs) does "
        f"not seed duplicate bracket legs under the same parent. "
        f"Got tp_row.state={tp_row.state!r}"
    )
    assert tp_row.closed_ts_ms is not None
    assert sl_row is not None and sl_row.state == 'rejected'
    assert sl_row.closed_ts_ms is not None
    # Final persisted resolution matches the single aggregate write.
    pending = ctx.iter_pending_resolutions()
    assert {p.coid: p.resolution for p in pending}.get(e_coid) == 'rejected'
    store.close()


def __test_reconcile_snapshot_both_attached_aggregates_to_single_attached_write__(tmp_path):
    """Symmetric counterpart: both legs attached → ONE aggregated
    ``'attached'`` write per parent COID. The aggregator must not
    fire twice when both legs land cleanly.
    """
    broker, store, ctx = _make_broker(tmp_path)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx)
    ctx.set_order_state(tp_coid, 'disposition_unknown')
    ctx.set_order_state(sl_coid, 'disposition_unknown')
    ctx.record_park(e_coid, 'Bracket\x00Long')

    calls: list[tuple[str, str]] = []
    real = ctx.record_resolution

    def spy(coid, resolution):
        calls.append((coid, resolution))
        return real(coid, resolution)

    ctx.record_resolution = spy  # type: ignore[method-assign]

    positions_by_deal = {
        'deal-L': {
            'position': {
                'dealId': 'deal-L',
                'profitLevel': 1.17699,
                'stopLevel': 1.17636,
                'size': 1.0,
                'level': 1.17667,
            },
        },
    }

    async def drain():
        async for _ev in broker._reconcile_snapshot(positions_by_deal, {}):
            pass

    asyncio.run(drain())

    parent_calls = [c for c in calls if c[0] == e_coid]
    assert len(parent_calls) == 1, (
        f"both-attached must still produce a single aggregated write, "
        f"got {parent_calls!r}"
    )
    assert parent_calls[0] == (e_coid, 'attached')
    store.close()


def __test_modify_exit_updates_bracket_leg_levels__(tmp_path):
    """``modify_exit`` must mirror the new TP/SL onto the BRACKET LEG
    rows, not just call ``set_risk`` on the entry row. The closing-leg
    ``level<=0`` fallback in :meth:`_activity_to_event` reads
    ``leg_row.tp_level`` / ``leg_row.sl_level`` — without the mirror an
    amended TP that fires with ``activity.level=0`` would surface the
    OLD level into ``BrokerPosition.record_fill``.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'modify-ok'},
        ('confirms/modify-ok', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid = env.client_order_id('t')
    sl_coid = env.client_order_id('s')
    # Seed entry + bracket legs with the OLD levels, mirroring what
    # an earlier ``execute_exit`` would have written.
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.upsert_order(
        tp_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        tp_level=1.17900,
        extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L'},
    )
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L'},
    )

    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18250, sl_price=1.17150,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(env, new_env))

    tp_row = ctx.get_order(tp_coid)
    sl_row = ctx.get_order(sl_coid)
    assert tp_row is not None and tp_row.tp_level == pytest.approx(1.18250), (
        f"TP leg row tp_level must mirror the amended price; "
        f"got {tp_row.tp_level!r}"
    )
    assert sl_row is not None and sl_row.sl_level == pytest.approx(1.17150), (
        f"SL leg row sl_level must mirror the amended price; "
        f"got {sl_row.sl_level!r}"
    )
    store.close()


def __test_modify_exit_amend_fixed_to_trailing_updates_trailing_stop_flag__(tmp_path):
    """Amending an SL leg between fixed and native trailing must update
    the persisted ``trailing_stop`` flag on the leg row. The flag drives
    :meth:`_activity_to_event`'s ``LegType.STOP_LOSS`` vs
    ``LegType.TRAILING_STOP`` classification on the eventual fill, and
    leaving it stale on the existing-leg update path would mis-route
    the leg type when the trailing stop fires.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-trail'},
        ('confirms/modify-trail', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    # Seed: existing fixed SL leg (trailing_stop=False).
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid = env.client_order_id('s')
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400, trailing_stop=False, trailing_distance=None,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    # Amend fixed → trailing.
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, trail_offset=0.00200,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(env, new_env))
    sl_row = ctx.get_order(sl_coid)
    assert sl_row is not None
    assert sl_row.trailing_stop is True, (
        "amend fixed→trailing must set trailing_stop=True on the leg "
        "row; otherwise _activity_to_event will classify the eventual "
        "trailing-stop fill as LegType.STOP_LOSS"
    )
    assert sl_row.trailing_distance == pytest.approx(0.00200)

    # And amend trailing → fixed in a second amend on the same leg.
    broker._responses[('positions/deal-L', 'put')] = {'dealReference': 'modify-fix'}
    broker._responses[('confirms/modify-fix', 'get')] = {'dealStatus': 'ACCEPTED'}
    fix_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.17350,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    # Capture the PUT body for the trailing→fixed amend by clearing
    # ``_calls`` (the prior fixed→trailing PUT noise must not leak in)
    # and asserting the new body explicitly carries
    # ``trailingStop: False`` — Capital.com keeps the prior native
    # trailing flag active otherwise.
    broker._calls.clear()
    asyncio.run(broker.modify_exit(new_env, fix_env))
    sl_row2 = ctx.get_order(sl_coid)
    assert sl_row2 is not None
    assert sl_row2.trailing_stop is False, (
        "amend trailing→fixed must clear trailing_stop on the leg row; "
        "otherwise _activity_to_event will classify the eventual "
        "fixed-stop fill as LegType.TRAILING_STOP"
    )
    assert sl_row2.sl_level == pytest.approx(1.17350)
    put_calls = [c for c in broker._calls
                 if c[0] == 'positions/deal-L' and c[1] == 'put']
    assert len(put_calls) == 1, (
        f"expected exactly one PUT positions/deal-L call for the "
        f"trailing→fixed amend, got {len(put_calls)}: {put_calls!r}"
    )
    body = put_calls[0][2] or {}
    assert body.get('trailingStop') is False, (
        f"trailing→fixed amend body must include trailingStop=False to "
        f"clear Capital.com's prior trailing flag; got body={body!r}"
    )
    assert body.get('stopLevel') == pytest.approx(1.17350)
    store.close()


def __test_modify_exit_trailing_to_fixed_clears_entry_trailing_stop__(tmp_path):
    """The native-trailing → fixed-SL transition must clear
    ``trailing_stop`` on the *parent entry row*, not just the leg row.
    Capital.com fires SL fill activities against the entry's dealId
    (brackets are POSITION attributes), so :meth:`_activity_to_event`
    reads ``row.trailing_stop`` from the entry row to decide between
    :class:`LegType.STOP_LOSS` and :class:`LegType.TRAILING_STOP`.
    Leaving the entry row's flag as ``True`` after the amend would
    then mis-route the eventual fixed-stop fill as
    ``LegType.TRAILING_STOP``, desyncing fill classification — even
    though the leg-row flag is correct and the broker has been told
    ``trailingStop=False``.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-fix'},
        ('confirms/modify-fix', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    # Seed: entry row with native trailing currently active.
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        trailing_stop=True, trailing_distance=0.00200,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    # Existing trailing leg row (matches what execute_exit would have left).
    trail_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, trail_offset=0.00200,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid = trail_env.client_order_id('s')
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        trailing_stop=True, trailing_distance=0.00200,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    # Amend trailing → fixed.
    fix_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.17350,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(trail_env, fix_env))

    entry_row = ctx.get_order('coid-entry')
    assert entry_row is not None
    assert entry_row.trailing_stop is False, (
        f"trailing→fixed amend must clear trailing_stop on the "
        f"PARENT ENTRY ROW (not just the leg row); otherwise "
        f"_activity_to_event reads the stale True off the entry's "
        f"dealId-matched row and routes the fixed-stop fill as "
        f"LegType.TRAILING_STOP. got entry_row.trailing_stop="
        f"{entry_row.trailing_stop!r}"
    )
    # Leg row is also fixed — parity with the existing
    # leg-update test, here we are guarding the entry-row mirror.
    sl_row = ctx.get_order(sl_coid)
    assert sl_row is not None
    assert sl_row.trailing_stop is False
    store.close()


def __test_modify_exit_creates_missing_leg_row_on_amend__(tmp_path):
    """Amending an SL-only bracket to add a TP must INSERT the new TP leg
    row, not silently skip it because ``get_order(tp_coid) is None``.

    Without the row, ``_resolve_bracket_leg_disposition``,
    ``_find_bracket_leg_row`` (the level=0 close-fill fallback), and any
    restart recovery would all be blind to a leg the broker is actively
    enforcing — so a later TP fill could mis-reconcile or appear to
    arrive without an owner.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-add-tp'},
        ('confirms/modify-add-tp', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid = env.client_order_id('t')
    sl_coid = env.client_order_id('s')
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    # Only SL leg seeded — TP leg row deliberately absent.
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    assert ctx.get_order(tp_coid) is None, (
        "precondition: TP leg row must be absent before the amend"
    )

    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.17400, tp_price=1.18250,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(env, new_env))

    tp_row = ctx.get_order(tp_coid)
    assert tp_row is not None, (
        "modify_exit must INSERT the newly-attached TP leg row when it "
        "did not exist before the amend"
    )
    assert tp_row.tp_level == pytest.approx(1.18250)
    assert tp_row.symbol == 'EURUSD' and tp_row.side == 'sell'
    assert tp_row.from_entry == 'Long' and tp_row.pine_entry_id == 'Long'
    assert tp_row.state == 'confirmed', (
        "amend-created leg row must be persisted as 'confirmed' — by the "
        "time modify_exit reaches the upsert, the broker PUT + confirm "
        "have already succeeded; persisting 'submitted' would make "
        "_recover_in_flight_submissions treat it as an unresolved "
        "dispatch on restart"
    )
    extras = tp_row.extras or {}
    assert extras.get('leg_kind') == 'tp'
    assert extras.get('parent_deal_id') == 'deal-L'
    assert extras.get('parent_coid') == 'coid-entry', (
        "parent_coid must be set so _resolve_bracket_leg_disposition "
        "can route record_resolution to the engine's park key"
    )
    store.close()


def __test_modify_exit_rejected_confirm_does_not_persist_legs__(tmp_path):
    """``modify_exit`` must inspect the ``confirms/{ref}`` payload and bail
    before any state mutation when ``dealStatus='REJECTED'``. Capital.com
    returns the PUT with HTTP 200 + a ``dealReference`` even when the
    amend is rejected (e.g. attaching a fresh TP whose distance violates
    the live spread): the rejection only surfaces in the confirm payload.

    Without this guard the bracket-leg upsert path below would persist
    new/reopened leg rows as ``state='confirmed'`` while Capital.com kept
    the prior bracket state, leaving BrokerStore reporting a protective
    leg that does not exist on the exchange — a subsequent fill on the
    phantom leg would never arrive, and ``set_risk`` on the entry row
    would advertise risk levels the broker never accepted.

    The test seeds an SL-only bracket, amends to ADD a TP, and arranges
    the confirm to return REJECTED. After the call:
      * ``ExchangeOrderRejectedError`` must be raised.
      * The TP leg row must NOT exist.
      * The entry row's ``tp_price`` / ``sl_price`` / ``trailing_*`` must
        retain their pre-amend values (no ``set_risk`` mutation).
      * A ``modify_exit_rejected`` event row must be logged for audit.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-rej'},
        ('confirms/modify-rej', 'get'): {
            'dealStatus': 'REJECTED',
            'reason': 'attach.constraint.violation',
        },
    })
    # Seed an entry with a fixed SL leg only (no TP yet) — mirroring the
    # post-execute_exit state that an SL-only Pine bracket leaves behind.
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        sl_level=1.17400,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    sl_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid_seed = sl_env.client_order_id('s')
    ctx.upsert_order(
        sl_coid_seed, symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )

    # Amend: add a TP that the broker will reject in confirm.
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid_amend = new_env.client_order_id('t')

    with pytest.raises(ExchangeOrderRejectedError) as excinfo:
        asyncio.run(broker.modify_exit(sl_env, new_env))
    assert 'attach.constraint.violation' in str(excinfo.value), (
        f"raised error must surface the reason from the confirm payload; "
        f"got {excinfo.value!s}"
    )

    # The TP leg row must not have been created — modify_exit must bail
    # BEFORE the upsert_order path that would otherwise persist the new
    # leg as ``state='confirmed'``.
    tp_row = ctx.get_order(tp_coid_amend)
    assert tp_row is None, (
        f"REJECTED confirm must NOT cause a TP leg row to be persisted; "
        f"BrokerStore would then advertise a protective leg that does "
        f"not exist on Capital.com. Got tp_row={tp_row!r}"
    )
    # The entry row's risk fields must remain at their pre-amend values
    # — set_risk must not have run.
    entry_row = ctx.get_order('coid-entry')
    assert entry_row is not None
    assert entry_row.tp_level is None, (
        f"REJECTED confirm must NOT advertise the new TP on the entry "
        f"row; got tp_level={entry_row.tp_level!r}"
    )
    assert entry_row.sl_level == pytest.approx(1.17400), (
        f"entry row's pre-amend sl_level must be preserved; "
        f"got {entry_row.sl_level!r}"
    )
    # Audit event must be logged so downstream debugging can correlate
    # the rejection with the dispatch.
    event_kinds = [
        r['kind'] for r in ctx._store._conn.execute(
            "SELECT kind FROM events WHERE run_instance_id = ?",
            (ctx.run_instance_id,),
        )
    ]
    assert 'modify_exit_rejected' in event_kinds, (
        f"a 'modify_exit_rejected' event row must be logged for "
        f"forensic correlation; got event kinds={event_kinds!r}"
    )
    store.close()


def __test_modify_exit_put_timeout_flips_legs_to_disposition_unknown__(tmp_path):
    """``modify_exit`` PUT timeout: Capital.com may have already applied
    the amend (e.g. cleared ``stopLevel`` / flipped ``trailingStop`` for
    a fixed → pending-trail transition) while BrokerStore still shows
    the old leg state. Without recovery the position would sit
    unprotected/unmanaged: the activation monitor would not own the new
    pending trail and the engine would never get a parked-resolution
    path, unlike :meth:`execute_exit`.

    Fix contract enforced by this test:
      * Existing TP/SL leg rows must flip to ``state='disposition_unknown'``
        (so :meth:`_resolve_bracket_leg_disposition` resolves them
        against the next ``/positions`` snapshot).
      * The leg rows must remain LIVE (``closed_ts_ms is None``).
      * :class:`OrderDispositionUnknownError` must be raised so the
        sync engine parks the dispatch for verification.
      * A ``bracket_attach_disposition_unknown`` audit event must be
        logged for forensic correlation.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('error', 'positions/deal-L', 'put'):
            httpx.TimeoutException("read timeout"),
    })
    # Entry + existing TP/SL bracket (the modify_exit will amend levels).
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        sl_level=1.17400, tp_level=1.17900,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    ctx.upsert_order(
        'coid-tp-old', symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        tp_level=1.17900,
        extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    ctx.upsert_order(
        'coid-sl-old', symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000, sl_price=1.17300,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))

    tp_row = ctx.get_order('coid-tp-old')
    sl_row = ctx.get_order('coid-sl-old')
    assert tp_row is not None and tp_row.closed_ts_ms is None, (
        "PUT timeout must NOT close the TP leg row — the broker may "
        "still be enforcing it; the snapshot reconcile decides"
    )
    assert sl_row is not None and sl_row.closed_ts_ms is None, (
        "PUT timeout must NOT close the SL leg row — the broker may "
        "still be enforcing it; the snapshot reconcile decides"
    )
    assert tp_row.state == 'disposition_unknown', (
        f"TP leg row must flip to disposition_unknown so "
        f"_resolve_bracket_leg_disposition can resolve it against the "
        f"next /positions snapshot; got state={tp_row.state!r}"
    )
    assert sl_row.state == 'disposition_unknown', (
        f"SL leg row must flip to disposition_unknown; got "
        f"state={sl_row.state!r}"
    )
    event_kinds = [
        r['kind'] for r in ctx._store._conn.execute(
            "SELECT kind FROM events WHERE run_instance_id = ?",
            (ctx.run_instance_id,),
        )
    ]
    assert 'bracket_attach_disposition_unknown' in event_kinds, (
        f"PUT-ambiguous path must log a "
        f"'bracket_attach_disposition_unknown' event for forensic "
        f"correlation with the parked dispatch; got {event_kinds!r}"
    )
    store.close()


def __test_modify_exit_confirm_timeout_flips_legs_to_disposition_unknown__(tmp_path):
    """``modify_exit`` confirm GET timeout: the PUT returned a
    ``dealReference`` (so Capital.com saw the amend) but the follow-up
    confirm read failed. The amend may already be live on the
    exchange — same ambiguity as :meth:`execute_exit`'s confirm timeout.

    Mirrors :meth:`execute_exit`'s confirm-error contract: leg rows must
    flip to ``disposition_unknown``, raise
    :class:`OrderDispositionUnknownError`, log a
    ``bracket_attach_disposition_unknown`` event with the
    ``deal_reference`` payload field for forensics.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'amend-pending'},
        ('error', 'confirms/amend-pending', 'get'):
            httpx.TimeoutException("read timeout"),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        sl_level=1.17400, tp_level=1.17900,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    ctx.upsert_order(
        'coid-tp-old', symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        tp_level=1.17900,
        extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    ctx.upsert_order(
        'coid-sl-old', symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000, sl_price=1.17300,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))

    tp_row = ctx.get_order('coid-tp-old')
    sl_row = ctx.get_order('coid-sl-old')
    assert tp_row is not None and tp_row.state == 'disposition_unknown'
    assert sl_row is not None and sl_row.state == 'disposition_unknown'
    assert tp_row.closed_ts_ms is None and sl_row.closed_ts_ms is None
    # Audit payload must carry the deal_reference for the ambiguous PUT.
    payload_rows = list(ctx._store._conn.execute(
        "SELECT payload FROM events WHERE run_instance_id = ? "
        "AND kind = 'bracket_attach_disposition_unknown'",
        (ctx.run_instance_id,),
    ))
    assert len(payload_rows) == 1, (
        f"exactly one disposition_unknown event must be logged; got "
        f"{len(payload_rows)} rows"
    )
    payload = json.loads(payload_rows[0]['payload'])
    assert payload.get('stage') == 'confirm', (
        f"audit payload must mark the failure stage as 'confirm'; "
        f"got {payload!r}"
    )
    assert payload.get('deal_reference') == 'amend-pending', (
        f"audit payload must carry the dealReference from the PUT "
        f"response; got {payload!r}"
    )
    store.close()


def __test_modify_exit_fixed_to_pending_trail_put_timeout_flips_existing_sl__(tmp_path):
    """Fixed SL → pending-trail amend: the PUT body actively clears the
    broker-side ``stopLevel`` / ``trailingStop``. If that PUT times out
    after Capital.com applied the clear, the existing SL leg row must
    flip to ``disposition_unknown`` so the snapshot reconcile resolves
    it. Without this the row stays ``confirmed`` in BrokerStore — the
    reconciler skips it (only visits ``disposition_unknown`` rows) — and
    the local state silently keeps showing a protective leg the broker
    has dropped, leaving the position unprotected.

    The pending-trail leg itself is purely local (the activation monitor
    will PUT it later), so it must NOT also be flipped — that would
    confuse the reconcile (parent has ``trailingStop=False``, which is
    correct for "not yet activated", but the reconciler would treat that
    as "rejected" and kill the pending-trail intent).
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('error', 'positions/deal-L', 'put'):
            httpx.TimeoutException("read timeout"),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        sl_level=1.17400,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    # Existing FIXED SL leg row — broker-active.
    ctx.upsert_order(
        'coid-sl-old', symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400, trailing_distance=None, trailing_stop=False,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0,
            trail_offset=0.00500, trail_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))

    sl_row = ctx.get_order('coid-sl-old')
    assert sl_row is not None and sl_row.closed_ts_ms is None, (
        "PUT timeout must NOT close the existing SL leg row — the "
        "broker may still be enforcing it; the snapshot reconcile decides"
    )
    assert sl_row.state == 'disposition_unknown', (
        f"fixed→pending-trail PUT timeout must flip the existing SL leg "
        f"to disposition_unknown so _resolve_bracket_leg_disposition can "
        f"resolve it against the broker's actual stopLevel/trailingStop "
        f"on the next /positions snapshot; without this the leg stays "
        f"'confirmed' forever and local state silently shows a "
        f"protective stop the broker has cleared; got state={sl_row.state!r}"
    )
    # Audit event must carry the SL coid so forensics can correlate.
    payload_rows = list(ctx._store._conn.execute(
        "SELECT payload FROM events WHERE run_instance_id = ? "
        "AND kind = 'bracket_attach_disposition_unknown'",
        (ctx.run_instance_id,),
    ))
    assert len(payload_rows) == 1
    payload = json.loads(payload_rows[0]['payload'])
    assert payload.get('sl_coid') == 'coid-sl-old', (
        f"audit payload must carry the existing SL leg coid that was "
        f"flipped to disposition_unknown; got {payload!r}"
    )
    store.close()


def __test_modify_exit_native_trail_to_pending_put_timeout_flips_existing_sl__(tmp_path):
    """Same disposition-recovery contract as the fixed→pending-trail
    case, but starting from an immediate native trailing stop. The PUT
    body clears ``trailingStop`` (and Capital.com clears ``stopDistance``
    with it). If the PUT times out post-application, the existing
    trailing SL row must flip to ``disposition_unknown`` so the snapshot
    reconcile can resolve it via the trailing-leg branch
    (``trailingStop`` flag + ``stopDistance`` match on the parent).
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('error', 'positions/deal-L', 'put'):
            httpx.TimeoutException("read timeout"),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    # Existing NATIVE-TRAILING SL leg row — broker-active.
    ctx.upsert_order(
        'coid-sl-old', symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        sl_level=None, trailing_distance=0.00800, trailing_stop=True,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, trail_offset=0.00800,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0,
            trail_offset=0.00500, trail_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))

    sl_row = ctx.get_order('coid-sl-old')
    assert sl_row is not None and sl_row.closed_ts_ms is None
    assert sl_row.state == 'disposition_unknown', (
        f"native-trail→pending PUT timeout must flip the existing "
        f"trailing SL leg to disposition_unknown; got state={sl_row.state!r}"
    )
    store.close()


def __test_modify_exit_fixed_to_pending_trail_confirm_timeout_flips_existing_sl__(tmp_path):
    """Same as the PUT-timeout regression but for the confirm-GET
    failure path: the PUT returned a ``dealReference`` (so Capital.com
    saw and likely applied the clear) but the confirm read failed. The
    existing SL leg row must still flip to ``disposition_unknown``.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'amend-clear-pending'},
        ('error', 'confirms/amend-clear-pending', 'get'):
            httpx.TimeoutException("read timeout"),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        sl_level=1.17400,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    ctx.upsert_order(
        'coid-sl-old', symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400, trailing_distance=None, trailing_stop=False,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0,
            trail_offset=0.00500, trail_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))

    sl_row = ctx.get_order('coid-sl-old')
    assert sl_row is not None and sl_row.state == 'disposition_unknown', (
        f"fixed→pending-trail confirm timeout must flip the existing SL "
        f"leg row; got state={sl_row.state if sl_row else None!r}"
    )
    payload_rows = list(ctx._store._conn.execute(
        "SELECT payload FROM events WHERE run_instance_id = ? "
        "AND kind = 'bracket_attach_disposition_unknown'",
        (ctx.run_instance_id,),
    ))
    assert len(payload_rows) == 1
    payload = json.loads(payload_rows[0]['payload'])
    assert payload.get('stage') == 'confirm'
    assert payload.get('deal_reference') == 'amend-clear-pending'
    assert payload.get('sl_coid') == 'coid-sl-old'
    store.close()


def __test_modify_exit_add_pending_trail_with_tp_put_timeout_persists_pending_row__(tmp_path):
    """Pending-trail leg + non-trail body content (e.g. amended TP):
    when the PUT/confirm becomes ambiguous, the pending-trail SL row
    must be persisted in ``state='confirmed'`` with ``trail_state='pending'``
    extras BEFORE the disposition error unwinds. Without this, the
    sync engine eventually adopts the new exit intent (after the TP
    leg resolves as ``attached``) but ``_trailing_activation_monitor``
    has no row to activate — the requested trailing protection
    silently disappears.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('error', 'positions/deal-L', 'put'):
            httpx.TimeoutException("read timeout"),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        tp_level=1.17900,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    # Existing TP leg only (no SL). The amend keeps TP (modified) and
    # ADDS a pending-trail SL.
    ctx.upsert_order(
        'coid-tp-old', symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        tp_level=1.17900,
        extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000,
            trail_offset=0.00500, trail_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid = new_env.client_order_id('s')

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))

    sl_row = ctx.get_order(sl_coid)
    assert sl_row is not None, (
        f"the pending-trail SL row must be pre-seeded on the ambiguous "
        f"PUT path so _trailing_activation_monitor has something to "
        f"activate when the engine adopts the new intent after TP "
        f"resolution; without seeding the trailing protection silently "
        f"disappears. Looked for coid={sl_coid!r}"
    )
    assert sl_row.state == 'confirmed', (
        f"pending-trail row must be 'confirmed' (purely local — broker "
        f"has no leg to resolve), not 'disposition_unknown' (would let "
        f"the resolver wrongly mark it rejected against the parent's "
        f"trailingStop=False); got state={sl_row.state!r}"
    )
    assert sl_row.closed_ts_ms is None
    extras = sl_row.extras or {}
    assert extras.get('trail_state') == 'pending', (
        f"trail_state must be 'pending' so _trailing_activation_monitor "
        f"picks the row up when the threshold is crossed; got "
        f"trail_state={extras.get('trail_state')!r}"
    )
    assert extras.get('trail_activation_price') == pytest.approx(1.18000)
    assert extras.get('trail_offset') == pytest.approx(0.00500)
    assert sl_row.trailing_distance == pytest.approx(0.00500)
    assert sl_row.trailing_stop is False
    store.close()


def __test_modify_exit_add_pending_trail_with_tp_confirm_timeout_persists_pending_row__(tmp_path):
    """Same contract as the PUT-timeout regression but for the confirm-GET
    failure path: the PUT returned a ``dealReference`` (Capital.com
    saw the amend) but the confirm read failed. The pending-trail SL
    row must still be persisted with ``trail_state='pending'``.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'add-pending-trail'},
        ('error', 'confirms/add-pending-trail', 'get'):
            httpx.TimeoutException("read timeout"),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        tp_level=1.17900,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    ctx.upsert_order(
        'coid-tp-old', symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        tp_level=1.17900,
        extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000,
            trail_offset=0.00500, trail_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid = new_env.client_order_id('s')

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))

    sl_row = ctx.get_order(sl_coid)
    assert sl_row is not None and sl_row.state == 'confirmed'
    extras = sl_row.extras or {}
    assert extras.get('trail_state') == 'pending'
    assert extras.get('trail_offset') == pytest.approx(0.00500)
    store.close()


def __test_modify_exit_existing_sl_to_pending_trail_force_disposition_rejected__(tmp_path):
    """Existing fixed-SL → pending-trail transition with PUT timeout:
    the existing SL leg row must be flipped to ``disposition_unknown``
    AND stamped with ``extras['force_disposition_rejected']=True``.

    Without the marker, ``_resolve_bracket_leg_disposition`` compares
    the row's old ``sl_level`` against the parent's actual ``stopLevel``
    — if the broker did NOT apply the PUT (timeout before reaching it),
    the old stop is still live and the comparison says ``attached`` →
    resolution ``'attached'`` → engine clears the modify park while
    keeping the new pending-trail intent active. Local intent diverges
    from broker risk: BrokerStore says pending-trail, broker has the
    old fixed stop, and the engine never retries the amend.

    The marker forces the resolver to record ``'rejected'`` regardless
    of broker state. The engine's modify-rejected branch then restores
    the pre-modify ``_active_intents`` snapshot so the next sync
    re-runs ``modify_exit``, whose retry explicitly clears the
    broker-side stop and persists the pending-trail row.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('error', 'positions/deal-L', 'put'):
            httpx.TimeoutException("read timeout"),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        sl_level=1.17400,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    ctx.upsert_order(
        'coid-sl-old', symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400, trailing_distance=None, trailing_stop=False,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0,
            trail_offset=0.00500, trail_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))

    sl_row = ctx.get_order('coid-sl-old')
    assert sl_row is not None
    assert sl_row.state == 'disposition_unknown'
    assert (sl_row.extras or {}).get('force_disposition_rejected') is True, (
        f"existing SL row must be stamped with "
        f"force_disposition_rejected so the snapshot resolver records "
        f"'rejected' regardless of broker state — without it, a PUT "
        f"that did not reach the broker leaves the old stop live and "
        f"the comparison wrongly resolves 'attached', desyncing local "
        f"intent from broker risk; got extras={sl_row.extras!r}"
    )

    # Drive the resolver: simulate the broker still showing the old
    # fixed stop (the case where the PUT did NOT reach the broker).
    # Without the marker, the level comparison says 'attached'; with
    # the marker, the resolver must force 'rejected'.
    positions_by_deal = {'deal-L': {
        'position': {'stopLevel': 1.17400, 'trailingStop': False},
        'market': {'epic': 'EURUSD'},
    }}
    bracket_resolutions: dict[str, bool] = {}
    broker._resolve_bracket_leg_disposition(
        sl_row, 'sl', positions_by_deal,
        bracket_resolutions=bracket_resolutions,
    )
    assert bracket_resolutions.get('coid-entry') is False, (
        f"resolver must aggregate False for the parent COID even "
        f"though the broker still shows the old stopLevel "
        f"matching the row — the marker forces rejection so the "
        f"engine retries; got {bracket_resolutions!r}"
    )
    closed_row = ctx.get_order('coid-sl-old')
    assert closed_row is not None
    assert closed_row.state == 'rejected'
    assert closed_row.closed_ts_ms is not None, (
        "force-rejected resolution must close the existing SL row so "
        "the modify_exit retry's _find_bracket_leg_row sees no live "
        "leg and routes through the explicit-clear body branch"
    )
    store.close()


def __test_modify_exit_existing_tp_level_change_put_timeout_persists_attempted_target__(tmp_path):
    """Existing TP level change with PUT timeout: the leg row's
    ``tp_level`` must be updated to the attempted NEW target before
    flipping to ``disposition_unknown``.

    Without the persist, ``_resolve_bracket_leg_disposition`` would
    compare the row's STALE OLD ``tp_level`` against the broker's
    ``profitLevel``. If the broker did NOT apply the PUT (timeout
    before reaching it), the broker still has the old level — and
    old-row matches old-broker → resolver records ``'attached'`` →
    engine clears the modify park while ``_active_intents`` already
    advanced to the NEW intent. Local-vs-broker desync: BrokerStore
    says new TP, broker has old TP, engine never retries.

    With the persist, the row carries the NEW level when the resolver
    runs: broker still has OLD → mismatch → ``'rejected'`` → engine
    restores pre-modify intent and re-dispatches.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('error', 'positions/deal-L', 'put'):
            httpx.TimeoutException("read timeout"),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        sl_level=1.17400, tp_level=1.17900,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    ctx.upsert_order(
        'coid-tp-old', symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        tp_level=1.17900,
        extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    ctx.upsert_order(
        'coid-sl-old', symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))

    tp_row = ctx.get_order('coid-tp-old')
    assert tp_row is not None
    assert tp_row.state == 'disposition_unknown'
    assert tp_row.tp_level == pytest.approx(1.18000), (
        f"existing TP row's tp_level must be updated to the attempted "
        f"NEW target (1.18000) before disposition_unknown so the "
        f"resolver compares against the new intent — without this, "
        f"the broker-not-applied case wrongly resolves 'attached' "
        f"because old-row-level matches old-broker-level; got "
        f"tp_level={tp_row.tp_level!r}"
    )

    # Drive the resolver: broker did NOT apply the PUT, so it still
    # shows the OLD profitLevel. Without the persist this is the
    # silent-desync case (old==old → 'attached'). With the persist,
    # row.tp_level=1.18000 vs broker.profitLevel=1.17900 → mismatch →
    # 'rejected'.
    positions_by_deal = {'deal-L': {
        'position': {'profitLevel': 1.17900, 'stopLevel': 1.17400,
                     'trailingStop': False},
        'market': {'epic': 'EURUSD'},
    }}
    bracket_resolutions: dict[str, bool] = {}
    broker._resolve_bracket_leg_disposition(
        tp_row, 'tp', positions_by_deal,
        bracket_resolutions=bracket_resolutions,
    )
    assert bracket_resolutions.get('coid-entry') is False, (
        f"resolver must record 'rejected' for the parent COID when the "
        f"broker still has the OLD profitLevel — the persisted attempted "
        f"target makes the comparison say not_attached. Without the "
        f"persist, this would wrongly resolve 'attached' and desync "
        f"local intent from broker risk; got {bracket_resolutions!r}"
    )
    closed_row = ctx.get_order('coid-tp-old')
    assert closed_row is not None
    assert closed_row.state == 'rejected'
    assert closed_row.closed_ts_ms is not None
    store.close()


def __test_modify_exit_existing_tp_clear_put_timeout_persists_attempted_target__(tmp_path):
    """Existing TP clear (level → None) with PUT timeout: the leg row's
    ``tp_level`` must be set to ``None`` before ``disposition_unknown``.

    Without the persist, the row keeps its OLD ``tp_level`` and the
    resolver compares it against broker. If broker did NOT apply the
    clear, broker still has the old level → match → ``'attached'`` →
    engine thinks the clear succeeded while broker still has the TP.

    With the persist (``tp_level=None``), ``_levels_match(None, x)``
    returns False for any x → resolver records ``'rejected'`` → engine
    re-dispatches the clear. (For broker-applied clears this means one
    wasted retry round-trip; the alternative — special-casing None ==
    None in the resolver — is more code for marginal efficiency.)
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('error', 'positions/deal-L', 'put'):
            httpx.TimeoutException("read timeout"),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        sl_level=1.17400, tp_level=1.17900,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    ctx.upsert_order(
        'coid-tp-old', symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        tp_level=1.17900,
        extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    ctx.upsert_order(
        'coid-sl-old', symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))

    tp_row = ctx.get_order('coid-tp-old')
    assert tp_row is not None
    assert tp_row.state == 'disposition_unknown'
    assert tp_row.tp_level is None, (
        f"existing TP row's tp_level must be cleared to None before "
        f"disposition_unknown so the resolver does not compare against "
        f"a stale level. Without this, broker-not-applied keeps the "
        f"old level matching the row → 'attached' → engine wrongly "
        f"thinks the clear succeeded; got tp_level={tp_row.tp_level!r}"
    )

    # Drive the resolver: broker did NOT apply the clear → still has
    # old profitLevel.
    positions_by_deal = {'deal-L': {
        'position': {'profitLevel': 1.17900, 'stopLevel': 1.17400,
                     'trailingStop': False},
        'market': {'epic': 'EURUSD'},
    }}
    bracket_resolutions: dict[str, bool] = {}
    broker._resolve_bracket_leg_disposition(
        tp_row, 'tp', positions_by_deal,
        bracket_resolutions=bracket_resolutions,
    )
    assert bracket_resolutions.get('coid-entry') is False, (
        f"clear attempt with broker-not-applied must resolve 'rejected' "
        f"so the engine re-dispatches the clear. Without the persist, "
        f"row keeps old level matching broker → wrongly 'attached' → "
        f"silent desync; got {bracket_resolutions!r}"
    )
    closed_row = ctx.get_order('coid-tp-old')
    assert closed_row is not None
    assert closed_row.state == 'rejected'
    assert closed_row.closed_ts_ms is not None
    store.close()


def __test_modify_exit_existing_trail_distance_change_confirm_timeout_persists_attempted_target__(tmp_path):
    """Existing active-trail distance change with confirm GET timeout:
    the row's ``trailing_distance`` must be updated to the attempted
    NEW offset before ``disposition_unknown``.

    Without the persist, the resolver's trailing comparison
    (``expected_distance = row.trailing_distance``) uses the OLD
    distance. Broker-not-applied still has the OLD distance → match →
    ``'attached'`` → engine thinks the new distance landed.

    With the persist, row.trailing_distance reflects the NEW offset →
    broker still on OLD → mismatch → ``'rejected'`` → engine retries.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'amend-pending'},
        ('error', 'confirms/amend-pending', 'get'):
            httpx.TimeoutException("read timeout"),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        trailing_distance=0.00500, trailing_stop=True,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    ctx.upsert_order(
        'coid-sl-old', symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        sl_level=None, trailing_distance=0.00500, trailing_stop=True,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, trail_offset=0.00500,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, trail_offset=0.00800,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))

    sl_row = ctx.get_order('coid-sl-old')
    assert sl_row is not None
    assert sl_row.state == 'disposition_unknown'
    assert sl_row.trailing_distance == pytest.approx(0.00800), (
        f"existing SL row's trailing_distance must be updated to the "
        f"attempted NEW offset (0.00800) before disposition_unknown — "
        f"otherwise the resolver's trailing comparison uses the OLD "
        f"distance and broker-not-applied wrongly resolves 'attached'; "
        f"got trailing_distance={sl_row.trailing_distance!r}"
    )
    assert sl_row.trailing_stop is True, (
        f"trailing_stop must remain True for an active-trail target; "
        f"got {sl_row.trailing_stop!r}"
    )

    # Drive the resolver: broker did NOT apply the new distance →
    # still shows OLD distance 0.00500 with trailingStop=True.
    positions_by_deal = {'deal-L': {
        'position': {'stopLevel': None, 'profitLevel': None,
                     'trailingStop': True, 'stopDistance': 0.00500},
        'market': {'epic': 'EURUSD'},
    }}
    bracket_resolutions: dict[str, bool] = {}
    broker._resolve_bracket_leg_disposition(
        sl_row, 'sl', positions_by_deal,
        bracket_resolutions=bracket_resolutions,
    )
    assert bracket_resolutions.get('coid-entry') is False, (
        f"trailing distance change with broker-not-applied must resolve "
        f"'rejected' so the engine retries the amend. Without the "
        f"persist, row keeps old distance matching broker → 'attached' "
        f"→ silent desync; got {bracket_resolutions!r}"
    )
    closed_row = ctx.get_order('coid-sl-old')
    assert closed_row is not None
    assert closed_row.state == 'rejected'
    assert closed_row.closed_ts_ms is not None
    store.close()


def __test_seed_added_legs_disposition_unknown_reopens_closed_row__(tmp_path):
    """Pre-seeded leg row must reopen a CLOSED row at the same COID.

    Failure mode without reopen: a previous attach for the same
    envelope can have closed the row (e.g. ``_rollback_bracket_legs``
    on a prior synchronous REJECTED, or a ``not_attached`` resolution
    from an earlier ambiguous round). ``upsert_order`` only updates
    fields and leaves ``closed_ts_ms`` set, so ``iter_live_orders``
    keeps skipping the row and ``_reconcile_snapshot`` never resolves
    the parked dispatch — the engine stays parked indefinitely.

    Mirrors the post-PUT mirror's closed-row guard
    (:meth:`__test_modify_exit_reopens_closed_leg_row_on_amend__`)
    but for the ambiguous-PUT seeding path.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('error', 'positions/deal-L', 'put'):
            httpx.TimeoutException("read timeout"),
    })
    # Entry without any TP/SL — the amend will ADD a TP, which routes
    # through the "no existing leg" seed branch.
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')

    # Compute the new envelope's TP coid and pre-seed it as CLOSED to
    # simulate a row that a prior cycle had rolled back.
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18250,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid = new_env.client_order_id('t')
    ctx.upsert_order(
        tp_coid, symbol='EURUSD', side='sell', qty=1.0,
        state='rejected', pine_entry_id='Long', from_entry='Long',
        tp_level=1.17900,
        extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    ctx.close_order(tp_coid)
    pre = ctx.get_order(tp_coid)
    assert pre is not None and pre.closed_ts_ms is not None

    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))

    seeded = ctx.get_order(tp_coid)
    assert seeded is not None
    assert seeded.closed_ts_ms is None, (
        f"seeded TP row must be REOPENED (closed_ts_ms cleared) so "
        f"iter_live_orders sees it; otherwise _reconcile_snapshot "
        f"never resolves the parked dispatch and the engine sits "
        f"parked forever; got closed_ts_ms={seeded.closed_ts_ms!r}"
    )
    assert seeded.state == 'disposition_unknown'
    assert seeded.tp_level == pytest.approx(1.18250)
    # Visibility check: the reopened seed must show up in
    # iter_live_orders so the snapshot reconcile picks it up.
    assert any(r.client_order_id == tp_coid
               for r in ctx.iter_live_orders())
    store.close()


def __test_seed_added_legs_pending_trail_reopens_closed_row__(tmp_path):
    """Same closed-row reopen contract for the pending-trail seed
    branch: when the catch path seeds a NEW pending-trail SL row at a
    coid where a previously-closed row exists, the row must be
    reopened so ``_trailing_activation_monitor`` can pick it up.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('error', 'positions/deal-L', 'put'):
            httpx.TimeoutException("read timeout"),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        tp_level=1.17900,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    # Seed a TP leg as live so _find_bracket_leg_row('tp') returns it
    # (otherwise the TP seed branch fires too).
    ctx.upsert_order(
        'coid-tp-old', symbol='EURUSD', side='sell', qty=1.0,
        state='confirmed', pine_entry_id='Long', from_entry='Long',
        tp_level=1.17900,
        extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000,
            trail_offset=0.00500, trail_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid = new_env.client_order_id('s')
    # Pre-seed sl_coid as CLOSED to simulate a prior failed cycle.
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0,
        state='rejected', pine_entry_id='Long', from_entry='Long',
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    ctx.close_order(sl_coid)
    pre_sl = ctx.get_order(sl_coid)
    assert pre_sl is not None and pre_sl.closed_ts_ms is not None

    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))

    seeded = ctx.get_order(sl_coid)
    assert seeded is not None
    assert seeded.closed_ts_ms is None, (
        f"pending-trail seed must REOPEN the closed row so "
        f"_trailing_activation_monitor's iter_live_orders pass picks "
        f"it up; got closed_ts_ms={seeded.closed_ts_ms!r}"
    )
    assert seeded.state == 'confirmed'
    extras = seeded.extras or {}
    assert extras.get('trail_state') == 'pending'
    store.close()


def __test_listen_loop_sentinel_targets_local_queue_not_successor__(tmp_path):
    """Listener's disconnect signal must land on the raw queue THIS
    listener was started with, not on a successor connection's queue
    established by a fast disconnect/reconnect cycle.

    Failure mode without local-queue capture: ``disconnect()`` cancels
    the listener and clears ``self._raw_ohlc_queue``; a fresh
    ``connect()`` then creates a NEW queue. If the cancelled listener
    task hasn't reached its ``finally`` yet (cancellation is not
    synchronous), reading ``self._raw_ohlc_queue`` in ``finally``
    picks up the NEW connection's queue and a stale disconnect signal
    lands there — the new worker would forward a spurious ``None`` to
    ``_update_queue`` and ``watch_ohlcv`` would raise
    ``ConnectionError`` on an otherwise healthy reconnect.
    """
    broker = _FakeBroker(config=_make_config())

    async def runner():
        # Stage one listener with its own queues, then start the task.
        # The disconnect signal flows through ``_raw_ohlc_queue`` so
        # that any in-flight bid bar drains BEFORE the sentinel reaches
        # ``_update_queue`` (the volume backfill worker forwards both
        # in FIFO order). The local-queue invariant therefore applies
        # to the raw queue.
        old_update_queue: asyncio.Queue = asyncio.Queue()
        old_raw_queue: asyncio.Queue = asyncio.Queue()
        broker._update_queue = old_update_queue
        broker._raw_ohlc_queue = old_raw_queue

        class _DummyWS:
            close_code = None

            def __aiter__(self):
                return self

            async def __anext__(self):
                # Block forever — the listener stays at the iterator
                # await until cancelled.
                await asyncio.sleep(3600)
                raise StopAsyncIteration

        broker._ws = _DummyWS()  # type: ignore[assignment]
        listener = asyncio.create_task(broker._listen_loop())
        await asyncio.sleep(0)  # let the listener reach the await

        # Simulate the disconnect/reconnect race: replace the broker's
        # queues with NEW ones BEFORE the cancelled listener gets to
        # run its finally. With local-queue capture, the listener
        # still writes to ``old_raw_queue``; without it, the
        # disconnect signal lands on ``new_raw_queue`` and breaks the
        # next consumer.
        new_update_queue: asyncio.Queue = asyncio.Queue()
        new_raw_queue: asyncio.Queue = asyncio.Queue()
        broker._update_queue = new_update_queue
        broker._raw_ohlc_queue = new_raw_queue
        listener.cancel()
        try:
            await listener
        except asyncio.CancelledError:
            pass
        return old_raw_queue, new_raw_queue, old_update_queue, new_update_queue

    old_raw, new_raw, old_update, new_update = asyncio.run(runner())
    assert old_raw.qsize() == 1, (
        f"listener's disconnect signal must land on the OLD raw queue "
        f"(the one this listener was started with), not on the "
        f"successor queue established mid-cancellation; got "
        f"old_raw.qsize()={old_raw.qsize()}, "
        f"new_raw.qsize()={new_raw.qsize()}"
    )
    assert new_raw.qsize() == 0, (
        f"successor raw queue must NOT receive a stale disconnect "
        f"signal — that would make the new worker emit a spurious "
        f"None and watch_ohlcv raise ConnectionError on a healthy "
        f"reconnect; got new_raw.qsize()={new_raw.qsize()}"
    )
    # No worker ran in this test, so the consumer queues stay empty
    # on both sides; the disconnect signal sits on the raw queue
    # waiting for the worker (which a real connection would have).
    assert old_update.qsize() == 0
    assert new_update.qsize() == 0
    event_type, payload = old_raw.get_nowait()
    assert event_type == "disconnect"
    assert payload is None


def __test_listen_loop_drops_premature_ohlc__(monkeypatch):
    broker = _FakeBroker(
        symbol="EURUSD",
        timeframe="1",
        config=_make_config(),
    )
    premature = json.dumps({
        "destination": "ohlc.event",
        "payload": {
            "priceType": "bid",
            "t": 1_060_000,
        },
    })
    closed = json.dumps({
        "destination": "ohlc.event",
        "payload": {
            "priceType": "bid",
            "t": 1_000_000,
        },
    })
    monkeypatch.setattr(
        "pynecore_capitalcom.streaming.epoch_time",
        lambda: 1_061.0,
    )

    _drive_listener_with_frames(broker, [premature, closed])

    event_type, payload = broker._raw_ohlc_queue.get_nowait()
    assert event_type == "ohlc"
    assert payload["t"] == 1_000_000
    event_type, payload = broker._raw_ohlc_queue.get_nowait()
    assert event_type == "disconnect"
    assert payload is None
    assert broker._raw_ohlc_queue.empty()


def __test_listen_loop_defers_near_boundary_ohlc_until_local_close__(
        monkeypatch,
):
    broker = _FakeBroker(
        symbol="EURUSD",
        timeframe="1",
        config=_make_config(),
    )
    near_boundary = json.dumps({
        "destination": "ohlc.event",
        "payload": {
            "priceType": "bid",
            "t": 1_000_000,
        },
    })
    released = asyncio.Event()
    original_sleep = asyncio.sleep
    started = time.monotonic()

    monkeypatch.setattr(
        "pynecore_capitalcom.streaming.epoch_time",
        lambda: 1_059.995 + time.monotonic() - started,
    )

    forwarded_at: list[float] = []

    async def runner() -> tuple[tuple[str, dict], tuple[str, None]]:
        class _ObservedQueue(asyncio.Queue):
            async def put(self, item) -> None:
                await super().put(item)
                if item[0] == "ohlc":
                    forwarded_at.append(streaming_module.epoch_time())
                    released.set()

        broker._raw_ohlc_queue = _ObservedQueue()
        broker._update_queue = asyncio.Queue()

        class _ScriptedWS:
            close_code = None

            def __init__(self):
                self.sent = False

            def __aiter__(self):
                return self

            async def __anext__(self):
                if not self.sent:
                    self.sent = True
                    return near_boundary
                await released.wait()
                await original_sleep(0)
                raise StopAsyncIteration

        broker._ws = _ScriptedWS()  # type: ignore[assignment]
        await broker._listen_loop()
        first = broker._raw_ohlc_queue.get_nowait()
        second = broker._raw_ohlc_queue.get_nowait()
        return first, second

    first, second = asyncio.run(runner())

    # Forwarded only once the bar's own close (1_060 s) had passed locally
    assert len(forwarded_at) == 1 and forwarded_at[0] >= 1_060.0
    assert first[0] == "ohlc"
    assert first[1]["t"] == 1_000_000
    assert second == ("disconnect", None)


def __test_listen_loop_cancels_near_boundary_ohlc_on_generation_change__(
        monkeypatch,
):
    broker = _FakeBroker(
        symbol="EURUSD",
        timeframe="1",
        config=_make_config(),
    )
    near_boundary = json.dumps({
        "destination": "ohlc.event",
        "payload": {
            "priceType": "bid",
            "t": 1_000_000,
        },
    })
    release = asyncio.Event()
    original_sleep = asyncio.sleep
    started = time.monotonic()

    monkeypatch.setattr(
        "pynecore_capitalcom.streaming.epoch_time",
        lambda: 1_059.995 + time.monotonic() - started,
    )

    async def runner() -> list[tuple[str, dict | None]]:
        broker._raw_ohlc_queue = asyncio.Queue()
        broker._update_queue = asyncio.Queue()

        class _ScriptedWS:
            close_code = None

            def __init__(self):
                self.sent = False

            def __aiter__(self):
                return self

            async def __anext__(self):
                if not self.sent:
                    self.sent = True
                    return near_boundary
                broker._connection_generation += 1
                release.set()
                await original_sleep(0.01)
                raise StopAsyncIteration

        broker._ws = _ScriptedWS()  # type: ignore[assignment]
        await broker._listen_loop()
        items: list[tuple[str, dict | None]] = []
        while not broker._raw_ohlc_queue.empty():
            items.append(broker._raw_ohlc_queue.get_nowait())
        return items

    items = asyncio.run(runner())

    assert items == [("disconnect", None)]


def __test_listen_loop_flags_session_invalid_error_frame__():
    """A WS ERROR frame with a session-invalid code must flag re-auth.

    When a second run on the same account rotates the session out, the
    server replies to our subscribe with a ``status: "ERROR"`` frame
    carrying ``error.invalid.session.token``. The listener must set
    ``_ws_session_invalid`` (so the next ``connect()`` re-authenticates)
    and break to trigger the reconnect, instead of silently ignoring the
    frame and looping forever on dead tokens.
    """
    broker = _FakeBroker(symbol="EURUSD", timeframe="1", config=_make_config())

    async def runner():
        broker._update_queue = asyncio.Queue()
        raw_q: asyncio.Queue = asyncio.Queue()
        broker._raw_ohlc_queue = raw_q

        error_frame = json.dumps({
            "destination": "OHLCMarketData.subscribe",
            "status": "ERROR",
            "errorCode": "error.invalid.session.token",
        })

        class _DummyWS:
            close_code = None

            def __aiter__(self):
                return self

            def __init__(self):
                self._sent = False

            async def __anext__(self):
                if not self._sent:
                    self._sent = True
                    return error_frame
                # Should never be reached — the listener must break on the
                # session-invalid frame before requesting the next one.
                raise AssertionError("listener kept reading after session error")

        broker._ws = _DummyWS()  # type: ignore[assignment]
        await broker._listen_loop()
        return raw_q

    raw_q = asyncio.run(runner())
    assert broker._ws_session_invalid is True
    assert broker.take_stream_disconnect_evidence() == (
        streaming_module.StreamDisconnectEvidence(
            streaming_module.StreamDisconnectOrigin.REMOTE,
            streaming_module.StreamDisconnectReason.SESSION_INVALID,
            0,
        )
    )
    # The disconnect sentinel must still be posted so the live runner
    # reconnects (which re-authenticates via the flag).
    event_type, payload = raw_q.get_nowait()
    assert event_type == "disconnect"
    assert payload is None


def __test_listen_loop_ignores_non_session_error_frame__():
    """A non-session WS ERROR frame must not tear the loop down or re-auth.

    The socket is otherwise healthy — a rejected request for one epic must
    be logged and skipped, never flag a session re-authentication or drop
    the connection.
    """
    broker = _FakeBroker(symbol="EURUSD", timeframe="1", config=_make_config())

    async def runner():
        broker._update_queue = asyncio.Queue()
        raw_q: asyncio.Queue = asyncio.Queue()
        broker._raw_ohlc_queue = raw_q

        frames = iter([
            json.dumps({
                "destination": "marketData.subscribe",
                "status": "ERROR",
                "errorCode": "error.invalid.epic",
            }),
        ])

        class _DummyWS:
            close_code = None

            def __aiter__(self):
                return self

            async def __anext__(self):
                try:
                    return next(frames)
                except StopIteration:
                    raise StopAsyncIteration

        broker._ws = _DummyWS()  # type: ignore[assignment]
        await broker._listen_loop()
        return raw_q

    raw_q = asyncio.run(runner())
    assert broker._ws_session_invalid is False
    # Loop ended naturally (stream exhausted) → disconnect sentinel posted,
    # but the flag was never set.
    event_type, _ = raw_q.get_nowait()
    assert event_type == "disconnect"


def __test_connect_reauthenticates_after_session_invalid__(monkeypatch):
    """``connect()`` must force a fresh login when the invalid-session flag is set.

    A reconnect after a session-invalid WS rejection carries stale (but
    non-empty) tokens: without the flag check, ``connect()`` would skip
    ``create_session`` and re-subscribe with the dead tokens, looping
    forever. With the flag, it re-authenticates first and clears the flag.
    """
    broker = _FakeBroker(symbol="EURUSD", timeframe="1", config=_make_config())
    broker.store_ctx = None  # skip broker-side recovery passes
    # Stale-but-present tokens, as after a session-invalidation.
    broker.cst_token = "stale-cst"
    broker.security_token = "stale-sec"
    broker._ws_session_invalid = True

    login_calls: list[int] = []

    def fake_create_session():
        login_calls.append(1)
        broker.cst_token = "fresh-cst"
        broker.security_token = "fresh-sec"

    monkeypatch.setattr(broker, "create_session", fake_create_session)

    async def fake_to_thread(func, *args, **kwargs):
        return func(*args, **kwargs)

    monkeypatch.setattr("pynecore_capitalcom.streaming.asyncio.to_thread",
                        fake_to_thread)

    sent: list[str] = []

    async def fake_send(destination, payload=None, correlation_id="1"):
        sent.append(destination)

    monkeypatch.setattr(broker, "_send", fake_send)

    class _DummyWS:
        close_code = None

        def __aiter__(self):
            return self

        async def __anext__(self):
            await asyncio.sleep(3600)
            raise StopAsyncIteration

        async def close(self, code=None, reason=None):
            self.close_code = code

    import pynecore_capitalcom.streaming as _streaming_mod

    class _FakeWebsockets:
        @staticmethod
        async def connect(url, **kwargs):
            return _DummyWS()

    monkeypatch.setitem(
        __import__("sys").modules, "websockets", _FakeWebsockets,
    )

    async def runner():
        await broker.connect()
        try:
            assert login_calls == [1], "connect() must re-authenticate once"
            assert broker._ws_session_invalid is False, "flag must be cleared"
            assert broker.cst_token == "fresh-cst"
            assert "OHLCMarketData.subscribe" in sent
        finally:
            await broker.disconnect()

    asyncio.run(runner())


def __test_worker_liveness_reconnect_records_closed_reason_and_generation__():
    broker = _FakeBroker(
        symbol="EURUSD",
        timeframe="1",
        config=_make_config(),
    )
    broker._connection_generation = 4

    class _DummyWS:
        close_code = None

        def __init__(self):
            self.close_calls: list[tuple[int | None, str | None]] = []

        async def close(self, code=None, reason=None):
            self.close_calls.append((code, reason))
            self.close_code = code

    websocket = _DummyWS()
    broker._ws = websocket  # type: ignore[assignment]

    requested = asyncio.run(
        broker.request_stream_reconnect(
            streaming_module.StreamDisconnectReason.FRESH_STREAM_STALE
        )
    )

    assert requested is True
    assert websocket.close_calls == [(4001, "fresh-stream-stale")]
    assert broker.take_stream_disconnect_evidence() == (
        streaming_module.StreamDisconnectEvidence(
            streaming_module.StreamDisconnectOrigin.WORKER_LIVENESS,
            streaming_module.StreamDisconnectReason.FRESH_STREAM_STALE,
            4,
        )
    )


def __test_repeated_ws_close_of_an_emitted_slot_is_dropped__():
    """A second ``ohlc.event`` for a slot already emitted must not repeat the bar."""
    broker = _FakeBroker(
        symbol="EURUSD",
        timeframe="1",
        config=_make_config(),
    )
    emitted = {
        "priceType": "bid",
        "t": 1_060_000,
        "o": 1.0,
        "h": 1.1,
        "l": 0.9,
        "c": 1.05,
        "_volume": 123.0,
    }
    repeated = {**emitted, "_volume": 124.0}

    first = broker._on_ohlc_event(emitted)
    duplicate = broker._on_ohlc_event(repeated)

    assert first is not None
    assert first.timestamp == 1_060_000
    assert duplicate is None


def __test_quote_synth_opens_the_next_slot_not_the_closed_bar__():
    """Quote ticks after a close open the NEXT bar instead of rewriting it.

    Capital.com pushes ``ohlc.event`` only at bar close and keeps streaming
    quotes in between. Those quotes carry their own bucketed slot, so once a
    bar has closed they belong to the following period: stamping them with the
    closed bar's timestamp would re-execute that settled bar downstream and
    overwrite its committed OHLC.
    """
    from pynecore_capitalcom._base import _QuoteSnapshot

    broker = _FakeBroker(
        symbol="EURUSD",
        timeframe="1",
        config=_make_config(),
    )
    closed = broker._on_ohlc_event({
        "priceType": "bid",
        "t": 1_800_000,
        "o": 1.10, "h": 1.12, "l": 1.09, "c": 1.11,
        "_volume": 100.0,
    })
    assert closed is not None and closed.is_closed and closed.timestamp == 1_800_000

    # A late frame for the slot that just closed is dropped, not applied.
    assert broker._synth_from_quote(_QuoteSnapshot(
        bar_open_s=1800, cumulative_volume=7, bid=1.50, ask=1.51,
    )) is None

    # The first tick of the next slot OPENS that bar at its own price.
    opened = broker._synth_from_quote(_QuoteSnapshot(
        bar_open_s=1860, cumulative_volume=1, bid=1.20, ask=1.21,
    ))
    assert opened is not None and not opened.is_closed
    assert opened.timestamp == 1_860_000
    assert (opened.open, opened.high, opened.low, opened.close) == (1.20, 1.20, 1.20, 1.20)

    # A later tick in the same slot widens it without moving the timestamp.
    widened = broker._synth_from_quote(_QuoteSnapshot(
        bar_open_s=1860, cumulative_volume=2, bid=1.25, ask=1.26,
    ))
    assert widened is not None and widened.timestamp == 1_860_000
    assert (widened.open, widened.high, widened.low, widened.close) == (1.20, 1.25, 1.20, 1.25)


def __test_quotes_of_the_next_slot_flow_while_a_ws_close_is_missing__():
    """A missed ``ohlc.event`` of T must not stop the intra-bar updates of T+1.

    The framework settles a slot whose close the socket never delivers from the
    history or from its ticks, and holds later slots' updates until then, so
    the plugin hands every tick on: a tick of a later slot opens that slot from
    its own price, never from the levels of a closed bar.
    """
    from pynecore_capitalcom._base import _QuoteSnapshot

    broker = _FakeBroker(symbol="EURUSD", timeframe="1", config=_make_config())
    closed = broker._on_ohlc_event({
        "priceType": "bid", "t": 1_800_000,
        "o": 1.10, "h": 1.12, "l": 1.09, "c": 1.11, "_volume": 100.0,
    })
    assert closed is not None and closed.is_closed

    # Slot 1860 forms, but its WS close never arrives.
    assert broker._synth_from_quote(_QuoteSnapshot(
        bar_open_s=1860, cumulative_volume=1, bid=1.20, ask=1.21,
    )) is not None

    # The ticks of 1920 open and widen that slot from their own prices.
    opened = broker._synth_from_quote(_QuoteSnapshot(
        bar_open_s=1920, cumulative_volume=1, bid=1.30, ask=1.31,
    ))
    assert opened is not None and not opened.is_closed
    assert opened.timestamp == 1_920_000
    assert (opened.open, opened.high, opened.low, opened.close) == (1.30, 1.30, 1.30, 1.30)
    widened = broker._synth_from_quote(_QuoteSnapshot(
        bar_open_s=1920, cumulative_volume=2, bid=1.27, ask=1.28,
    ))
    assert widened is not None and widened.timestamp == 1_920_000
    assert (widened.open, widened.high, widened.low, widened.close) == (1.30, 1.30, 1.27, 1.27)
    assert widened.volume == 2.0

    # A late frame of 1860 does not reopen the older slot over 1920.
    assert broker._synth_from_quote(_QuoteSnapshot(
        bar_open_s=1860, cumulative_volume=2, bid=1.90, ask=1.91,
    )) is None
    after_late = broker._synth_from_quote(_QuoteSnapshot(
        bar_open_s=1920, cumulative_volume=3, bid=1.29, ask=1.30,
    ))
    assert after_late is not None
    assert (after_late.open, after_late.high, after_late.low, after_late.close) == (
        1.30, 1.30, 1.27, 1.29)


def __test_late_ws_close_keeps_the_next_slots_forming_bar__():
    """A late close of T moves the cursor only; T+1's forming bar stays intact."""
    from pynecore_capitalcom._base import _QuoteSnapshot

    broker = _FakeBroker(symbol="EURUSD", timeframe="1", config=_make_config())
    assert broker._on_ohlc_event({
        "priceType": "bid", "t": 1_800_000,
        "o": 1.10, "h": 1.12, "l": 1.09, "c": 1.11, "_volume": 100.0,
    }) is not None
    assert broker._synth_from_quote(_QuoteSnapshot(
        bar_open_s=1920, cumulative_volume=1, bid=1.30, ask=1.31,
    )) is not None
    assert broker._synth_from_quote(_QuoteSnapshot(
        bar_open_s=1920, cumulative_volume=2, bid=1.35, ask=1.36,
    )) is not None

    late_close = broker._on_ohlc_event({
        "priceType": "bid", "t": 1_860_000,
        "o": 1.20, "h": 1.25, "l": 1.18, "c": 1.24, "_volume": 5.0,
    })
    assert late_close is not None and late_close.is_closed
    assert late_close.timestamp == 1_860_000
    assert broker._last_bar_timestamp == 1860

    # The next tick of 1920 extends the bar 1920 already formed, not the late
    # close of 1860.
    extended = broker._synth_from_quote(_QuoteSnapshot(
        bar_open_s=1920, cumulative_volume=3, bid=1.28, ask=1.29,
    ))
    assert extended is not None and not extended.is_closed
    assert extended.timestamp == 1_920_000
    assert (extended.open, extended.high, extended.low, extended.close) == (
        1.30, 1.35, 1.28, 1.28)

    # Late ticks of the now-closed 1860 stay dropped; its close is not repeated.
    assert broker._synth_from_quote(_QuoteSnapshot(
        bar_open_s=1860, cumulative_volume=6, bid=1.50, ask=1.51,
    )) is None
    assert broker._on_ohlc_event({
        "priceType": "bid", "t": 1_860_000,
        "o": 1.20, "h": 1.25, "l": 1.18, "c": 1.24, "_volume": 5.0,
    }) is None

    # The close of 1920 itself replaces its forming bar as usual.
    closed_1920 = broker._on_ohlc_event({
        "priceType": "bid", "t": 1_920_000,
        "o": 1.30, "h": 1.35, "l": 1.28, "c": 1.29, "_volume": 4.0,
    })
    assert closed_1920 is not None and broker._last_bar_ohlcv is closed_1920


def __test_reopen_drops_stale_previous_session_ws_bar__(monkeypatch):
    """Capital.com can replay the previous session's close on reopen."""
    broker = _FakeBroker(
        symbol="EURUSD",
        timeframe="1",
        config=_make_config(),
    )
    broker._update_queue = asyncio.Queue()
    broker._raw_ohlc_queue = asyncio.Queue()

    stale_timestamp = 1_000
    now = stale_timestamp + 48 * 60 * 60
    monkeypatch.setattr(
        "pynecore_capitalcom.streaming.epoch_time",
        lambda: float(now),
    )

    class _ReplayWS:
        close_code = None

        def __init__(self):
            self._frames = iter(
                [
                    json.dumps(
                        {
                            "destination": "ohlc.event",
                            "payload": {
                                "priceType": "bid",
                                "t": stale_timestamp * 1000,
                                "o": 1.0,
                                "h": 1.1,
                                "l": 0.9,
                                "c": 1.05,
                            },
                        }
                    )
                ]
            )

        def __aiter__(self):
            return self

        async def __anext__(self):
            try:
                return next(self._frames)
            except StopIteration as error:
                raise StopAsyncIteration from error

    broker._ws = _ReplayWS()

    asyncio.run(broker._listen_loop())

    assert broker._raw_ohlc_queue.get_nowait() == ("disconnect", None)


def __test_resolve_bracket_leg_disposition_force_rejected_marker_overrides_native_trail_match__(tmp_path):
    """The force-rejected marker must override the native-trailing
    branch too: existing native-trail SL → pending-trail transition
    with the broker still showing trailingStop=True+matching distance
    would normally resolve as ``attached``. The marker forces
    ``rejected`` so the engine retries.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={})
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.upsert_order(
        'coid-sl-trail', symbol='EURUSD', side='sell', qty=1.0,
        state='disposition_unknown',
        pine_entry_id='Long', from_entry='Long',
        sl_level=None, trailing_distance=0.00800, trailing_stop=True,
        extras={
            'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
            'parent_coid': 'coid-entry',
            'force_disposition_rejected': True,
        },
    )
    sl_row = ctx.get_order('coid-sl-trail')
    assert sl_row is not None

    # Broker still has trailingStop=True with matching distance —
    # without the marker the resolver would say 'attached'.
    positions_by_deal = {'deal-L': {
        'position': {'trailingStop': True, 'stopDistance': 0.00800},
        'market': {'epic': 'EURUSD'},
    }}
    bracket_resolutions: dict[str, bool] = {}
    broker._resolve_bracket_leg_disposition(
        sl_row, 'sl', positions_by_deal,
        bracket_resolutions=bracket_resolutions,
    )
    assert bracket_resolutions.get('coid-entry') is False
    rejected_row = ctx.get_order('coid-sl-trail')
    assert rejected_row is not None
    assert rejected_row.state == 'rejected'
    store.close()


def __test_reconcile_clears_stale_close_event_yielded_breadcrumb__(tmp_path):
    """The ``close_event_yielded_at`` breadcrumb is a one-poll race
    signal: ``_process_activity`` stamps it when a close fill yielded
    while ``/positions`` had not yet reflected the close. The breadcrumb
    must NOT survive a subsequent poll where the deal is observed STILL
    PRESENT.

    Failure mode if the breadcrumb is left in place:
      * Activity 1 (partial USER close): yields the partial fill,
        stamps the breadcrumb (the deal is still present at the
        residual size).
      * Many polls pass — the deal is visible at the residual size,
        the breadcrumb is intentionally not consumed by the
        ``pos is None and work is None`` race-resolution branch.
      * Eventually the residual is closed by a manual action whose
        activity rolls out of Capital.com's ~60s ``/history/activity``
        window before our next poll — so the close fill is never
        emitted.
      * Reconcile finds ``pos is None and work is None`` AND a
        ``close_event_yielded_at`` extras key still set →  the
        race-resolution branch fires and stamps ``natural_close_at``,
        suppressing the missing-pending grace tracker. The strategy
        is silently desynced (its ``BrokerPosition`` retains the
        residual; the broker is flat).

    Fix contract enforced by this test: any reconcile pass that observes
    the deal still present clears the stale breadcrumb. A subsequent
    disappearance then routes through the normal missing-pending grace
    window (``UnexpectedCancelError`` after the grace expires), letting
    the strategy re-sync rather than silently truncating.
    """
    broker, store, ctx = _make_broker(tmp_path)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx, qty=1.0)
    entry_row = ctx.get_order(e_coid)
    assert entry_row is not None
    base_extras = dict(entry_row.extras or {})
    base_extras['entry_filled_at'] = 1700000000.0
    # Pretend a prior poll's _process_activity stamped the breadcrumb
    # because /positions still showed the deal when the activity yielded
    # a CLOSE fill (could be a genuine partial close OR a race that has
    # since NOT resolved as a full close). The breadcrumb's poll-id
    # reflects the cycle that wrote it; this test exercises the
    # subsequent-poll branch where the deal is still observed alive
    # against a FRESH snapshot — so the clear must run.
    base_extras['close_event_yielded_at'] = 1700000005.0
    base_extras['close_event_yielded_at_poll_id'] = 1
    ctx.upsert_order(e_coid, filled_qty=1.0, extras=base_extras)

    # Reconcile pass 1: a LATER poll cycle observes the deal still
    # present in /positions at the residual size — the breadcrumb's
    # poll-id is stale so the same-poll guard does not fire and the
    # clear must execute.
    broker._current_poll_id = 2
    positions_by_deal = {
        'deal-L': {'position': {'dealId': 'deal-L', 'size': 0.6,
                                'level': 1.17500,
                                'direction': 'BUY'}},
    }

    async def run_reconcile(pos, work):
        out = []
        async for ev in broker._reconcile_snapshot(pos, work):
            out.append(ev)
        return out

    asyncio.run(run_reconcile(positions_by_deal, {}))

    refreshed_entry = ctx.get_order(e_coid)
    assert refreshed_entry is not None
    assert (refreshed_entry.extras or {}).get('close_event_yielded_at') is None, (
        f"reconcile must clear close_event_yielded_at when the deal is "
        f"still present — leaving it in place causes a later silent "
        f"teardown if the residual disappears without a priced "
        f"activity. Got extras={refreshed_entry.extras!r}"
    )
    # The bracket rows must remain untouched (no teardown stamp, no
    # missing-pending stamp — the deal is alive).
    for coid in (e_coid, tp_coid, sl_coid):
        row = ctx.get_order(coid)
        assert row is not None
        assert (row.extras or {}).get('natural_close_at') is None, (
            f"row {coid!r} must not be torn down — the deal is alive"
        )
        assert (row.extras or {}).get('missing_pending_since') is None, (
            f"row {coid!r} must not carry missing_pending_since — "
            f"the deal is present in this reconcile pass"
        )

    # Reconcile pass 2: simulate the residual disappearing later
    # (e.g. manual close whose activity rolled out of the 60s window).
    # The previously-cleared breadcrumb means reconcile MUST go through
    # the missing-pending grace tracker rather than silently tearing
    # down — the missing_pending_since stamp lets _missing_pending_tracker
    # eventually raise UnexpectedCancelError so the strategy can re-sync.
    asyncio.run(run_reconcile({}, {}))

    final_entry = ctx.get_order(e_coid)
    assert final_entry is not None
    assert (final_entry.extras or {}).get('natural_close_at') is None, (
        f"after the breadcrumb is cleared, a later disappearance must "
        f"NOT stamp natural_close_at via the race-resolution shortcut. "
        f"Got extras={final_entry.extras!r}"
    )
    assert (final_entry.extras or {}).get('missing_pending_since') is not None, (
        f"after the breadcrumb is cleared, a later disappearance must "
        f"route through the missing-pending grace tracker (stamp "
        f"missing_pending_since); otherwise the strategy gets no "
        f"recovery signal. Got extras={final_entry.extras!r}"
    )
    store.close()


def __test_deferred_breadcrumb_teardown_retires_the_journal_exposure__(tmp_path):
    """The deferred (breadcrumb) teardown must retire exposure like the eager one.

    ``_process_activity`` defers a full-close teardown when the same
    poll's ``/positions`` snapshot still carries the deal (stale), leaving
    a ``close_event_yielded_at`` breadcrumb. The next reconcile pass sees
    the deal gone and promotes to teardown — but stamping
    ``natural_close_at`` alone leaves the entry row's ``filled_qty``
    counting as run-owned exposure forever: the row is deliberately never
    physically closed, so the cycle-end reconciliation reads a false
    "journal owns 0.01, venue holds 0" mismatch and stops the lane
    (measured 2026-08-16: a ``strategy.close`` fill 78 seconds before the
    cycle-end stop landed exactly here).
    """
    broker, store, ctx = _make_broker(tmp_path)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx, qty=1.0)
    entry_row = ctx.get_order(e_coid)
    assert entry_row is not None
    base_extras = dict(entry_row.extras or {})
    base_extras['entry_filled_at'] = 1700000000.0
    base_extras['close_event_yielded_at'] = 1700000005.0
    base_extras['close_event_yielded_at_poll_id'] = 1
    ctx.upsert_order(e_coid, filled_qty=1.0, extras=base_extras)

    # A later poll: the deal has vanished from both /positions and
    # /workingorders — the deferred teardown branch must fire.
    broker._current_poll_id = 2

    async def run_reconcile(pos, work):
        out = []
        async for ev in broker._reconcile_snapshot(pos, work):
            out.append(ev)
        return out

    asyncio.run(run_reconcile({}, {}))

    refreshed = ctx.get_order(e_coid)
    assert refreshed is not None
    assert (refreshed.extras or {}).get('natural_close_at') is not None, (
        "the deferred teardown must stamp natural_close_at"
    )
    assert refreshed.filled_qty == 0.0, (
        f"the deferred teardown must retire the journal exposure — a "
        f"stamped-but-unretired row keeps counting as run-owned exposure "
        f"and fails the cycle-end reconciliation against a flat venue. "
        f"Got filled_qty={refreshed.filled_qty!r}"
    )
    store.close()


def __test_close_event_yielded_breadcrumb_survives_same_poll_reconcile__(tmp_path):
    """The breadcrumb-clear in :meth:`_reconcile_snapshot` must NOT fire
    against the same-poll snapshot that caused :meth:`_process_activity`
    to defer in the first place.

    Race window covered:
      * Poll N opens, snapshots ``/positions`` (deal still alive).
      * Between that GET and the later ``/history/activity`` GET, the
        deal closes on the broker side.
      * ``_process_activity`` reads the close fill, looks up the
        same-poll positions snapshot, sees ``size > 0``, and *defers*
        the natural-close teardown by stamping
        ``close_event_yielded_at`` (and the new
        ``close_event_yielded_at_poll_id``).
      * ``_reconcile_snapshot`` runs immediately after, against the
        SAME stale snapshot. It must NOT clear the breadcrumb here —
        the next poll's fresh snapshot will rightfully observe the
        deal as gone, and the breadcrumb is what tells reconcile to
        promote the natural close instead of routing it through the
        ``missing_pending_since`` grace tracker (which would raise a
        false :class:`UnexpectedCancelError`).
      * A later poll observing the deal still alive against a FRESH
        snapshot is the legitimate clear case — covered by the
        adjacent ``__test_reconcile_clears_stale_close_event_yielded_breadcrumb__``.
    """
    broker, store, ctx = _make_broker(tmp_path)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx, qty=1.0)
    entry_row = ctx.get_order(e_coid)
    assert entry_row is not None
    base_extras = dict(entry_row.extras or {})
    base_extras['entry_filled_at'] = 1700000000.0
    # Stamp written *during this same cycle* — emulates _process_activity
    # writing the breadcrumb against the snapshot that _reconcile_snapshot
    # is about to consume.
    broker._current_poll_id = 7
    base_extras['close_event_yielded_at'] = 1700000005.0
    base_extras['close_event_yielded_at_poll_id'] = 7
    ctx.upsert_order(e_coid, filled_qty=1.0, extras=base_extras)

    positions_by_deal = {
        'deal-L': {'position': {'dealId': 'deal-L', 'size': 0.6,
                                'level': 1.17500,
                                'direction': 'BUY'}},
    }

    async def run_reconcile(pos, work):
        out = []
        async for ev in broker._reconcile_snapshot(pos, work):
            out.append(ev)
        return out

    asyncio.run(run_reconcile(positions_by_deal, {}))

    same_poll_entry = ctx.get_order(e_coid)
    assert same_poll_entry is not None
    same_poll_extras = same_poll_entry.extras or {}
    assert same_poll_extras.get('close_event_yielded_at') == 1700000005.0, (
        f"breadcrumb must SURVIVE the same-poll reconcile pass — clearing "
        f"it here would route a next-poll deal disappearance through the "
        f"missing_pending grace tracker and raise a false "
        f"UnexpectedCancelError instead of the natural-close teardown. "
        f"Got extras={same_poll_extras!r}"
    )
    assert same_poll_extras.get('close_event_yielded_at_poll_id') == 7, (
        f"breadcrumb poll-id must SURVIVE the same-poll reconcile pass. "
        f"Got extras={same_poll_extras!r}"
    )

    # Next poll: a FRESH snapshot still shows the deal alive (genuine
    # partial close, not a race resolving as full). Bumping the poll
    # counter satisfies the gate — clear must now run, restoring the
    # original race-resolution semantics.
    broker._current_poll_id = 8
    asyncio.run(run_reconcile(positions_by_deal, {}))

    next_poll_entry = ctx.get_order(e_coid)
    assert next_poll_entry is not None
    next_poll_extras = next_poll_entry.extras or {}
    assert next_poll_extras.get('close_event_yielded_at') is None, (
        f"breadcrumb must clear once a fresh snapshot in a LATER poll "
        f"observes the deal still alive — leaving it would mask a "
        f"manual-close residual disappearance whose activity rolls out "
        f"of the 60s history window. Got extras={next_poll_extras!r}"
    )
    assert next_poll_extras.get('close_event_yielded_at_poll_id') is None, (
        f"breadcrumb poll-id must clear together with the timestamp. "
        f"Got extras={next_poll_extras!r}"
    )
    store.close()


def __test_execute_exit_retry_after_rejected_legs_reopens_rows__(tmp_path):
    """A bracket leg row that was flipped to ``rejected`` and physically
    closed (``closed_ts_ms`` set by :meth:`_record_bracket_resolution`'s
    not-attached branch) must NOT stay invisible after the engine
    re-dispatches the same :class:`ExitIntent` and ``execute_exit`` is
    invoked with an envelope that resolves to the same client-order-id.

    Failure mode if the row is not reopened:
      * ``DispatchEnvelope.client_order_id`` is a deterministic
        function of ``(run_tag, pine_id, bar_ts_ms, kind, retry_seq)``,
        so a same-bar retry computes IDENTICAL ``tp_coid`` /
        ``sl_coid`` values.
      * The retry's ``upsert_order`` lands on the existing row but
        does NOT touch ``closed_ts_ms`` — the SQL UPSERT only writes
        the columns it was passed.
      * ``iter_live_orders`` filters out closed rows, so the
        reattached protective leg is invisible to reconcile, the
        bracket-deal-id ref lookup, and the fill-price fallback chain.
        The strategy thinks it has SL/TP attached, the broker store
        cannot see it, and the next reconcile silently treats the leg
        as missing.

    Fix contract enforced here: ``execute_exit`` checks the existing
    row before the upsert and reopens it (clearing ``closed_ts_ms``)
    when a prior cycle closed the same COID. Mirrors the fix already
    present in :meth:`modify_exit`.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'attach-retry'},
        ('confirms/attach-retry', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L',
                     extras={'kind': 'position'})
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='TP_SL', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.2, sl_price=1.05,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )

    # First dispatch — leg rows are seeded against the envelope's
    # deterministic COIDs.
    legs_first = asyncio.run(broker.execute_exit(env))
    assert len(legs_first) == 2
    tp_coid = legs_first[0].client_order_id
    sl_coid = legs_first[1].client_order_id

    # Simulate _record_bracket_resolution's not-attached branch: row
    # state flipped to 'rejected', physical close stamps closed_ts_ms.
    for coid in (tp_coid, sl_coid):
        ctx.set_order_state(coid, 'rejected')
        ctx.close_order(coid)
        closed = ctx.get_order(coid)
        assert closed is not None
        assert closed.closed_ts_ms is not None, (
            "test setup: leg row must be physically closed "
            "before the retry"
        )

    # Engine re-dispatches the same ExitIntent on the next sync. With
    # an unchanged bar, the envelope's COIDs collapse onto the same
    # tp_coid / sl_coid as the first dispatch — that's the path the
    # exchange-side dedup relies on. Retry must reopen those rows.
    legs_retry = asyncio.run(broker.execute_exit(env))
    assert len(legs_retry) == 2
    assert legs_retry[0].client_order_id == tp_coid, (
        "deterministic COID assumption broken — retry produced a "
        "different tp_coid; the test no longer exercises the "
        "row-collision path it intends to."
    )
    assert legs_retry[1].client_order_id == sl_coid, (
        "deterministic COID assumption broken — retry produced a "
        "different sl_coid; the test no longer exercises the "
        "row-collision path it intends to."
    )

    for coid in (tp_coid, sl_coid):
        row = ctx.get_order(coid)
        assert row is not None
        assert row.closed_ts_ms is None, (
            f"row {coid!r} must have been reopened on retry — leaving "
            f"closed_ts_ms set hides the live protective leg from "
            f"iter_live_orders, reconcile, and fill-price fallback. "
            f"Got closed_ts_ms={row.closed_ts_ms!r}, state={row.state!r}"
        )
        assert row.state == 'confirmed', (
            f"row {coid!r} must be re-confirmed after the retry's "
            f"successful PUT + confirm — got state={row.state!r}"
        )

    # The retry's leg rows must be visible to iter_live_orders again.
    live_coids = {r.client_order_id for r in ctx.iter_live_orders()}
    assert tp_coid in live_coids, (
        f"reopened tp_coid must show up in iter_live_orders — "
        f"got {live_coids!r}"
    )
    assert sl_coid in live_coids, (
        f"reopened sl_coid must show up in iter_live_orders — "
        f"got {live_coids!r}"
    )
    store.close()


def __test_modify_exit_reopens_closed_leg_row_on_amend__(tmp_path):
    """A previously rolled-back leg row (``state='rejected'``,
    ``closed_ts_ms`` stamped by :meth:`_rollback_bracket_legs`) must
    NOT make modify_exit's "leg already exists" branch run on it —
    the broker just attached a fresh leg, but plain ``upsert_order``
    in the UPDATE path cannot clear ``closed_ts_ms``, so
    ``iter_live_orders`` would keep skipping the row and the live
    protective leg would be invisible to recovery / fill fallback.
    The plugin must detect closed rows, reopen them via
    :meth:`RunContext.reopen_order`, and re-persist the leg fields.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-reopen'},
        ('confirms/modify-reopen', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid = env.client_order_id('t')
    sl_coid = env.client_order_id('s')
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    # Seed the SL leg as live so the TP path can be tested cleanly.
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    # Seed the TP leg as ROLLED-BACK from a previous synchronous
    # bracket-attach reject — state='rejected', closed_ts_ms stamped.
    ctx.upsert_order(
        tp_coid, symbol='EURUSD', side='sell', qty=1.0,
        state='rejected', pine_entry_id='Long', from_entry='Long',
        tp_level=1.17900,
        extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    ctx.close_order(tp_coid)
    pre = ctx.get_order(tp_coid)
    assert pre is not None and pre.closed_ts_ms is not None, (
        "precondition: TP leg must be CLOSED before the amend"
    )

    # Amend that adds the TP leg (broker just re-attached it).
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.17400, tp_price=1.18250,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(env, new_env))

    tp_row = ctx.get_order(tp_coid)
    assert tp_row is not None
    assert tp_row.closed_ts_ms is None, (
        f"TP leg row must be REOPENED after the amend (closed_ts_ms "
        f"cleared); got closed_ts_ms={tp_row.closed_ts_ms!r}. Without "
        f"the reopen, iter_live_orders skips the row and recovery is "
        f"blind to a leg the broker is actively enforcing."
    )
    assert tp_row.state == 'confirmed', (
        f"reopened TP leg must be re-persisted as 'confirmed' (the "
        f"PUT + confirm have already succeeded); got state={tp_row.state!r}"
    )
    assert tp_row.tp_level == pytest.approx(1.18250)
    # Leg must be visible to live-iteration after reopen.
    assert any(r.client_order_id == tp_coid
               for r in ctx.iter_live_orders()), (
        "reopened TP leg must appear in iter_live_orders('EURUSD'); "
        "otherwise reconcile / fill-fallback can't see it"
    )
    store.close()


def __test_modify_exit_pending_trail_sl_leg_carries_pending_state__(tmp_path):
    """Pine ``trail_price`` + ``trail_offset`` on an amend that adds a
    new SL leg must persist the row in pending-trail state — the PUT
    body intentionally omits ``trailingStop`` because the activation
    monitor issues its own PUT once the threshold is crossed. Without
    ``trail_state='pending'`` + ``trail_activation_price`` extras the
    monitor would skip the row and the protective trailing stop would
    never attach, even though the broker side already exists.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-pending'},
        ('confirms/modify-pending', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18250,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid = env.client_order_id('t')
    sl_coid = env.client_order_id('s')
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )

    # Amend: add TP + pending-trail SL (trail_price + trail_offset, no fixed sl).
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18250,
            trail_offset=0.00500, trail_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(env, new_env))

    # The PUT body must NOT enable native trailing — that is the
    # activation monitor's job once the threshold is crossed.
    put_calls = [c for c in broker._calls
                 if c[0] == 'positions/deal-L' and c[1] == 'put']
    assert len(put_calls) == 1, (
        f"expected exactly one PUT for the amend, got {len(put_calls)}"
    )
    put_body = put_calls[0][2] or {}
    assert put_body.get('profitLevel') == pytest.approx(1.18250)
    assert 'trailingStop' not in put_body, (
        f"pending-trail amend must defer trailingStop until activation; "
        f"PUT body leaked trailingStop={put_body.get('trailingStop')!r}"
    )
    assert 'stopDistance' not in put_body, (
        f"pending-trail amend must not pre-arm stopDistance; "
        f"PUT body has stopDistance={put_body.get('stopDistance')!r}"
    )

    sl_row = ctx.get_order(sl_coid)
    assert sl_row is not None, (
        "pending-trail amend must persist the SL leg row even though the "
        "PUT body did not include the trailing fields"
    )
    assert sl_row.state == 'confirmed'
    assert sl_row.trailing_distance == pytest.approx(0.00500)
    assert sl_row.trailing_stop is False, (
        f"pending trail must NOT mark trailing_stop=True locally — the "
        f"broker is not yet trailing; got trailing_stop={sl_row.trailing_stop!r}"
    )
    extras = sl_row.extras or {}
    assert extras.get('trail_state') == 'pending', (
        f"_trailing_activation_monitor reads trail_state to decide whether "
        f"the row needs activation; got trail_state={extras.get('trail_state')!r}"
    )
    assert extras.get('trail_activation_price') == pytest.approx(1.18000), (
        f"trail_activation_price must mirror the Pine trail_price so the "
        f"monitor knows when to flip to native trailing; "
        f"got trail_activation_price={extras.get('trail_activation_price')!r}"
    )
    assert extras.get('trail_offset') == pytest.approx(0.00500), (
        f"trail_offset must be stashed in extras so the monitor can build "
        f"the activation PUT body; got trail_offset={extras.get('trail_offset')!r}"
    )
    assert extras.get('parent_deal_id') == 'deal-L'
    assert extras.get('leg_kind') == 'sl'

    # End-to-end: monitor must pick up the row when mid crosses the threshold.
    broker._calls.clear()
    broker._responses[('positions/deal-L', 'put')] = {'dealReference': 'activate'}
    positions = {'deal-L': {
        'market': {'epic': 'EURUSD', 'bid': 1.18002, 'offer': 1.18004},
        'position': {'trailingStop': False},
    }}
    asyncio.run(broker._trailing_activation_monitor(positions))
    activated = ctx.get_order(sl_coid)
    assert activated is not None
    assert (activated.extras or {}).get('trail_state') == 'activating', (
        "after the threshold is crossed the monitor must transition the "
        "row to 'activating' and issue the broker PUT — pending-trail "
        "regression would leave it stuck in 'pending'"
    )
    monitor_puts = [c for c in broker._calls
                    if c[0] == 'positions/deal-L' and c[1] == 'put']
    assert len(monitor_puts) == 1
    # PUT is full replacement: the bot's own take-profit rides along, taken
    # from its TP leg (the snapshot above carries no ``limitLevel``).
    assert monitor_puts[0][2] == {
        'trailingStop': True, 'stopDistance': pytest.approx(0.00500),
        'profitLevel': pytest.approx(1.18250),
    }
    store.close()


def __test_modify_exit_pending_trail_only_persists_without_put__(tmp_path):
    """Amending a position with ONLY pending trailing (no fixed SL, no
    TP) yields an empty PUT body; ``modify_exit`` must still INSERT the
    SL leg row in pending-trail state. Otherwise the activation monitor
    has nothing to find and the protective trailing stop never attaches.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
    })
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid = env.client_order_id('s')
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )

    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0,
            trail_offset=0.00500, trail_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(env, new_env))

    # No PUT issued — the activation monitor will issue its own PUT later.
    put_calls = [c for c in broker._calls
                 if c[0] == 'positions/deal-L' and c[1] == 'put']
    assert not put_calls, (
        f"pending-trail-only amend must NOT issue a PUT (body empty); "
        f"saw {put_calls!r}"
    )

    # But the SL leg row MUST be persisted, otherwise the monitor can't see it.
    sl_row = ctx.get_order(sl_coid)
    assert sl_row is not None, (
        "pending-trail-only amend must INSERT the SL leg row even though "
        "the PUT body was empty — early-returning before persistence "
        "would leave the position unprotected"
    )
    extras = sl_row.extras or {}
    assert extras.get('trail_state') == 'pending'
    assert extras.get('trail_activation_price') == pytest.approx(1.18000)
    assert sl_row.trailing_stop is False
    store.close()


def __test_modify_exit_existing_sl_amend_to_pending_trail_writes_extras__(tmp_path):
    """Amending an EXISTING fixed SL leg to Pine ``trail_price`` +
    ``trail_offset`` must write ``trail_state='pending'`` /
    ``trail_activation_price`` / ``trail_offset`` extras and clear
    ``trailing_stop`` on the row. Without these,
    :meth:`_trailing_activation_monitor` skips the row (its only gate
    is ``extras['trail_state'] in ('pending', 'activating')``) and the
    protective trailing stop never attaches — the PUT body intentionally
    omits the trailing fields, so the broker has nothing either.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-pending-existing'},
        ('confirms/modify-pending-existing', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.17400, tp_price=1.18250,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid = env.client_order_id('s')
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    # Seed: existing FIXED SL leg (no trail_state).
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400, trailing_distance=None, trailing_stop=False,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )

    # Amend: keep TP, switch SL from fixed to pending-trail.
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18250,
            trail_offset=0.00500, trail_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(env, new_env))

    # PUT body must NOT pre-arm native trailing (no ``stopDistance``,
    # no ``trailingStop=True``) — activation is deferred to the monitor.
    # But it MUST explicitly clear the prior fixed SL: Capital.com keeps
    # any field absent from the body unchanged, so without
    # ``stopLevel=None`` the old fixed stop would stay live on the
    # broker side while we mark the row pending — the position could
    # close at the OLD level before Pine's activation price is reached.
    put_calls = [c for c in broker._calls
                 if c[0] == 'positions/deal-L' and c[1] == 'put']
    assert len(put_calls) == 1
    put_body = put_calls[0][2] or {}
    assert 'stopDistance' not in put_body
    assert put_body.get('trailingStop') is False, (
        f"fixed→pending-trail amend must clear any prior trailing flag "
        f"with trailingStop=False; got body={put_body!r}"
    )
    assert 'stopLevel' in put_body and put_body['stopLevel'] is None, (
        f"fixed→pending-trail amend must clear the prior fixed stopLevel "
        f"so the broker drops it; without this clear the old SL stays "
        f"live and the position can close before Pine's activation "
        f"price; got body={put_body!r}"
    )

    sl_row = ctx.get_order(sl_coid)
    assert sl_row is not None
    assert sl_row.trailing_distance == pytest.approx(0.00500)
    assert sl_row.trailing_stop is False, (
        f"pending-trail must not flag trailing_stop locally — broker is "
        f"not yet trailing; got trailing_stop={sl_row.trailing_stop!r}"
    )
    extras = sl_row.extras or {}
    assert extras.get('trail_state') == 'pending', (
        f"existing-row UPDATE path must write trail_state='pending' so "
        f"_trailing_activation_monitor picks the row up; got "
        f"trail_state={extras.get('trail_state')!r}"
    )
    assert extras.get('trail_activation_price') == pytest.approx(1.18000)
    assert extras.get('trail_offset') == pytest.approx(0.00500)

    # End-to-end: monitor activates when mid crosses the threshold.
    broker._calls.clear()
    broker._responses[('positions/deal-L', 'put')] = {'dealReference': 'activate'}
    positions = {'deal-L': {
        'market': {'epic': 'EURUSD', 'bid': 1.18002, 'offer': 1.18004},
        'position': {'trailingStop': False},
    }}
    asyncio.run(broker._trailing_activation_monitor(positions))
    activated = ctx.get_order(sl_coid)
    assert activated is not None
    assert (activated.extras or {}).get('trail_state') == 'activating'
    store.close()


def __test_modify_exit_existing_pending_to_fixed_clears_stale_extras__(tmp_path):
    """Amending an EXISTING pending-trail SL back to a fixed stop must
    drop ``trail_state`` / ``trail_activation_price`` from extras.
    Otherwise :meth:`_trailing_activation_monitor` would still see the
    row as pending and race a future PUT against the fixed stop the
    user just amended in.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-pending-clear'},
        ('confirms/modify-pending-clear', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0,
            trail_offset=0.00500, trail_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid = env.client_order_id('s')
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    # Seed: existing pending-trail SL leg (extras carry pending state).
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        sl_level=None, trailing_distance=0.00500, trailing_stop=False,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry',
                'trail_state': 'pending',
                'trail_activation_price': 1.18000,
                'trail_offset': 0.00500},
    )

    # Amend: revert to a plain fixed SL.
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(env, new_env))

    sl_row = ctx.get_order(sl_coid)
    assert sl_row is not None
    assert sl_row.sl_level == pytest.approx(1.17400)
    assert sl_row.trailing_distance is None
    assert sl_row.trailing_stop is False
    extras = sl_row.extras or {}
    assert 'trail_state' not in extras, (
        f"transitioning out of pending must drop trail_state; got "
        f"trail_state={extras.get('trail_state')!r}"
    )
    assert 'trail_activation_price' not in extras, (
        f"transitioning out of pending must drop trail_activation_price; "
        f"got trail_activation_price={extras.get('trail_activation_price')!r}"
    )

    # Monitor must NOT find this row as pending anymore.
    positions = {'deal-L': {
        'market': {'epic': 'EURUSD', 'bid': 1.18002, 'offer': 1.18004},
        'position': {'trailingStop': False},
    }}
    broker._calls.clear()
    asyncio.run(broker._trailing_activation_monitor(positions))
    monitor_puts = [c for c in broker._calls
                    if c[0] == 'positions/deal-L' and c[1] == 'put']
    assert not monitor_puts, (
        f"after pending→fixed amend the monitor must NOT issue an "
        f"activation PUT (the pending state has been cleared); "
        f"saw {monitor_puts!r}"
    )
    store.close()


def __test_execute_exit_pending_trail_put_timeout_does_not_park_sl_leg__(tmp_path):
    """A timeout on the bracket PUT must NOT flip a pending-trail SL leg
    to ``disposition_unknown``. The pending-trail leg was deliberately
    excluded from the PUT body (the activation monitor sends it later)
    so the broker has no trail to confirm; routing the row through
    :meth:`_resolve_bracket_leg_disposition` would observe
    ``trailingStop`` absent on the parent and wrongly mark the row
    rejected — closing it and leaving the position with no protective
    trailing stop on top of the original ambiguity.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/deal-L', 'put'):
            httpx.TimeoutException("read timeout"),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18250,
            trail_offset=0.00500, trail_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid = env.client_order_id('t')
    sl_coid = env.client_order_id('s')

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.execute_exit(env))

    tp_row = ctx.get_order(tp_coid)
    assert tp_row is not None
    assert tp_row.state == 'disposition_unknown', (
        "TP leg WAS in the PUT body — the timeout leaves it ambiguous, "
        "so flipping to disposition_unknown is correct"
    )
    sl_row = ctx.get_order(sl_coid)
    assert sl_row is not None and sl_row.closed_ts_ms is None
    assert sl_row.state == 'confirmed', (
        f"pending-trail SL leg was NOT in the PUT body — the broker "
        f"never saw it, so its disposition is unambiguous: it is "
        f"purely local. The post-PUT block that normally promotes it "
        f"from the pre-PUT 'submitted' to 'confirmed' is skipped on "
        f"the timeout path, so we must promote it explicitly before "
        f"raising — otherwise (a) recovery treats the row as an "
        f"in-flight broker submission on restart, and (b) the "
        f"activation monitor's lifecycle race against a row stuck in "
        f"'submitted'. Got state={sl_row.state!r}."
    )
    extras = sl_row.extras or {}
    assert extras.get('trail_state') == 'pending', (
        f"pending-trail SL must remain in 'pending' so the activation "
        f"monitor can still pick it up later; got "
        f"trail_state={extras.get('trail_state')!r}"
    )
    store.close()


def __test_execute_exit_pending_trail_confirm_timeout_promotes_sl_to_confirmed__(tmp_path):
    """Same defensive promote on the *confirm* timeout path: the PUT
    landed (we got a dealReference) but reading ``confirms/{ref}`` timed
    out. TP is ambiguous and gets ``disposition_unknown``; pending-trail
    SL was never in the PUT, so it remains purely local and must be
    promoted to ``confirmed`` rather than being left at the pre-PUT
    ``submitted`` placeholder.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'amb-confirm'},
        ('error', 'confirms/amb-confirm', 'get'):
            httpx.TimeoutException("read timeout"),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18250,
            trail_offset=0.00500, trail_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid = env.client_order_id('t')
    sl_coid = env.client_order_id('s')

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.execute_exit(env))

    tp_row = ctx.get_order(tp_coid)
    assert tp_row is not None
    assert tp_row.state == 'disposition_unknown'
    sl_row = ctx.get_order(sl_coid)
    assert sl_row is not None and sl_row.closed_ts_ms is None
    assert sl_row.state == 'confirmed', (
        f"confirm-timeout path must promote pending-trail SL from "
        f"'submitted' to 'confirmed' before raising; got "
        f"state={sl_row.state!r}"
    )
    assert (sl_row.extras or {}).get('trail_state') == 'pending'
    store.close()


def __test_modify_exit_native_trail_to_pending_clears_trailing_flag__(tmp_path):
    """Amending an EXISTING native (immediate) trailing SL to a Pine
    pending-trail must clear the broker-side ``trailingStop`` flag.
    Capital.com keeps any field absent from the PUT body unchanged, so
    the prior ``trailingStop=True`` would stay live while BrokerStore
    is rewritten as ``trail_state='pending'`` — the position would
    keep trailing immediately even though Pine semantics say it must
    not move until activation.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'native-to-pending'},
        ('confirms/native-to-pending', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    # Old: native immediate trailing (trail_offset set, trail_price None).
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, trail_offset=0.00800,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid = env.client_order_id('s')
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        sl_level=None, trailing_distance=0.00800, trailing_stop=True,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )

    # Amend: switch to pending-trail.
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0,
            trail_offset=0.00500, trail_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(env, new_env))

    put_calls = [c for c in broker._calls
                 if c[0] == 'positions/deal-L' and c[1] == 'put']
    assert len(put_calls) == 1
    put_body = put_calls[0][2] or {}
    assert put_body.get('trailingStop') is False, (
        f"native→pending amend must explicitly clear trailingStop on "
        f"the broker side; without this the old immediate trailing "
        f"stays active and Pine's activation gate is bypassed; got "
        f"body={put_body!r}"
    )
    assert 'stopDistance' not in put_body, (
        f"native→pending must not pre-arm a new stopDistance — that "
        f"would re-enable trailing on the broker; got body={put_body!r}"
    )

    sl_row = ctx.get_order(sl_coid)
    assert sl_row is not None
    assert sl_row.trailing_stop is False
    extras = sl_row.extras or {}
    assert extras.get('trail_state') == 'pending'
    store.close()


def __test_modify_exit_no_clear_when_no_prior_broker_stop__(tmp_path):
    """When there is no prior broker-side stop (old intent had no
    ``sl_price`` / no ``trail_offset``), the pending-trail amend must
    NOT include a defensive ``stopLevel=None`` / ``trailingStop=False``
    in the body — those clears would be churn-only API calls that the
    broker handles fine but the test guards against unnecessary API
    surface in the PUT body.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'no-prior'},
        ('confirms/no-prior', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    # Old: NO bracket at all (TP-only). New: add pending-trail SL.
    env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18250,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )

    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18250,
            trail_offset=0.00500, trail_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(env, new_env))

    put_calls = [c for c in broker._calls
                 if c[0] == 'positions/deal-L' and c[1] == 'put']
    assert len(put_calls) == 1
    put_body = put_calls[0][2] or {}
    assert put_body.get('profitLevel') == pytest.approx(1.18250)
    assert 'stopLevel' not in put_body, (
        f"no prior broker-side stop existed, so the body must not "
        f"include a defensive stopLevel=None clear; got body={put_body!r}"
    )
    assert 'trailingStop' not in put_body, (
        f"no prior broker-side trailing flag existed, so the body must "
        f"not include trailingStop=False; got body={put_body!r}"
    )
    store.close()


def __test_reconcile_snapshot_working_to_position_stamps_kind_and_entry_filled__(tmp_path):
    """When ``_reconcile_snapshot`` promotes a working order to a
    filled position (entry fill observed via ``/positions`` snapshot
    rather than the activity stream), the row's ``kind`` must flip
    from ``'working'`` to ``'position'`` AND ``extras['entry_filled_at']``
    must be stamped. Several downstream paths gate on these fields:
    :meth:`_find_active_entry_rows` (modify_exit lookup),
    the snapshot fill fallback, and manual ``USER`` / ``DEALER`` close
    detection. Without the stamps, a manual close activity for a
    limit-fill entry would route as ``LegType.ENTRY`` and
    ``BrokerPosition.record_fill`` would ADD to the local position
    instead of closing it.
    """
    broker, store, ctx = _make_broker(tmp_path)
    quarantined = _capture_quarantine(broker)
    # Seed: a working LIMIT entry that's already been ack'd by the
    # broker (state='server_ref_seen', kind='working').
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='server_ref_seen', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'working', 'order_type': OrderType.LIMIT.value},
    )
    # ``_process_activity`` resolves activities to rows via ``deal_id``
    # ref lookup — without this link the close activity below would be
    # treated as external and dropped.
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    positions = {'deal-L': {
        'market': {'epic': 'EURUSD'},
        'position': {'dealId': 'deal-L', 'direction': 'BUY',
                     'size': 1.0, 'level': 1.17500},
    }}

    async def drain():
        out = []
        async for ev in broker._reconcile_snapshot(positions, {}):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1
    assert events[0].leg_type == LegType.ENTRY
    assert events[0].fill_price == pytest.approx(1.17500)

    row = ctx.get_order('coid-entry')
    assert row is not None
    assert row.state == 'confirmed'
    assert row.filled_qty == pytest.approx(1.0)
    extras = row.extras or {}
    assert extras.get('kind') == 'position', (
        f"working→position promote must flip kind so subsequent paths "
        f"(modify_exit lookup, snapshot fill fallback, manual-close "
        f"detection) recognise the row as a position; got "
        f"kind={extras.get('kind')!r}"
    )
    assert extras.get('entry_filled_at') is not None, (
        "snapshot-confirmed entry must stamp entry_filled_at so a later "
        "USER/DEALER close activity is recognised as a manual close "
        "rather than mis-routed as another ENTRY add"
    )

    # End-to-end proof: a USER close activity now routes as LegType.CLOSE.
    # A manual close of a long carries the TRADE direction (SELL) in
    # ``details.direction`` — measured on demo 2026-07-10.
    close_activity = {
        'dateUTC': '2026-04-21T11:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        'epic': 'EURUSD', 'details': {'direction': 'SELL'},
        'size': 1.0, 'level': 1.17820,
    }

    async def drain_close():
        out = []
        async for ev in broker._process_activity([close_activity]):
            out.append(ev)
        return out

    close_events = asyncio.run(drain_close())
    assert len(close_events) == 1
    assert close_events[0].leg_type == LegType.CLOSE, (
        f"with kind='position' + entry_filled_at stamped, the manual "
        f"USER close must classify as CLOSE; got "
        f"leg_type={close_events[0].leg_type!r}"
    )
    assert close_events[0].order.side == 'sell'
    # No own close explains the USER close: it is booked, then reported.
    assert len(quarantined) == 1
    store.close()


def _seed_unannounced_entry(ctx, *, direction_side='buy'):
    """Seed a confirmed market entry whose fill no activity booked yet."""
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side=direction_side, qty=1.0, filled_qty=1.0,
        state='confirmed', pine_entry_id='Long', intent_key='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'order_type': 'market', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')


_UNANNOUNCED_POSITIONS = {'deal-L': {
    'market': {'epic': 'EURUSD'},
    'position': {'dealId': 'deal-L', 'direction': 'BUY', 'size': 1.0, 'level': 1.17510},
}}


def _unannounced_position_activity():
    """The deal's ``POSITION`` / ``ACCEPTED`` row, in the measured shape
    (capitalcom deal ...8a81, 2026-11-12)."""
    return {
        'dateUTC': '2026-04-21T09:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER', 'epic': 'EURUSD',
        'details': {'direction': 'BUY', 'level': 1.17500, 'size': 1.0,
                    'dealReference': 'p_deal-L', 'workingOrderId': 'wo-L'},
    }


def _reconcile_events(broker, positions):
    async def drain():
        return [ev async for ev in broker._reconcile_snapshot(positions, {})]

    return asyncio.run(drain())


def __test_reconcile_snapshot_books_entry_fill_no_activity_announced__(tmp_path):
    """A confirmed market entry whose ``POSITION`` activity never reaches a
    poll is booked from the snapshot once its deal sat in ``/positions`` past
    the grace: an ENTRY fill at the confirm level for the confirmed size, with
    ``entry_filled_at`` stamped so the activity, arriving late, is a suppressed
    replay (live: capitalcom cycle 406, deal ...8a81 never booked)."""
    broker, store, ctx = _make_broker(tmp_path)
    _seed_unannounced_entry(ctx)

    assert _reconcile_events(broker, _UNANNOUNCED_POSITIONS) == [], (
        "inside the grace the activity keeps its normal path"
    )
    assert 'coid-entry' in broker._unannounced_fills_seen
    broker._unannounced_fills_seen['coid-entry'] -= _UNANNOUNCED_FILL_GRACE_S

    events = _reconcile_events(broker, _UNANNOUNCED_POSITIONS)
    assert len(events) == 1
    event = events[0]
    assert event.event_type == 'filled'
    assert event.leg_type == LegType.ENTRY
    assert event.fill_qty == pytest.approx(1.0)
    assert event.fill_price == pytest.approx(1.17500), "the confirm level is the fill price"
    assert event.pine_id == 'Long'
    row = ctx.get_order('coid-entry')
    assert row is not None and (row.extras or {}).get('entry_filled_at') is not None
    assert 'coid-entry' not in broker._unannounced_fills_seen
    assert _reconcile_events(broker, _UNANNOUNCED_POSITIONS) == [], (
        "a booked fill is never booked twice"
    )

    late_activity = _unannounced_position_activity()

    async def drain_activity():
        return [ev async for ev in broker._process_activity([late_activity])]

    assert asyncio.run(drain_activity()) == [], "the late activity is a replay"
    store.close()


def __test_reconcile_snapshot_leaves_activity_booked_entry_fill__(tmp_path):
    """An entry the activity booked inside the grace is never booked again,
    and its first-seen mark is dropped."""
    broker, store, ctx = _make_broker(tmp_path)
    _seed_unannounced_entry(ctx)
    assert _reconcile_events(broker, _UNANNOUNCED_POSITIONS) == []

    activity = _unannounced_position_activity()

    async def drain_activity():
        return [ev async for ev in broker._process_activity([activity])]

    assert len(asyncio.run(drain_activity())) == 1
    broker._unannounced_fills_seen['coid-entry'] = 0.0
    assert _reconcile_events(broker, _UNANNOUNCED_POSITIONS) == []
    assert 'coid-entry' not in broker._unannounced_fills_seen
    store.close()


def __test_reconcile_snapshot_unannounced_fill_needs_matching_deal__(tmp_path):
    """No fill is booked for a deal of the other direction, and a row that
    left the live set drops its first-seen mark."""
    broker, store, ctx = _make_broker(tmp_path)
    _seed_unannounced_entry(ctx, direction_side='sell')
    broker._unannounced_fills_seen['coid-entry'] = 0.0
    assert _reconcile_events(broker, _UNANNOUNCED_POSITIONS) == []
    assert 'coid-entry' not in broker._unannounced_fills_seen

    broker._unannounced_fills_seen['coid-gone'] = 0.0
    assert _reconcile_events(broker, {}) == []
    assert 'coid-gone' not in broker._unannounced_fills_seen
    store.close()


def __test_reconcile_snapshot_unannounced_fill_survives_failed_audit_write__(tmp_path):
    """A snapshot-booked entry fill whose audit write fails leaves the row
    unstamped and the grace elapsed: the next reconcile of the same process
    books the fill exactly once, and the late activity is then a replay."""
    broker, store, ctx = _make_broker(tmp_path)
    assert broker.store_ctx is not None
    _seed_unannounced_entry(ctx)
    assert _reconcile_events(broker, _UNANNOUNCED_POSITIONS) == []
    broker._unannounced_fills_seen['coid-entry'] -= _UNANNOUNCED_FILL_GRACE_S

    log_event = broker.store_ctx.log_event

    def failing_log_event(kind, *args, **kwargs):
        if kind == 'entry_fill_booked_from_snapshot':
            raise sqlite3.OperationalError("disk I/O error")
        return log_event(kind, *args, **kwargs)

    broker.store_ctx.log_event = failing_log_event
    with pytest.raises(sqlite3.OperationalError):
        _reconcile_events(broker, _UNANNOUNCED_POSITIONS)
    broker.store_ctx.log_event = log_event

    row = ctx.get_order('coid-entry')
    assert row is not None and (row.extras or {}).get('entry_filled_at') is None, (
        "the stamp is committed only together with its audit event"
    )
    assert 'coid-entry' in broker._unannounced_fills_seen, (
        "the elapsed grace is kept until the booking commits"
    )

    events = _reconcile_events(broker, _UNANNOUNCED_POSITIONS)
    assert len(events) == 1
    assert events[0].event_type == 'filled'
    assert events[0].fill_qty == pytest.approx(1.0)
    assert _reconcile_events(broker, _UNANNOUNCED_POSITIONS) == []

    late_activity = _unannounced_position_activity()

    async def drain_activity():
        return [ev async for ev in broker._process_activity([late_activity])]

    assert asyncio.run(drain_activity()) == [], "the late activity is a replay"
    store.close()


def __test_process_activity_first_entry_fill_stamps_row__(tmp_path):
    """The first POSITION/EXECUTED activity for an entry row must
    classify as ``LegType.ENTRY`` and stamp ``extras['entry_filled_at']``.
    The stamp is the discriminator that lets a SUBSEQUENT manual-close
    activity for the same dealId route as ``LegType.CLOSE``.
    """
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0, filled_qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')

    activity = {
        'dateUTC': '2026-04-21T09:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        'epic': 'EURUSD', 'direction': 'BUY',
        'size': 1.0, 'level': 1.17500,
    }

    async def drain():
        out = []
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1
    assert events[0].leg_type == LegType.ENTRY, (
        "first POSITION/EXECUTED for an entry row routes as ENTRY"
    )
    assert events[0].order.side == 'buy'

    row = ctx.get_order('coid-entry')
    assert row is not None
    assert (row.extras or {}).get('entry_filled_at') is not None, (
        "entry row must be stamped after first entry-fill activity so "
        "subsequent USER/DEALER activities classify as manual close"
    )
    store.close()


def __test_process_activity_manual_close_routes_as_close_when_entry_activity_rolled_out__(tmp_path):
    """Defensive fallback for the "activity rolled out before stamp"
    race: ``execute_entry`` confirms a market entry (``state='confirmed'``,
    ``filled_qty>0``, ``kind='position'``) but the process crashes before
    the activity poll stamps ``entry_filled_at``. By the time the process
    restarts and resumes polling, Capital.com's 60s activity window has
    rolled past the entry, so the entry-fill activity never replays —
    the breadcrumb stays absent forever.

    Without the fallback, a later ``USER`` / ``DEALER`` manual close on
    the same dealId would route as ``LegType.ENTRY`` and ADD to the local
    position instead of reducing it. The guard recognises the row's
    ``state``/``filled_qty``/``kind`` triplet as evidence of a filled
    entry, then uses ``row.created_ts_ms`` vs the activity's ``dateUTC``
    to confirm the activity is too old to be the entry's own first fill
    (well beyond the 60s window).
    """
    import datetime as _dt
    broker, store, ctx = _make_broker(tmp_path)
    quarantined = _capture_quarantine(broker)
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0, filled_qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        # Notable absence: no ``entry_filled_at`` — modelling the
        # crash-between-confirm-and-stamp scenario the guard exists for.
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    # Pin ``created_ts_ms`` so the activity's ``dateUTC`` is provably
    # more than 60s after row creation (the discriminator the guard
    # uses to decide the activity cannot be the entry's first fill).
    row_created_ts_ms = int(_dt.datetime(2026, 4, 21, 10, 0, 0,
                                         tzinfo=_dt.UTC).timestamp() * 1000)
    ctx._store._conn.execute(
        "UPDATE orders SET created_ts_ms = ? WHERE client_order_id = ?",
        (row_created_ts_ms, 'coid-entry'),
    )

    activity = {
        # 1 hour after row creation — far beyond Capital.com's 60s
        # activity window, so this activity is necessarily a separate
        # trade (manual close), not the entry's own fill. Direction is
        # deliberately ABSENT: with a direction present the deterministic
        # trade-direction discriminator decides instead of the time
        # fallback this test covers.
        'dateUTC': '2026-04-21T11:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        'epic': 'EURUSD',
        'size': 1.0, 'level': 1.17820,
    }

    async def drain():
        out = []
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1
    ev = events[0]
    assert ev.leg_type == LegType.CLOSE, (
        f"USER POSITION/EXECUTED on a confirmed+filled entry row whose "
        f"``entry_filled_at`` was lost in a restart-with-rolled-out-window "
        f"race must still route as CLOSE — defensive fallback uses "
        f"row.state/filled_qty/kind + activity-age vs created_ts_ms; "
        f"got {ev.leg_type!r}"
    )
    assert ev.order.side == 'sell', (
        f"close-leg side must flip vs entry side (buy→sell); got "
        f"{ev.order.side!r}"
    )
    # No own close explains the USER close: it is booked, then reported.
    assert len(quarantined) == 1
    store.close()


def __test_process_activity_first_entry_fill_within_window_still_routes_as_entry__(tmp_path):
    """Inverse of the rolled-out-window guard: a fresh entry whose
    activity arrives within Capital.com's 60s activity window must
    still route as ``LegType.ENTRY`` even though ``entry_filled_at``
    is absent (the breadcrumb is stamped *after* this routing).

    Pins the new defensive fallback at its temporal boundary —
    activities younger than the row's creation + 60s do not trip the
    fallback, preserving the legacy first-activity-stamps-the-row
    contract that
    :func:`__test_process_activity_first_entry_fill_stamps_row__`
    tests against on the happy path.
    """
    import datetime as _dt
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0, filled_qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    row_created_ts_ms = int(_dt.datetime(2026, 4, 21, 10, 0, 0,
                                         tzinfo=_dt.UTC).timestamp() * 1000)
    ctx._store._conn.execute(
        "UPDATE orders SET created_ts_ms = ? WHERE client_order_id = ?",
        (row_created_ts_ms, 'coid-entry'),
    )

    activity = {
        # 30s after row creation — well inside Capital.com's 60s
        # activity window; this is the entry's own fill activity.
        'dateUTC': '2026-04-21T10:00:30.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        'epic': 'EURUSD', 'direction': 'BUY',
        'size': 1.0, 'level': 1.17500,
    }

    async def drain():
        out = []
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1
    assert events[0].leg_type == LegType.ENTRY, (
        f"activity within 60s of row creation must route as ENTRY — "
        f"the rolled-out-window fallback only triggers beyond the "
        f"activity window; got {events[0].leg_type!r}"
    )
    store.close()


def _seed_reversal_short_leg(ctx, *, coid='coid-short', deal_id='deal-short',
                             qty=100.0, confirm_level=1.14156,
                             pine_id='LAB-CAP-REV-S'):
    """Seed a confirmed, filled SHORT position entry row on EURUSD.

    Mirrors the pre-reversal state: a 100-unit short that later gets
    net-closed by an opposite reversal entry on a one-way account.
    """
    ctx.upsert_order(
        coid, symbol='EURUSD', side='sell', qty=qty,
        state='confirmed', pine_entry_id=pine_id,
        exchange_order_id=deal_id, filled_qty=qty,
        extras={'kind': 'position', 'confirm_level': confirm_level,
                'entry_filled_at': 1700000000.0},
    )
    ctx.add_ref(coid, 'deal_id', deal_id)
    return coid


def __test_process_activity_close_is_yielded_with_a_live_opposite_row__(tmp_path):
    """A confirmed row's close activity must reach the engine even when a
    newer opposite live entry row exists.

    Under the close-then-open reversal protocol every dispatched entry is a
    pure add into a flat book — the venue never nets our own entries — so a
    close on a confirmed row is always a genuine reducing fill the engine
    must book. The fold-era suppression read the live opposite row as proof
    of a netting close and dropped the fill (measured live: the old short's
    SL close was ignored, the engine kept a phantom short book and looped
    ``no confirmed position rows`` rejects until the external-flatten
    detector cleared it). The natural-close teardown must still stamp the
    closed row.
    """
    broker, store, ctx = _make_broker(tmp_path)
    short_coid = _seed_reversal_short_leg(ctx)
    # The reversal entry that opened AFTER the book settled flat: a fresh,
    # still-live LONG on the same symbol (pure add, no netting involved).
    ctx.upsert_order(
        'coid-long', symbol='EURUSD', side='buy', qty=100.0,
        state='confirmed', pine_entry_id='LAB-CAP-REV-L',
        exchange_order_id='deal-long', filled_qty=100.0,
        extras={'kind': 'position', 'confirm_level': 1.14162,
                'entry_filled_at': 1700000001.0},
    )
    ctx.add_ref('coid-long', 'deal_id', 'deal-long')

    activity = {
        'dateUTC': '2026-07-20T19:38:40.373', 'dealId': 'deal-short',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER',
        'epic': 'EURUSD', 'size': 100.0, 'level': 1.14162,
        # Closing trade of a short is a BUY (opposite the entry direction).
        'details': {'direction': 'BUY', 'size': 100.0, 'level': 1.14162},
    }
    # The close is the bot's own DELETE, recorded before it left.
    _seed_own_close(ctx, short_coid, activity)

    async def drain():
        out = []
        # No positions snapshot -> the closed deal is absent -> full close.
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1, (
        f"the close fill must reach the engine; got {events!r}"
    )
    ev = events[0]
    assert ev.event_type == 'filled'
    assert ev.fill_qty == 100.0
    assert ev.fill_price == 1.14162
    short_row = ctx.get_order(short_coid)
    assert short_row is not None
    assert (short_row.extras or {}).get('natural_close_at') is not None, (
        "the yielded close must still stamp natural_close_at so the "
        "missing-pending watchdog does not raise a false UnexpectedCancel"
    )
    kinds = [r['kind'] for r in ctx._store._conn.execute(
        "SELECT kind FROM events WHERE run_instance_id = ?",
        (ctx.run_instance_id,),
    )]
    assert 'reversal_netting_close_suppressed' not in kinds
    store.close()


def __test_process_activity_close_with_stale_snapshot_takes_the_breadcrumb_path__(tmp_path):
    """With ``/positions`` still showing the deal alive, the close is
    yielded and the row gets the ``close_event_yielded_at`` breadcrumb
    instead of an immediate teardown.

    This is the "/history/activity ahead of /positions" race: the fill is
    genuine (the engine needs it), but the same-poll snapshot cannot prove
    the deal retired — a later poll either sees the deal gone (the
    breadcrumb upgrades to a teardown) or a live remainder (partial
    reduction). The fold-era shortcut that tore the row down on the
    live-opposite-row signal is gone: a live opposite row is a normal
    state under close-then-open and proves nothing about this deal.
    """
    broker, store, ctx = _make_broker(tmp_path)
    short_coid = _seed_reversal_short_leg(ctx)
    ctx.upsert_order(
        'coid-long', symbol='EURUSD', side='buy', qty=100.0,
        state='confirmed', pine_entry_id='LAB-CAP-REV-L',
        exchange_order_id='deal-long', filled_qty=100.0,
        extras={'kind': 'position', 'confirm_level': 1.14162,
                'entry_filled_at': 1700000001.0},
    )
    ctx.add_ref('coid-long', 'deal_id', 'deal-long')

    activity = {
        'dateUTC': '2026-07-20T19:38:40.373', 'dealId': 'deal-short',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER',
        'epic': 'EURUSD', 'size': 100.0, 'level': 1.14162,
        'details': {'direction': 'BUY', 'size': 100.0, 'level': 1.14162},
    }
    # The close is the bot's own DELETE, recorded before it left.
    _seed_own_close(ctx, short_coid, activity)
    # STALE snapshot: /positions still carries the closed short at full
    # size — the lag race the breadcrumb machinery exists for.
    positions_by_deal = {
        'deal-short': {'position': {'dealId': 'deal-short',
                                    'size': 100.0, 'level': 1.14156}},
        'deal-long': {'position': {'dealId': 'deal-long',
                                   'size': 100.0, 'level': 1.14162}},
    }

    async def drain():
        out = []
        async for ev in broker._process_activity([activity], positions_by_deal):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1, (
        f"the close fill must be yielded in the lag race too; got {events!r}"
    )
    short_row = ctx.get_order(short_coid)
    assert short_row is not None
    short_extras = short_row.extras or {}
    assert short_extras.get('close_event_yielded_at') is not None, (
        "the still-alive snapshot must route through the breadcrumb path "
        "so a later poll can resolve full-close vs partial reduction"
    )
    assert short_extras.get('natural_close_at') is None, (
        "no teardown while the snapshot still shows live exposure — "
        "stamping it would orphan a genuine partial remainder"
    )
    store.close()


def __test_process_activity_priceless_close_is_deferred_not_suppressed__(tmp_path):
    """A close with no resolvable price defers to the next poll even when
    a newer opposite live entry row exists.

    The fold-era exemption suppressed such closes outright (their fill was
    dropped anyway, so the price was irrelevant); now the fill is needed by
    the engine, so the generic defer guard holds the activity back until a
    price surfaces — yielding ``fill_price=0`` would make ``record_fill``
    skip the reduction while the teardown stamp suppressed reconcile
    recovery.
    """
    broker, store, ctx = _make_broker(tmp_path)
    short_coid = _seed_reversal_short_leg(ctx)
    ctx.upsert_order(
        'coid-long', symbol='EURUSD', side='buy', qty=100.0,
        state='confirmed', pine_entry_id='LAB-CAP-REV-L',
        exchange_order_id='deal-long', filled_qty=100.0,
        extras={'kind': 'position', 'confirm_level': 1.14162,
                'entry_filled_at': 1700000001.0},
    )
    ctx.add_ref('coid-long', 'deal_id', 'deal-long')

    activity = {
        'dateUTC': '2026-07-20T19:38:40.373', 'dealId': 'deal-short',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER',
        'epic': 'EURUSD', 'size': 100.0,
        # No usable price anywhere on the close activity.
        'details': {'direction': 'BUY', 'size': 100.0},
    }
    # The close is the bot's own reversal DELETE, recorded before it left.
    _seed_own_close(ctx, short_coid, activity)

    async def drain():
        out = []
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert events == [], (
        f"a priceless close must defer, not yield fill_price=0; got {events!r}"
    )
    short_row = ctx.get_order(short_coid)
    assert short_row is not None
    assert (short_row.extras or {}).get('natural_close_at') is None, (
        "a deferred close must not stamp the teardown — the fill has not "
        "reached the engine yet"
    )
    kinds = [r['kind'] for r in ctx._store._conn.execute(
        "SELECT kind FROM events WHERE run_instance_id = ?",
        (ctx.run_instance_id,),
    )]
    assert 'activity_close_deferred_no_price' in kinds
    store.close()


def __test_process_activity_entry_fill_size_is_the_activity_size__(tmp_path):
    """An ENTRY fill reports the venue activity's size — never ``row.qty``.

    Under the close-then-open protocol every dispatched entry is a pure
    add, so the POSITION activity's ``details.size`` IS the traded volume.
    The fold-era substitution promoted it to ``row.qty`` whenever an
    opposite live row existed, which would over-report a partial entry
    fill as full the moment any opposite row lingered in the store.
    """
    broker, store, ctx = _make_broker(tmp_path)
    _seed_reversal_short_leg(ctx)
    ctx.upsert_order(
        'coid-long', symbol='EURUSD', side='buy', qty=200.0,
        state='confirmed', pine_entry_id='LAB-CAP-REV-L',
        exchange_order_id='deal-long', filled_qty=200.0,
        extras={'kind': 'position', 'confirm_level': 1.14162},
    )
    ctx.add_ref('coid-long', 'deal_id', 'deal-long')

    activity = {
        'dateUTC': '2026-07-20T19:38:40.373', 'dealId': 'deal-long',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER',
        'epic': 'EURUSD', 'size': 100.0, 'level': 1.14162,
        'details': {'direction': 'BUY', 'size': 100.0, 'level': 1.14162},
    }

    async def drain():
        out = []
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1, f"the entry fill must be yielded; got {events!r}"
    ev = events[0]
    assert ev.leg_type == LegType.ENTRY
    assert ev.order.side == 'buy'
    assert ev.fill_qty == 100.0, (
        "the activity's own size is the traded volume of a pure-add entry; "
        f"substituting row.qty would fabricate exposure; got {ev.fill_qty!r}"
    )
    store.close()


def __test_natural_close_retires_only_the_closed_rows_exposure__(tmp_path):
    """The natural-close teardown must not touch any other live row.

    The fold-era rebase dropped the newest opposite live entry row's
    cursor by the retired exposure and CLOSED the row when the cursor hit
    zero. Under close-then-open that row is a genuine pure-add entry —
    zeroing and closing it at birth is what broke the live reversal: the
    engine's ``reversal_close`` could no longer target the deal
    ("no confirmed position rows" reject loop) and the deal's own SL fill
    was classified external and ignored, leaving a phantom book position.
    """
    broker, store, ctx = _make_broker(tmp_path)
    short_coid = _seed_reversal_short_leg(ctx)
    # Equal-size fresh opposite entry — the exact shape the fold rebase
    # used to zero AND close in the same teardown.
    ctx.upsert_order(
        'coid-long', symbol='EURUSD', side='buy', qty=100.0,
        state='confirmed', pine_entry_id='LAB-CAP-REV-L',
        exchange_order_id='deal-long', filled_qty=100.0,
        extras={'kind': 'position', 'confirm_level': 1.14162,
                'entry_filled_at': 1700000001.0},
    )
    ctx.add_ref('coid-long', 'deal_id', 'deal-long')

    activity = {
        'dateUTC': '2026-07-20T19:38:40.373', 'dealId': 'deal-short',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER',
        'epic': 'EURUSD', 'size': 100.0, 'level': 1.14162,
        'details': {'direction': 'BUY', 'size': 100.0, 'level': 1.14162},
    }
    # The close is the bot's own DELETE, recorded before it left.
    _seed_own_close(ctx, short_coid, activity)

    async def drain():
        out = []
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1

    short_row = ctx.get_order(short_coid)
    assert short_row is not None
    assert short_row.filled_qty == 0.0, (
        "the closed short's journal cursor must drop to zero — the venue "
        f"holds none of it; got {short_row.filled_qty!r}"
    )
    long_row = ctx.get_order('coid-long')
    assert long_row is not None
    assert long_row.filled_qty == 100.0, (
        "the fresh opposite entry row's cursor must be untouched; got "
        f"{long_row.filled_qty!r}"
    )
    assert (long_row.extras or {}).get('fold_rebased_filled_at') is None
    live_coids = {r.client_order_id for r in ctx.iter_live_orders()}
    assert 'coid-long' in live_coids, (
        "the fresh opposite entry row must stay live and targetable — "
        "closing it at birth is the measured reject-loop incident"
    )

    # The computation the startup adoption clamp and the cycle-end checker
    # run: signed sum of live rows' cursors must equal the venue net
    # (+100, the fresh long).
    owned = 0.0
    for r in ctx.iter_live_orders():
        if r.filled_qty == 0.0 or (r.extras or {}).get('adopted_startup'):
            continue
        owned += r.filled_qty if r.side == 'buy' else -r.filled_qty
    assert owned == 100.0, (
        f"journal owned sum must equal the venue net; got {owned!r}"
    )

    kinds = [r['kind'] for r in ctx._store._conn.execute(
        "SELECT kind FROM events WHERE run_instance_id = ?",
        (ctx.run_instance_id,),
    )]
    assert 'journal_exposure_retired' in kinds
    assert 'reversal_fold_filled_qty_rebased' not in kinds
    assert 'reversal_fold_fully_netted' not in kinds
    store.close()


def __test_natural_close_zeroes_the_journal_cursor_without_a_reversal__(tmp_path):
    """A genuine full close (no reversal) must also retire the row's cursor.

    The naturally-closed row deliberately stays live as the ``modify_exit``
    lookup anchor, so without the zeroing its dead exposure would keep
    counting in the journal's signed sum until the row is physically retired
    on a later restart — a flat venue against a non-zero journal at cycle
    end. The reducing fill itself must still be yielded (no reversal leg to
    have booked it), and no fold rebase may fire (there is no opposite row).
    """
    broker, store, ctx = _make_broker(tmp_path)
    short_coid = _seed_reversal_short_leg(ctx)

    activity = {
        'dateUTC': '2026-07-20T19:38:40.373', 'dealId': 'deal-short',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER',
        'epic': 'EURUSD', 'size': 100.0, 'level': 1.14162,
        'details': {'direction': 'BUY', 'size': 100.0, 'level': 1.14162},
    }
    # The close is the bot's own DELETE, recorded before it left.
    _seed_own_close(ctx, short_coid, activity)

    async def drain():
        out = []
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1 and events[0].leg_type == LegType.CLOSE, (
        f"a genuine close must still yield its reducing fill; got {events!r}"
    )
    short_row = ctx.get_order(short_coid)
    assert short_row is not None
    assert short_row.filled_qty == 0.0, (
        "the closed row's cursor must drop to zero so the journal sum "
        f"matches the flat venue; got {short_row.filled_qty!r}"
    )
    kinds = [r['kind'] for r in ctx._store._conn.execute(
        "SELECT kind FROM events WHERE run_instance_id = ?",
        (ctx.run_instance_id,),
    )]
    assert 'journal_exposure_retired' in kinds
    assert 'reversal_fold_filled_qty_rebased' not in kinds
    store.close()


def __test_process_activity_plain_entry_fill_uses_activity_size__(tmp_path):
    """Guard: a plain entry with no opposing position must report its own
    activity size unchanged (the fold override is scoped to reversals).
    """
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order(
        'coid-long', symbol='EURUSD', side='buy', qty=100.0,
        state='confirmed', pine_entry_id='LAB-CAP-LONG',
        exchange_order_id='deal-long', filled_qty=100.0,
        extras={'kind': 'position', 'confirm_level': 1.14162},
    )
    ctx.add_ref('coid-long', 'deal_id', 'deal-long')

    activity = {
        'dateUTC': '2026-07-20T19:38:40.373', 'dealId': 'deal-long',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER',
        'epic': 'EURUSD', 'size': 100.0, 'level': 1.14162,
        'details': {'direction': 'BUY', 'size': 100.0, 'level': 1.14162},
    }

    async def drain():
        out = []
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1
    assert events[0].leg_type == LegType.ENTRY
    assert events[0].fill_qty == 100.0
    store.close()


def __test_process_activity_manual_close_without_reversal_still_yields__(tmp_path):
    """Guard against over-suppression: a genuine close (no fresh opposite
    entry) must still yield its reducing ``LegType.CLOSE`` fill.

    Same short + USER close as the reversal test, but with NO opposite
    long entry — the engine dispatched nothing to account for this close,
    so it needs the reducing fill.
    """
    broker, store, ctx = _make_broker(tmp_path)
    quarantined = _capture_quarantine(broker)
    _seed_reversal_short_leg(ctx)

    activity = {
        'dateUTC': '2026-07-20T19:38:40.373', 'dealId': 'deal-short',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER',
        'epic': 'EURUSD', 'size': 100.0, 'level': 1.14162,
        'details': {'direction': 'BUY', 'size': 100.0, 'level': 1.14162},
    }

    async def drain():
        out = []
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1, (
        "a close with no reversal leg must still yield its reducing fill; "
        f"got {events!r}"
    )
    assert events[0].leg_type == LegType.CLOSE
    assert events[0].order.side == 'buy', (
        "closing a short is a buy (opposite the entry side)"
    )
    # No own close explains the USER close: it is booked, then reported.
    assert len(quarantined) == 1
    store.close()


def __test_process_activity_explicit_close_with_opposite_entry_still_yields__(tmp_path):
    """Guard against over-suppression: an explicit ``strategy.close``
    (row moved to ``'closing'``) that coincides with a fresh opposite
    entry must still yield its reducing fill.

    The reversal suppression keys on the closed row still being at
    ``'confirmed'`` — an explicit DELETE close moves it to ``'closing'``,
    and the engine dispatched that close and needs the fill.
    """
    broker, store, ctx = _make_broker(tmp_path)
    # Short entry that was explicitly closed via strategy.close (DELETE):
    # state is 'closing', not 'confirmed'.
    ctx.upsert_order(
        'coid-short', symbol='EURUSD', side='sell', qty=100.0,
        state='closing', pine_entry_id='ShortId',
        exchange_order_id='deal-short', filled_qty=100.0,
        extras={'kind': 'position', 'confirm_level': 1.14156,
                'entry_filled_at': 1700000000.0},
    )
    ctx.add_ref('coid-short', 'deal_id', 'deal-short')
    # A coincident fresh opposite (long) entry on the same symbol.
    ctx.upsert_order(
        'coid-long', symbol='EURUSD', side='buy', qty=100.0,
        state='confirmed', pine_entry_id='LongId',
        exchange_order_id='deal-long', filled_qty=100.0,
        extras={'kind': 'position', 'confirm_level': 1.14162,
                'entry_filled_at': 1700000001.0},
    )
    ctx.add_ref('coid-long', 'deal_id', 'deal-long')

    activity = {
        'dateUTC': '2026-07-20T19:38:40.373', 'dealId': 'deal-short',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER',
        'epic': 'EURUSD', 'size': 100.0, 'level': 1.14162,
        'details': {'direction': 'BUY', 'size': 100.0, 'level': 1.14162},
    }
    # The close is the bot's own DELETE, recorded before it left.
    _seed_own_close(ctx, 'coid-short', activity)

    async def drain():
        out = []
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1, (
        "an explicitly-closed row (state 'closing') must still yield its "
        f"reducing fill even with a coincident opposite entry; got {events!r}"
    )
    assert events[0].leg_type == LegType.CLOSE
    store.close()


def __test_process_activity_manual_close_routes_as_close__(tmp_path):
    """USER source on an entry row that already has
    ``extras['entry_filled_at']`` set is a manual close (web UI /
    mobile / dealer intervention). The emitted event must carry
    ``leg_type=LegType.CLOSE``, the side flipped against the entry's
    open side, and the entry+bracket rows must be flagged with
    ``natural_close_at`` so the missing-pending tracker doesn't fire
    a false UnexpectedCancelError.
    """
    broker, store, ctx = _make_broker(tmp_path)
    quarantined = _capture_quarantine(broker)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx)
    # Promote the entry row past its first entry-fill activity (the
    # discriminator the plugin uses to recognise subsequent activities
    # as closes).
    entry_row = ctx.get_order(e_coid)
    assert entry_row is not None
    base_extras = dict(entry_row.extras or {})
    base_extras['entry_filled_at'] = 1700000000.0
    ctx.upsert_order(e_coid, filled_qty=1.0, extras=base_extras)

    activity = {
        'dateUTC': '2026-04-21T11:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        # No top-level ``direction`` exists in the real payload (measured
        # 2026-07-10; the trade direction lives in ``details.direction``) —
        # this stray legacy field is ignored by the classifier, so the
        # entry_filled_at stamp decides. ``record_fill`` must not trust it
        # for ``side`` either.
        'epic': 'EURUSD', 'direction': 'BUY',
        'size': 1.0, 'level': 1.17820,
    }

    async def drain():
        out = []
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1
    ev = events[0]
    assert ev.leg_type == LegType.CLOSE, (
        f"USER on filled entry row must route as CLOSE, got {ev.leg_type!r}"
    )
    assert ev.event_type == 'filled'
    assert ev.order.side == 'sell', (
        f"close-leg side must be the OPPOSITE of the entry side "
        f"(buy→sell); got {ev.order.side!r}"
    )
    # Bracket teardown mirrors the TP/SL natural-close path.
    for coid in (e_coid, tp_coid, sl_coid):
        row = ctx.get_order(coid)
        assert row is not None
        assert (row.extras or {}).get('natural_close_at') is not None, (
            f"row {coid!r} must carry natural_close_at after manual close"
        )
    # No own close explains the USER close: it is booked, then reported.
    assert len(quarantined) == 1
    store.close()


def __test_process_activity_manual_close_zero_level_defers__(tmp_path):
    """Manual close (``USER`` source) on a stamped entry row executes at the
    prevailing market price — NOT at the still-attached bracket SL level.
    When Capital.com omits ``level`` (``0``) on the close activity, the
    bracket-leg fallback chain is gated so it only fires for actual TP/SL
    fills, leaving ``level=0``. The plugin must then DEFER the activity
    rather than yielding a zero-priced close: ``BrokerPosition.record_fill``
    rejects ``fill_price <= 0`` and the post-yield ``natural_close_at``
    stamp would suppress reconcile recovery — silently desyncing the
    strategy from the broker. Defer = no event, no dedup commit, no
    natural-close stamp; the next poll re-evaluates with a fresh
    snapshot, and if the activity rolls out of Capital.com's 60s
    history window first ``_reconcile_snapshot`` still detects the
    vanished deal via the missing-pending grace window.
    """
    broker, store, ctx = _make_broker(tmp_path)
    quarantined = _capture_quarantine(broker)
    sl_price = 1.17636  # the bracket SL level a buggy fallback would surface
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx, sl_price=sl_price)
    entry_row = ctx.get_order(e_coid)
    assert entry_row is not None
    base_extras = dict(entry_row.extras or {})
    base_extras['entry_filled_at'] = 1700000000.0
    ctx.upsert_order(e_coid, filled_qty=1.0, extras=base_extras)

    activity = {
        'dateUTC': '2026-04-21T11:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        'epic': 'EURUSD', 'direction': 'BUY',
        'size': 1.0, 'level': 0.0,  # Capital omitted the close price
    }
    fingerprint = _activity_fingerprint(activity)

    async def drain():
        out = []
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 0, (
        f"zero-priced generic close must DEFER, got {len(events)} events"
    )
    cursor = broker._activity_cursor
    assert fingerprint not in cursor.seen_fingerprints, (
        "deferred activity must remain retryable on the next poll "
        "(fingerprint must NOT be added to seen_fingerprints)"
    )
    assert cursor.last_date_utc != activity['dateUTC'], (
        "deferred activity must NOT advance last_date_utc"
    )
    for coid in (e_coid, tp_coid, sl_coid):
        row = ctx.get_order(coid)
        assert row is not None
        assert (row.extras or {}).get('natural_close_at') is None, (
            f"row {coid!r} must NOT carry natural_close_at after a "
            f"deferred close — the stamp would suppress reconcile recovery"
        )
    # No own close explains the USER close: the intervention is reported at
    # once, while the priceless fill itself waits for its price.
    assert len(quarantined) == 1
    store.close()


def __test_process_activity_manual_close_with_snapshot_still_defers__(tmp_path):
    """A ``positions_by_deal`` snapshot is NOT a valid fallback price
    source for a closing-leg activity. The snapshot's ``level`` field is
    the position's OPEN price (since the position has to be still in
    ``/positions`` to land in the snapshot at all); using it as the
    close fill price would silently corrupt P&L. The fallback must be
    gated to non-closing activities — when a manual close arrives with
    ``level=0`` and a stale-but-still-open snapshot, the plugin must
    defer rather than emit at the entry price.
    """
    broker, store, ctx = _make_broker(tmp_path)
    quarantined = _capture_quarantine(broker)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx)
    entry_row = ctx.get_order(e_coid)
    assert entry_row is not None
    base_extras = dict(entry_row.extras or {})
    base_extras['entry_filled_at'] = 1700000000.0
    ctx.upsert_order(e_coid, filled_qty=1.0, extras=base_extras)
    open_price = 1.17500  # the position's OPEN price (snapshot.level)
    activity = {
        'dateUTC': '2026-04-21T11:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        'epic': 'EURUSD', 'direction': 'BUY',
        'size': 1.0, 'level': 0.0,  # close price omitted by Capital
    }
    # Race scenario: ``/positions`` was fetched BEFORE the close
    # finalised, so the deal is still in the snapshot at the open price.
    snap = {'deal-L': {'position': {'dealId': 'deal-L', 'level': open_price}}}
    fingerprint = _activity_fingerprint(activity)

    async def drain():
        out = []
        async for ev in broker._process_activity([activity], snap):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert events == [], (
        "snapshot fallback must NOT surface a close event at the OPEN "
        f"price ({open_price}); generic / manual closes with level=0 "
        "must defer regardless of whether the position is still in the "
        "snapshot"
    )
    cursor = broker._activity_cursor
    assert fingerprint not in cursor.seen_fingerprints, (
        "deferred activity must remain retryable on the next poll"
    )
    for coid in (e_coid, tp_coid, sl_coid):
        row = ctx.get_order(coid)
        assert row is not None
        assert (row.extras or {}).get('natural_close_at') is None, (
            f"row {coid!r} must NOT carry natural_close_at after a "
            f"deferred close"
        )
    # No own close explains the USER close: the intervention is reported at
    # once, while the priceless fill itself waits for its price.
    assert len(quarantined) == 1
    store.close()


def __test_process_activity_manual_partial_close_zero_level_emits_with_proxy_price__(
        tmp_path):
    """Manual partial close (``USER`` source) with ``level=0`` while the
    deal is still alive in the same-poll snapshot must emit with a live-
    mid proxy price — NOT defer.

    The original defer guard was symmetrical for all
    ``LegType.CLOSE`` / TP / SL / TRAILING_STOP zero-priced fills, but
    Capital.com's vanished-deal recovery (via
    :meth:`_reconcile_snapshot`'s missing-pending grace window) only
    handles deals that have left ``/positions``. A partial manual close
    leaves the deal alive with a residual size, so vanished-deal
    recovery never reaches it. The snapshot reconcile's partial-fill
    detection is also unreachable for this case: its check
    ``row.filled_qty + 1e-9 < cumulative`` is false once the entry is
    fully filled (``row.filled_qty == row.qty``). Without a forced
    emit, once the activity rolls out of Capital.com's 60s history
    window the local position would silently stay larger than the
    broker forever.

    The plugin therefore falls through with the live mid as a
    fill_price proxy (not the actual close mid — Capital.com offers
    no REST endpoint for that — but accurate enough that
    ``BrokerPosition.record_fill`` can apply the reduction).
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
    })
    quarantined = _capture_quarantine(broker)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx, qty=1.0)
    entry_row = ctx.get_order(e_coid)
    assert entry_row is not None
    base_extras = dict(entry_row.extras or {})
    base_extras['entry_filled_at'] = 1700000000.0
    ctx.upsert_order(e_coid, filled_qty=1.0, extras=base_extras)

    activity = {
        'dateUTC': '2026-04-21T11:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        'epic': 'EURUSD', 'direction': 'BUY',
        # Capital.com omitted the close price; size = 0.4 of a 1.0 long.
        'size': 0.4, 'level': 0.0,
    }
    # Same-poll snapshot still carries the residual deal — vanished-
    # deal recovery cannot reach this event.
    snap = {'deal-L': {'position': {'dealId': 'deal-L', 'size': 0.6,
                                    'level': 1.17500}}}
    fingerprint = _activity_fingerprint(activity)

    async def drain():
        out = []
        async for ev in broker._process_activity([activity], snap):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1, (
        f"manual partial close with level=0 + deal still alive must "
        f"emit (with a proxy price) instead of deferring; otherwise "
        f"the activity rolls out of the 60s window and the local "
        f"position silently stays larger than the broker. Got "
        f"{len(events)} events"
    )
    ev = events[0]
    assert ev.leg_type == LegType.CLOSE, (
        f"USER on filled entry row must route as CLOSE, got {ev.leg_type!r}"
    )
    assert ev.fill_price == pytest.approx(1.17501), (
        f"event must carry the live mid as proxy fill_price "
        f"((bid+offer)/2 = (1.17500+1.17502)/2 = 1.17501), got "
        f"{ev.fill_price!r}"
    )
    assert ev.fill_qty == 0.4, (
        f"event must carry the activity-reported partial close size "
        f"(0.4), got {ev.fill_qty!r}"
    )
    cursor = broker._activity_cursor
    assert fingerprint in cursor.seen_fingerprints, (
        "proxy-priced emit must commit the fingerprint so the next "
        "poll does not re-emit the same partial close"
    )
    # No own close explains the USER close: it is booked, then reported.
    assert len(quarantined) == 1
    store.close()


def __test_process_activity_manual_partial_close_zero_level_defers_when_proxy_unavailable__(
        tmp_path):
    """When the live-mid fetch fails (network / rate-limit) for a manual
    partial close, fall back to the original defer behavior so the next
    poll retries the proxy. Without this fallback a transient
    ``/markets/{epic}`` failure would force a yield with ``fill_price=0``
    that ``BrokerPosition.record_fill`` would reject anyway, AND it
    would commit the fingerprint — silently dropping the reduction.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'markets/EURUSD', 'get'):
            httpx.TimeoutException("read timeout"),
    })
    quarantined = _capture_quarantine(broker)
    e_coid, _tp_coid, _sl_coid = _seed_bracket_setup(ctx, qty=1.0)
    entry_row = ctx.get_order(e_coid)
    assert entry_row is not None
    base_extras = dict(entry_row.extras or {})
    base_extras['entry_filled_at'] = 1700000000.0
    ctx.upsert_order(e_coid, filled_qty=1.0, extras=base_extras)

    activity = {
        'dateUTC': '2026-04-21T11:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        'epic': 'EURUSD', 'direction': 'BUY',
        'size': 0.4, 'level': 0.0,
    }
    snap = {'deal-L': {'position': {'dealId': 'deal-L', 'size': 0.6,
                                    'level': 1.17500}}}
    fingerprint = _activity_fingerprint(activity)

    async def drain():
        out = []
        async for ev in broker._process_activity([activity], snap):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert events == [], (
        f"proxy fetch failed → defer (no event); got {len(events)}"
    )
    cursor = broker._activity_cursor
    assert fingerprint not in cursor.seen_fingerprints, (
        "deferred activity (proxy unavailable) must remain retryable "
        "on the next poll — fingerprint must NOT be committed"
    )
    # No own close explains the USER close: the intervention is reported at
    # once, while the priceless fill itself waits for its price.
    assert len(quarantined) == 1
    store.close()


def __test_process_activity_partial_close_does_not_teardown__(tmp_path):
    """A ``USER`` close that only REDUCES the deal (partial close via
    ``DELETE /positions/{dealId}`` with ``size`` < remaining) leaves the
    position live with the OCA bracket still attached to the residual
    exposure. Stamping ``natural_close_at`` on the entry + bracket rows
    here would orphan the residual: ``execute_exit`` / ``modify_exit``
    would skip the row by its own teardown guard, and
    ``_reconcile_snapshot`` would no longer track the surviving deal.

    The plugin must therefore route partial closes as follows:
      * The ``LegType.CLOSE`` event still yields (so the strategy's
        :class:`BrokerPosition` reduces by the closed amount).
      * No teardown — entry + brackets keep ``natural_close_at`` unset.
      * A ``close_event_yielded_at`` breadcrumb on the entry row signals
        a subsequent reconcile poll: if the deal then vanishes the row
        is upgraded to a teardown via the race-resolution path
        (covered by the companion reconcile test below).
    """
    broker, store, ctx = _make_broker(tmp_path)
    quarantined = _capture_quarantine(broker)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx, qty=1.0)
    entry_row = ctx.get_order(e_coid)
    assert entry_row is not None
    base_extras = dict(entry_row.extras or {})
    base_extras['entry_filled_at'] = 1700000000.0
    ctx.upsert_order(e_coid, filled_qty=1.0, extras=base_extras)

    activity = {
        'dateUTC': '2026-04-21T11:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        'epic': 'EURUSD', 'direction': 'BUY',
        # Partial close: 0.4 units of a 1.0 long. Residual = 0.6.
        'size': 0.4, 'level': 1.17820,
    }
    # Same-poll snapshot reflects the post-close residual size.
    snap = {'deal-L': {'position': {'dealId': 'deal-L', 'size': 0.6,
                                    'level': 1.17500}}}

    async def drain():
        out = []
        async for ev in broker._process_activity([activity], snap):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1, (
        f"partial close must still yield the CLOSE fill event so "
        f"BrokerPosition reduces by the closed amount; got {len(events)}"
    )
    ev = events[0]
    assert ev.leg_type == LegType.CLOSE, (
        f"USER on filled entry row must route as CLOSE, got {ev.leg_type!r}"
    )
    assert ev.fill_qty == 0.4, (
        f"event must carry the activity-reported close size (0.4), "
        f"got {ev.fill_qty!r}"
    )
    for coid in (e_coid, tp_coid, sl_coid):
        row = ctx.get_order(coid)
        assert row is not None
        assert (row.extras or {}).get('natural_close_at') is None, (
            f"row {coid!r} must NOT carry natural_close_at after a "
            f"partial close — residual exposure ({0.6}) is still live "
            f"and the OCA bracket stays attached to it. Stamping the "
            f"flag would orphan the residual from execute_exit / "
            f"modify_exit / reconcile."
        )
    refreshed_entry = ctx.get_order(e_coid)
    assert refreshed_entry is not None
    assert (refreshed_entry.extras or {}).get('close_event_yielded_at') is not None, (
        "entry row must carry close_event_yielded_at after a partial "
        "close so a subsequent reconcile poll can promote the row to "
        "a teardown if the deal then vanishes (race-window resolution)"
    )
    # No own close explains the USER close: it is booked, then reported.
    assert len(quarantined) == 1
    store.close()


def __test_reconcile_promotes_close_event_yielded_after_race__(tmp_path):
    """Race-window resolution: a close event was yielded one poll while
    ``/positions`` still carried the deal (so the eager teardown was
    deferred via the ``close_event_yielded_at`` breadcrumb). On a
    subsequent poll the deal has vanished from BOTH ``positions`` and
    ``workingorders``. ``_reconcile_snapshot`` must then promote the
    row to a teardown — stamp the entry + brackets with
    ``natural_close_at`` rather than ``missing_pending_since`` —
    otherwise the missing-pending grace tracker raises a false
    :class:`UnexpectedCancelError` once the grace window expires.
    """
    broker, store, ctx = _make_broker(tmp_path)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx)
    # Simulate the prior poll's outcome: a close event yielded while the
    # deal was still in /positions, so the entry row carries the
    # breadcrumb stamp but no teardown flag yet.
    entry_row = ctx.get_order(e_coid)
    assert entry_row is not None
    base_extras = dict(entry_row.extras or {})
    base_extras['entry_filled_at'] = 1700000000.0
    base_extras['close_event_yielded_at'] = 1700000005.0
    ctx.upsert_order(e_coid, filled_qty=1.0, extras=base_extras)

    async def run_reconcile():
        out = []
        async for ev in broker._reconcile_snapshot({}, {}):
            out.append(ev)
        return out

    asyncio.run(run_reconcile())

    for coid in (e_coid, tp_coid, sl_coid):
        row = ctx.get_order(coid)
        assert row is not None
        assert (row.extras or {}).get('natural_close_at') is not None, (
            f"row {coid!r} must be stamped natural_close_at after the "
            f"race resolves (deal gone + close_event_yielded_at present)"
        )
        assert 'missing_pending_since' not in (row.extras or {}), (
            f"row {coid!r} must NOT carry missing_pending_since — the "
            f"breadcrumb path bypasses the grace tracker so no false "
            f"UnexpectedCancelError can fire"
        )
    store.close()


def _recent_venue_iso(seconds_ago: float) -> str:
    """A venue-format ``dateUTC`` ``seconds_ago`` before now."""
    dt = datetime.fromtimestamp(time.time() - seconds_ago, tz=timezone.utc)
    return dt.strftime('%Y-%m-%dT%H:%M:%S.') + f"{dt.microsecond // 1000:03d}"


def __test_load_activity_cursor_clamps_below_unresolved_deferred_close__(tmp_path):
    """Across-restart cursor clamp: when a previous incarnation logged
    an ``activity_close_deferred_no_price`` event AND a later
    ``activity_processed`` event in the same batch, the rebuilt
    ``cursor.last_date_utc`` must NOT advance past the deferred row's
    ``dateUTC``. Otherwise the next poll's
    ``date_utc < cursor.last_date_utc`` guard permanently drops the
    deferred close, silently desyncing strategy and broker.
    """
    broker, store, ctx = _make_broker(tmp_path)
    deferred_date = _recent_venue_iso(60.0)
    later_date = _recent_venue_iso(55.0)
    ctx.log_event(
        'activity_close_deferred_no_price',
        exchange_order_id='deal-L',
        payload={'fingerprint': 'fp-deferred', 'dateUTC': deferred_date,
                 'deal_id': 'deal-L',
                 'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER'},
    )
    ctx.log_event(
        'activity_processed',
        exchange_order_id='deal-O',
        payload={'fingerprint': 'fp-later', 'dateUTC': later_date,
                 'deal_id': 'deal-O',
                 'type': 'POSITION', 'status': 'EXECUTED', 'source': 'DEALER'},
    )

    asyncio.run(broker._load_activity_cursor_from_events())
    cursor = broker._activity_cursor

    assert (cursor.last_date_utc is None
            or cursor.last_date_utc < deferred_date), (
        f"rebuilt cursor.last_date_utc must stay below the unresolved "
        f"deferred dateUTC ({deferred_date!r}); got "
        f"{cursor.last_date_utc!r}. Without the cross-restart clamp, "
        "the next poll would skip the deferred close via the date_utc "
        "< cursor guard."
    )
    # The later activity's fingerprint must STILL be in the seen set
    # (so the next poll doesn't re-emit it via the dedup path).
    assert 'fp-later' in cursor.seen_fingerprints
    store.close()


def __test_load_activity_cursor_advances_past_resolved_deferred_close__(tmp_path):
    """Inverse: if a deferred close has been resolved (the same
    ``(dateUTC, deal_id)`` later appears in an ``activity_processed``
    event — Capital re-emitted the row with a populated ``level`` on
    a subsequent poll), the rebuilt cursor must be free to advance to
    later activities. Otherwise the cursor is permanently stuck at
    the resolved close's timestamp.
    """
    broker, store, ctx = _make_broker(tmp_path)
    deferred_date = _recent_venue_iso(60.0)
    later_date = _recent_venue_iso(55.0)
    ctx.log_event(
        'activity_close_deferred_no_price',
        exchange_order_id='deal-L',
        payload={'fingerprint': 'fp-deferred', 'dateUTC': deferred_date,
                 'deal_id': 'deal-L',
                 'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER'},
    )
    # Resolution: same (dateUTC, deal_id) reappears in
    # activity_processed (the activity was re-emitted by Capital with
    # a populated level on a later poll, producing a fresh fingerprint
    # but preserving the dealId and dateUTC).
    ctx.log_event(
        'activity_processed',
        exchange_order_id='deal-L',
        payload={'fingerprint': 'fp-resolved', 'dateUTC': deferred_date,
                 'deal_id': 'deal-L',
                 'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER'},
    )
    ctx.log_event(
        'activity_processed',
        exchange_order_id='deal-O',
        payload={'fingerprint': 'fp-later', 'dateUTC': later_date,
                 'deal_id': 'deal-O',
                 'type': 'POSITION', 'status': 'EXECUTED', 'source': 'DEALER'},
    )

    asyncio.run(broker._load_activity_cursor_from_events())
    cursor = broker._activity_cursor

    assert cursor.last_date_utc == later_date, (
        f"resolved deferred close must NOT clamp the rebuilt cursor; "
        f"expected last_date_utc={later_date!r}, got "
        f"{cursor.last_date_utc!r}"
    )
    store.close()


def __test_load_activity_cursor_clamps_when_sibling_shares_dateutc__(tmp_path):
    """Same-``dateUTC`` collision: when an unresolved deferred close
    for ``deal-L`` shares its ``dateUTC`` with a *processed* activity
    for an unrelated ``deal-O``, the resolution probe must NOT treat
    the deferred row as resolved.

    Matching on ``dateUTC`` alone would let the cursor advance to the
    sibling's timestamp, and the next poll's
    ``date_utc < cursor.last_date_utc`` guard would silently drop the
    deferred close — desyncing the strategy from the broker. The
    ``(dateUTC, deal_id)`` identity probe keeps the deferred row
    unresolved until *its own* dealId reappears in ``activity_processed``.
    """
    broker, store, ctx = _make_broker(tmp_path)
    shared_date = _recent_venue_iso(60.0)
    later_date = _recent_venue_iso(55.0)
    # Deferred close on deal-L (no level yet — resolution still pending).
    ctx.log_event(
        'activity_close_deferred_no_price',
        exchange_order_id='deal-L',
        payload={'fingerprint': 'fp-deferred', 'dateUTC': shared_date,
                 'deal_id': 'deal-L',
                 'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER'},
    )
    # Sibling: a different deal's activity at the SAME dateUTC.
    ctx.log_event(
        'activity_processed',
        exchange_order_id='deal-O',
        payload={'fingerprint': 'fp-sibling', 'dateUTC': shared_date,
                 'deal_id': 'deal-O',
                 'type': 'POSITION', 'status': 'EXECUTED', 'source': 'DEALER'},
    )
    # And a strictly later, unrelated processed row.
    ctx.log_event(
        'activity_processed',
        exchange_order_id='deal-O',
        payload={'fingerprint': 'fp-later', 'dateUTC': later_date,
                 'deal_id': 'deal-O',
                 'type': 'POSITION', 'status': 'EXECUTED', 'source': 'DEALER'},
    )

    asyncio.run(broker._load_activity_cursor_from_events())
    cursor = broker._activity_cursor

    assert (cursor.last_date_utc is None
            or cursor.last_date_utc < shared_date), (
        f"sibling deal's processed activity at the same dateUTC must "
        f"not mask the unresolved deferred close on deal-L; expected "
        f"cursor below {shared_date!r}, got {cursor.last_date_utc!r}. "
        "Without the (dateUTC, deal_id) identity probe, the next poll "
        "would skip deal-L's deferred close permanently."
    )
    # Sibling's fingerprint must still be tracked for dedup on next poll.
    assert 'fp-sibling' in cursor.seen_fingerprints
    assert 'fp-later' in cursor.seen_fingerprints
    store.close()


def __test_load_activity_cursor_replays_the_previous_process_events__(tmp_path):
    """A restart opens a NEW run instance of the same logical run: the
    ``activity_processed`` events it must replay were written by the
    previous instance, so the rebuild cannot be scoped to its own one.
    """
    broker, store, ctx = _make_broker(tmp_path)
    processed_date = _recent_venue_iso(30.0)
    ctx.log_event(
        'activity_processed',
        exchange_order_id='deal-O',
        payload={'fingerprint': 'fp-prev', 'dateUTC': processed_date,
                 'deal_id': 'deal-O',
                 'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER'},
    )
    ctx.close()
    restarted = _FakeBroker(config=_make_config(), responses={
        ('markets/EURUSD', 'get'): _RULES_RESP,
    })
    restarted.store_ctx = store.open_run(
        RunIdentity(strategy_id="test", symbol="EURUSD", timeframe="60",
                    account_id="test-account", label=None),
        script_source="// test",
    )
    assert restarted.store_ctx.run_instance_id != ctx.run_instance_id

    asyncio.run(restarted._load_activity_cursor_from_events())
    cursor = restarted._activity_cursor
    assert cursor.seen_fingerprints.get('fp-prev') == processed_date
    assert cursor.last_date_utc == processed_date
    store.close()


def __test_load_activity_cursor_skips_rows_the_venue_no_longer_returns__(tmp_path):
    """Only rows inside the largest ``lastPeriod`` window can come back from
    the venue; older ones are not replayed into the cursor."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.log_event(
        'activity_processed',
        exchange_order_id='deal-O',
        payload={'fingerprint': 'fp-old', 'dateUTC': _recent_venue_iso(2 * 86400.0),
                 'deal_id': 'deal-O',
                 'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER'},
    )
    asyncio.run(broker._load_activity_cursor_from_events())
    cursor = broker._activity_cursor
    assert 'fp-old' not in cursor.seen_fingerprints
    assert cursor.last_date_utc is None
    store.close()


def __test_process_activity_defer_does_not_advance_cursor_past_later_rows__(tmp_path):
    """A deferred close MUST clamp the cursor watermark for the rest of
    the batch. Activities are sorted by ``dateUTC`` ascending; if a
    later (newer) row in the SAME batch advances ``cursor.last_date_utc``
    past the deferred row's timestamp, the next poll's
    ``date_utc < cursor.last_date_utc`` guard permanently drops the
    deferred row — silently desyncing the strategy from the broker.
    """
    broker, store, ctx = _make_broker(tmp_path)
    quarantined = _capture_quarantine(broker)
    # Setup A: a stamped entry that will receive a zero-priced manual close.
    e_coid, _tp_coid, _sl_coid = _seed_bracket_setup(ctx)
    entry_row = ctx.get_order(e_coid)
    assert entry_row is not None
    base_extras = dict(entry_row.extras or {})
    base_extras['entry_filled_at'] = 1700000000.0
    ctx.upsert_order(e_coid, filled_qty=1.0, extras=base_extras)
    # Setup B: a SECOND, independent entry row whose first POSITION/EXECUTED
    # arrives in the same activity batch — this one is a normal entry fill
    # (level present), processed after the deferred close in the sorted batch.
    ctx.upsert_order(
        'coid-other', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Other',
        exchange_order_id='deal-O', extras={'kind': 'position'},
    )
    ctx.add_ref('coid-other', 'deal_id', 'deal-O')

    deferred = {
        'dateUTC': '2026-04-21T11:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        'epic': 'EURUSD', 'direction': 'BUY',
        'size': 1.0, 'level': 0.0,  # → zero-priced close → defer
    }
    later_normal = {
        'dateUTC': '2026-04-21T11:00:05.000', 'dealId': 'deal-O',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'DEALER',
        'epic': 'EURUSD', 'direction': 'BUY',
        'size': 1.0, 'level': 1.17500,  # normal entry fill
    }

    async def drain():
        out = []
        async for ev in broker._process_activity([deferred, later_normal]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1, (
        "later normal activity must still be yielded — defer of an "
        "earlier row in the batch must not block other rows from emitting"
    )
    assert events[0].order.client_order_id == 'coid-other'

    cursor = broker._activity_cursor
    assert (cursor.last_date_utc is None
            or cursor.last_date_utc < deferred['dateUTC']), (
        f"cursor.last_date_utc must NOT advance past the deferred row's "
        f"timestamp ({deferred['dateUTC']!r}); got {cursor.last_date_utc!r}. "
        "If it did, the next poll would skip the deferred row via the "
        "date_utc < cursor guard, permanently dropping the close event."
    )
    assert _activity_fingerprint(deferred) not in cursor.seen_fingerprints
    assert _activity_fingerprint(later_normal) in cursor.seen_fingerprints, (
        "the later normal activity is fully processed — its fingerprint "
        "MUST be added to seen_fingerprints to avoid re-emitting on the "
        "next poll (the cursor clamp alone would not dedup it)"
    )
    # No own close explains the USER close: the intervention is reported at
    # once, while the priceless fill itself waits for its price.
    assert len(quarantined) == 1
    store.close()


def __test_process_activity_close_out_source_routes_as_close__(tmp_path):
    """Unambiguous close sources (CLOSE_OUT / CLOSE / MARGIN /
    STOP_OUT) classify as CLOSE regardless of whether the entry row
    has been stamped with ``entry_filled_at`` — these can never be
    entry fills.
    """
    broker, store, ctx = _make_broker(tmp_path)
    _seed_bracket_setup(ctx)
    activity = {
        'dateUTC': '2026-04-21T11:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'CLOSE_OUT',
        'epic': 'EURUSD', 'direction': 'BUY',
        'size': 1.0, 'level': 1.17820,
    }

    async def drain():
        out = []
        async for ev in broker._process_activity([activity]):
            out.append(ev)
        return out

    events = asyncio.run(drain())
    assert len(events) == 1
    assert events[0].leg_type == LegType.CLOSE
    assert events[0].order.side == 'sell'
    store.close()


# --- opening-hours parser ---------------------------------------------------

from datetime import time as _time  # noqa: E402

from pynecore_capitalcom.plugin import _parse_opening_hours_segment  # noqa: E402


def __test_parse_opening_hours_full_day__():
    """``00:00 - 00:00`` denotes a 24h session (both sides midnight)."""
    assert _parse_opening_hours_segment("00:00 - 00:00") == (_time(0, 0), _time(0, 0))


def __test_parse_opening_hours_open_at_midnight__():
    """``00:00 - HH:MM`` denotes a session that closes at HH:MM."""
    assert _parse_opening_hours_segment("00:00 - 17:00") == (_time(0, 0), _time(17, 0))


def __test_parse_opening_hours_close_at_midnight__():
    """``HH:MM - 00:00`` denotes a session that opens at HH:MM."""
    assert _parse_opening_hours_segment("22:00 - 00:00") == (_time(22, 0), _time(0, 0))


def __test_parse_opening_hours_daytime_only__():
    """A bounded daytime session like NYSE 09:30-16:00 must round-trip cleanly.

    The previous parser silently dropped these because they did not start or
    end with a dash after the ``00:00`` strip; the new helper handles them
    natively.
    """
    assert _parse_opening_hours_segment("09:30 - 16:00") == (_time(9, 30), _time(16, 0))


def __test_parse_opening_hours_no_spaces_around_dash__():
    """Whitespace around the dash is optional — robustness against payload variants."""
    assert _parse_opening_hours_segment("09:30-16:00") == (_time(9, 30), _time(16, 0))
    assert _parse_opening_hours_segment("00:00-22:00") == (_time(0, 0), _time(22, 0))


def __test_parse_opening_hours_extra_whitespace__():
    """Leading/trailing/internal whitespace is tolerated."""
    assert _parse_opening_hours_segment("  09:30  -  16:00  ") == (_time(9, 30), _time(16, 0))


def __test_parse_opening_hours_empty_returns_none__():
    """Empty / whitespace-only payload (e.g. closed-day marker) → ``None``."""
    assert _parse_opening_hours_segment("") is None
    assert _parse_opening_hours_segment("   ") is None


def __test_parse_opening_hours_multi_dash_returns_none__():
    """A segment with more than one dash is rejected rather than silently misparsed."""
    assert _parse_opening_hours_segment("08:00 - 12:00 - 16:00") is None


def __test_parse_opening_hours_invalid_time_returns_none__():
    """Non-time tokens on either side return ``None`` instead of raising."""
    assert _parse_opening_hours_segment("not-a-time") is None
    assert _parse_opening_hours_segment("09:99 - 16:00") is None
    assert _parse_opening_hours_segment("09:30 - banana") is None


def __test_parse_opening_hours_bare_dash_returns_none__():
    """A bare ``"-"`` (or whitespace around a bare dash, or a dash with
    only one populated side) is a closed-day marker, NOT a 24h session.
    Defaulting an empty side to ``time(0, 0)`` would round-trip to
    ``(00:00, 00:00)``, which the caller treats as a 24h shape — silently
    flipping the market open all day.
    """
    assert _parse_opening_hours_segment("-") is None
    assert _parse_opening_hours_segment(" - ") is None
    assert _parse_opening_hours_segment("  -  ") is None
    assert _parse_opening_hours_segment("09:00 -") is None
    assert _parse_opening_hours_segment("- 17:00") is None


def __test_get_symbol_info_normalizes_cached_integer_tick_grid__(monkeypatch):
    from pynecore_capitalcom._base import _CapitalComBase

    broker = _FakeBroker(
        symbol="EURUSD",
        timeframe="1",
        config=_make_config(),
    )
    class CachedSymbolInfo:
        minmove = 1.0
        pricescale = 100000

    cached = CachedSymbolInfo()
    monkeypatch.setattr(
        _CapitalComBase,
        "get_symbol_info",
        lambda _self, force_update=False: cached,
    )

    info = broker.get_symbol_info()

    assert info.minmove == 1
    assert type(info.minmove) is int
    assert info.pricescale == 100000
    assert type(info.pricescale) is int


def __test_update_symbol_info_dash_closed_marker_does_not_open_24h__(monkeypatch):
    """Integration: ``openingHours`` weekday entries that contain only a
    bare ``"-"`` (Capital.com closed-day marker on some symbols) must
    NOT promote the day to a 24h interval. ``_check_session`` would
    otherwise treat the symbol as open all day, executing trades on
    days the venue is closed.
    """
    from pynecore.types.weekdays import Weekdays

    broker = _FakeBroker(
        symbol="LSE_TEST",
        timeframe="60",
        config=_make_config(),
    )
    broker.timezone = "UTC"

    def fake_market_details():
        return {
            'instrument': {
                'name': "LSE Test",
                'epic': "LSE_TEST",
                'currency': "GBP",
                'symbol': "LSE_TEST",
                'type': "SHARES",
                'lotSize': 1.0,
                'openingHours': {
                    'zone': "UTC",
                    'mon': ["09:00 - 17:00"],
                    'tue': ["09:00 - 17:00"],
                    'wed': ["09:00 - 17:00"],
                    'thu': ["09:00 - 17:00"],
                    'fri': ["09:00 - 17:00"],
                    'sat': ["-"],  # closed-day markers
                    'sun': ["-"],
                },
            },
            'dealingRules': {'minStepDistance': {'value': 0.01}},
        }

    def fake_historical_prices(**_kwargs):
        return {'prices': [{'closePrice': {'bid': 100.0, 'ask': 100.02}}]}

    monkeypatch.setattr(broker, 'get_single_market_details', fake_market_details)
    monkeypatch.setattr(broker, 'get_historical_prices', fake_historical_prices)

    info = broker.update_symbol_info()
    assert info.mintick == 0.01
    assert info.minmove == 1
    assert type(info.minmove) is int
    assert info.pricescale == 100
    sat = Weekdays.Sat.value
    sun = Weekdays.Sun.value
    weekend_intervals = [iv for iv in info.opening_hours
                         if iv.day in (sat, sun)]
    assert not weekend_intervals, (
        f"closed-day '-' markers must not produce intervals; got "
        f"{weekend_intervals!r}"
    )


def __test_update_symbol_info_emits_daytime_session_markers__(monkeypatch):
    """Integration: a daytime-only session (e.g. NYSE 09:30-16:00) must emit
    BOTH a session_start AND a session_end entry — the previous parser dropped
    these segments silently. 24h-bounded segments must continue to behave as
    before (no markers, single full-day interval).
    """
    broker = _FakeBroker(
        symbol="AAPL",
        timeframe="60",
        config=_make_config(),
    )

    def fake_market_details():
        return {
            'instrument': {
                'name': "Apple Inc",
                'epic': "AAPL",
                'currency': "USD",
                'symbol': "AAPL",
                'type': "SHARES",
                'lotSize': 1.0,
                'openingHours': {
                    'zone': "US/Eastern",
                    'mon': ["09:30 - 16:00"],
                    'tue': ["09:30 - 16:00"],
                    'wed': ["09:30 - 16:00"],
                    'thu': ["09:30 - 16:00"],
                    'fri': ["09:30 - 16:00"],
                    'sat': [],
                    'sun': [],
                },
            },
            'dealingRules': {
                'minStepDistance': {'value': 0.01},
                'minSizeIncrement': {'value': 0.01},
            },
        }

    def fake_historical_prices(**_kwargs):
        return {'prices': [{'closePrice': {'bid': 100.0, 'ask': 100.05}}]}

    monkeypatch.setattr(broker, 'get_single_market_details', fake_market_details)
    monkeypatch.setattr(broker, 'get_historical_prices', fake_historical_prices)

    info = broker.update_symbol_info()

    # Five trading days × (one start + one end) = 10 markers total.
    assert len(info.session_starts) == 5
    assert len(info.session_ends) == 5
    assert all(s.time == _time(9, 30) for s in info.session_starts)
    assert all(e.time == _time(16, 0) for e in info.session_ends)
    # Five intervals — one per weekday — none for sat/sun.
    assert len(info.opening_hours) == 5


def __test_update_symbol_info_marker_uses_source_midnight__(monkeypatch):
    """Markers are decided by the SOURCE-side midnight, not the converted
    local time. A non-midnight source value can convert to local midnight
    by tz coincidence (e.g. UTC+5 ``05:00`` → UTC ``00:00``); the session
    marker must still fire because midnight in the source zone is the only
    real day-boundary sentinel.
    """
    broker = _FakeBroker(
        symbol="X",
        timeframe="60",
        config=_make_config(),
    )
    # Override the conversion target so the test is independent of the
    # plugin's default ``US/Eastern`` constant.
    broker.timezone = "UTC"

    def fake_market_details():
        return {
            'instrument': {
                'name': "Tz Edge",
                'epic': "X",
                'currency': "USD",
                'symbol': "X",
                'type': "CURRENCIES",
                'lotSize': 1.0,
                'openingHours': {
                    # Fixed-offset zone (no DST) so the assertion is
                    # deterministic regardless of when the test runs.
                    # ``Etc/GMT-5`` is UTC+5 by POSIX sign convention.
                    'zone': "Etc/GMT-5",
                    'mon': ["05:00 - 13:00"],
                    'tue': [], 'wed': [], 'thu': [], 'fri': [],
                    'sat': [], 'sun': [],
                },
            },
            'dealingRules': {
                'minStepDistance': {'value': 0.0001},
                'minSizeIncrement': {'value': 0.0001},
            },
        }

    def fake_historical_prices(**_kwargs):
        return {'prices': [{'closePrice': {'bid': 1.0, 'ask': 1.0001}}]}

    monkeypatch.setattr(broker, 'get_single_market_details', fake_market_details)
    monkeypatch.setattr(broker, 'get_historical_prices', fake_historical_prices)

    info = broker.update_symbol_info()

    # 05:00 in UTC+5 → 00:00 UTC. Marker must STILL be emitted because the
    # source side was non-midnight (real session start, just happened to
    # land on local midnight after conversion).
    assert len(info.session_starts) == 1
    assert info.session_starts[0].time == _time(0, 0)
    # 13:00 in UTC+5 → 08:00 UTC. Standard non-midnight conversion.
    assert len(info.session_ends) == 1
    assert info.session_ends[0].time == _time(8, 0)


def __test_update_symbol_info_24h_emits_no_session_markers__(monkeypatch):
    """A 24h instrument (``00:00 - 00:00`` every day) emits the daily interval
    but no session_start / session_end markers — midnight is the day boundary,
    not a real transition.
    """
    broker = _FakeBroker(
        symbol="EURUSD",
        timeframe="60",
        config=_make_config(),
    )

    def fake_market_details():
        return {
            'instrument': {
                'name': "EUR/USD",
                'epic': "EURUSD",
                'currency': "USD",
                'symbol': "EUR/USD",
                'type': "CURRENCIES",
                'lotSize': 1.0,
                'openingHours': {
                    'zone': "US/Eastern",
                    'mon': ["00:00 - 00:00"],
                    'tue': ["00:00 - 00:00"],
                    'wed': ["00:00 - 00:00"],
                    'thu': ["00:00 - 00:00"],
                    'fri': ["00:00 - 00:00"],
                    'sat': [],
                    'sun': ["17:00 - 00:00"],  # mixed: Sunday opens at 17:00 ET
                },
            },
            'dealingRules': {
                'minStepDistance': {'value': 0.0001},
                'minSizeIncrement': {'value': 0.0001},
            },
        }

    def fake_historical_prices(**_kwargs):
        return {'prices': [{'closePrice': {'bid': 1.10, 'ask': 1.1001}}]}

    monkeypatch.setattr(broker, 'get_single_market_details', fake_market_details)
    monkeypatch.setattr(broker, 'get_historical_prices', fake_historical_prices)

    info = broker.update_symbol_info()

    # Only the Sunday 17:00 entry is a real session start; weekday 24h sessions
    # are continuous, no markers emitted.
    assert len(info.session_starts) == 1
    assert info.session_starts[0].time == _time(17, 0)
    assert info.session_ends == []
    # Six intervals total: five weekday 24h + one Sunday 17:00→midnight.
    assert len(info.opening_hours) == 6
    # 24h sessions must be represented as full-day intervals (start 00:00,
    # end 23:59:59) — NOT zero-length ``start == end == midnight``, which
    # ``pynecore.lib.session._check_session`` would treat as closed all day.
    weekday_intervals = [iv for iv in info.opening_hours
                         if iv.start == _time(0, 0) and iv.end == _time(23, 59, 59)]
    assert len(weekday_intervals) == 5, (
        "24h sessions must use full-day shape, not start==end==midnight"
    )


def __test_update_symbol_info_tz_shift_splits_local_midnight__(monkeypatch):
    """A source session whose local-tz conversion crosses local midnight
    must be split into two daily intervals — one ending at 23:59:59 of
    the start local-day, one starting at 00:00 of the end local-day —
    and the day field must use the LOCAL weekday, not the source one.

    ``pynecore.lib.session._check_session`` matches candles by exact
    weekday, then extends overnight. Recording the source weekday with a
    converted local time would fire the session on the wrong local day
    entirely; not splitting would silently miss every post-midnight
    candle on the next local day.
    """
    from pynecore.types.weekdays import Weekdays

    broker = _FakeBroker(
        symbol="USDJPY",
        timeframe="60",
        config=_make_config(),
    )
    # Fixed-offset zones eliminate DST ambiguity from the assertion —
    # ``Etc/GMT-9`` is UTC+9 and ``Etc/GMT+5`` is UTC-5 by POSIX sign.
    broker.timezone = "Etc/GMT+5"

    def fake_market_details():
        return {
            'instrument': {
                'name': "USD/JPY",
                'epic': "USDJPY",
                'currency': "JPY",
                'symbol': "USD/JPY",
                'type': "CURRENCIES",
                'lotSize': 1.0,
                'openingHours': {
                    # Tokyo Mon 09:00-17:00 (UTC+9) → Sun 19:00 - Mon 03:00
                    # at UTC-5, crossing local midnight.
                    'zone': "Etc/GMT-9",
                    'mon': ["09:00 - 17:00"],
                    'tue': [], 'wed': [], 'thu': [], 'fri': [],
                    'sat': [], 'sun': [],
                },
            },
            'dealingRules': {
                'minStepDistance': {'value': 0.01},
                'minSizeIncrement': {'value': 0.01},
            },
        }

    def fake_historical_prices(**_kwargs):
        return {'prices': [{'closePrice': {'bid': 150.0, 'ask': 150.02}}]}

    monkeypatch.setattr(broker, 'get_single_market_details', fake_market_details)
    monkeypatch.setattr(broker, 'get_historical_prices', fake_historical_prices)

    info = broker.update_symbol_info()

    sun = Weekdays.Sun.value
    mon = Weekdays.Mon.value

    intervals_by_day: dict[int, list] = {}
    for iv in info.opening_hours:
        intervals_by_day.setdefault(iv.day, []).append(iv)
    assert set(intervals_by_day.keys()) == {sun, mon}, (
        f"local interval must cover Sun + Mon after TZ split, got "
        f"{sorted(intervals_by_day.keys())}"
    )
    sun_iv = intervals_by_day[sun][0]
    mon_iv = intervals_by_day[mon][0]
    assert sun_iv.start == _time(19, 0) and sun_iv.end == _time(23, 59, 59)
    assert mon_iv.start == _time(0, 0) and mon_iv.end == _time(3, 0)

    # Markers track the local-tz boundary, not the source weekday.
    assert len(info.session_starts) == 1
    assert info.session_starts[0].day == sun
    assert info.session_starts[0].time == _time(19, 0)
    assert len(info.session_ends) == 1
    assert info.session_ends[0].day == mon
    assert info.session_ends[0].time == _time(3, 0)


def __test_modify_exit_remove_native_trail_to_tp_only_clears_trailingStop__(tmp_path):
    """Amending ``TP+native-trail`` → ``TP-only`` must explicitly send
    ``trailingStop: False`` in the PUT body. Capital.com preserves
    unspecified fields, so without the clear the broker keeps the
    trailing stop live while the local store records ``trailing_stop=False``
    on the entry / no SL leg row — leaving broker / engine risk state
    divergent and misclassifying the eventual stop fill.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-tp-only'},
        ('confirms/modify-tp-only', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    # Entry row with native trailing currently active (the broker
    # accepted ``trailingStop=True`` on a prior amend and we mirrored
    # it locally).
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        trailing_stop=True, trailing_distance=0.00200,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000, trail_offset=0.00200,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid = old_env.client_order_id('s')
    # Existing native-trailing SL leg row seeded.
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        trailing_stop=True, trailing_distance=0.00200,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    # Amend to keep the TP only, dropping the trailing stop entirely
    # (no fixed SL replacement). Pine allows this — the position runs
    # with TP and no stop.
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(old_env, new_env))
    put_calls = [c for c in broker._calls
                 if c[0] == 'positions/deal-L' and c[1] == 'put']
    assert len(put_calls) == 1, (
        f"expected exactly one PUT positions/deal-L call for the "
        f"trail-removal amend, got {len(put_calls)}: {put_calls!r}"
    )
    body = put_calls[0][2] or {}
    assert body.get('trailingStop') is False, (
        f"removing native trailing without replacing it (TP+trail → "
        f"TP-only) must include trailingStop=False to clear Capital.com's "
        f"prior trailing flag; otherwise the broker keeps trailing while "
        f"local state shows no SL leg, leaving live risk active that the "
        f"engine no longer tracks. body={body!r}"
    )
    store.close()


def __test_reconcile_snapshot_mixed_bracket_retires_confirmed_sibling__(tmp_path):
    """Mixed bracket disposition (one leg attached, sibling rejected) must
    physically retire the leg that ``_record_bracket_resolution`` already
    promoted to ``'confirmed'`` in this batch — not just record a parent
    ``'rejected'`` resolution.

    Without sibling retirement: the engine's modify-rejected /
    entry-rejected branch (driven by the parent ``'rejected'`` resolution)
    drops the parent dispatch's mapping and re-dispatches the exit with
    fresh TP/SL COIDs. The freshly re-dispatched envelope inserts a NEW
    set of bracket leg rows alongside the still-``confirmed`` sibling
    from the prior batch — duplicate bracket rows under the same
    ``parent_deal_id``. Later fill-resolution and cancellation lookups
    that walk ``parent_deal_id`` could then read the stale row's level
    instead of the freshly attached one, mispricing closes and missing
    cancellations.

    The aggregate flush must therefore stamp the confirmed sibling as
    ``state='rejected'`` + ``close_order(...)`` and emit a
    ``bracket_sibling_retired_on_mixed_rejection`` audit event before
    handing the parent ``'rejected'`` resolution to the engine.
    """
    broker, store, ctx = _make_broker(tmp_path)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx)
    ctx.set_order_state(tp_coid, 'disposition_unknown')
    ctx.set_order_state(sl_coid, 'disposition_unknown')
    ctx.record_park(e_coid, 'Bracket\x00Long')

    # TP profitLevel matches seeded tp_price (1.17699) → leg attached.
    # SL stopLevel diverges from seeded sl_price (1.17636) → leg rejected.
    positions_by_deal = {
        'deal-L': {
            'position': {
                'dealId': 'deal-L',
                'profitLevel': 1.17699,
                'stopLevel': 1.50000,
                'size': 1.0,
                'level': 1.17667,
            },
        },
    }

    async def drain():
        async for _ev in broker._reconcile_snapshot(positions_by_deal, {}):
            pass

    asyncio.run(drain())

    tp_row = ctx.get_order(tp_coid)
    sl_row = ctx.get_order(sl_coid)
    # SL — naturally rejected by the level mismatch.
    assert sl_row is not None and sl_row.state == 'rejected'
    assert sl_row.closed_ts_ms is not None
    # TP — promoted to 'confirmed' early in the batch (level matches),
    # then retired by the aggregate flush because the parent went mixed
    # → 'rejected'. Without the retirement the row would survive as a
    # phantom alongside the engine's re-dispatch.
    assert tp_row is not None
    assert tp_row.state == 'rejected', (
        f"mixed bracket rejection: confirmed TP sibling must be "
        f"retired by the aggregate flush so the engine's re-dispatch "
        f"does not seed duplicate bracket leg rows under "
        f"parent_deal_id={tp_row.extras and tp_row.extras.get('parent_deal_id')!r}. "
        f"Got tp_row.state={tp_row.state!r}"
    )
    assert tp_row.closed_ts_ms is not None, (
        "retired sibling must be physically closed (closed_ts_ms set) "
        "so iter_live_orders skips it on subsequent polls"
    )
    # Audit trail — the retirement must be loggable so post-hoc
    # debugging can distinguish a sibling-retire from a leg-rejection.
    audit_events = list(ctx.iter_events_by_kind_since(
        'bracket_sibling_retired_on_mixed_rejection', since_ts_ms=0,
    ))
    retire_coids = {ev.get('sibling_coid') for ev in audit_events}
    assert tp_coid in retire_coids, (
        f"expected bracket_sibling_retired_on_mixed_rejection audit "
        f"event for the retired TP coid; got events={list(retire_coids)!r}"
    )
    store.close()


def __test_reconcile_snapshot_pending_trail_sibling_retired_on_rejection__(tmp_path):
    """Pending-trail SL sibling must be retired when the parent bracket
    resolves ``rejected``.

    Pine ``trail_offset`` + ``trail_price`` defers native trailing until
    the activation threshold crosses, so :meth:`attach_bracket` /
    :meth:`modify_exit` carry only the TP in the PUT body and seed the
    SL row locally as ``state='confirmed'`` with
    ``extras['trail_state'] = 'pending'``. That row never enters
    :meth:`_record_bracket_resolution` (its leg is purely local) and
    therefore never enters ``bracket_attached_coids``.

    If the parent's TP attach later resolves ``rejected`` (e.g. PUT
    timed out, next snapshot shows the broker did not attach the TP),
    the engine drops the parent dispatch's mapping and re-dispatches
    with fresh COIDs. Without retirement, the old pending-trail SL row
    keeps the same ``parent_deal_id`` and ``trail_state='pending'`` —
    when the market crosses ``trail_activation_price``,
    :meth:`_trailing_activation_monitor` PUTs ``trailingStop=true``
    against the stale row, racing the freshly re-dispatched leg.

    The aggregate flush therefore must walk live pending-trail SL rows
    by ``parent_coid`` and retire any whose parent goes ``rejected`` in
    the same poll, mirroring the confirmed-sibling path.
    """
    broker, store, ctx = _make_broker(tmp_path)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx)
    # TP is in flight (PUT ambiguous → marked disposition_unknown).
    ctx.set_order_state(tp_coid, 'disposition_unknown')
    # SL is the pending-trail leg: confirmed locally (PUT body did not
    # carry it), with the trail-state extras the activation monitor
    # reads.
    ctx.upsert_order(
        sl_coid,
        extras={
            'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
            'parent_coid': e_coid,
            'trail_state': 'pending',
            'trail_activation_price': 1.18000,
            'trail_offset': 0.00200,
        },
        trailing_distance=0.00200,
    )
    ctx.record_park(e_coid, 'Bracket\x00Long')

    # Snapshot: parent position exists but has NO TP attached
    # (profitLevel diverges from the seeded tp_price 1.17699). The
    # missing TP forces a parent rejection; the SL row is not in the
    # snapshot's bracket fields (pending-trail is purely local) so the
    # rejection drives the pending-trail retirement path, not the
    # confirmed-sibling path.
    positions_by_deal = {
        'deal-L': {
            'position': {
                'dealId': 'deal-L',
                'profitLevel': 1.50000,
                'stopLevel': None,
                'size': 1.0,
                'level': 1.17667,
            },
        },
    }

    async def drain():
        async for _ev in broker._reconcile_snapshot(positions_by_deal, {}):
            pass

    asyncio.run(drain())

    sl_row = ctx.get_order(sl_coid)
    assert sl_row is not None, "SL row must remain in the store (audit trail)"
    assert sl_row.state == 'rejected', (
        f"pending-trail SL sibling of a rejected parent must be retired "
        f"to ``rejected`` so the engine's re-dispatch does not coexist "
        f"with the stale pending row. Got sl_row.state={sl_row.state!r} "
        f"— without the fix _trailing_activation_monitor would PUT "
        f"trailingStop=true against this row when the threshold crosses, "
        f"racing the freshly re-dispatched SL leg."
    )
    assert sl_row.closed_ts_ms is not None, (
        "retired pending-trail row must be physically closed so "
        "iter_live_orders / activation monitor skip it on subsequent "
        "polls"
    )

    # Audit event documents the retirement path. ``reason`` distinguishes
    # the pending-trail cleanup from the confirmed-sibling cleanup so
    # post-hoc debugging can trace which retirement path fired.
    audit_events = list(ctx.iter_events_by_kind_since(
        'bracket_sibling_retired_on_mixed_rejection', since_ts_ms=0,
    ))
    pending_trail_audit = [
        ev for ev in audit_events
        if ev.get('reason') == 'pending_trail_parent_rejected'
        and ev.get('sibling_coid') == sl_coid
    ]
    assert pending_trail_audit, (
        f"expected bracket_sibling_retired_on_mixed_rejection audit "
        f"event with reason='pending_trail_parent_rejected' for the "
        f"retired pending-trail SL coid; got events={audit_events!r}"
    )
    store.close()


def __test_modify_exit_tp_to_pending_trail_only_clears_profitLevel__(tmp_path):
    """An amend transitioning ``TP-only`` → ``pending-trail-only``
    must send ``profitLevel: None`` so Capital.com clears the broker-
    side TP.

    Capital.com preserves any field NOT mentioned in the PUT body, so
    leaving ``profitLevel`` out (the natural shape since the new
    intent carries no TP) keeps the OLD ``profitLevel`` live on the
    position. ``set_risk`` and the local TP leg state would record
    "no TP" while the broker still has the prior TP attached — the
    position can later close at a stale level the engine believes was
    removed, and the engine will not re-amend (Pine intent matches
    the local active intent).

    Additionally, the previously ``confirmed`` TP leg row must be
    retired (``set_order_state('rejected') + close_order(...)``). A
    ``confirmed`` leg row carries no ``exchange_order_id``, so
    :meth:`_reconcile_snapshot` cannot retire it via deal-id matching
    and :meth:`_resolve_bracket_leg_disposition` only revisits
    ``disposition_unknown`` rows. Without the retire BrokerStore
    advertises a phantom TP leg that no longer exists on the broker.
    Mirror of the SL retirement for ``trail_offset`` removal.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-pending-trail'},
        ('confirms/modify-pending-trail', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        tp_level=1.18000,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid = old_env.client_order_id('t')
    ctx.upsert_order(
        tp_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        tp_level=1.18000,
        extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    pre_tp = ctx.get_order(tp_coid)
    assert pre_tp is not None and pre_tp.closed_ts_ms is None, (
        "precondition: TP leg row must be live before the amend"
    )

    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0,
            trail_price=1.17800, trail_offset=0.00200,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(old_env, new_env))

    put_calls = [
        c for c in broker._calls
        if c[0] == 'positions/deal-L' and c[1] == 'put'
    ]
    assert len(put_calls) == 1, (
        f"expected exactly one PUT to the position so the broker "
        f"clears profitLevel; got calls={broker._calls!r}"
    )
    body = put_calls[0][2]
    assert body.get('profitLevel') is None and 'profitLevel' in body, (
        f"TP-removal amend must send ``profitLevel: None`` to clear "
        f"the broker-side TP — Capital.com preserves omitted fields, "
        f"so without the explicit null the old profitLevel stays "
        f"attached. Got body={body!r}"
    )

    tp_after = ctx.get_order(tp_coid)
    assert tp_after is not None, (
        "leg row must remain in the store (audit trail) — only its "
        "lifecycle fields are retired"
    )
    assert tp_after.closed_ts_ms is not None, (
        "removing the TP must close the prior TP leg row; otherwise "
        "BrokerStore reports a phantom TP leg the broker no longer "
        "enforces, misleading later _find_bracket_leg_row lookups, "
        "restart recovery, and natural-close bookkeeping that walks "
        "parent_deal_id"
    )
    assert tp_after.state == 'rejected', (
        f"retired TP leg state should be 'rejected' (matches the "
        f"existing _rollback_bracket_legs pattern); got "
        f"{tp_after.state!r}"
    )
    store.close()


def __test_modify_exit_trail_removal_retires_phantom_sl_leg_row__(tmp_path):
    """The trail-removal amend (``TP+native-trail`` → ``TP-only``)
    sends ``trailingStop: false`` to clear the broker-side stop, but
    the previously ``confirmed`` SL leg row would otherwise linger
    live in BrokerStore.

    ``confirmed`` bracket legs carry no ``exchange_order_id``, so
    :meth:`_reconcile_snapshot` cannot retire them via deal-id
    matching, and :meth:`_resolve_bracket_leg_disposition` only
    revisits ``disposition_unknown`` rows. Without an explicit
    teardown the leg sits in the store forever — a phantom protective
    leg the broker no longer enforces, available to mislead later
    leg lookups (``_find_bracket_leg_row``, restart recovery, and any
    natural-close bookkeeping that walks ``parent_deal_id``).
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-tp-only'},
        ('confirms/modify-tp-only', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        trailing_stop=True, trailing_distance=0.00200,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000, trail_offset=0.00200,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid = old_env.client_order_id('s')
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        trailing_stop=True, trailing_distance=0.00200,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    pre_sl = ctx.get_order(sl_coid)
    assert pre_sl is not None and pre_sl.closed_ts_ms is None, (
        "precondition: SL leg row must be live before the amend"
    )

    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(old_env, new_env))

    sl_after = ctx.get_order(sl_coid)
    assert sl_after is not None, (
        "leg row must remain in the store (audit trail) — only its "
        "lifecycle fields are retired"
    )
    assert sl_after.closed_ts_ms is not None, (
        "removing native trailing without replacement (TP+trail → "
        "TP-only) must close the prior SL leg row; otherwise "
        "BrokerStore reports a phantom protective leg the broker "
        "stopped enforcing when the PUT cleared trailingStop"
    )
    assert sl_after.state == 'rejected', (
        f"retired leg state should be 'rejected' (matches the existing "
        f"_rollback_bracket_legs pattern); got {sl_after.state!r}"
    )
    store.close()


def __test_modify_exit_tp_removal_clears_parent_tp_level__(tmp_path):
    """After a ``TP+SL`` → ``SL-only`` amend (TP removal), the parent
    entry row's durable ``tp_level`` MUST be ``None``.

    ``RunContext.set_risk`` is documented (storage.py docstring) to
    treat ``None`` as "leave unchanged" — passing ``tp=None`` is a
    no-op, so the parent entry row keeps the OLD ``tp_level`` even
    after the broker-side ``profitLevel: None`` PUT clears it. The
    leg row gets retired (separate fix), but BrokerStore's durable
    risk snapshot on the entry row diverges from Capital.com's
    actual state — misleading debug / analytics readers and any
    future diff/recovery code that walks the entry row's risk
    columns.

    Fix is an explicit ``upsert_order(coid, tp_level=None)`` after
    ``set_risk``, which writes SQL ``NULL`` (the ``None``-filter that
    blocks the equivalent ``set_risk(tp=None)`` is the only reason a
    direct call is needed).
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-sl-only'},
        ('confirms/modify-sl-only', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        tp_level=1.18000, sl_level=1.17000,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0,
            tp_price=1.18000, sl_price=1.17000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid = old_env.client_order_id('t')
    sl_coid = old_env.client_order_id('s')
    ctx.upsert_order(
        tp_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        tp_level=1.18000,
        extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        sl_level=1.17000,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )

    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.17000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(old_env, new_env))

    parent_after = ctx.get_order('coid-entry')
    assert parent_after is not None
    assert parent_after.tp_level is None, (
        f"after a TP-removal amend the parent entry row's ``tp_level`` "
        f"must be NULL — set_risk treats ``tp=None`` as no-op, so an "
        f"explicit upsert is needed to clear the stale value left over "
        f"from the prior bracket; got {parent_after.tp_level!r}"
    )
    # Untouched fields (sl_level still set) survive the amend.
    assert parent_after.sl_level == pytest.approx(1.17000), (
        f"sl_level was not part of the removal — must be preserved; "
        f"got {parent_after.sl_level!r}"
    )
    store.close()


def __test_modify_exit_trail_removal_clears_parent_trailing_distance__(tmp_path):
    """After a ``TP+native-trail`` → ``TP-only`` amend (trail removal),
    the parent entry row's durable ``trailing_distance`` MUST be
    ``None``.

    Same root cause as the TP-removal sibling test: ``set_risk`` drops
    ``trailing_distance=None`` as "leave unchanged", so the parent
    entry row keeps the OLD trailing distance even after the broker
    side cleared ``trailingStop`` and the SL leg row was retired.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-tp-only'},
        ('confirms/modify-tp-only', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        tp_level=1.18000,
        trailing_stop=True, trailing_distance=0.00200,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000, trail_offset=0.00200,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid = old_env.client_order_id('s')
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        trailing_stop=True, trailing_distance=0.00200,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )

    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(old_env, new_env))

    parent_after = ctx.get_order('coid-entry')
    assert parent_after is not None
    assert parent_after.trailing_distance is None, (
        f"after a trail-removal amend the parent entry row's "
        f"``trailing_distance`` must be NULL — set_risk treats "
        f"``trailing_distance=None`` as no-op, so an explicit upsert "
        f"is needed to clear the stale value; got "
        f"{parent_after.trailing_distance!r}"
    )
    # ``trailing_stop`` boolean: set_risk receives ``False`` here (not
    # ``None``) and writes it normally — covered by the existing
    # __test_modify_exit_native_trail_to_pending_clears_trailing_flag__
    # / __test_modify_exit_trailing_to_fixed_clears_entry_trailing_stop__
    # tests; this test focuses on the level/distance gap.
    assert parent_after.trailing_stop is False, (
        f"trailing_stop must be cleared too (already exercised by the "
        f"existing trailing-flag tests, asserted here for breadth); "
        f"got {parent_after.trailing_stop!r}"
    )
    store.close()


def __test_modify_exit_fixed_sl_removal_clears_broker_stopLevel__(tmp_path):
    """A ``TP+fixed-SL`` → ``TP-only`` amend must send
    ``stopLevel: None`` so Capital.com clears the broker-side fixed
    stop.

    Capital.com preserves any field NOT mentioned in the PUT body, so
    leaving ``stopLevel`` out (the natural shape since the new intent
    carries no SL) keeps the OLD ``stopLevel`` live on the position.
    The leg row gets retired (separate fix), but BrokerStore would
    record "no SL" while the broker still has the prior fixed stop
    attached — the position can later close at a stale level the
    engine believes was removed, and the engine will not re-amend
    (Pine intent matches the local active intent). Mirror of the
    existing TP-removal explicit clear.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-tp-only'},
        ('confirms/modify-tp-only', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        sl_level=1.17400, tp_level=1.18000,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid = old_env.client_order_id('s')
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(old_env, new_env))

    put_calls = [
        c for c in broker._calls
        if c[0] == 'positions/deal-L' and c[1] == 'put'
    ]
    assert len(put_calls) == 1, (
        f"expected exactly one PUT to the position so the broker clears "
        f"stopLevel; got calls={broker._calls!r}"
    )
    body = put_calls[0][2]
    assert body.get('stopLevel') is None and 'stopLevel' in body, (
        f"fixed-SL removal amend must send ``stopLevel: None`` to clear "
        f"the broker-side stop — Capital.com preserves omitted fields, "
        f"so without the explicit null the old stopLevel stays attached. "
        f"Got body={body!r}"
    )
    store.close()


def __test_modify_exit_fixed_sl_removal_retires_phantom_sl_leg_row__(tmp_path):
    """A ``TP+fixed-SL`` → ``TP-only`` amend must retire the prior SL
    leg row.

    The PUT body's ``stopLevel: None`` clear (separate fix) drops the
    broker-side stop, but the previously ``confirmed`` SL leg row would
    otherwise linger live: confirmed bracket legs carry no
    ``exchange_order_id``, so :meth:`_reconcile_snapshot` cannot retire
    them via deal-id matching, and
    :meth:`_resolve_bracket_leg_disposition` only revisits
    ``disposition_unknown`` rows. Without an explicit teardown the leg
    sits in BrokerStore forever — a phantom protective leg the broker
    no longer enforces, available to mislead later
    ``_find_bracket_leg_row`` lookups, restart recovery, and any
    natural-close bookkeeping that walks ``parent_deal_id``. Mirror of
    the native-trailing removal retirement.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-tp-only'},
        ('confirms/modify-tp-only', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        sl_level=1.17400, tp_level=1.18000,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid = old_env.client_order_id('s')
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    pre_sl = ctx.get_order(sl_coid)
    assert pre_sl is not None and pre_sl.closed_ts_ms is None, (
        "precondition: SL leg row must be live before the amend"
    )

    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(old_env, new_env))

    sl_after = ctx.get_order(sl_coid)
    assert sl_after is not None, (
        "leg row must remain in the store (audit trail) — only its "
        "lifecycle fields are retired"
    )
    assert sl_after.closed_ts_ms is not None, (
        "removing the fixed SL without replacement (TP+SL → TP-only) "
        "must close the prior SL leg row; otherwise BrokerStore "
        "reports a phantom protective leg the broker stopped enforcing "
        "when the PUT cleared stopLevel"
    )
    assert sl_after.state == 'rejected', (
        f"retired leg state should be 'rejected' (matches the existing "
        f"_rollback_bracket_legs pattern); got {sl_after.state!r}"
    )
    store.close()


def __test_modify_exit_pending_trail_removal_retires_phantom_sl_leg_row__(tmp_path):
    """A ``TP+pending-trail`` → ``TP-only`` amend must retire the
    prior pending-trail SL leg row.

    Pending trailing is purely local: the leg row is persisted with
    ``state='confirmed'`` and ``extras['trail_state']='pending'``,
    waiting for :meth:`_trailing_activation_monitor` to PUT
    ``trailingStop=true`` once the activation threshold is crossed.
    There is no broker-side leg, so the PUT body carries nothing on
    the stop side.

    Without the explicit retire, the SL row sits forever:
      * :meth:`_reconcile_snapshot` cannot retire it (no
        ``exchange_order_id``).
      * :meth:`_resolve_bracket_leg_disposition` only revisits
        ``disposition_unknown`` rows.
      * :meth:`_trailing_activation_monitor` would later activate the
        stale ``trail_state='pending'`` row and PUT a trailing stop
        Pine has already removed — the position would be silently
        protected with a stop the engine no longer tracks.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-tp-only'},
        ('confirms/modify-tp-only', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        tp_level=1.18000,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000,
            trail_price=1.17800, trail_offset=0.00200,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid = old_env.client_order_id('s')
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        trailing_distance=0.00200,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry',
                'trail_state': 'pending',
                'trail_activation_price': 1.17800,
                'trail_offset': 0.00200},
    )
    pre_sl = ctx.get_order(sl_coid)
    assert pre_sl is not None and pre_sl.closed_ts_ms is None, (
        "precondition: pending-trail SL leg row must be live"
    )

    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.18000,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(old_env, new_env))

    sl_after = ctx.get_order(sl_coid)
    assert sl_after is not None, (
        "leg row must remain in the store (audit trail) — only its "
        "lifecycle fields are retired"
    )
    assert sl_after.closed_ts_ms is not None, (
        "removing pending-trail without replacement (TP+pending-trail "
        "→ TP-only) must close the prior SL leg row; otherwise the "
        "trailing-activation monitor would later PUT a trailingStop "
        "Pine has already removed, leaving the position protected by "
        "a stop the engine no longer tracks"
    )
    assert sl_after.state == 'rejected', (
        f"retired leg state should be 'rejected'; got {sl_after.state!r}"
    )
    store.close()


def __test_modify_exit_pending_trail_only_to_empty_retires_sl_leg_row__(tmp_path):
    """A pending-trail-only exit removed entirely (no TP, no fixed SL,
    no replacement trail) must retire the prior SL leg row.

    The PUT body in this transition is empty: the prior pending-trail
    leg was purely local (the activation monitor had not yet PUT
    ``trailingStop=true``), so the broker has no stop to clear in the
    body, and the new intent has no leg to seed. Without an explicit
    early-return widening, the body-empty + needs_persist=False guard
    returns before the SL retirement branch runs — leaving the live
    SL row with ``trail_state='pending'`` in extras.

    :meth:`_trailing_activation_monitor` would then PUT
    ``trailingStop=true`` against that stale row when its activation
    threshold is crossed, attaching a stop Pine has already removed.

    Distinct from
    ``__test_modify_exit_pending_trail_removal_retires_phantom_sl_leg_row__``
    where the new intent keeps a TP — there the body still carries
    ``profitLevel`` and the early return does not fire.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0,
            trail_price=1.17800, trail_offset=0.00200,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    sl_coid = old_env.client_order_id('s')
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        trailing_distance=0.00200,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry',
                'trail_state': 'pending',
                'trail_activation_price': 1.17800,
                'trail_offset': 0.00200},
    )
    pre_sl = ctx.get_order(sl_coid)
    assert pre_sl is not None and pre_sl.closed_ts_ms is None, (
        "precondition: pending-trail SL leg row must be live"
    )

    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    asyncio.run(broker.modify_exit(old_env, new_env))

    sl_after = ctx.get_order(sl_coid)
    assert sl_after is not None, (
        "leg row must remain in the store (audit trail) — only its "
        "lifecycle fields are retired"
    )
    assert sl_after.closed_ts_ms is not None, (
        "removing pending-trail-only with no replacement (empty new "
        "exit) must close the prior SL leg row; otherwise the early "
        "return on body-empty + needs_persist=False would leave "
        "trail_state='pending' on the row and the activation monitor "
        "would later attach a trailing stop Pine has already removed"
    )
    assert sl_after.state == 'rejected', (
        f"retired leg state should be 'rejected'; got {sl_after.state!r}"
    )
    store.close()


def __test_modify_exit_tp_removal_put_timeout_flips_existing_tp__(tmp_path):
    """``TP+SL`` → ``SL-only`` amend with PUT timeout: the body's
    ``profitLevel: None`` clear may have landed on Capital.com before
    the timeout, so the existing TP leg row must flip to
    ``disposition_unknown`` for the snapshot reconciler to resolve.

    Without this the row stays ``confirmed`` with the OLD ``tp_level``
    forever — :meth:`_resolve_bracket_leg_disposition` only revisits
    ``disposition_unknown`` rows — leaving a phantom TP visible to
    ``_find_bracket_leg_row`` and natural-close bookkeeping. If the
    broker did apply the clear, the phantom is plain wrong; if it did
    not, the leg is still attached and the row should be promoted back
    to ``confirmed``. The reconciler decides by comparing
    ``row.tp_level`` against the parent's live ``profitLevel``.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('error', 'positions/deal-L', 'put'):
            httpx.TimeoutException("read timeout"),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        sl_level=1.17400, tp_level=1.17900,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid = old_env.client_order_id('t')
    sl_coid = old_env.client_order_id('s')
    ctx.upsert_order(
        tp_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        tp_level=1.17900,
        extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))

    tp_row = ctx.get_order(tp_coid)
    assert tp_row is not None and tp_row.closed_ts_ms is None, (
        "PUT timeout must NOT close the TP leg row — the broker may "
        "still be enforcing it; the snapshot reconcile decides"
    )
    assert tp_row.state == 'disposition_unknown', (
        f"TP-removal ambiguous PUT must flip the existing TP leg row "
        f"to disposition_unknown so _resolve_bracket_leg_disposition "
        f"can reconcile it against the parent's actual profitLevel; "
        f"got state={tp_row.state!r}"
    )
    store.close()


def __test_modify_exit_fixed_sl_removal_put_timeout_flips_existing_sl__(tmp_path):
    """``TP+SL`` → ``TP-only`` amend with PUT timeout: the body's
    ``stopLevel: None`` clear may have landed before the timeout, so
    the existing SL leg row must flip to ``disposition_unknown`` for
    the snapshot reconciler to resolve. Mirror of the TP-removal
    ambiguous-PUT contract.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('error', 'positions/deal-L', 'put'):
            httpx.TimeoutException("read timeout"),
    })
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        sl_level=1.17400, tp_level=1.17900,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    old_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    tp_coid = old_env.client_order_id('t')
    sl_coid = old_env.client_order_id('s')
    ctx.upsert_order(
        tp_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        tp_level=1.17900,
        extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    ctx.upsert_order(
        sl_coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
        pine_entry_id='Long', from_entry='Long',
        sl_level=1.17400,
        extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                'parent_coid': 'coid-entry'},
    )
    new_env = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Bracket', from_entry='Long', symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.17900,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )

    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))

    sl_row = ctx.get_order(sl_coid)
    assert sl_row is not None and sl_row.closed_ts_ms is None, (
        "PUT timeout must NOT close the SL leg row — the broker may "
        "still be enforcing it; the snapshot reconcile decides"
    )
    assert sl_row.state == 'disposition_unknown', (
        f"fixed-SL-removal ambiguous PUT must flip the existing SL leg "
        f"row to disposition_unknown so _resolve_bracket_leg_disposition "
        f"can reconcile it against the parent's actual stopLevel; "
        f"got state={sl_row.state!r}"
    )
    store.close()


def __test_process_activity_entry_fill_stamp_persists_before_yield__(tmp_path):
    """``entry_filled_at`` must be stamped BEFORE the entry-fill event
    is yielded.

    The ``activity_processed`` event log + cursor advance are durable
    by the time we reach the yield, so a crash or cancellation between
    the yield and the post-yield stamp would leave the activity deduped
    on restart but the row unmarked. A later ``USER`` / ``DEALER`` close
    for the same dealId would then fail the manual-close guard
    (:meth:`_activity_to_event`'s ``entry_already_filled`` check) and
    route as ``LegType.ENTRY`` — ``BrokerPosition.record_fill`` would
    ADD to the position instead of reducing it.

    Verification: inspect the row INSIDE the consumer's loop body for
    the entry event. With the stamp moved ahead of ``yield event``, the
    consumer sees ``entry_filled_at`` set on the same iteration; the
    legacy post-yield order would surface ``None`` here.
    """
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0, filled_qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')

    activity = {
        'dateUTC': '2026-04-21T09:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        'epic': 'EURUSD', 'direction': 'BUY',
        'size': 1.0, 'level': 1.17500,
    }

    async def drain_capturing_stamp():
        stamp_at_yield: list = []
        async for ev in broker._process_activity([activity]):
            if ev.leg_type == LegType.ENTRY:
                row = ctx.get_order('coid-entry')
                stamp_at_yield.append((row.extras or {}).get('entry_filled_at'))
        return stamp_at_yield

    stamps = asyncio.run(drain_capturing_stamp())
    assert len(stamps) == 1, (
        f"expected exactly one ENTRY event for the seeded activity, "
        f"got {len(stamps)}: {stamps!r}"
    )
    assert stamps[0] is not None, (
        "entry_filled_at must be persisted BEFORE _process_activity "
        "yields the entry-fill event; the activity_processed log is "
        "already durable at the yield point, so a crash/cancel between "
        "yield and the post-yield stamp would dedupe on restart but "
        "leave the row unmarked, mis-routing later USER/DEALER closes "
        "as LegType.ENTRY"
    )
    store.close()


def __test_process_activity_suppresses_already_recorded_entry_fill_replay__(tmp_path):
    """A restart must NOT re-emit an entry fill the venue-adopted
    position already includes.

    Repro (issue ``capitalcom.md`` — restart double-counts an adopted
    bracketed position): a prior process incarnation opened a 100-unit
    market position, ingested its entry fill via the activity stream
    (stamping ``entry_filled_at`` on the durable row), and stopped. On
    restart the engine's startup reconcile adopts the venue's 100-unit
    position; the first activity poll then re-serves the SAME entry-fill
    row (Capital.com keeps it in the 60s window and may backfill the
    ``level`` field, which changes the content-addressed fingerprint and
    so defeats ``seen_fingerprints`` dedup). Without the idempotency
    guard the replayed ENTRY fill flows to ``BrokerPosition.record_fill``
    and drives the local position from 100 to 200 while the venue holds
    100.

    Verification: a matched entry row that already carries
    ``entry_filled_at`` must NOT yield an ENTRY fill event, yet the
    activity must still be marked durable (fingerprint recorded, cursor
    advanced) so it is not re-evaluated forever.
    """
    broker, store, ctx = _make_broker(tmp_path)
    # Durable row from the prior incarnation: filled market entry with
    # the entry-fill breadcrumb already persisted.
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=100.0,
        filled_qty=100.0, state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500,
                'entry_filled_at': 1700000000.0},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')

    # The same entry-fill activity re-served on the post-restart poll,
    # with the venue having backfilled ``level`` (so the fingerprint
    # differs from whatever a prior seen_fingerprints entry held). The
    # measured payload carries the trade direction in ``details``; the
    # row's own direction is what marks it as the entry, not a close.
    activity = {
        'dateUTC': '2026-04-21T09:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'SYSTEM',
        'epic': 'EURUSD',
        'details': {'direction': 'BUY', 'size': 100.0, 'level': 1.17512},
    }
    fingerprint = _activity_fingerprint(activity)

    async def drain():
        events = []
        async for ev in broker._process_activity([activity]):
            events.append(ev)
        return events

    events = asyncio.run(drain())

    assert not events, (
        f"an entry fill the adopted position already includes must NOT "
        f"be re-emitted on restart (would double-count 100 -> 200), nor "
        f"read as a close; got {events!r}"
    )
    # Durability: the replayed activity must still be deduped so it is
    # not re-evaluated on every subsequent poll.
    cursor = broker._activity_cursor
    assert fingerprint in cursor.seen_fingerprints, (
        "the suppressed entry-fill replay must still be marked seen so "
        "the next poll does not re-evaluate it"
    )
    store.close()


def __test_process_activity_close_breadcrumb_persists_before_yield__(tmp_path):
    """The close-event breadcrumb (``close_event_yielded_at`` for the
    partial / race case, ``natural_close_at`` for the full close)
    must be stamped BEFORE :meth:`_process_activity` yields the event.

    The ``activity_processed`` event log + cursor advance run before
    ``yield event``, so a crash or cancellation between the yield and
    the legacy post-yield stamp would leave the activity deduped on
    restart but the breadcrumb missing. The next poll's
    :meth:`_reconcile_snapshot` would then see the entry row's
    ``dealId`` missing from ``/positions``, stamp
    ``missing_pending_since`` on it, and
    :meth:`_missing_pending_tracker` eventually raises a false
    :class:`UnexpectedCancelError` — the bot halts on what should
    have been a clean natural close.

    Verification: inspect the row INSIDE the consumer's loop body for
    the close event. With the stamp moved ahead of ``yield event``,
    the consumer sees ``close_event_yielded_at`` set on the same
    iteration; the legacy post-yield order would surface ``None``.
    """
    broker, store, ctx = _make_broker(tmp_path)
    quarantined = _capture_quarantine(broker)
    # Pre-stamped entry row: subsequent USER activity classifies as a
    # manual close (LegType.CLOSE) rather than another entry.
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=2.0, filled_qty=2.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500,
                'entry_filled_at': 1700000000.0},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')

    # Partial close: USER reduced the deal from 2.0 to 1.0. The deal
    # is still present in the snapshot at size > 0, so the close
    # branch must stamp ``close_event_yielded_at`` (NOT
    # ``natural_close_at``) — the OCA bracket stays attached to the
    # remaining 1.0 exposure.
    activity = {
        'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        'epic': 'EURUSD', 'direction': 'SELL',
        'size': 1.0, 'level': 1.17600,
    }
    positions_by_deal = {
        'deal-L': {
            'position': {
                'dealId': 'deal-L', 'size': 1.0, 'level': 1.17500,
            },
        },
    }

    async def drain_capturing_breadcrumb():
        breadcrumbs: list = []
        async for ev in broker._process_activity(
                [activity], positions_by_deal,
        ):
            if ev.leg_type == LegType.CLOSE:
                row = ctx.get_order('coid-entry')
                bx = row.extras or {}
                breadcrumbs.append({
                    'close_event_yielded_at': bx.get('close_event_yielded_at'),
                    'natural_close_at': bx.get('natural_close_at'),
                })
        return breadcrumbs

    bcs = asyncio.run(drain_capturing_breadcrumb())
    assert len(bcs) == 1, (
        f"expected exactly one CLOSE event for the seeded partial-close "
        f"activity, got {len(bcs)}: {bcs!r}"
    )
    assert bcs[0]['close_event_yielded_at'] is not None, (
        "close_event_yielded_at must be persisted BEFORE "
        "_process_activity yields the close event; the activity_processed "
        "log is already durable at the yield point, so a crash/cancel "
        "between yield and the post-yield stamp would dedupe on restart "
        "but leave the breadcrumb missing — _reconcile_snapshot would "
        "then stamp missing_pending_since on the now-vanished dealId "
        "and _missing_pending_tracker eventually raises a false "
        "UnexpectedCancelError"
    )
    # Defensive: partial close (deal still alive) must NOT stamp
    # natural_close_at — that would orphan the remaining exposure.
    assert bcs[0]['natural_close_at'] is None, (
        f"partial close (deal still present at size > 0) must use the "
        f"close_event_yielded_at breadcrumb, NOT natural_close_at; got "
        f"natural_close_at={bcs[0]['natural_close_at']!r}"
    )
    # No own close explains the USER close: it is booked, then reported.
    assert len(quarantined) == 1
    store.close()


def __test_process_activity_natural_close_stamp_persists_before_yield__(tmp_path):
    """``_close_bracket_after_natural_close`` (full natural close
    teardown) must run BEFORE :meth:`_process_activity` yields, by the
    same reasoning as the partial-close breadcrumb: the
    ``activity_processed`` log + cursor advance are durable at the
    yield point, so a crash between yield and the legacy post-yield
    stamp leaves the activity deduped on restart but the entry's
    ``natural_close_at`` unmarked, routing the now-vanished dealId
    into ``missing_pending_since`` / :class:`UnexpectedCancelError`.
    """
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0, filled_qty=1.0,
        state='confirmed', pine_entry_id='Long',
        exchange_order_id='deal-L',
        extras={'kind': 'position', 'confirm_level': 1.17500,
                'entry_filled_at': 1700000000.0},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')

    # TP fill: deal is fully gone from the snapshot — must trigger the
    # natural-close teardown branch.
    activity = {
        'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'TP',
        'epic': 'EURUSD', 'direction': 'SELL',
        'size': 1.0, 'level': 1.17800,
    }
    positions_by_deal: dict[str, dict] = {}

    async def drain_capturing_stamp():
        stamps: list = []
        async for ev in broker._process_activity(
                [activity], positions_by_deal,
        ):
            if ev.leg_type == LegType.TAKE_PROFIT:
                row = ctx.get_order('coid-entry')
                stamps.append((row.extras or {}).get('natural_close_at'))
        return stamps

    stamps = asyncio.run(drain_capturing_stamp())
    assert len(stamps) == 1, (
        f"expected exactly one TP event for the seeded activity, "
        f"got {len(stamps)}: {stamps!r}"
    )
    assert stamps[0] is not None, (
        "natural_close_at must be persisted BEFORE _process_activity "
        "yields the TP event; the activity_processed log is already "
        "durable at the yield point, so a crash/cancel between yield "
        "and the post-yield _close_bracket_after_natural_close call "
        "would dedupe on restart but leave the entry row unmarked, "
        "letting _reconcile_snapshot stamp missing_pending_since on "
        "the now-vanished dealId — _missing_pending_tracker would "
        "eventually raise a false UnexpectedCancelError"
    )
    store.close()


# ---------------------------------------------------------------------------
# Session refresh — proactive + reactive coverage of the ~1h Capital.com
# session cap (undocumented hard expiry; the 10-min "inactivity TTL" docs
# don't surface it. Observed in live trading after the bot ran ~1h05m and
# every subsequent reconnect failed with error.invalid.session.token).
# ---------------------------------------------------------------------------


class _MockHttpResponse:
    """Minimal stand-in for ``httpx.Response`` for ``__call__`` unit tests."""

    def __init__(self, status_code: int, json_body: dict,
                 headers: dict | None = None):
        self.status_code = status_code
        self._json = json_body
        self.headers = headers or {}
        self.text = json.dumps(json_body)

    @property
    def is_error(self) -> bool:
        return self.status_code >= 400

    def json(self) -> dict:
        return self._json


def _make_jwt(payload: dict) -> str:
    """Build an unsigned JWT-shaped string for testing the JWT parser."""
    from base64 import urlsafe_b64encode
    header = urlsafe_b64encode(b'{"alg":"none","typ":"JWT"}').rstrip(b'=').decode()
    body = urlsafe_b64encode(json.dumps(payload).encode()).rstrip(b'=').decode()
    return f"{header}.{body}.signature"


def __test_extract_jwt_expiry_returns_exp_claim__():
    from pynecore_capitalcom.helpers import _extract_jwt_expiry
    token = _make_jwt({'exp': 1234567890, 'sub': 'user'})
    assert _extract_jwt_expiry(token) == 1234567890.0


def __test_extract_jwt_expiry_returns_none_for_non_jwt__():
    from pynecore_capitalcom.helpers import _extract_jwt_expiry
    assert _extract_jwt_expiry('opaque-session-id-12345') is None
    assert _extract_jwt_expiry('') is None
    assert _extract_jwt_expiry(None) is None
    assert _extract_jwt_expiry('not.valid.jwt') is None
    token_no_exp = _make_jwt({'sub': 'user'})
    assert _extract_jwt_expiry(token_no_exp) is None


# noinspection PyProtectedMember
def __test_compute_token_expiry_falls_back_to_hardcoded_when_opaque__():
    from time import time as epoch_time

    from pynecore_capitalcom.rest import _SESSION_REFRESH_FALLBACK_S
    broker = _FakeBroker(config=_make_config())
    now = epoch_time()
    broker._security_token_deadline = broker._token_deadline(
        'opaque-x-security-token', now,
    )
    broker._cst_token_deadline = broker._token_deadline(
        'opaque-cst-token', now,
    )
    expiry = broker._compute_token_expiry()
    assert expiry == now + _SESSION_REFRESH_FALLBACK_S


# noinspection PyProtectedMember
def __test_compute_token_expiry_uses_min_jwt_exp__():
    """The session is only as fresh as the earlier-expiring token."""
    broker = _FakeBroker(config=_make_config())
    broker._security_token_deadline = broker._token_deadline(
        _make_jwt({'exp': 2000000000}), 0.0,
    )
    broker._cst_token_deadline = broker._token_deadline(
        _make_jwt({'exp': 1900000000}), 0.0,
    )
    assert broker._compute_token_expiry() == 1900000000.0


# noinspection PyProtectedMember
def __test_compute_token_expiry_mixed_jwt_and_opaque_uses_opaque_cap__():
    """A far-future JWT must not mask an opaque token's hard cap."""
    from time import time as epoch_time

    from pynecore_capitalcom.rest import _SESSION_REFRESH_FALLBACK_S
    broker = _FakeBroker(config=_make_config())
    now = epoch_time()
    broker._security_token_deadline = broker._token_deadline(
        _make_jwt({'exp': 2000000000}), now,
    )
    broker._cst_token_deadline = broker._token_deadline(
        'opaque-cst-token', now,
    )
    expiry = broker._compute_token_expiry()
    assert expiry == now + _SESSION_REFRESH_FALLBACK_S


# noinspection PyProtectedMember
def __test_partial_opaque_rotation_preserves_unchanged_deadline__(monkeypatch):
    """Rotating only X-SECURITY-TOKEN must not slide the unchanged opaque CST forward.

    Regression: ``_compute_token_expiry`` used to recompute both opaque
    deadlines from ``epoch_time()`` on every rotation, so a partial
    header rotation at t=30min would push the unchanged CST's deadline
    from t=50min to t=80min, defeating proactive refresh.
    """

    broker = _FakeBroker(config=_make_config())

    class _StubResponse:
        is_error = False
        status_code = 200

        def __init__(self, headers: dict):
            self.headers = headers

        def json(self):
            return {'ok': True}

    # Establish initial session at t=t0: both opaque tokens issued together.
    t0 = 1_000_000.0
    monkeypatch.setattr('pynecore_capitalcom.rest.epoch_time', lambda: t0)
    monkeypatch.setattr(_HTTP_CLIENT, 'get', lambda url, **_kw: _StubResponse(
        {'X-SECURITY-TOKEN': 'sec-A', 'CST': 'cst-B'},
    ))
    broker('any/endpoint', method='get')
    cst_deadline_after_login = broker._cst_token_deadline

    # At t=t0+30min, only X-SECURITY-TOKEN rotates. CST is the same.
    monkeypatch.setattr('pynecore_capitalcom.rest.epoch_time',
                        lambda: t0 + 30 * 60)
    monkeypatch.setattr(_HTTP_CLIENT, 'get', lambda url, **_kw: _StubResponse(
        {'X-SECURITY-TOKEN': 'sec-A-prime', 'CST': 'cst-B'},
    ))
    broker('any/endpoint', method='get')

    assert broker._cst_token_deadline == cst_deadline_after_login
    # And the session expiry reflects the earlier (unchanged CST) deadline.
    assert broker._session_token_expiry_ts == cst_deadline_after_login


def __test_concurrent_refresh_response_does_not_roll_back_fresh_tokens__(monkeypatch):
    """A slow response that returns AFTER another worker has refreshed
    the session must not overwrite the freshly issued tokens, even when
    the response carries server-rotated headers of its own.

    Regression: the rotation handler used to compare against the live
    attribute (always "current") instead of the request-time snapshot
    and apply rotation unconditionally — so a stale response could
    silently roll the session back to expiring tokens.
    """
    from time import time as _time

    broker = _FakeBroker(config=_make_config())
    broker.security_token = 'sec-old'
    broker.cst_token = 'cst-old'
    fresh = _time() + 3600
    broker._security_token_deadline = fresh
    broker._cst_token_deadline = fresh
    broker._session_token_expiry_ts = fresh

    class _StubResponse:
        is_error = False
        status_code = 200
        headers = {
            'X-SECURITY-TOKEN': 'sec-server-rotated',
            'CST': 'cst-server-rotated',
        }

        def json(self):
            return {'ok': True}

    advanced = fresh + 7200

    def _stub(url, **_kw):
        # Concurrent refresh advances the session while this request is
        # in flight: another worker called create_session and installed
        # fresh tokens before our response arrives. ``create_session``
        # increments ``_session_generation`` as part of its bootstrap
        # rotation handler, so the simulation must mirror that — without
        # the bump the discard would (correctly, in the new generation
        # model) treat the response as a peer rotation and apply it.
        broker.security_token = 'sec-NEW'
        broker.cst_token = 'cst-NEW'
        broker._security_token_deadline = advanced
        broker._cst_token_deadline = advanced
        broker._session_token_expiry_ts = advanced
        broker._session_generation += 1
        return _StubResponse()

    monkeypatch.setattr(_HTTP_CLIENT, 'get', _stub)
    broker('any/endpoint', method='get')

    assert broker.security_token == 'sec-NEW'
    assert broker.cst_token == 'cst-NEW'
    assert broker._security_token_deadline == advanced
    assert broker._cst_token_deadline == advanced


def __test_concurrent_normal_request_rotation_is_not_discarded__(monkeypatch):
    """Two concurrent normal requests both rotating tokens must NOT lose
    the second response's rotation — they share a session generation,
    so last-writer-wins is the correct rule.

    Regression: an earlier fix used a snapshot-token guard
    (``self.security_token != req_security_token`` → discard) which
    couldn't tell apart "another worker created a fresh session" (drop
    the late response) from "another worker rotated via a peer normal
    response" (keep both rotations) — and dropped the second rotation,
    silently keeping the broker on a stale-but-newer token.
    """
    from time import time as _time

    broker = _FakeBroker(config=_make_config())
    broker.security_token = 'sec-X'
    broker.cst_token = 'cst-X'
    fresh = _time() + 3600
    broker._security_token_deadline = fresh
    broker._cst_token_deadline = fresh
    broker._session_token_expiry_ts = fresh

    class _StubResponse:
        is_error = False
        status_code = 200
        headers = {
            'X-SECURITY-TOKEN': 'sec-Z',
            'CST': 'cst-Z',
        }

        def json(self):
            return {'ok': True}

    def _stub(url, **_kw):
        # Simulate a peer normal request that already rotated the
        # session before our response arrives. Crucially this is NOT a
        # bootstrap login, so ``_session_generation`` stays put.
        broker.security_token = 'sec-Y'
        broker.cst_token = 'cst-Y'
        return _StubResponse()

    monkeypatch.setattr(_HTTP_CLIENT, 'get', _stub)
    broker('any/endpoint', method='get')

    # Our own rotation header (Z) is the latest valid one — the snapshot
    # guard used to throw it away on a token-mismatch, leaving the
    # broker on Y.
    assert broker.security_token == 'sec-Z'
    assert broker.cst_token == 'cst-Z'


def __test_create_session_keeps_old_tokens_visible_during_login__(monkeypatch):
    """While ``create_session`` runs, the existing CST / X-SECURITY-TOKEN
    must remain readable by concurrent observers (e.g. the WebSocket
    ping loop in ``streaming._send``). Bootstrap requests skip auth
    headers in ``__call__``, so the class state must not be wiped.

    Regression: an earlier fix nulled the tokens at the top of
    ``create_session``, opening a window where ``_send`` would push
    pings with ``cst=None`` / ``securityToken=None`` and get the live
    stream rejected.
    """
    from time import time as _time

    broker = _FakeBroker(config=_make_config())
    broker.security_token = 'sec-old'
    broker.cst_token = 'cst-old'
    fresh = _time() + 3600
    broker._security_token_deadline = fresh
    broker._cst_token_deadline = fresh
    broker._session_token_expiry_ts = fresh

    observed: list[tuple] = []

    class _EncryptionKeyResponse:
        is_error = False
        status_code = 200
        headers: dict = {}

        def json(self):
            return {'encryptionKey': 'fake-key', 'timeStamp': 12345}

    class _SessionResponse:
        is_error = False
        status_code = 200
        headers = {'X-SECURITY-TOKEN': 'sec-NEW', 'CST': 'cst-NEW'}

        def json(self):
            return {}

    def _stub_get(url, **_kw):
        observed.append(('get', broker.security_token, broker.cst_token))
        return _EncryptionKeyResponse()

    def _stub_post(url, **_kw):
        observed.append(('post', broker.security_token, broker.cst_token))
        return _SessionResponse()

    monkeypatch.setattr(_HTTP_CLIENT, 'get', _stub_get)
    monkeypatch.setattr(_HTTP_CLIENT, 'post', _stub_post)
    monkeypatch.setattr('pynecore_capitalcom.rest.encrypt_password',
                        lambda *_a, **_kw: 'fake-encrypted')

    broker.create_session()

    assert observed == [
        ('get', 'sec-old', 'cst-old'),
        ('post', 'sec-old', 'cst-old'),
    ]
    assert broker.security_token == 'sec-NEW'
    assert broker.cst_token == 'cst-NEW'


# noinspection PyProtectedMember
@pytest.mark.parametrize('first_path', ['direct', 'refresh'])
def __test_concurrent_login_paths_coalesce_without_deadlock__(monkeypatch, first_path):
    """Direct and stale-refresh login paths must share one bootstrap attempt.

    The queued path waits on the per-instance refresh lock without holding
    ``_session_lock``. After the first login installs a new generation, the
    second path must return without a redundant rate-limited login.
    """
    broker = _FakeBroker(config=_make_config(
        api_key=f'concurrency-test-key-{first_path}',
    ))
    broker.security_token = 'sec-old'
    broker.cst_token = 'cst-old'
    broker._session_token_expiry_ts = 1.0

    bootstrap_started = threading.Event()
    release_bootstrap = threading.Event()
    queued_waiting = threading.Event()
    first_completed = threading.Event()
    second_completed = threading.Event()
    errors: list[BaseException] = []
    calls: list[str] = []
    second_path = 'refresh' if first_path == 'direct' else 'direct'
    first_thread_name = f'capital-{first_path}-first'
    second_thread_name = f'capital-{second_path}-second'

    class _SignalingCondition(threading.Condition):
        def wait(self, timeout=None):
            if threading.current_thread().name == second_thread_name:
                queued_waiting.set()
            return super().wait(timeout)

    class _EncryptionKeyResponse:
        is_error = False
        status_code = 200
        headers: dict = {}

        @staticmethod
        def json():
            return {'encryptionKey': 'fake-key', 'timeStamp': 12345}

    class _SessionResponse:
        is_error = False
        status_code = 200
        headers = {'X-SECURITY-TOKEN': 'sec-new', 'CST': 'cst-new'}

        @staticmethod
        def json():
            return {'currentAccountId': 'account-1'}

    def fake_get(_url, **_kwargs):
        calls.append('get')
        bootstrap_started.set()
        if not release_bootstrap.wait(5.0):
            raise TimeoutError('bootstrap release was not signaled')
        return _EncryptionKeyResponse()

    def fake_post(_url, **_kwargs):
        calls.append('post')
        return _SessionResponse()

    def run_path(path, completed):
        try:
            if path == 'direct':
                broker.create_session()
            else:
                broker._refresh_session_if_stale()
        except BaseException as exc:
            errors.append(exc)
        finally:
            completed.set()

    broker._session_refresh_condition = _SignalingCondition(
        broker._session_refresh_lock
    )
    monkeypatch.setattr(_HTTP_CLIENT, 'get', fake_get)
    monkeypatch.setattr(_HTTP_CLIENT, 'post', fake_post)
    monkeypatch.setattr(
        'pynecore_capitalcom.rest.encrypt_password',
        lambda *_args, **_kwargs: 'fake-encrypted',
    )

    first_thread = threading.Thread(
        target=run_path,
        args=(first_path, first_completed),
        name=first_thread_name,
        daemon=True,
    )
    second_thread = threading.Thread(
        target=run_path,
        args=(second_path, second_completed),
        name=second_thread_name,
        daemon=True,
    )
    first_thread.start()
    assert bootstrap_started.wait(5.0)
    second_thread.start()
    assert queued_waiting.wait(5.0)
    release_bootstrap.set()

    assert first_completed.wait(5.0)
    assert second_completed.wait(5.0)
    assert errors == []
    assert calls == ['get', 'post']
    assert broker.security_token == 'sec-new'
    assert broker.cst_token == 'cst-new'
    assert broker._session_generation == 1
    assert broker.account_id == 'capitalcom-demo-account-1'


# noinspection PyProtectedMember
def __test_direct_login_coalesces_after_owner_installs_session__(monkeypatch):
    """An active login remains the owner after token generation advances."""
    broker = _FakeBroker(config=_make_config(
        api_key='late-concurrency-test-key',
    ))
    broker.security_token = 'sec-old'
    broker.cst_token = 'cst-old'
    broker._session_token_expiry_ts = 1.0

    login_installed = threading.Event()
    release_owner = threading.Event()
    direct_waiting = threading.Event()
    refresh_completed = threading.Event()
    direct_completed = threading.Event()
    errors: list[BaseException] = []
    calls: list[str] = []

    class _SignalingCondition(threading.Condition):
        def wait(self, timeout=None):
            if threading.current_thread().name == 'capital-late-direct':
                direct_waiting.set()
            return super().wait(timeout)

    original_login = broker._perform_session_login

    def perform_and_pause():
        original_login()
        login_installed.set()
        if not release_owner.wait(5.0):
            raise TimeoutError('login owner release was not signaled')

    def fake_get(_url, **_kwargs):
        calls.append('get')
        return _MockHttpResponse(
            200,
            {'encryptionKey': 'fake-key', 'timeStamp': 12345},
        )

    def fake_post(_url, **_kwargs):
        calls.append('post')
        return _MockHttpResponse(
            200,
            {'currentAccountId': 'account-1'},
            {'X-SECURITY-TOKEN': 'sec-new', 'CST': 'cst-new'},
        )

    def run_refresh():
        try:
            broker._refresh_session_if_stale()
        except BaseException as exc:
            errors.append(exc)
        finally:
            refresh_completed.set()

    def run_direct():
        try:
            broker.create_session()
        except BaseException as exc:
            errors.append(exc)
        finally:
            direct_completed.set()

    broker._session_refresh_condition = _SignalingCondition(
        broker._session_refresh_lock
    )
    monkeypatch.setattr(broker, '_perform_session_login', perform_and_pause)
    monkeypatch.setattr(_HTTP_CLIENT, 'get', fake_get)
    monkeypatch.setattr(_HTTP_CLIENT, 'post', fake_post)
    monkeypatch.setattr(
        'pynecore_capitalcom.rest.encrypt_password',
        lambda *_args, **_kwargs: 'fake-encrypted',
    )

    refresh_thread = threading.Thread(
        target=run_refresh,
        name='capital-refresh-owner',
        daemon=True,
    )
    direct_thread = threading.Thread(
        target=run_direct,
        name='capital-late-direct',
        daemon=True,
    )
    refresh_thread.start()
    assert login_installed.wait(5.0)
    direct_thread.start()
    assert direct_waiting.wait(5.0)
    release_owner.set()

    assert refresh_completed.wait(5.0)
    assert direct_completed.wait(5.0)
    assert errors == []
    assert calls == ['get', 'post']
    assert broker.security_token == 'sec-new'
    assert broker.cst_token == 'cst-new'
    assert broker._session_generation == 1
    assert broker._session_login_completion == 1
    assert broker.account_id == 'capitalcom-demo-account-1'


# noinspection PyProtectedMember
def __test_queued_login_retries_after_owner_failure__(monkeypatch):
    """A failed login owner must hand ownership to the next queued caller."""
    broker = _FakeBroker(config=_make_config())
    first_attempt_started = threading.Event()
    release_first_attempt = threading.Event()
    second_waiting = threading.Event()
    first_completed = threading.Event()
    second_completed = threading.Event()
    errors: list[BaseException] = []
    attempts = 0

    class _SignalingCondition(threading.Condition):
        def wait(self, timeout=None):
            if threading.current_thread().name == 'capital-login-retry':
                second_waiting.set()
            return super().wait(timeout)

    def perform_session_login():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            first_attempt_started.set()
            if not release_first_attempt.wait(5.0):
                raise TimeoutError('failed login release was not signaled')
            raise CapitalComError('first login failed')
        with broker._session_lock:
            broker.security_token = 'sec-new'
            broker.cst_token = 'cst-new'
            broker._session_generation += 1

    def run_login(completed):
        try:
            broker.create_session()
        except BaseException as exc:
            errors.append(exc)
        finally:
            completed.set()

    broker._session_refresh_condition = _SignalingCondition(
        broker._session_refresh_lock
    )
    monkeypatch.setattr(
        broker,
        '_perform_session_login',
        perform_session_login,
    )

    first = threading.Thread(
        target=run_login,
        args=(first_completed,),
        name='capital-login-owner',
        daemon=True,
    )
    second = threading.Thread(
        target=run_login,
        args=(second_completed,),
        name='capital-login-retry',
        daemon=True,
    )
    first.start()
    assert first_attempt_started.wait(5.0)
    second.start()
    assert second_waiting.wait(5.0)
    release_first_attempt.set()

    assert first_completed.wait(5.0)
    assert second_completed.wait(5.0)
    assert len(errors) == 1
    assert isinstance(errors[0], CapitalComError)
    assert attempts == 2
    assert broker.security_token == 'sec-new'
    assert broker.cst_token == 'cst-new'
    assert broker._session_generation == 1
    assert broker._session_login_completion == 1


def __test_call_does_not_recurse_when_bootstrap_returns_session_token_error__(monkeypatch):
    """A bootstrap endpoint returning ``error.invalid.session.token`` must
    surface the error directly, never recurse via ``create_session``.

    Regression: the recovery branch used to retry every endpoint, including
    ``session/encryptionKey`` and ``session``, which ``create_session``
    itself calls with ``_level=0`` — so a stale-token failure on bootstrap
    triggered ``create_session`` → bootstrap → recovery → ``create_session``
    until ``RecursionError``.
    """

    broker = _FakeBroker(config=_make_config())

    class _StubResponse:
        is_error = True
        status_code = 400
        headers: dict = {}

        def json(self):
            return {'errorCode': 'error.invalid.session.token'}

    call_count = [0]

    def _stub(url, **_kw):
        call_count[0] += 1
        return _StubResponse()

    monkeypatch.setattr(_HTTP_CLIENT, 'get', _stub)
    monkeypatch.setattr(_HTTP_CLIENT, 'post', _stub)

    with pytest.raises(CapitalComError):
        broker.create_session()
    # First bootstrap call fails → CapitalComError. No retry, no recursion.
    assert call_count[0] == 1


# noinspection PyProtectedMember
def __test_refresh_session_if_stale_skips_when_fresh__(monkeypatch):
    from time import time as epoch_time
    broker = _FakeBroker(config=_make_config())
    broker._session_token_expiry_ts = epoch_time() + 3600
    refresh_called: list = []
    monkeypatch.setattr(broker, '_perform_session_login',
                        lambda: refresh_called.append(True))
    broker._refresh_session_if_stale()
    assert refresh_called == []


# noinspection PyProtectedMember
def __test_refresh_session_if_stale_triggers_inside_safety_window__(monkeypatch):
    """Within 5 min of expiry the refresh fires."""
    from time import time as epoch_time
    broker = _FakeBroker(config=_make_config())
    broker._session_token_expiry_ts = epoch_time() + 60
    refresh_called: list = []
    monkeypatch.setattr(broker, '_perform_session_login',
                        lambda: refresh_called.append(True))
    broker._refresh_session_if_stale()
    assert refresh_called == [True]


# noinspection PyProtectedMember
def __test_refresh_session_if_stale_skips_when_no_session__(monkeypatch):
    """expiry==0.0 means no session yet — caller will create it on demand."""
    broker = _FakeBroker(config=_make_config())
    broker._session_token_expiry_ts = 0.0
    refresh_called: list = []
    monkeypatch.setattr(broker, '_perform_session_login',
                        lambda: refresh_called.append(True))
    broker._refresh_session_if_stale()
    assert refresh_called == []


# noinspection PyProtectedMember
def __test_call_reactive_retry_on_invalid_session_token__(monkeypatch):
    """error.invalid.session.token triggers create_session + retry with fresh tokens."""
    broker = _FakeBroker(config=_make_config())
    broker.security_token = 'old-x-sec'
    broker.cst_token = 'old-cst'
    broker._session_token_expiry_ts = 0.0  # no proactive refresh path

    def fake_create_session():
        broker.security_token = 'new-x-sec'
        broker.cst_token = 'new-cst'
    monkeypatch.setattr(broker, '_perform_session_login', fake_create_session)

    responses = [
        _MockHttpResponse(401, {'errorCode': 'error.invalid.session.token'}),
        _MockHttpResponse(200, {'positions': []}, {}),
    ]
    captured_csts: list[str] = []

    def fake_get(url, **kwargs):
        captured_csts.append(kwargs['headers'].get('CST', ''))
        return responses.pop(0)
    monkeypatch.setattr(_HTTP_CLIENT, 'get', fake_get)

    result = broker('positions', method='get')
    assert result == {'positions': []}
    assert captured_csts == ['old-cst', 'new-cst']


def __test_call_reactive_retry_on_session_expired__(monkeypatch):
    """error.security.session-expired re-creates the session and retries like an invalid token."""
    broker = _FakeBroker(config=_make_config())
    broker.security_token = 'old-x-sec'
    broker.cst_token = 'old-cst'
    broker._session_token_expiry_ts = 0.0  # no proactive refresh path

    def fake_create_session():
        broker.security_token = 'new-x-sec'
        broker.cst_token = 'new-cst'
    monkeypatch.setattr(broker, '_perform_session_login', fake_create_session)

    responses = [
        _MockHttpResponse(401, {'errorCode': 'error.security.session-expired'}),
        _MockHttpResponse(200, {'positions': []}, {}),
    ]
    captured_csts: list[str] = []

    def fake_get(url, **kwargs):
        captured_csts.append(kwargs['headers'].get('CST', ''))
        return responses.pop(0)
    monkeypatch.setattr(_HTTP_CLIENT, 'get', fake_get)

    result = broker('positions', method='get')
    assert result == {'positions': []}
    assert captured_csts == ['old-cst', 'new-cst']


def __test_call_reactive_retry_on_unseen_security_code__(monkeypatch):
    """A never-seen ``error.security.*`` code takes the same re-login + retry path."""
    broker = _FakeBroker(config=_make_config())
    broker.security_token = 'old-x-sec'
    broker.cst_token = 'old-cst'
    broker._session_token_expiry_ts = 0.0  # no proactive refresh path

    def fake_create_session():
        broker.security_token = 'new-x-sec'
        broker.cst_token = 'new-cst'
    monkeypatch.setattr(broker, '_perform_session_login', fake_create_session)

    responses = [
        _MockHttpResponse(401, {'errorCode': 'error.security.token-revoked'}),
        _MockHttpResponse(200, {'positions': []}, {}),
    ]
    captured_csts: list[str] = []

    def fake_get(url, **kwargs):
        captured_csts.append(kwargs['headers'].get('CST', ''))
        return responses.pop(0)
    monkeypatch.setattr(_HTTP_CLIENT, 'get', fake_get)

    result = broker('positions', method='get')
    assert result == {'positions': []}
    assert captured_csts == ['old-cst', 'new-cst']


def __test_is_session_error_matches_the_session_family_only__():
    """The predicate covers every observed session code plus unseen variants, nothing else."""
    for code in (
        'error.security.client-token-missing',
        'error.null.client.token',
        'error.invalid.session.token',
        'error.security.session-expired',
        'error.security.token-revoked',
        'error.session.not-found',
    ):
        assert _is_session_error(code), code
    for code in (
        'error.invalid.details',
        'error.null.api.key',
        'error.invalid.accountId',
        'error.too-many.requests',
        'error.not-found.dealId',
        'error.invalid.stoploss.minvalue',
        'error.prices.not-found',
        '',
    ):
        assert not _is_session_error(code), code


# noinspection PyProtectedMember
def __test_call_maps_prices_not_found_to_typed_empty_range__(monkeypatch):
    broker = _FakeBroker(config=_make_config())
    monkeypatch.setattr(
        _HTTP_CLIENT,
        "get",
        lambda url, **kwargs: _MockHttpResponse(
            404,
            {"errorCode": "error.prices.not-found"},
        ),
    )

    with pytest.raises(HistoricalPricesNotFoundError):
        broker("prices/EURUSD", method="get")


def __test_call_rejects_non_object_rest_response_root__(monkeypatch):
    broker = _FakeBroker(config=_make_config())
    monkeypatch.setattr(
        _HTTP_CLIENT,
        "get",
        lambda url, **kwargs: _MockHttpResponse(200, [], {}),
    )

    with pytest.raises(CapitalComError, match="root schema changed"):
        broker("prices/EURUSD", method="get")


def __test_call_proactive_refresh_runs_before_request__(monkeypatch):
    """Proactive refresh fires when token is inside the safety window."""
    from time import time as epoch_time
    broker = _FakeBroker(config=_make_config())
    broker.security_token = 'tok-v1'
    broker.cst_token = 'cst-v1'
    broker._session_token_expiry_ts = epoch_time() + 60

    def fake_create_session():
        broker.security_token = 'tok-v2'
        broker.cst_token = 'cst-v2'
        broker._session_token_expiry_ts = epoch_time() + 3600
    monkeypatch.setattr(broker, '_perform_session_login', fake_create_session)

    captured_csts: list[str] = []

    def fake_get(url, **kwargs):
        captured_csts.append(kwargs['headers'].get('CST', ''))
        return _MockHttpResponse(200, {'positions': []}, {})
    monkeypatch.setattr(_HTTP_CLIENT, 'get', fake_get)

    broker('positions', method='get')
    assert captured_csts == ['cst-v2'], (
        "proactive refresh must run BEFORE the HTTP request — the call "
        "should land at Capital.com with the freshly minted token"
    )


# noinspection PyProtectedMember
def __test_call_proactive_refresh_skipped_for_bootstrap_endpoints__(monkeypatch):
    """create_session() reentry guard: session/* endpoints don't re-refresh."""
    from time import time as epoch_time
    broker = _FakeBroker(config=_make_config())
    broker.security_token = 'tok'
    broker.cst_token = 'cst'
    broker._session_token_expiry_ts = epoch_time() + 60  # stale
    refresh_called: list = []
    monkeypatch.setattr(broker, '_perform_session_login',
                        lambda: refresh_called.append(True))
    monkeypatch.setattr(
        _HTTP_CLIENT, 'get',
        lambda url, **kwargs: _MockHttpResponse(200, {'k': 'v'}, {}),
    )
    monkeypatch.setattr(
        _HTTP_CLIENT, 'post',
        lambda url, **kwargs: _MockHttpResponse(200, {'k': 'v'}, {}),
    )
    broker('session/encryptionKey', method='get')
    broker('session', data={'identifier': 'x'}, method='post')
    assert refresh_called == []


# noinspection PyProtectedMember

def __test_closed_bar_history_omits_wide_to_and_accepts_closed_session__(
        monkeypatch,
):
    """History paging must not submit the full weekend range as ``to``."""
    broker = _FakeBroker(
        config=_make_config(), symbol="EURUSD", timeframe="1",
    )
    since = int(
        datetime(2026, 8, 7, 20, 59, tzinfo=timezone.utc).timestamp()
    )
    requests: list[tuple[datetime | None, datetime | None, int]] = []
    warnings: list[tuple[str, tuple]] = []

    def fake_get_historical_prices(
            time_from=None, time_to=None, limit=1000,
    ):
        requests.append((time_from, time_to, limit))
        if time_to is not None:
            raise CapitalComError(
                "API error occured: error.invalid.max.daterange"
            )
        raise HistoricalPricesNotFoundError("historical price range is empty")

    monkeypatch.setattr(
        broker, "get_historical_prices", fake_get_historical_prices,
    )
    monkeypatch.setattr(
        streaming_module,
        "broker_warning",
        lambda message, *args: warnings.append((message, args)),
    )

    current_bar_open = int(
        datetime(2026, 8, 9, 20, 45, tzinfo=timezone.utc).timestamp()
    )
    assert broker._fetch_closed_bar_payloads(since, current_bar_open) == []
    assert requests == [(datetime(2026, 8, 7, 21, 0), None, 1000)]
    assert warnings == []


# noinspection PyProtectedMember

def __test_closed_bar_history_pages_from_last_returned_bar__(monkeypatch):
    """Each history page starts one timeframe after the prior last row."""
    broker = _FakeBroker(
        config=_make_config(), symbol="EURUSD", timeframe="1",
    )
    since = int(
        datetime(2026, 8, 7, 20, 59, tzinfo=timezone.utc).timestamp()
    )
    requests: list[tuple[datetime | None, datetime | None, int]] = []

    def price(bar_open: datetime, value: float) -> dict:
        return {
            "snapshotTimeUTC": bar_open.isoformat(),
            "openPrice": {"bid": value},
            "highPrice": {"bid": value + 0.1},
            "lowPrice": {"bid": value - 0.1},
            "closePrice": {"bid": value + 0.05},
            "lastTradedVolume": value,
        }

    pages = [
        {
            "prices": [
                price(datetime(2026, 8, 9, 21, 0), 1.0),
                price(datetime(2026, 8, 9, 21, 1), 2.0),
            ]
        },
        {"prices": [price(datetime(2026, 8, 9, 21, 2), 3.0)]},
    ]

    def fake_get_historical_prices(
            time_from=None, time_to=None, limit=1000,
    ):
        requests.append((time_from, time_to, limit))
        return pages[len(requests) - 1]

    monkeypatch.setattr(
        broker, "get_historical_prices", fake_get_historical_prices,
    )

    current_bar_open = int(
        datetime(2026, 8, 9, 21, 3, tzinfo=timezone.utc).timestamp()
    )
    payloads = broker._fetch_closed_bar_payloads(since, current_bar_open)

    assert requests == [
        (datetime(2026, 8, 7, 21, 0), None, 1000),
        (datetime(2026, 8, 9, 21, 2), None, 1000),
    ]
    assert [payload["t"] for payload in payloads] == [
        int(datetime(2026, 8, 9, 21, minute, tzinfo=timezone.utc).timestamp()
            * 1000)
        for minute in range(3)
    ]


@pytest.mark.parametrize(
    ("mode", "expected_type", "message"),
    [
        ("transport", CapitalComError, "transport failed"),
        ("missing_prices", ValueError, "prices schema changed"),
        ("missing_timestamp", ValueError, "timestamp is missing"),
        ("stale_page", ValueError, "did not reach its cursor"),
        ("unordered_page", ValueError, "not strictly ordered"),
    ],
)
def __test_closed_bar_history_propagates_indeterminate_failures__(
        monkeypatch, mode, expected_type, message,
):
    """An unanswered history query raises instead of reading as "no bar"."""
    broker = _FakeBroker(
        config=_make_config(), symbol="EURUSD", timeframe="1",
    )
    since = int(
        datetime(2026, 8, 9, 20, 59, tzinfo=timezone.utc).timestamp()
    )

    def price(bar_open: datetime) -> dict:
        return {
            "snapshotTimeUTC": bar_open.isoformat(),
            "openPrice": {"bid": 1.0},
            "highPrice": {"bid": 1.1},
            "lowPrice": {"bid": 0.9},
            "closePrice": {"bid": 1.05},
        }

    def fake_get_historical_prices(**_kwargs):
        if mode == "transport":
            raise CapitalComError("transport failed")
        if mode == "missing_prices":
            return {}
        if mode == "missing_timestamp":
            return {"prices": [{}]}
        if mode == "stale_page":
            return {"prices": [price(datetime(2026, 8, 9, 20, 59))]}
        return {
            "prices": [
                price(datetime(2026, 8, 9, 21, 1)),
                price(datetime(2026, 8, 9, 21, 0)),
            ]
        }

    monkeypatch.setattr(
        broker, "get_historical_prices", fake_get_historical_prices,
    )
    current_bar_open = int(
        datetime(2026, 8, 9, 21, 1, tzinfo=timezone.utc).timestamp()
    )

    with pytest.raises(expected_type, match=message):
        broker._fetch_closed_bar_payloads(since, current_bar_open)


def __test_connect_offloads_create_session_to_thread__(monkeypatch):
    """``connect()`` must not run the blocking ``create_session()`` on the
    event loop thread.

    Regression: ``connect()`` used to call ``create_session()`` directly —
    two synchronous httpx calls with a 50s timeout each, freezing the whole
    event loop (watchdogs, WS ping) for up to 100s during login.
    """
    import threading

    broker = _FakeBroker(config=_make_config())
    broker.cst_token = None
    broker.security_token = None

    class _Sentinel(Exception):
        pass

    seen_threads: list = []

    def fake_create_session():
        seen_threads.append(threading.current_thread())
        raise _Sentinel  # stop connect() before the WebSocket dial

    monkeypatch.setattr(broker, 'create_session', fake_create_session)

    async def run():
        with pytest.raises(_Sentinel):
            await broker.connect()
        return threading.current_thread()

    loop_thread = asyncio.run(run())
    assert seen_threads, "create_session was not called"
    assert seen_threads[0] is not loop_thread, (
        "create_session must run on a worker thread, not the event loop"
    )


# noinspection PyProtectedMember
def __test_connect_rolls_back_partial_init_on_subscribe_failure__(monkeypatch):
    """A failed subscribe inside ``connect()`` must not leak the four
    background tasks or the half-open WebSocket.

    Regression: ``connect()`` started the listener/ping/watchdog/backfill
    tasks BEFORE the subscribe ``_send`` calls; when a subscribe raised,
    the live runner's retry loop called ``connect()`` again, overwriting
    the task references — the orphaned old tasks kept running (a second
    WS reader, doubled watchdogs) for the rest of the process.
    """
    import websockets

    broker = _FakeBroker(config=_make_config(), symbol='EURUSD', timeframe='1')
    broker.cst_token = 'cst-tok'
    broker.security_token = 'sec-tok'

    class _FakeWS:
        def __init__(self):
            self.close_code = None
            self.closed = False

        async def close(self):
            self.closed = True
            self.close_code = 1000

        async def send(self, _msg):
            raise ConnectionError('subscribe rejected')

        def __aiter__(self):
            return self

        async def __anext__(self):
            await asyncio.Event().wait()  # idle until cancelled

    fake_ws = _FakeWS()

    async def fake_connect(*_args, **_kwargs):
        return fake_ws

    monkeypatch.setattr(websockets, 'connect', fake_connect)

    async def run():
        with pytest.raises(ConnectionError):
            await broker.connect()

        assert broker._listen_task is None
        assert broker._ping_task is None
        assert broker._feed_watchdog_task is None
        assert broker._volume_backfill_task is None
        assert broker._ws is None
        assert fake_ws.closed

        leftovers = [t for t in asyncio.all_tasks()
                     if t is not asyncio.current_task()]
        await asyncio.gather(*leftovers, return_exceptions=True)
        for task in leftovers:
            assert task.cancelled(), f'orphan background task survived: {task!r}'

    asyncio.run(run())


# noinspection PyProtectedMember
def __test_call_authenticated_session_method_is_not_treated_as_bootstrap__(monkeypatch):
    """``PUT session`` (Capital.com account-switch) must keep the auth
    headers and the reactive retry path — only the unauthenticated
    bootstrap pair (``GET session/encryptionKey`` + ``POST session``) is
    exempt.

    Regression: the bootstrap check used to key on endpoint alone, so
    any future ``PUT session`` caller would silently lose
    ``CST``/``X-SECURITY-TOKEN`` on the wire and fail as anonymous.
    """
    broker = _FakeBroker(config=_make_config())
    broker.security_token = 'sec-tok'
    broker.cst_token = 'cst-tok'
    broker._session_token_expiry_ts = 0.0  # skip proactive refresh
    captured_headers: list[dict] = []

    def fake_put(url, **kwargs):
        captured_headers.append(dict(kwargs['headers']))
        return _MockHttpResponse(200, {'ok': True}, {})

    monkeypatch.setattr(_HTTP_CLIENT, 'put', fake_put)
    broker('session', data={'accountId': 'X'}, method='put')

    assert captured_headers == [{
        'X-CAP-API-KEY': 'test-key',
        'X-SECURITY-TOKEN': 'sec-tok',
        'CST': 'cst-tok',
    }]


# noinspection PyProtectedMember
def __test_call_token_rotation_recomputes_expiry_from_jwt__(monkeypatch):
    """A header-rotated CST that is a JWT updates _session_token_expiry_ts."""
    from time import time as epoch_time
    broker = _FakeBroker(config=_make_config())
    broker.security_token = 'old-opaque-x-sec'
    broker.cst_token = 'old-opaque-cst'
    broker._session_token_expiry_ts = epoch_time() + 7200  # well clear of safety

    new_exp = float(int(epoch_time()) + 1800)  # 30 min from now
    new_cst_jwt = _make_jwt({'exp': new_exp})

    monkeypatch.setattr(
        _HTTP_CLIENT, 'get',
        lambda url, **kwargs: _MockHttpResponse(
            200, {'positions': []},
            {'CST': new_cst_jwt, 'X-SECURITY-TOKEN': 'new-opaque-x-sec'},
        ),
    )

    broker('positions', method='get')
    # X-SECURITY-TOKEN remains opaque → fallback (now+50min); CST is a
    # JWT exp=now+30min. min() of the two pins to the JWT's exp.
    assert broker._session_token_expiry_ts == new_exp


# === Startup orphan retire =================================================

def __test_recover_retires_confirmed_row_with_no_exchange_counterpart__(
        tmp_path, caplog,
):
    """A ``confirmed`` row whose ``dealId`` is gone gets retired, never reported.

    Reproduces the user-reported case: the bot was stopped, the
    operator closed the position manually on the exchange UI, then
    started the bot again. The BrokerStore still carries the entry row
    plus its TP/SL bracket legs, but ``/positions`` and
    ``/workingorders`` return empty. Without the retire pass the runtime
    reconcile would later raise ``UnexpectedCancelError`` and halt. The
    activity history shows no close of the filled position, so nothing
    shows who closed it: ERROR plus a ``position_vanished_unattributed``
    audit event for the position, plain retirement for its legs.
    """
    import logging as _logging

    broker = _FakeBroker(config=_make_config(), responses={
        ('positions', 'get'): {'positions': []},
        ('workingorders', 'get'): {'workingOrders': []},
        ('history/activity', 'get'): {'activities': []},
    })
    store, ctx = _open_store_ctx(tmp_path, broker)
    try:
        ctx.upsert_order(
            'entry-coid', symbol='EURUSD', side='buy', qty=1.0,
            state='confirmed',
            intent_key='Long', pine_entry_id='Long',
            extras={'kind': 'position', 'order_type': 'market',
                    'entry_filled_at': 1.0},
        )
        ctx.set_exchange_id('entry-coid', 'deal-gone-1')
        ctx.add_ref('entry-coid', 'deal_id', 'deal-gone-1')

        ctx.upsert_order(
            'tp-coid', symbol='EURUSD', side='sell', qty=1.0,
            state='confirmed',
            intent_key='Long-TP', pine_entry_id='Long',
            extras={'leg_kind': 'tp', 'parent_coid': 'entry-coid',
                    'parent_deal_id': 'deal-gone-1'},
        )
        ctx.upsert_order(
            'sl-coid', symbol='EURUSD', side='sell', qty=1.0,
            state='confirmed',
            intent_key='Long-SL', pine_entry_id='Long',
            extras={'leg_kind': 'sl', 'parent_coid': 'entry-coid',
                    'parent_deal_id': 'deal-gone-1'},
        )

        caplog.set_level(_logging.INFO, logger='pynecore')

        asyncio.run(broker._recover_in_flight_submissions())

        # All three rows have been closed.
        assert ctx.get_order('entry-coid').closed_ts_ms is not None
        assert ctx.get_order('tp-coid').closed_ts_ms is not None
        assert ctx.get_order('sl-coid').closed_ts_ms is not None

        # Audit events: one per retired row.
        retired = store._conn.execute(
            "SELECT client_order_id FROM events "
            "WHERE kind = 'startup_orphan_retired' "
            "ORDER BY client_order_id",
        ).fetchall()
        assert {r['client_order_id'] for r in retired} == {'tp-coid', 'sl-coid'}
        vanished = store._conn.execute(
            "SELECT client_order_id FROM events "
            "WHERE kind = 'position_vanished_unattributed'",
        ).fetchall()
        assert [r['client_order_id'] for r in vanished] == ['entry-coid']
        assert any(rec.levelno == _logging.ERROR and 'deal-gone-1' in rec.getMessage()
                   for rec in caplog.records)

        # One [BROKER] INFO summary line.
        summary = [
            rec for rec in caplog.records
            if rec.levelno == _logging.INFO
            and 'retired' in rec.getMessage()
            and 'orphan' in rec.getMessage()
        ]
        assert len(summary) == 1
        assert '3 orphan order row(s)' in summary[0].getMessage()
    finally:
        ctx.close()
        store.close()


def __test_recover_does_not_retire_when_position_still_present__(tmp_path):
    """A ``confirmed`` row whose ``dealId`` IS in /positions stays live.

    Counter-test for the retire pass — guards against accidentally
    retiring rows the bot legitimately needs to re-adopt across a
    restart.
    """
    broker = _FakeBroker(config=_make_config(), responses={
        ('positions', 'get'): {
            'positions': [{
                'position': {
                    'dealId': 'deal-still-here',
                    'dealReference': 'ref-still-here',
                    'size': 1.0,
                },
            }],
        },
        ('workingorders', 'get'): {'workingOrders': []},
        ('history/activity', 'get'): {'activities': []},
    })
    store, ctx = _open_store_ctx(tmp_path, broker)
    try:
        ctx.upsert_order(
            'entry-coid', symbol='EURUSD', side='buy', qty=1.0,
            state='confirmed',
            intent_key='Long', pine_entry_id='Long',
            extras={'kind': 'position', 'order_type': 'market',
                    'entry_filled_at': 1.0},
        )
        ctx.set_exchange_id('entry-coid', 'deal-still-here')
        ctx.add_ref('entry-coid', 'deal_id', 'deal-still-here')

        asyncio.run(broker._recover_in_flight_submissions())

        row = ctx.get_order('entry-coid')
        assert row is not None
        assert row.closed_ts_ms is None  # still live

        n_retired = store._conn.execute(
            "SELECT COUNT(*) AS n FROM events "
            "WHERE kind = 'startup_orphan_retired'",
        ).fetchone()['n']
        assert n_retired == 0
    finally:
        ctx.close()
        store.close()


def _seed_closing_row_with_bracket(ctx) -> None:
    """A filled position whose full-close DELETE landed, plus its bracket legs."""
    ctx.upsert_order(
        'entry-coid', symbol='EURUSD', side='sell', qty=1.0, filled_qty=1.0,
        state='closing', intent_key='Short', pine_entry_id='Short',
        extras={'kind': 'position', 'order_type': 'market',
                'entry_filled_at': 1.0, 'close_deal_reference': 'close-ref'},
    )
    ctx.set_exchange_id('entry-coid', 'deal-gone-1')
    ctx.add_ref('entry-coid', 'deal_id', 'deal-gone-1')
    for leg in ('tp', 'sl'):
        ctx.upsert_order(
            f'{leg}-coid', symbol='EURUSD', side='buy', qty=1.0,
            state='confirmed', intent_key=f'Short-X\0Short\0{leg.upper()}',
            pine_entry_id='Short',
            extras={'leg_kind': leg, 'parent_coid': 'entry-coid',
                    'parent_deal_id': 'deal-gone-1'},
        )


def __test_reconnect_recovery_keeps_a_vanished_closing_row_for_the_close_fill__(tmp_path):
    """A DELETE that landed right before the link dropped must still yield its fill.

    ``connect()`` re-runs the recovery pass on every reconnect. The engine
    of this process still books the exposure, so the ``closing`` row has
    to survive for the snapshot reconcile to turn the deal's disappearance
    into the close fill; retiring it here swallowed the fill and every
    reversal close re-dispatch was rejected until the venue-flat detector
    cleared the book (measured 2026-09-30, cycle 225).
    """
    broker = _recovery_broker(positions=[])
    broker._connection_generation = 1
    store, ctx = _open_store_ctx(tmp_path, broker)
    try:
        _seed_closing_row_with_bracket(ctx)

        asyncio.run(broker._recover_in_flight_submissions())

        for coid in ('entry-coid', 'tp-coid', 'sl-coid'):
            row = ctx.get_order(coid)
            assert row is not None
            assert row.closed_ts_ms is None
        assert ctx.get_order('entry-coid').state == 'closing'
        n_retired = store._conn.execute(
            "SELECT COUNT(*) AS n FROM events "
            "WHERE kind = 'startup_orphan_retired'",
        ).fetchone()['n']
        assert n_retired == 0
    finally:
        ctx.close()
        store.close()


def __test_fresh_start_recovery_retires_a_vanished_closing_row__(tmp_path):
    """On a fresh start the engine adopts the venue's net size; the row is residue."""
    broker = _recovery_broker(positions=[])
    store, ctx = _open_store_ctx(tmp_path, broker)
    try:
        _seed_closing_row_with_bracket(ctx)

        asyncio.run(broker._recover_in_flight_submissions())

        for coid in ('entry-coid', 'tp-coid', 'sl-coid'):
            assert ctx.get_order(coid).closed_ts_ms is not None
    finally:
        ctx.close()
        store.close()


def _recovery_broker(*, positions):
    return _FakeBroker(config=_make_config(), responses={
        ('positions', 'get'): {'positions': positions},
        ('workingorders', 'get'): {'workingOrders': []},
        ('history/activity', 'get'): {'activities': []},
    })


def __test_restart_marks_an_unstamped_surviving_entry_fill_as_accounted__(tmp_path):
    """A fill the venue published after the crash must not be booked twice.

    The activity feed lags the deal by up to a minute, so a process that
    ends inside that window leaves the entry row without its
    ``entry_filled_at`` stamp. The next process adopts the venue position
    — which already carries that exposure — and would then apply the
    replayed activity on top of it.
    """
    broker = _recovery_broker(positions=[{
        'position': {'dealId': 'deal-S', 'dealReference': 'ref-S', 'size': 1.0},
    }])
    store, ctx = _open_store_ctx(tmp_path, broker)
    try:
        ctx.upsert_order(
            'entry-coid', symbol='EURUSD', side='sell', qty=3.0,
            filled_qty=3.0, state='confirmed',
            intent_key='Short', pine_entry_id='Short',
            extras={'kind': 'position', 'order_type': 'market'},
        )
        ctx.set_exchange_id('entry-coid', 'deal-S')
        ctx.add_ref('entry-coid', 'deal_id', 'deal-S')

        asyncio.run(broker._recover_in_flight_submissions())

        row = ctx.get_order('entry-coid')
        assert row is not None and row.closed_ts_ms is None
        assert (row.extras or {}).get('entry_filled_at')
    finally:
        ctx.close()
        store.close()


def __test_restart_leaves_a_not_yet_executed_working_order_unstamped__(tmp_path):
    """Only rows the venue backs as a position are already accounted.

    A resting order still owes its fill; stamping it would swallow the
    exposure when it finally executes.
    """
    broker = _recovery_broker(positions=[])
    store, ctx = _open_store_ctx(tmp_path, broker)
    try:
        ctx.upsert_order(
            'wo-coid', symbol='EURUSD', side='buy', qty=1.0,
            filled_qty=0.0, state='confirmed',
            intent_key='Long', pine_entry_id='Long',
            extras={'kind': 'working', 'order_type': 'limit'},
        )
        ctx.set_exchange_id('wo-coid', 'deal-W')
        ctx.add_ref('wo-coid', 'deal_id', 'deal-W')

        asyncio.run(broker._recover_in_flight_submissions())

        row = ctx.get_order('wo-coid')
        assert row is not None
        assert not (row.extras or {}).get('entry_filled_at')
    finally:
        ctx.close()
        store.close()


def __test_reconnect_leaves_an_undelivered_entry_fill_unstamped__(tmp_path):
    """A reconnect must not mark an entry whose fill the engine never got.

    The engine of the running process does not re-adopt the venue size on
    a reconnect, so the market entry's delayed activity is its only fill.
    Stamping ``entry_filled_at`` here would suppress it as a replay.
    """
    broker = _recovery_broker(positions=[{
        'position': {'dealId': 'deal-S', 'dealReference': 'ref-S', 'size': 1.0},
    }])
    broker._connection_generation = 1
    store, ctx = _open_store_ctx(tmp_path, broker)
    try:
        ctx.upsert_order(
            'entry-coid', symbol='EURUSD', side='sell', qty=1.0,
            filled_qty=1.0, state='confirmed',
            intent_key='Short', pine_entry_id='Short',
            extras={'kind': 'position', 'order_type': 'market'},
        )
        ctx.set_exchange_id('entry-coid', 'deal-S')
        ctx.add_ref('entry-coid', 'deal_id', 'deal-S')

        asyncio.run(broker._recover_in_flight_submissions())

        row = ctx.get_order('entry-coid')
        assert row is not None and row.closed_ts_ms is None
        assert not (row.extras or {}).get('entry_filled_at')
    finally:
        ctx.close()
        store.close()


def __test_reconnect_keeps_a_natively_closed_position_for_its_fill__(tmp_path):
    """A TP/SL that closed the deal during the outage must still reach the engine.

    The row stays ``confirmed`` until its closing activity arrives; retiring
    it on the reconnect would drop its ``deal_id`` reference and the closing
    activity would then read as external.
    """
    broker = _recovery_broker(positions=[])
    broker._connection_generation = 1
    store, ctx = _open_store_ctx(tmp_path, broker)
    try:
        _seed_closing_row_with_bracket(ctx)
        ctx.upsert_order('entry-coid', state='confirmed')

        asyncio.run(broker._recover_in_flight_submissions())

        for coid in ('entry-coid', 'tp-coid', 'sl-coid'):
            row = ctx.get_order(coid)
            assert row is not None
            assert row.closed_ts_ms is None
        found = ctx.find_by_ref('deal_id', 'deal-gone-1')
        assert found is not None and found.client_order_id == 'entry-coid'
    finally:
        ctx.close()
        store.close()


def __test_orphan_retire_also_deletes_envelope_anchor__(tmp_path):
    """Orphan retire must wipe the ``envelopes`` row too.

    Without this, the next dispatch of the same Pine intent inherits
    the stale ``bar_ts_ms`` from the persisted anchor and regenerates
    the SAME ``client_order_id``. ``upsert_order`` then takes the
    UPDATE path on the just-closed row, ``state`` is reset to
    ``confirmed`` but ``closed_ts_ms`` survives — the freshly
    confirmed entry becomes invisible to ``iter_live_orders`` and
    ``execute_exit`` raises ``no confirmed entry row``.
    """
    broker = _FakeBroker(config=_make_config(), responses={
        ('positions', 'get'): {'positions': []},
        ('workingorders', 'get'): {'workingOrders': []},
        ('history/activity', 'get'): {'activities': []},
    })
    store, ctx = _open_store_ctx(tmp_path, broker)
    try:
        ctx.upsert_order(
            'entry-coid', symbol='EURUSD', side='buy', qty=1.0,
            state='confirmed',
            intent_key='Long', pine_entry_id='Long',
            extras={'kind': 'position', 'order_type': 'market',
                    'entry_filled_at': 1.0},
        )
        ctx.set_exchange_id('entry-coid', 'deal-gone-1')
        ctx.add_ref('entry-coid', 'deal_id', 'deal-gone-1')

        # Bracket leg intent_key uses the production format
        # ``<exit_pine>\0<from_entry>\0TP/SL`` so the suffix-strip in
        # ``_retire_startup_orphans`` produces the exit envelope key
        # ``Bracket\0Long``.
        ctx.upsert_order(
            'tp-coid', symbol='EURUSD', side='sell', qty=1.0,
            state='confirmed',
            intent_key='Bracket\0Long\0TP', pine_entry_id='Long',
            extras={'leg_kind': 'tp', 'parent_coid': 'entry-coid',
                    'parent_deal_id': 'deal-gone-1'},
        )
        ctx.upsert_order(
            'sl-coid', symbol='EURUSD', side='sell', qty=1.0,
            state='confirmed',
            intent_key='Bracket\0Long\0SL', pine_entry_id='Long',
            extras={'leg_kind': 'sl', 'parent_coid': 'entry-coid',
                    'parent_deal_id': 'deal-gone-1'},
        )

        # Persist envelope anchors that a prior session would have
        # written for these intents.
        ctx.record_envelope('Long', bar_ts_ms=1_700_000_000_000, retry_seq=0)
        ctx.record_envelope(
            'Bracket\0Long', bar_ts_ms=1_700_000_000_000, retry_seq=0,
        )

        asyncio.run(broker._recover_in_flight_submissions())

        # Both anchors are gone.
        envelopes_after = store._conn.execute(
            "SELECT intent_key FROM envelopes WHERE run_id = ?",
            (ctx.run_id,),
        ).fetchall()
        assert envelopes_after == [], (
            f"orphan retire must delete persisted envelope anchors, "
            f"still present: {[r['intent_key'] for r in envelopes_after]!r}"
        )
    finally:
        ctx.close()
        store.close()


# --- Session-calendar gate ---

def _make_syminfo_closed_now():
    """Build a SymInfo whose ``opening_hours`` virtually never cover wall-clock.

    A 5-minute window 00:00-00:05 UTC for every weekday — the test
    treats the rest of the day as closed.
    """
    from datetime import time as dtime
    from pynecore.core.syminfo import SymInfo, SymInfoInterval

    closed_calendar = [
        SymInfoInterval(day=d, start=dtime(0, 0, 0), end=dtime(0, 5, 0))
        for d in range(7)
    ]
    return SymInfo(
        prefix="CAPITALCOM",
        description="closed",
        ticker="EURUSD",
        currency="USD",
        period="1",
        type="forex",
        mintick=0.0001,
        pricescale=10000,
        minmove=1,
        pointvalue=1.0,
        mincontract=1.0,
        opening_hours=closed_calendar,
        session_starts=[],
        session_ends=[],
        timezone="UTC",
    )


def __test_market_open_now_returns_true_without_calendar__():
    """When ``_sym_info`` is unset, watchdog gates fall back to 'open'."""
    broker = _FakeBroker(
        symbol="EURUSD", timeframe="1", config=_make_config(),
    )
    assert broker._sym_info is None
    assert broker._market_open_now() is True


def __test_market_open_now_false_in_closed_window__():
    """Calendar with a 5-minute weekday window outside wall-clock returns False.

    Verifies the helper that gates ``_feed_watchdog_loop``. Without this
    gate it would actively close the WS during a known-closed market window
    (FX weekend) and trigger a reconnect storm via the framework's
    ``live_runner``.
    """
    broker = _FakeBroker(
        symbol="EURUSD", timeframe="1", config=_make_config(),
    )
    broker._sym_info = _make_syminfo_closed_now()
    # Cannot assert False unconditionally because the test could
    # theoretically run inside the 00:00-00:05 UTC window — skip in that
    # rare case rather than flake.
    from datetime import datetime, timezone as _tz
    now_utc = datetime.now(tz=_tz.utc)
    if now_utc.hour == 0 and now_utc.minute < 5:
        pytest.skip("wall-clock inside synthetic open window; rerun later")
    assert broker._market_open_now() is False


def __test_market_open_now_true_inside_calendar_window__():
    """Calendar that covers the current UTC hour returns True.

    Exercises the positive branch of the gate so a future regression
    that always-returns-False (silent freeze of live runs) fails fast.
    """
    from datetime import datetime, time as dtime, timezone as _tz
    from pynecore.core.syminfo import SymInfo, SymInfoInterval

    now_utc = datetime.now(tz=_tz.utc)
    today_only = [SymInfoInterval(
        day=now_utc.weekday(),
        start=dtime(0, 0, 0),
        end=dtime(23, 59, 59),
    )]
    sym_info = SymInfo(
        prefix="CAPITALCOM",
        description="open",
        ticker="EURUSD",
        currency="USD",
        period="1",
        type="forex",
        mintick=0.0001,
        pricescale=10000,
        minmove=1,
        pointvalue=1.0,
        mincontract=1.0,
        opening_hours=today_only,
        session_starts=[],
        session_ends=[],
        timezone="UTC",
    )
    broker = _FakeBroker(
        symbol="EURUSD", timeframe="1", config=_make_config(),
    )
    broker._sym_info = sym_info
    assert broker._market_open_now() is True


# ---------------------------------------------------------------------------
# WS-primary volume path (per-bar quote bucketing + REST fallback)
# ---------------------------------------------------------------------------


def _drive_listener_with_frames(broker, frames):
    """Run ``_listen_loop`` against a fake WS yielding ``frames`` then EOF.

    Helper for the WS-primary volume tests. Sets up ``_raw_ohlc_queue``
    and ``_update_queue`` if absent, drives the listener until the fake
    iterator is exhausted (which exits ``async for`` naturally), and
    returns control to the caller. The listener's ``finally`` clause
    puts the disconnect sentinel onto ``_raw_ohlc_queue`` afterwards.
    """
    if broker._raw_ohlc_queue is None:
        broker._raw_ohlc_queue = asyncio.Queue()
    if broker._update_queue is None:
        broker._update_queue = asyncio.Queue()

    class _ScriptedWS:
        close_code = None

        def __aiter__(self):
            self._iter = iter(frames)
            return self

        async def __anext__(self):
            try:
                return next(self._iter)
            except StopIteration:
                raise StopAsyncIteration

        async def close(self, code=None, reason=None):
            self.close_code = code

    broker._ws = _ScriptedWS()
    asyncio.run(broker._listen_loop())


async def _run_worker_until_drained(broker, frames_into_raw_queue,
                                    *, fake_fetch_bar_volume,
                                    now_ts: float | None = None):
    """Push frames into the raw queue, run the worker until drained.

    ``frames_into_raw_queue`` is a list of ``(event_type, payload)``
    tuples to put on ``_raw_ohlc_queue`` before starting the worker.
    The function appends a final ``("disconnect", None)`` sentinel so
    the worker exits cleanly after processing.

    ``fake_fetch_bar_volume(timestamp) -> float`` replaces the
    blocking REST call; it runs in the worker thread via the real
    ``asyncio.to_thread`` indirection, so make it side-effect-only.

    ``now_ts`` overrides ``streaming.epoch_time`` for the run so the
    worker's synth-deadline budget math sees the OHLC bars as fresh
    (otherwise a fixed historical ``payload["t"]`` would make
    ``rest_timeout_s <= 0`` and skip REST). When provided, it is
    derived from the first OHLC payload's ``t``: ``payload["t"] // 1000
    + tf_seconds + 5`` (i.e. 5s past close).
    """
    import pynecore_capitalcom.streaming as streaming_mod

    original_to_thread = streaming_mod.asyncio.to_thread
    original_epoch = streaming_mod.epoch_time
    original_fetch = broker._fetch_bar_volume

    async def _direct_to_thread(func, *args, **kwargs):
        return func(*args, **kwargs)

    streaming_mod.asyncio.to_thread = _direct_to_thread  # type: ignore[assignment]
    if now_ts is not None:
        streaming_mod.epoch_time = lambda: now_ts  # type: ignore[assignment]
    broker._fetch_bar_volume = fake_fetch_bar_volume  # type: ignore[assignment]
    try:
        for frame in frames_into_raw_queue:
            broker._raw_ohlc_queue.put_nowait(frame)
        broker._raw_ohlc_queue.put_nowait(("disconnect", None))
        await broker._volume_backfill_worker_loop()
    finally:
        streaming_mod.asyncio.to_thread = original_to_thread  # type: ignore[assignment]
        streaming_mod.epoch_time = original_epoch  # type: ignore[assignment]
        broker._fetch_bar_volume = original_fetch  # type: ignore[assignment]


def _make_volume_broker(tf="1"):
    """Build a broker pre-configured for WS-primary volume tests.

    Sets up the per-connect WS state directly so tests do not need a
    full ``connect()`` (which would touch the real WS lib).
    """
    import collections as _collections

    broker = _FakeBroker(
        symbol="EURUSD", timeframe=tf, config=_make_config(),
    )
    broker._raw_ohlc_queue = asyncio.Queue()
    broker._update_queue = asyncio.Queue()
    broker._ws_quote_buckets = {}
    broker._ws_volume_baseline = _collections.deque(
        maxlen=_WS_VOLUME_BASELINE_BARS,
    )
    broker._ws_bad_bar_streak = 0
    broker._ws_coverage_started_at = 0.0  # tests override per-case

    class _AliveWS:
        close_code = None
        close_calls: list[tuple[int | None, str | None]] = []

        async def close(self, code=None, reason=None):
            self.close_calls.append((code, reason))
            self.close_code = code

    broker._ws = _AliveWS()
    return broker


def _drain_update_queue(broker):
    out = []
    while not broker._update_queue.empty():
        item = broker._update_queue.get_nowait()
        out.append(item)
    return out


def __test_ws_volume_normal_path_no_rest__():
    """Full-coverage bar with N quotes emits ws_vol, never calls REST.

    The bar opens AFTER ``_ws_coverage_started_at`` (so is_partial=False),
    ``ws_vol > 0`` (no zero trigger), and there is no baseline yet (so
    the low-ratio trigger cannot fire). The worker must pick the WS
    count and NOT call REST.
    """
    broker = _make_volume_broker(tf="1")
    bar_open_s = 1_700_000_000  # %60 == 0
    bar_open_ms = bar_open_s * 1000
    broker._ws_coverage_started_at = float(bar_open_s) - 10.0

    broker._ws_quote_buckets[bar_open_s] = 10

    rest_calls: list[int] = []

    def _fake_fetch(ts: int) -> float:
        rest_calls.append(ts)
        return 999.0  # would be picked if REST fired

    payload = {
        "priceType": "bid", "t": bar_open_ms,
        "o": 1.0, "h": 1.1, "l": 0.9, "c": 1.05,
    }
    asyncio.run(_run_worker_until_drained(
        broker, [("ohlc", payload)],
        fake_fetch_bar_volume=_fake_fetch,
    ))

    items = _drain_update_queue(broker)
    # First item is the OHLC payload; second is the None disconnect sentinel.
    assert items[0][0] == "ohlc"
    assert items[0][1]["_volume"] == 10.0
    assert items[-1] is None
    assert rest_calls == [], "REST must not fire on full-coverage ws_primary"
    assert list(broker._ws_volume_baseline) == [10]
    assert broker._ws_bad_bar_streak == 0


def __test_ws_volume_partial_first_bar_uses_rest__():
    """Bar that opened BEFORE WS coverage started is partial → REST."""
    broker = _make_volume_broker(tf="1")
    bar_open_s = 1_700_000_000
    bar_open_ms = bar_open_s * 1000
    # WS came up MID-bar (coverage_started_at > bar_open_s)
    broker._ws_coverage_started_at = float(bar_open_s) + 30.0
    broker._ws_quote_buckets[bar_open_s] = 1  # one quote captured mid-bar

    rest_calls: list[int] = []

    def _fake_fetch(ts: int) -> float:
        rest_calls.append(ts)
        return 137.0

    payload = {
        "priceType": "bid", "t": bar_open_ms,
        "o": 1.0, "h": 1.1, "l": 0.9, "c": 1.05,
    }
    asyncio.run(_run_worker_until_drained(
        broker, [("ohlc", payload)],
        fake_fetch_bar_volume=_fake_fetch,
        now_ts=float(bar_open_s) + 65.0,  # 5s past 1m close
    ))

    items = _drain_update_queue(broker)
    assert items[0][1]["_volume"] == 137.0
    assert rest_calls == [bar_open_s]
    assert list(broker._ws_volume_baseline) == [], (
        "partial-coverage bars must NOT enter the baseline"
    )
    assert broker._ws_bad_bar_streak == 0, (
        "partial bars never count toward the bad-bar streak"
    )


def __test_ws_volume_low_outlier_triggers_rest__():
    """Baseline ready, new ws_vol way below median × ratio → REST."""
    import collections as _collections

    broker = _make_volume_broker(tf="1")
    bar_open_s = 1_700_000_000
    bar_open_ms = bar_open_s * 1000
    broker._ws_coverage_started_at = float(bar_open_s) - 60.0
    # Pre-seed baseline (≥ min) so the low-ratio branch is active.
    broker._ws_volume_baseline = _collections.deque(
        [100] * 6, maxlen=_WS_VOLUME_BASELINE_BARS,
    )
    broker._ws_quote_buckets[bar_open_s] = 1  # < 100 * 0.20

    rest_calls: list[int] = []

    def _fake_fetch(ts: int) -> float:
        rest_calls.append(ts)
        return 100.0

    payload = {
        "priceType": "bid", "t": bar_open_ms,
        "o": 1.0, "h": 1.1, "l": 0.9, "c": 1.05,
    }
    asyncio.run(_run_worker_until_drained(
        broker, [("ohlc", payload)],
        fake_fetch_bar_volume=_fake_fetch,
        now_ts=float(bar_open_s) + 65.0,
    ))

    items = _drain_update_queue(broker)
    assert items[0][1]["_volume"] == 100.0
    assert rest_calls == [bar_open_s]
    # REST-derived bar must NOT extend the baseline.
    assert list(broker._ws_volume_baseline) == [100] * 6


def __test_ws_volume_zero_triggers_rest__(caplog):
    """Full-coverage bar with 0 quotes → REST fallback always fires."""
    broker = _make_volume_broker(tf="1")
    bar_open_s = 1_700_000_000
    bar_open_ms = bar_open_s * 1000
    broker._ws_coverage_started_at = float(bar_open_s) - 60.0
    # No bucket entry for this bar → ws_vol == 0
    rest_calls: list[int] = []

    def _fake_fetch(ts: int) -> float:
        rest_calls.append(ts)
        return 42.0

    payload = {
        "priceType": "bid", "t": bar_open_ms,
        "o": 1.0, "h": 1.1, "l": 0.9, "c": 1.05,
    }
    caplog.set_level(logging.INFO, logger='pynecore')
    asyncio.run(_run_worker_until_drained(
        broker, [("ohlc", payload)],
        fake_fetch_bar_volume=_fake_fetch,
        now_ts=float(bar_open_s) + 65.0,
    ))

    items = _drain_update_queue(broker)
    assert items[0][1]["_volume"] == 42.0
    assert rest_calls == [bar_open_s]
    # The venue's REST volume is exact: the fallback is an INFO note
    fallback = [rec.levelno for rec in caplog.records if 'WS volume fallback' in rec.getMessage()]
    assert fallback == [logging.INFO]


def __test_ws_volume_consecutive_bad_bars_force_reconnect__():
    """Two REST-confirmed-bad full-coverage bars → WS close(4001)."""
    import collections as _collections

    broker = _make_volume_broker(tf="1")
    base_open = 1_700_000_000
    broker._ws_coverage_started_at = float(base_open) - 60.0
    broker._ws_volume_baseline = _collections.deque(
        [100] * 6, maxlen=_WS_VOLUME_BASELINE_BARS,
    )
    # Two consecutive bars at base+0 and base+60, both with ws=1
    # (low_ratio), REST returns 100 each time.
    for off in (0, 60):
        broker._ws_quote_buckets[base_open + off] = 1

    rest_calls: list[int] = []

    def _fake_fetch(ts: int) -> float:
        rest_calls.append(ts)
        return 100.0

    frames = []
    for off in (0, 60):
        frames.append(("ohlc", {
            "priceType": "bid", "t": (base_open + off) * 1000,
            "o": 1.0, "h": 1.1, "l": 0.9, "c": 1.05,
        }))
    asyncio.run(_run_worker_until_drained(
        broker, frames, fake_fetch_bar_volume=_fake_fetch,
        # 5s past the FIRST bar's close — bar 2 budget then still wide
        # open. The synth-deadline gate is per-bar; freezing wallclock
        # at the older bar's age keeps both REST budgets positive.
        now_ts=float(base_open) + 65.0,
    ))

    items = [item for item in _drain_update_queue(broker)
             if item is not None]
    # Both bars must have been delivered BEFORE the close fired.
    assert len(items) == 2
    assert all(it[1]["_volume"] == 100.0 for it in items)
    assert rest_calls == [base_open, base_open + 60]
    # WS close called exactly once with the reconnect signal.
    assert broker._ws.close_calls == [(4001, "quote-volume-stale")]
    assert broker.take_stream_disconnect_evidence() == (
        streaming_module.StreamDisconnectEvidence(
            streaming_module.StreamDisconnectOrigin.QUOTE_VOLUME_WATCHDOG,
            streaming_module.StreamDisconnectReason.QUOTE_VOLUME_STALE,
            0,
        )
    )
    # Streak counter reset after the close.
    assert broker._ws_bad_bar_streak == 0


def __test_ws_volume_rest_agreeing_low_bars_do_not_force_reconnect__():
    """Low WS counts that REST confirms are a quiet market: no close(4001)."""
    import collections as _collections

    broker = _make_volume_broker(tf="1")
    base_open = 1_700_000_000
    broker._ws_coverage_started_at = float(base_open) - 60.0
    broker._ws_volume_baseline = _collections.deque(
        [100] * 6, maxlen=_WS_VOLUME_BASELINE_BARS,
    )
    # Two low_ratio bars (10 < 100 * 0.20) whose REST volume matches
    # the WS count — the quote stream is alive, the venue is quiet.
    for off in (0, 60):
        broker._ws_quote_buckets[base_open + off] = 10

    rest_calls: list[int] = []

    def _fake_fetch(ts: int) -> float:
        rest_calls.append(ts)
        return 10.0

    frames = []
    for off in (0, 60):
        frames.append(("ohlc", {
            "priceType": "bid", "t": (base_open + off) * 1000,
            "o": 1.0, "h": 1.1, "l": 0.9, "c": 1.05,
        }))
    asyncio.run(_run_worker_until_drained(
        broker, frames, fake_fetch_bar_volume=_fake_fetch,
        now_ts=float(base_open) + 65.0,
    ))

    items = [item for item in _drain_update_queue(broker)
             if item is not None]
    assert len(items) == 2
    assert all(it[1]["_volume"] == 10.0 for it in items)
    assert rest_calls == [base_open, base_open + 60]
    assert broker._ws.close_calls == []
    assert broker._ws_bad_bar_streak == 0


def __test_ws_volume_rest_failed_emits_median__(caplog):
    """Baseline ready, ws=0, REST returns 0 → emit rolling median."""
    import collections as _collections

    broker = _make_volume_broker(tf="1")
    bar_open_s = 1_700_000_000
    bar_open_ms = bar_open_s * 1000
    broker._ws_coverage_started_at = float(bar_open_s) - 60.0
    broker._ws_volume_baseline = _collections.deque(
        [100] * 6, maxlen=_WS_VOLUME_BASELINE_BARS,
    )
    # ws_vol == 0 forces need_rest; fake REST also fails.
    rest_calls: list[int] = []

    def _fake_fetch(ts: int) -> float:
        rest_calls.append(ts)
        return 0.0

    payload = {
        "priceType": "bid", "t": bar_open_ms,
        "o": 1.0, "h": 1.1, "l": 0.9, "c": 1.05,
    }
    caplog.set_level(logging.INFO, logger='pynecore')
    asyncio.run(_run_worker_until_drained(
        broker, [("ohlc", payload)],
        fake_fetch_bar_volume=_fake_fetch,
        now_ts=float(bar_open_s) + 65.0,
    ))

    items = _drain_update_queue(broker)
    assert items[0][1]["_volume"] == 100.0  # median of [100]*6
    assert rest_calls == [bar_open_s]
    # An estimated volume stays a warning
    fallback = [rec.levelno for rec in caplog.records if 'WS volume fallback' in rec.getMessage()]
    assert fallback == [logging.WARNING]
    assert broker._ws_bad_bar_streak == 0, (
        "REST-failed median estimate must not bump the streak"
    )


def __test_ws_volume_rest_failed_no_baseline_emits_raw__():
    """No baseline yet, ws=3, REST fails → emit raw 3 + warning."""
    broker = _make_volume_broker(tf="1")
    bar_open_s = 1_700_000_000
    bar_open_ms = bar_open_s * 1000
    broker._ws_coverage_started_at = float(bar_open_s) - 60.0
    broker._ws_quote_buckets[bar_open_s] = 3  # triggers low_ratio? no:
    # baseline empty → low_ratio short-circuits False. But ws>0 and
    # !is_partial → need_rest is False. To force the REST path with no
    # baseline, route via the zero branch instead: drop the bucket.
    broker._ws_quote_buckets.pop(bar_open_s)

    rest_calls: list[int] = []

    def _fake_fetch(ts: int) -> float:
        rest_calls.append(ts)
        return 0.0

    payload = {
        "priceType": "bid", "t": bar_open_ms,
        "o": 1.0, "h": 1.1, "l": 0.9, "c": 1.05,
    }
    asyncio.run(_run_worker_until_drained(
        broker, [("ohlc", payload)],
        fake_fetch_bar_volume=_fake_fetch,
        now_ts=float(bar_open_s) + 65.0,
    ))

    items = _drain_update_queue(broker)
    # ws_vol was 0 (no bucket) and REST also failed; no baseline → raw 0.
    assert items[0][1]["_volume"] == 0.0
    assert rest_calls == [bar_open_s]
    assert list(broker._ws_volume_baseline) == []


def __test_ws_volume_backfill_preserves_next_bar_forming_volume__(monkeypatch):
    """A slow REST lookup for bar T cannot erase T+60 forming volume."""

    async def run_scenario() -> None:
        broker = _make_volume_broker(tf="1")
        bar_a_open_s = 1_700_000_040
        bar_b_open_s = bar_a_open_s + 60
        broker._ws_coverage_started_at = float(bar_a_open_s) + 30.0
        monkeypatch.setattr(
            streaming_module,
            "epoch_time",
            lambda: float(bar_a_open_s) + 65.0,
        )

        frames = [
            json.dumps({
                "destination": "ohlc.event",
                "payload": {
                    "priceType": "bid",
                    "t": bar_a_open_s * 1000,
                    "o": 1.0,
                    "h": 1.001,
                    "l": 0.999,
                    "c": 1.0005,
                },
            }),
            *[
                json.dumps({
                    "destination": "quote",
                    "payload": {
                        "bid": 1.0005 + index * 0.0001,
                        "ofr": 1.0007 + index * 0.0001,
                        "timestamp": (bar_b_open_s + index + 1) * 1000,
                    },
                })
                for index in range(3)
            ],
        ]

        class _ScriptedWS:
            close_code = None

            def __aiter__(self):
                self._iter = iter(frames)
                return self

            async def __anext__(self):
                try:
                    return next(self._iter)
                except StopIteration:
                    raise StopAsyncIteration

            async def close(self, code=None, reason=None):
                self.close_code = code

        rest_started = asyncio.Event()
        release_rest = asyncio.Event()

        async def blocked_rest_volume(*_args, **_kwargs) -> float:
            rest_started.set()
            await release_rest.wait()
            return 137.0

        broker._ws = _ScriptedWS()
        monkeypatch.setattr(
            broker,
            "_fetch_bar_volume_with_budget",
            blocked_rest_volume,
        )

        listener_task = asyncio.create_task(broker._listen_loop())
        worker_task = asyncio.create_task(broker._volume_backfill_worker_loop())
        await rest_started.wait()
        await listener_task

        assert broker._ws_quote_buckets[bar_b_open_s] == 3
        release_rest.set()
        await worker_task

        closed = await broker.watch_ohlcv("EURUSD", "1")
        forming = await broker.watch_ohlcv("EURUSD", "1")
        assert closed.is_closed is True
        assert closed.volume == 137.0
        assert forming.is_closed is False
        assert forming.volume == 1.0

    asyncio.run(run_scenario())


def __test_ws_quote_snapshots_survive_consumer_lag_through_same_bar_close__(
        monkeypatch,
):
    """Queued ticks retain cumulative volume and prices after bucket cleanup."""

    async def run_scenario() -> None:
        broker = _make_volume_broker(tf="1")
        bar_open_s = 1_700_000_040
        broker._ws_coverage_started_at = float(bar_open_s) - 5.0
        monkeypatch.setattr(
            streaming_module,
            "epoch_time",
            lambda: float(bar_open_s) + 60.0,
        )
        broker._last_bar_ohlcv = streaming_module.OHLCV(
            timestamp=(bar_open_s - 60) * 1000,
            open=1.0,
            high=1.0,
            low=1.0,
            close=1.0,
            volume=1.0,
            is_closed=True,
        )

        frames = [
            json.dumps({
                "destination": "quote",
                "payload": {
                    "bid": 1.1,
                    "ofr": 1.1002,
                    "timestamp": (bar_open_s + 1) * 1000,
                },
            }),
            json.dumps({
                "destination": "quote",
                "payload": {
                    "bid": 1.3,
                    "ofr": 1.3002,
                    "timestamp": (bar_open_s + 2) * 1000,
                },
            }),
            json.dumps({
                "destination": "quote",
                "payload": {
                    "bid": 1.2,
                    "ofr": 1.2002,
                    "timestamp": (bar_open_s + 3) * 1000,
                },
            }),
            json.dumps({
                "destination": "ohlc.event",
                "payload": {
                    "priceType": "bid",
                    "t": bar_open_s * 1000,
                    "o": 1.0,
                    "h": 1.3,
                    "l": 1.0,
                    "c": 1.2,
                },
            }),
        ]

        class _ScriptedWS:
            close_code = None

            def __aiter__(self):
                self._iter = iter(frames)
                return self

            async def __anext__(self):
                try:
                    return next(self._iter)
                except StopIteration:
                    raise StopAsyncIteration

            async def close(self, code=None, reason=None):
                self.close_code = code

        broker._ws = _ScriptedWS()
        listener_task = asyncio.create_task(broker._listen_loop())
        worker_task = asyncio.create_task(broker._volume_backfill_worker_loop())
        await listener_task
        await worker_task

        assert bar_open_s not in broker._ws_quote_buckets
        first = await broker.watch_ohlcv("EURUSD", "1")
        second = await broker.watch_ohlcv("EURUSD", "1")
        third = await broker.watch_ohlcv("EURUSD", "1")
        closed = await broker.watch_ohlcv("EURUSD", "1")

        assert [first.close, second.close, third.close] == [1.1, 1.3, 1.2]
        assert [first.volume, second.volume, third.volume] == [1.0, 2.0, 3.0]
        assert [
            first.extra_fields["ask_close"],
            second.extra_fields["ask_close"],
            third.extra_fields["ask_close"],
        ] == [1.1002, 1.3002, 1.2002]
        assert third.high == 1.3
        assert closed.is_closed is True
        assert closed.volume == 3.0

    asyncio.run(run_scenario())


def __test_ws_volume_listener_buckets_quotes_by_timestamp__():
    """Listener routes per-quote ``timestamp`` into the correct bucket.

    A reconnect-mid-bar quote that arrives AFTER the previous bar
    closed must NOT pollute the previous bar's count; it must land in
    the bucket corresponding to its own ``timestamp``.
    """
    broker = _make_volume_broker(tf="1")
    # 60-aligned for tf=60: 1_700_000_040 % 60 == 0
    bar_a_open_s = 1_700_000_040     # bar A
    bar_b_open_s = bar_a_open_s + 60  # bar B
    # Coverage started BEFORE bar A so both bars are full-coverage.
    broker._ws_coverage_started_at = float(bar_a_open_s) - 5.0

    # Three quotes for bar A (timestamps inside bar A), then one quote
    # for bar B that arrives AFTER bar A's close (e.g. a late tick that
    # in the old global-counter design would have been counted into the
    # already-closed bar A).
    quote_a_ts_ms = [
        (bar_a_open_s + 10) * 1000,
        (bar_a_open_s + 20) * 1000,
        (bar_a_open_s + 40) * 1000,
    ]
    quote_b_ts_ms = (bar_b_open_s + 5) * 1000

    frames = []
    for ts in quote_a_ts_ms:
        frames.append(json.dumps({
            "destination": "quote",
            "payload": {"bid": 1.0, "ofr": 1.0001, "timestamp": ts},
        }))
    # Bar A close arrives BEFORE bar B's quote
    frames.append(json.dumps({
        "destination": "ohlc.event",
        "payload": {"priceType": "bid", "t": bar_a_open_s * 1000,
                    "o": 1.0, "h": 1.001, "l": 0.999, "c": 1.0005},
    }))
    frames.append(json.dumps({
        "destination": "quote",
        "payload": {"bid": 1.0, "ofr": 1.0001, "timestamp": quote_b_ts_ms},
    }))
    _drive_listener_with_frames(broker, frames)

    # Bar A's bucket should hold exactly 3; bar B's bucket should hold 1.
    # The OHLC close did NOT consume the bucket (worker is not running
    # in this test) — we are asserting the listener-side bucketing
    # directly.
    assert broker._ws_quote_buckets[bar_a_open_s] == 3
    assert broker._ws_quote_buckets[bar_b_open_s] == 1


# =======================================================================
# PositionPort transport surface (hedging-mode one-way emulation)
#
# The FIFO/reversal/bracket-replication LOGIC is covered in core
# (test_038/test_039_one_way_emulator) — these tests only verify the
# per-entity Capital.com wire shapes and the connect-time wiring,
# mirroring the cTrader plugin's test split.
# =======================================================================

from pynecore.core.broker.exceptions import OrderSkippedByPlugin  # noqa: E402
from pynecore.core.broker.one_way_emulator import close_leg_row_client_order_id  # noqa: E402
from pynecore.core.broker.store_helpers import (  # noqa: E402
    EXTRAS_KEY_CLOSE_LEG_ID,
    STATE_CLOSE_LEG,
    create_close_leg_row,
)
from pynecore_capitalcom.helpers import _size_from_units  # noqa: E402


def _hedged(broker):
    broker._hedging_enabled = True
    broker.position_port = broker
    return broker


def __test_fetch_raw_positions_returns_legs_oldest_first__():
    broker = _FakeBroker(config=_make_config(), responses={
        ('positions', 'get'): {'positions': [
            {'market': {'epic': 'EURUSD'},
             'position': {'dealId': 'B', 'direction': 'BUY', 'size': 2.0,
                          'level': 1.12, 'upl': 3.0,
                          'createdDateUTC': '2026-07-10T10:00:01.000'}},
            {'market': {'epic': 'GBPUSD'},  # other symbol — filtered
             'position': {'dealId': 'X', 'direction': 'SELL', 'size': 1.0,
                          'level': 1.25,
                          'createdDateUTC': '2026-07-10T09:00:00.000'}},
            {'market': {'epic': 'EURUSD'},  # missing dealId — skipped
             'position': {'direction': 'BUY', 'size': 9.0, 'level': 1.0}},
            {'market': {'epic': 'EURUSD'},
             'position': {'dealId': 'A', 'direction': 'SELL', 'size': 1.0,
                          'level': 1.15, 'upl': -1.0,
                          'createdDateUTC': '2026-07-10T10:00:00.000'}},
        ]},
    })
    legs = asyncio.run(broker.fetch_raw_positions('EURUSD'))
    assert [leg.leg_id for leg in legs] == ['A', 'B']  # oldest first
    assert legs[0].side == 'sell' and legs[0].qty == 1.0
    assert legs[0].entry_price == 1.15 and legs[0].unrealized_pnl == -1.0
    assert legs[1].side == 'buy' and legs[1].qty == 2.0
    assert legs[0].open_time < legs[1].open_time


def __test_get_position_hedging_branch_nets_survivor_legs__():
    """Hedging mode: mixed rows net through the core virtual-FIFO
    aggregator — the SELL leg consumes the oldest BUY, the survivor's
    price becomes the entry price (NOT the gross same-side average)."""
    broker = _hedged(_FakeBroker(config=_make_config(), responses={
        ('positions', 'get'): {'positions': [
            {'market': {'epic': 'EURUSD'},
             'position': {'dealId': 'B1', 'direction': 'BUY', 'size': 1.0,
                          'level': 1.10, 'upl': 1.0,
                          'createdDateUTC': '2026-07-10T10:00:00.000'}},
            {'market': {'epic': 'EURUSD'},
             'position': {'dealId': 'B2', 'direction': 'BUY', 'size': 2.0,
                          'level': 1.12, 'upl': 2.0,
                          'createdDateUTC': '2026-07-10T10:00:01.000'}},
            {'market': {'epic': 'EURUSD'},
             'position': {'dealId': 'S1', 'direction': 'SELL', 'size': 1.0,
                          'level': 1.15, 'upl': 0.5,
                          'createdDateUTC': '2026-07-10T10:00:02.000'}},
        ]},
    }))
    pos = asyncio.run(broker.get_position('EURUSD'))
    assert pos is not None
    assert pos.side == 'long' and pos.size == 2.0
    assert abs(pos.entry_price - 1.12) < 1e-12  # survivor leg, not gross avg
    assert pos.unrealized_pnl == 3.5


def __test_get_volume_quantizer_snaps_to_lot_step__(tmp_path):
    broker, store, _ = _make_broker(tmp_path)
    quantize = asyncio.run(broker.get_volume_quantizer('EURUSD'))
    assert quantize(1.237) == 124  # lot_step=0.01
    assert quantize(0.004) == 0
    store.close()


def __test_size_from_units_is_float_artifact_free__():
    assert repr(_size_from_units(7, 0.01)) == '0.07'
    assert repr(_size_from_units(124, 0.01)) == '1.24'
    assert repr(_size_from_units(3, 0.0001)) == '0.0003'
    assert _size_from_units(5, 1.0) == 5.0


def __test_place_leg_overrides_qty_in_body__(tmp_path):
    broker, store, _ = _make_broker(tmp_path, responses={
        ('positions', 'post'): {'dealReference': 'r'},
        ('confirms/r', 'get'): {
            'dealStatus': 'ACCEPTED', 'status': 'OPEN',
            'dealId': 'd', 'level': 1.0, 'size': 0.5,
        },
    })
    env = _entry_envelope(qty=3.0)  # residual differs from intent.qty
    result = asyncio.run(broker.place_leg(env, 0.5))
    call = [c for c in broker._calls if c[0] == 'positions' and c[1] == 'post'][0]
    assert abs(call[2]['size'] - 0.5) < 1e-12
    assert result[0].id == 'd'
    store.close()


def __test_reject_out_of_range_skips_below_min__(tmp_path):
    broker, store, _ = _make_broker(tmp_path)
    env = _entry_envelope(qty=3.0)
    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(broker.reject_out_of_range(env, 0.001))  # min_size=0.01
    assert exc.value.reason == 'below_min_size'
    store.close()


def __test_close_leg_deletes_row_and_marks_closing__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/L1', 'delete'): {},
    })
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='L1', extras={'kind': 'position'})
    ctx.add_ref('coid-entry', 'deal_id', 'L1')
    asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'coid-close:L1'))
    assert ('positions/L1', 'delete', None) in broker._calls
    row = ctx.get_order('coid-entry')
    assert row is not None and row.state == 'closing'
    store.close()


def __test_close_leg_whose_closing_write_fails_parks_the_leg_close__(tmp_path):
    """The DELETE landed, but the entry's ``closing`` audit cannot be written:
    the leg close parks with a typed unknown disposition under its own coid
    (the core's close-leg row settles it from venue data), never a raw
    storage error, and no ``closing`` state is left without its audit."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/L1', 'delete'): {},
    })
    __test_helper_seed_leg_entry(ctx)
    log_event = ctx.log_event

    def failing(kind, *args, **kwargs):
        if kind == 'close_dispatched':
            raise sqlite3.OperationalError("disk I/O error")
        return log_event(kind, *args, **kwargs)

    ctx.log_event = failing
    with pytest.raises(OrderDispositionUnknownError) as parked:
        asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'coid-close:L1'))
    assert parked.value.client_order_id == 'coid-close:L1'
    assert isinstance(parked.value.__cause__, sqlite3.OperationalError)
    row = ctx.get_order('coid-entry')
    assert row is not None and row.state == 'confirmed'
    store.close()


def __test_close_leg_not_found_is_benign__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/L1', 'delete'): OrderNotFoundError(
            'error.not-found.dealId', ref_type='deal_id'),
    })
    asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'coid-close:L1'))
    store.close()


def __test_helper_seed_leg_entry(ctx):
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='L1', extras={'kind': 'position'})
    ctx.add_ref('coid-entry', 'deal_id', 'L1')


def __test_close_leg_stale_not_found_on_a_listed_leg_is_retried__(tmp_path):
    """A not-found DELETE on a leg ``/positions`` still lists is stale routing
    (measured, cycle 65): the close is sent once more, never reported as
    landed while the leg stays open."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/L1', 'delete'): {},
        ('positions', 'get'): {'positions': [
            {'position': {'dealId': 'L1', 'size': 1.0, 'direction': 'BUY',
                          'level': 1.1}, 'market': {'epic': 'EURUSD'}},
        ]},
    })
    __test_helper_seed_leg_entry(ctx)
    original_call = broker._call
    state = {'first_delete': True}

    async def flaky_call(endpoint, *, data=None, method='post'):
        if endpoint == 'positions/L1' and method == 'delete' and state['first_delete']:
            state['first_delete'] = False
            broker._calls.append((endpoint, method, data))
            raise OrderNotFoundError('error.not-found.dealId', ref_type='deal_id')
        return await original_call(endpoint, data=data, method=method)

    broker._call = flaky_call
    asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'coid-close:L1'))
    deletes = [c for c in broker._calls if c[0] == 'positions/L1' and c[1] == 'delete']
    assert len(deletes) == 2
    row = ctx.get_order('coid-entry')
    assert row is not None and row.state == 'closing'
    store.close()


def __test_close_leg_not_found_on_a_still_listed_leg_does_not_land__(tmp_path):
    """A leg the venue keeps listing while every DELETE answers not-found was
    not closed: the close raises the unknown-disposition error, so the core's
    close-leg row stays pending instead of being booked as landed."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/L1', 'delete'): OrderNotFoundError(
            'error.not-found.dealId', ref_type='deal_id'),
        ('positions', 'get'): {'positions': [
            {'position': {'dealId': 'L1', 'size': 1.0, 'direction': 'BUY',
                          'level': 1.1}, 'market': {'epic': 'EURUSD'}},
        ]},
    })
    __test_helper_seed_leg_entry(ctx)
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'coid-close:L1'))
    deletes = [c for c in broker._calls if c[0] == 'positions/L1' and c[1] == 'delete']
    assert len(deletes) == 2
    row = ctx.get_order('coid-entry')
    assert row is not None and row.state == 'confirmed'
    store.close()


def __test_close_leg_unresolved_on_a_rekeyed_deal_retargets_the_core_row__(tmp_path):
    """A leg whose journal row moved onto another deal is closed on that deal,
    and the core's close-leg row is retargeted to it first: when that DELETE
    also answers not-found while the deal stays listed, the pending row names
    the open deal, so the replay re-sends to it instead of settling on the old
    id's absence."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/L1', 'delete'): OrderNotFoundError(
            'error.not-found.dealId', ref_type='deal_id'),
        ('error', 'positions/L2', 'delete'): OrderNotFoundError(
            'error.not-found.dealId', ref_type='deal_id'),
        ('positions', 'get'): {'positions': [
            {'position': {'dealId': 'L2', 'size': 1.0, 'direction': 'BUY',
                          'level': 1.1}, 'market': {'epic': 'EURUSD'}},
        ]},
    })
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='L2', extras={'kind': 'position'})
    ctx.add_ref('coid-entry', 'deal_id', 'L1')
    create_close_leg_row(
        ctx, coid='pcl:Long:L1', symbol='EURUSD', side='sell', qty=100.0,
        intent_key='Long\x00', pine_entry_id='Long',
        parent_close_coid='pcl:Long', leg_id='L1', leg_volume=100,
        leg_pre_volume=100,
    )
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1'))
    assert [c[0] for c in broker._calls if c[1] == 'delete'] == [
        'positions/L1', 'positions/L2']
    row = ctx.get_order('pcl:Long:L1')
    assert row is not None and row.closed_ts_ms is None
    assert (row.extras or {})[EXTRAS_KEY_CLOSE_LEG_ID] == 'L2'
    store.close()


def __test_close_leg_interrupted_after_the_rekey_keeps_the_new_target__(tmp_path, monkeypatch):
    """The not-found DELETE's judgement moves the entry onto the deal a
    back-link names. The core's close-leg row moves with it in the same
    transaction, so a process interrupted before the close-leg path's own
    retarget still leaves the pending row naming the open deal."""
    from pynecore_capitalcom import execution
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/L1', 'delete'): OrderNotFoundError(
            'error.not-found.dealId', ref_type='deal_id'),
        ('positions', 'get'): {'positions': [
            {'position': {'dealId': 'L2', 'size': 1.0, 'direction': 'BUY',
                          'level': 1.1, 'workingOrderId': 'L1'},
             'market': {'epic': 'EURUSD'}},
        ]},
        ('history/activity', 'get'): {'activities': [
            {'dateUTC': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3],
             'dealId': 'L2', 'type': 'POSITION',
             'status': 'EXECUTED', 'source': 'USER', 'epic': 'EURUSD',
             'details': {'workingOrderId': 'L1', 'direction': 'BUY', 'size': 1.0,
                         'level': 1.1}},
        ]},
    })
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='L1', extras={'kind': 'working'})
    ctx.add_ref('coid-entry', 'deal_id', 'L1')
    create_close_leg_row(
        ctx, coid='pcl:Long:L1', symbol='EURUSD', side='sell', qty=100.0,
        intent_key='Long\x00', pine_entry_id='Long',
        parent_close_coid='pcl:Long', leg_id='L1', leg_volume=100,
        leg_pre_volume=100,
    )

    def interrupted(*_args, **_kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(execution, 'update_close_leg_state', interrupted)
    with pytest.raises(KeyboardInterrupt):
        asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1'))
    entry = ctx.get_order('coid-entry')
    assert entry is not None and entry.exchange_order_id == 'L2'
    row = ctx.get_order('pcl:Long:L1')
    assert row is not None and row.closed_ts_ms is None
    assert (row.extras or {})[EXTRAS_KEY_CLOSE_LEG_ID] == 'L2'
    store.close()


def __test_close_leg_not_found_on_a_gone_leg_is_benign__(tmp_path):
    """A not-found DELETE on a leg the venue no longer lists is the landed
    close (or a broker-side sweep): a benign no-op with no second DELETE."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/L1', 'delete'): OrderNotFoundError(
            'error.not-found.dealId', ref_type='deal_id'),
        ('positions', 'get'): {'positions': []},
        ('history/activity', 'get'): {'activities': []},
    })
    __test_helper_seed_leg_entry(ctx)
    asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'coid-close:L1'))
    deletes = [c for c in broker._calls if c[0] == 'positions/L1' and c[1] == 'delete']
    assert len(deletes) == 1
    store.close()


def __test_close_leg_transport_maps_to_disposition_unknown__(tmp_path):
    from pynecore.core.broker.exceptions import ExchangeConnectionError
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/L1', 'delete'): ExchangeConnectionError('drop'),
    })
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'coid-close:L1'))
    store.close()


# --- The close fill of a core leg close carries the close-leg coid ---------
#
# The core tells a hedging account's netting closes from the strategy's own
# closes by the close fill's ``client_order_id``
# (``OneWayEmulator.netting_close_owner``): it must be the coid ``close_leg``
# received, on every path that delivers that fill.


def __test_helper_leg_close_setup(tmp_path, responses=None):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/L1', 'delete'): {},
        **(responses or {}),
    })
    _hedged(broker)
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     filled_qty=1.0, state='confirmed', pine_entry_id='Long',
                     exchange_order_id='L1',
                     extras={'kind': 'position', 'entry_filled_at': 1.0})
    ctx.add_ref('coid-entry', 'deal_id', 'L1')
    create_close_leg_row(
        ctx, coid='pcl:Long:L1', symbol='EURUSD', side='sell', qty=1.0,
        intent_key='Long\x00', pine_entry_id='Long',
        parent_close_coid='pcl:Long', leg_id='L1', leg_volume=100,
        leg_pre_volume=100,
    )
    # The core quantizes the leg volume before it sends a leg close.
    asyncio.run(broker.get_volume_quantizer('EURUSD'))
    return broker, store, ctx


def __test_helper_leg_close_activity():
    return {
        'dateUTC': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3],
        'dealId': 'L1', 'type': 'POSITION', 'status': 'EXECUTED', 'source': 'USER',
        'epic': 'EURUSD',
        'details': {'direction': 'SELL', 'size': 1.0, 'level': 1.2},
    }


def __test_helper_names_the_close_leg_row(ctx, coid):
    row = ctx.get_order(close_leg_row_client_order_id(coid))
    return row is not None and row.state == STATE_CLOSE_LEG


def __test_leg_close_activity_fill_carries_the_close_leg_coid__(tmp_path):
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path)
    asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1'))
    events = asyncio.run(_drain_agen(broker._process_activity(
        [__test_helper_leg_close_activity()])))
    assert len(events) == 1
    ev = events[0]
    assert ev.leg_type == LegType.CLOSE and ev.event_type == 'filled'
    assert ev.order.client_order_id == 'pcl:Long:L1'
    assert __test_helper_names_the_close_leg_row(ctx, ev.order.client_order_id)
    assert ev.order.id == 'L1' and ev.pine_id == 'Long'
    store.close()


def __test_leg_close_resend_fill_carries_the_attempt_coid__(tmp_path):
    """A replay re-send's attempt id is what its fill reports; the core maps it
    back to the close-leg row."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path)
    asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1#r1'))
    events = asyncio.run(_drain_agen(broker._process_activity(
        [__test_helper_leg_close_activity()])))
    assert [ev.order.client_order_id for ev in events] == ['pcl:Long:L1#r1']
    assert __test_helper_names_the_close_leg_row(ctx, events[0].order.client_order_id)
    store.close()


def __test_leg_close_with_a_lost_answer_keeps_the_coid_for_its_fill__(tmp_path):
    """The DELETE's answer is lost: the own-close record written before it
    left still names the leg close, so the fill reports its coid."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path, responses={
        ('error', 'positions/L1', 'delete'): ExchangeConnectionError('drop'),
    })
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1'))
    events = asyncio.run(_drain_agen(broker._process_activity(
        [__test_helper_leg_close_activity()])))
    assert [ev.order.client_order_id for ev in events] == ['pcl:Long:L1']
    store.close()


def __test_leg_close_fill_after_a_restart_carries_the_close_leg_coid__(tmp_path):
    """A later process, with nothing of the send in memory, reads the coid
    from the journal."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path)
    asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1'))
    restarted = _hedged(_FakeBroker(config=_make_config(), responses={
        ('markets/EURUSD', 'get'): _RULES_RESP,
    }))
    restarted.store_ctx = ctx
    events = asyncio.run(_drain_agen(restarted._process_activity(
        [__test_helper_leg_close_activity()])))
    assert [ev.order.client_order_id for ev in events] == ['pcl:Long:L1']
    store.close()


def __test_vanished_leg_close_fill_carries_the_close_leg_coid__(tmp_path):
    """No activity is published for the DELETE: the close fill booked from
    the position's disappearance reports the leg close's coid too."""
    market = dict(_RULES_RESP)
    market['snapshot'] = {'bid': 1.2000, 'offer': 1.2002}
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path, responses={
        ('markets/EURUSD', 'get'): market,
    })
    asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1'))
    row = ctx.get_order('coid-entry')
    assert row is not None and row.state == 'closing'
    events = asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))
    assert len(events) == 1
    assert events[0].leg_type == LegType.CLOSE
    assert events[0].order.client_order_id == 'pcl:Long:L1'
    store.close()


def __test_vanished_leg_close_fill_ignores_an_earlier_attempt_record__(tmp_path):
    """An hour-old leg close attempt under another close-leg row is still on
    the row's own-close records; the disappearance fill of the accepted DELETE
    reports the accepted close's coid, not the entry's."""
    market = dict(_RULES_RESP)
    market['snapshot'] = {'bid': 1.2000, 'offer': 1.2002}
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path, responses={
        ('markets/EURUSD', 'get'): market,
    })
    earlier = time.time() - 3600.0
    row = ctx.get_order('coid-entry')
    assert row is not None
    ctx.upsert_order('coid-entry', extras={
        **(row.extras or {}),
        EXTRAS_KEY_OWN_CLOSES: [{'full': True, 'size': None, 'sent_at': earlier,
                                 'done_at': earlier + 1.0, 'matched': [],
                                 'coid': 'pcl:Old:L1'}],
    })
    asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1'))
    events = asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))
    assert len(events) == 1
    assert events[0].order.client_order_id == 'pcl:Long:L1'
    store.close()


def __test_close_without_a_leg_close_record_keeps_the_entry_coid__(tmp_path):
    """Someone else's close, and an own close sent without a core coid, name
    no leg close: their fills keep the position row's client order id."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path)
    broker.on_unexpected_cancel = 'ignore'
    foreign = asyncio.run(_drain_agen(broker._process_activity(
        [__test_helper_leg_close_activity()])))
    assert [ev.order.client_order_id for ev in foreign] == ['coid-entry']
    store.close()

    broker, store, ctx = __test_helper_leg_close_setup(tmp_path / 'own')
    activity = __test_helper_leg_close_activity()
    _seed_own_close(ctx, 'coid-entry', activity)
    own = asyncio.run(_drain_agen(broker._process_activity([activity])))
    assert [ev.order.client_order_id for ev in own] == ['coid-entry']
    store.close()


def __test_manual_partial_close_in_a_leg_close_window_keeps_the_entry_coid__(tmp_path):
    """A manual 0.25 reduction just before the DELETE and the DELETE's 0.75
    close of the rest arrive in one poll. Neither is the 1.0 leg close the
    core dispatched, so neither is the bot's own close: both are reported as
    an intervention and neither fill reports the leg close's coid, so the
    manual reduction is never booked as the core's close."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path)
    asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1'))
    manual = __test_helper_leg_close_activity()
    manual['details'] = {**manual['details'], 'size': 0.25}
    rest = __test_helper_leg_close_activity()
    rest['dateUTC'] = (datetime.now(timezone.utc) + timedelta(milliseconds=5)).strftime(
        '%Y-%m-%dT%H:%M:%S.%f')[:-3]
    rest['details'] = {**rest['details'], 'size': 0.75}
    row = ctx.get_order('coid-entry')
    assert row is not None
    for activity in (manual, rest):
        assert broker._own_close_leg_coid(row, activity) is None
        assert broker._matching_own_close(row, activity) is None
    broker.on_unexpected_cancel = 'ignore'
    events = asyncio.run(_drain_agen(broker._process_activity([manual, rest])))
    assert events and all(ev.order.client_order_id == 'coid-entry' for ev in events)
    kinds = _event_kinds(ctx, 'coid-entry')
    assert 'own_close_activity_attributed' not in kinds
    assert kinds.count('manual_close_report_pending') == 2
    store.close()


def __test_close_leg_sends_the_delete_without_reading_market_metadata__(tmp_path):
    """The DELETE needs only the dealId: with no cached lot step and a market
    read that would fail, the leg close still goes out, and its record
    explains no activity (nothing identifies the leg close's size)."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path)
    broker._responses[('error', 'markets/EURUSD', 'get')] = ValueError(
        'malformed market metadata')
    broker._instrument_rules_cache.clear()
    broker._calls.clear()
    asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1'))
    assert [(endpoint, method) for endpoint, method, _ in broker._calls] == [
        ('positions/L1', 'delete')]
    row = ctx.get_order('coid-entry')
    assert row is not None and row.state == 'closing'
    assert broker._own_close_leg_coid(row, __test_helper_leg_close_activity()) is None
    store.close()


def __test_vanish_after_a_lost_leg_close_answer_requests_quarantine__(tmp_path):
    """The DELETE's answer is lost and the deal leaves the venue with no
    activity: an SL or a manual close look the same, so no fill is booked and
    an external-intervention quarantine is requested."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path, responses={
        ('error', 'positions/L1', 'delete'): ExchangeConnectionError('drop'),
    })
    latched = []
    broker.quarantine_sink = _recording_sink(broker, latched)
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1'))
    row = ctx.get_order('coid-entry')
    assert row is not None and row.state == 'confirmed'
    verdict = broker._unattributed_vanish(row)
    assert verdict.resolution is MissingResolution.CLOSED
    assert latched == [QuarantineKind.EXTERNAL_INTERVENTION]
    assert len([k for k in _event_kinds(ctx, 'coid-entry') if k == 'leg_close_unresolved_vanish']) == 1
    assert [k for k in _event_kinds(ctx, 'coid-entry') if k == 'position_vanished_unattributed'] == []
    store.close()


def __test_unresolved_vanish_without_a_sink_keeps_the_row_live__(tmp_path):
    """A run without a quarantine sink cannot latch: the deal whose leg close
    had an unknown outcome is not retired, at runtime nor at startup. The
    verdict stays inconclusive, no fill and no retirement event is written,
    and the row stays live for the next pass; a sink wired later latches and
    retires it."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path, responses={
        ('error', 'positions/L1', 'delete'): ExchangeConnectionError('drop'),
    })
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1'))
    assert broker.quarantine_sink is None
    row = ctx.get_order('coid-entry')
    assert row is not None
    for _ in range(2):
        verdict = broker._unattributed_vanish(row)
        assert verdict.resolution is MissingResolution.INCONCLUSIVE
    broker._retire_startup_orphans({}, {}, closed_deals=set(), activities=[])
    row = ctx.get_order('coid-entry')
    assert row is not None and row.closed_ts_ms is None
    kinds = _event_kinds(ctx, 'coid-entry')
    assert 'leg_close_unresolved_vanish' not in kinds
    assert 'position_vanished_unattributed' not in kinds
    assert ctx.iter_open_quarantines() == []

    latched = []
    broker.quarantine_sink = _recording_sink(broker, latched)
    assert broker._unattributed_vanish(row).resolution is MissingResolution.CLOSED
    assert latched == [QuarantineKind.EXTERNAL_INTERVENTION]
    assert _event_kinds(ctx, 'coid-entry').count('leg_close_unresolved_vanish') == 1
    store.close()


def __test_vanish_without_a_leg_close_requests_no_quarantine__(tmp_path):
    """Without an unresolved leg close the unattributed disappearance keeps
    its retire-and-audit outcome."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path)
    latched = []
    broker.quarantine_sink = _recording_sink(broker, latched)
    row = ctx.get_order('coid-entry')
    assert row is not None
    broker._unattributed_vanish(row)
    assert latched == []
    assert len([k for k in _event_kinds(ctx, 'coid-entry') if k == 'position_vanished_unattributed']) == 1
    store.close()


def __test_startup_vanish_after_a_lost_leg_close_answer_requests_quarantine__(tmp_path):
    """The DELETE's answer is lost, the process restarts and the deal is gone
    with no close activity: the startup retirement requests the same
    external-intervention quarantine the runtime path does, before the row is
    retired, so the restart cannot drop the unresolved close."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path, responses={
        ('error', 'positions/L1', 'delete'): ExchangeConnectionError('drop'),
    })
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1'))
    restarted = _hedged(_FakeBroker(config=_make_config(), responses={
        ('markets/EURUSD', 'get'): _RULES_RESP,
    }))
    restarted.store_ctx = ctx
    latched = []

    def sink(reason, context, *, kind, cause=None):
        row_now = ctx.get_order('coid-entry')
        latched.append((kind, row_now is not None and row_now.closed_ts_ms is None))
        _store_test_latch(restarted, reason, context, kind)

    restarted.quarantine_sink = sink
    restarted._retire_startup_orphans({}, {}, closed_deals=set(), activities=[])
    assert latched == [(QuarantineKind.EXTERNAL_INTERVENTION, True)]
    row = ctx.get_order('coid-entry')
    assert row is not None and row.closed_ts_ms is not None
    kinds = _event_kinds(ctx, 'coid-entry')
    assert kinds.count('leg_close_unresolved_vanish') == 1
    assert 'position_vanished_unattributed' not in kinds
    store.close()


def __test_startup_vanish_without_a_leg_close_requests_no_quarantine__(tmp_path):
    """Without an unresolved leg close the startup retirement keeps its
    retire-and-audit outcome."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path)
    latched = []
    broker.quarantine_sink = _recording_sink(broker, latched)
    broker._retire_startup_orphans({}, {}, closed_deals=set(), activities=[])
    assert latched == []
    assert _event_kinds(ctx, 'coid-entry').count('position_vanished_unattributed') == 1
    store.close()


def __test_leg_close_the_snapshot_outlived_requests_no_quarantine_on_a_later_vanish__(tmp_path):
    """A week-old leg close lost its answer, and a snapshot read long after it
    could have landed still listed the deal: that DELETE did not close it, so
    a later disappearance without activity (an SL, a manual close) keeps the
    retire-and-audit outcome instead of a quarantine."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path)
    latched = []
    broker.quarantine_sink = _recording_sink(broker, latched)
    week_ago = time.time() - 7 * 86400.0
    row = ctx.get_order('coid-entry')
    assert row is not None
    ctx.upsert_order('coid-entry', extras={
        **(row.extras or {}),
        EXTRAS_KEY_OWN_CLOSES: [{'full': True, 'size': None, 'sent_at': week_ago,
                                 'done_at': week_ago + 30.0, 'matched': [],
                                 'coid': 'pcl:Long:L1', 'leg_size': 1.0}],
    })
    row = ctx.get_order('coid-entry')
    assert row is not None and broker._unresolved_leg_close(row)
    broker._note_outlived_leg_closes({'L1': {'position': {'dealId': 'L1'}}},
                                     week_ago + 3600.0)
    row = ctx.get_order('coid-entry')
    assert row is not None and not broker._unresolved_leg_close(row)
    record = (row.extras or {})[EXTRAS_KEY_OWN_CLOSES][0]
    assert record[OWN_CLOSE_LEG_OUTLIVED] == week_ago + 3600.0
    broker._unattributed_vanish(row)
    assert latched == []
    assert _event_kinds(ctx, 'coid-entry').count('position_vanished_unattributed') == 1
    store.close()


def __test_leg_close_snapshot_inside_its_landing_window_proves_nothing__(tmp_path):
    """A snapshot read while the lost DELETE may still land, one without a
    read start, and one that no longer lists the deal leave the leg close
    unresolved: its later disappearance still requests the quarantine."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path, responses={
        ('error', 'positions/L1', 'delete'): ExchangeConnectionError('drop'),
    })
    latched = []
    broker.quarantine_sink = _recording_sink(broker, latched)
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1'))
    listed = {'L1': {'position': {'dealId': 'L1'}}}
    broker._note_outlived_leg_closes(listed, time.time())
    broker._note_outlived_leg_closes(listed, None)
    broker._note_outlived_leg_closes({}, time.time() + 7 * 86400.0)
    row = ctx.get_order('coid-entry')
    assert row is not None and broker._unresolved_leg_close(row)
    assert OWN_CLOSE_LEG_OUTLIVED not in (row.extras or {})[EXTRAS_KEY_OWN_CLOSES][0]
    broker._unattributed_vanish(row)
    assert latched == [QuarantineKind.EXTERNAL_INTERVENTION]
    store.close()


def __test_startup_unresolved_vanish_quarantine_survives_a_failed_retirement__(tmp_path):
    """The engine's quarantine write joins an enclosing store transaction, so
    it is requested outside the row's retirement: a retirement that fails
    after the request leaves the row live under a committed latch, a retry
    retires it, and a fresh engine restores the external-intervention
    quarantine."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path, responses={
        ('error', 'positions/L1', 'delete'): ExchangeConnectionError('drop'),
    })
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1'))
    restarted = _hedged(_FakeBroker(config=_make_config(), responses={
        ('markets/EURUSD', 'get'): _RULES_RESP,
    }))
    restarted.store_ctx = ctx
    engine = OrderSyncEngine(broker=restarted, position=BrokerPosition(), symbol='EURUSD',
                             run_tag=ctx.run_tag, mintick=0.00001, store_ctx=ctx)
    restarted.quarantine_sink = engine.record_quarantine
    close_order = ctx.close_order

    def failing(coid, *args, **kwargs):
        if coid == 'coid-entry':
            del ctx.close_order
            raise sqlite3.OperationalError("disk I/O error")
        return close_order(coid, *args, **kwargs)

    ctx.close_order = failing
    with pytest.raises(sqlite3.OperationalError):
        restarted._retire_startup_orphans({}, {}, closed_deals=set(), activities=[])
    row = ctx.get_order('coid-entry')
    assert row is not None and row.closed_ts_ms is None
    assert 'leg_close_unresolved_vanish' not in _event_kinds(ctx, 'coid-entry')
    assert [q.kind for q in ctx.iter_open_quarantines()] == [
        str(QuarantineKind.EXTERNAL_INTERVENTION)]

    restarted._retire_startup_orphans({}, {}, closed_deals=set(), activities=[])
    row = ctx.get_order('coid-entry')
    assert row is not None and row.closed_ts_ms is not None
    assert _event_kinds(ctx, 'coid-entry').count('leg_close_unresolved_vanish') == 1
    assert len(ctx.iter_open_quarantines()) == 1

    fresh = OrderSyncEngine(broker=restarted, position=BrokerPosition(), symbol='EURUSD',
                            run_tag=ctx.run_tag, mintick=0.00001, store_ctx=ctx)
    assert fresh.venue_writes_blocked
    store.close()


def __test_startup_snapshot_rules_out_an_outlived_leg_close__(tmp_path):
    """A week-old leg close lost its answer, and the startup snapshot still
    lists the deal: startup rules that DELETE out like a runtime snapshot
    does, so the deal's disappearance before any runtime snapshot keeps the
    retire-and-audit outcome instead of a quarantine."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path, responses={
        ('positions', 'get'): {'positions': [_live_position('L1', size=1.0)]},
        ('workingorders', 'get'): {'workingOrders': []},
        ('history/activity', 'get'): {'activities': []},
    })
    latched = _capture_quarantine(broker)
    week_ago = time.time() - 7 * 86400.0
    row = ctx.get_order('coid-entry')
    assert row is not None
    ctx.upsert_order('coid-entry', extras={
        **(row.extras or {}),
        EXTRAS_KEY_OWN_CLOSES: [{'full': True, 'size': None, 'sent_at': week_ago,
                                 'done_at': week_ago + 30.0, 'matched': [],
                                 'coid': 'pcl:Long:L1', 'leg_size': 1.0}],
    })
    asyncio.run(broker._recover_in_flight_submissions())
    row = ctx.get_order('coid-entry')
    assert row is not None and row.closed_ts_ms is None
    assert not broker._unresolved_leg_close(row)
    broker._unattributed_vanish(row)
    assert latched == []
    assert _event_kinds(ctx, 'coid-entry').count('position_vanished_unattributed') == 1
    store.close()


def __test_missing_unfilled_market_entry_waits_the_activity_lag__(tmp_path):
    """A market entry the venue accepted without opening it at once has no
    fill booked; its deal gone from ``/positions`` may still have executed
    under a fresh dealId. Its cancelled event would report a filled quantity
    of 0 as the venue's, so the verdict waits until the execution's activity
    would have been read, like a resting order's."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/pos-1', 'get'): OrderNotFoundError(
            "API error occured: error.not-found.dealId", ref_type='deal_id',
        ),
    })
    ctx.upsert_order('coid-p', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='pos-1',
                     extras={'kind': 'position', 'missing_pending_since': time.time() - 10.0})
    row = ctx.get_order('coid-p')
    assert row is not None
    verdict = asyncio.run(broker._confirm_missing_cancelled(row))
    assert verdict.resolution is MissingResolution.INCONCLUSIVE
    ctx.upsert_order('coid-p', extras={'kind': 'position',
                                       'missing_pending_since': time.time() - 120.0})
    row = ctx.get_order('coid-p')
    assert row is not None
    verdict = asyncio.run(broker._confirm_missing_cancelled(row))
    assert verdict.resolution is MissingResolution.CANCELLED
    store.close()


def __test_unresolved_vanish_waits_for_a_stored_quarantine_latch__(tmp_path):
    """The engine keeps a latch whose store write failed in memory only. A
    position only that latch guards is never retired before the store holds
    it: at startup the row stays live, so a fresh engine still has it to
    judge, and the runtime verdict stays inconclusive until the engine's
    retry stored the latch, then retires the row."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path, responses={
        ('error', 'positions/L1', 'delete'): ExchangeConnectionError('drop'),
    })
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1'))
    restarted = _hedged(_FakeBroker(config=_make_config(), responses={
        ('markets/EURUSD', 'get'): _RULES_RESP,
    }))
    restarted.store_ctx = ctx
    engine = OrderSyncEngine(broker=restarted, position=BrokerPosition(), symbol='EURUSD',
                             run_tag=ctx.run_tag, mintick=0.00001, store_ctx=ctx)
    restarted.quarantine_sink = engine.record_quarantine
    record_quarantine = ctx.record_quarantine

    def failing(*args, **kwargs):
        raise sqlite3.OperationalError("disk I/O error")

    ctx.record_quarantine = failing
    restarted._retire_startup_orphans({}, {}, closed_deals=set(), activities=[])
    assert engine.venue_writes_blocked
    assert ctx.iter_open_quarantines() == []
    row = ctx.get_order('coid-entry')
    assert row is not None and row.closed_ts_ms is None
    assert 'leg_close_unresolved_vanish' not in _event_kinds(ctx, 'coid-entry')
    fresh = OrderSyncEngine(broker=restarted, position=BrokerPosition(), symbol='EURUSD',
                            run_tag=ctx.run_tag, mintick=0.00001, store_ctx=ctx)
    assert not fresh.venue_writes_blocked

    verdict = restarted._unattributed_vanish(row)
    assert verdict.resolution is MissingResolution.INCONCLUSIVE
    row = ctx.get_order('coid-entry')
    assert row is not None and (row.extras or {}).get('natural_close_at') is None

    del ctx.record_quarantine
    assert ctx.record_quarantine == record_quarantine
    engine._persist_quarantine()
    verdict = restarted._unattributed_vanish(row)
    assert verdict.resolution is MissingResolution.CLOSED
    row = ctx.get_order('coid-entry')
    assert row is not None and (row.extras or {}).get('natural_close_at') is not None
    assert _event_kinds(ctx, 'coid-entry').count('leg_close_unresolved_vanish') == 1
    restored = OrderSyncEngine(broker=restarted, position=BrokerPosition(), symbol='EURUSD',
                               run_tag=ctx.run_tag, mintick=0.00001, store_ctx=ctx)
    assert restored.venue_writes_blocked
    store.close()


def __test_unresolved_vanish_ignores_a_resumed_older_latch__(tmp_path):
    """An older external-intervention latch the operator already resumed
    blocks nothing across a restart: it never stands in for a latch whose
    store write failed, so the position it would guard stays live."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path, responses={
        ('error', 'positions/L1', 'delete'): ExchangeConnectionError('drop'),
    })
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.close_leg('EURUSD', 'L1', 100, 'pcl:Long:L1'))
    ctx.record_quarantine(
        'q-old', kind=str(QuarantineKind.EXTERNAL_INTERVENTION), reason='older',
        intent_key=None, context=None, entered_ts_ms=int(time.time() * 1000) - 60_000)
    assert store.request_quarantine_resume(ctx.run_id, 'q-old') is not None
    restarted = _hedged(_FakeBroker(config=_make_config(), responses={
        ('markets/EURUSD', 'get'): _RULES_RESP,
    }))
    restarted.store_ctx = ctx
    engine = OrderSyncEngine(broker=restarted, position=BrokerPosition(), symbol='EURUSD',
                             run_tag=ctx.run_tag, mintick=0.00001, store_ctx=ctx)
    restarted.quarantine_sink = engine.record_quarantine

    def failing(*args, **kwargs):
        raise sqlite3.OperationalError("disk I/O error")

    ctx.record_quarantine = failing
    restarted._retire_startup_orphans({}, {}, closed_deals=set(), activities=[])
    assert engine.venue_writes_blocked
    row = ctx.get_order('coid-entry')
    assert row is not None and row.closed_ts_ms is None
    assert 'leg_close_unresolved_vanish' not in _event_kinds(ctx, 'coid-entry')
    verdict = restarted._unattributed_vanish(row)
    assert verdict.resolution is MissingResolution.INCONCLUSIVE
    store.close()


def __test_missing_unbooked_market_entry_follows_a_live_backlinked_deal__(tmp_path):
    """A market entry the venue accepted without opening it at once, its deal
    gone and no activity read: a live deal back-linking it in
    ``workingOrderId`` is its execution. The grace-expiry verdict moves the
    row onto that deal instead of cancelling it unfilled, and leaves the fill
    to the deal's activity (no ``entry_filled_at`` stamp)."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/old-1', 'get'): OrderNotFoundError(
            "API error occured: error.not-found.dealId", ref_type='deal_id',
        ),
        ('positions', 'get'): {'positions': [
            {'position': {'dealId': 'new-1', 'workingOrderId': 'old-1',
                          'size': 1.0, 'direction': 'BUY', 'level': 77573.65},
             'market': {'epic': 'BTCUSD'}},
        ]},
    })
    ctx.upsert_order('coid-m', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L',
                     exchange_order_id='old-1',
                     extras={'kind': 'position',
                             'missing_pending_since': time.time() - 120.0})
    ctx.add_ref('coid-m', 'deal_id', 'old-1')
    row = ctx.get_order('coid-m')
    assert row is not None
    verdict = asyncio.run(broker._confirm_missing_cancelled(row))
    assert verdict.resolution is MissingResolution.STILL_PRESENT
    migrated = ctx.get_order('coid-m')
    assert migrated is not None and migrated.exchange_order_id == 'new-1'
    assert migrated.filled_qty == 0.0
    assert (migrated.extras or {}).get('entry_filled_at') is None
    assert (migrated.extras or {}).get('missing_pending_since') is None
    store.close()


def __test_helper_seed_executed_working_row(ctx, executed):
    """Seed a working-order row still on its order's ``dealId`` whose execution was read."""
    executed_at = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.000')
    extras = {'kind': 'working', 'missing_pending_since': time.time() - 3600.0}
    if executed == 'entry_queued':
        extras[EXTRAS_KEY_ENTRY_PRICE_PENDING] = executed_at
    else:
        extras['entry_filled_at'] = time.time() - 3600.0
    ctx.upsert_order('coid-w', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L',
                     filled_qty=1.0 if executed == 'entry_booked' else 0.0,
                     exchange_order_id='old-1', extras=extras)
    ctx.add_ref('coid-w', 'deal_id', 'old-1')


@pytest.mark.parametrize('executed', ['entry_queued', 'entry_booked'])
def __test_missing_executed_working_row_follows_its_backlinked_deal__(tmp_path, executed):
    """A working-order row whose execution was read, its order gone and the deal
    it opened missed by the poll: the grace-expiry verdict probes for the live
    deal back-linking it and moves the row onto it, never cancelling the
    executed order. A booked execution stays booked, a queued one unbooked."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/old-1', 'get'): OrderNotFoundError(
            "API error occured: error.not-found.dealId", ref_type='deal_id',
        ),
        ('positions', 'get'): {'positions': [
            {'position': {'dealId': 'new-1', 'workingOrderId': 'old-1',
                          'size': 1.0, 'direction': 'BUY', 'level': 77573.65},
             'market': {'epic': 'BTCUSD'}},
        ]},
    })
    __test_helper_seed_executed_working_row(ctx, executed)
    row = ctx.get_order('coid-w')
    assert row is not None
    verdict = asyncio.run(broker._confirm_missing_cancelled(row))
    assert verdict.resolution is MissingResolution.STILL_PRESENT
    moved = ctx.get_order('coid-w')
    assert moved is not None and moved.exchange_order_id == 'new-1'
    assert (moved.extras or {}).get('kind') == 'position'
    assert (((moved.extras or {}).get('entry_filled_at') is not None)
            is (executed == 'entry_booked'))
    store.close()


def __test_missing_booked_working_row_without_a_live_deal_is_never_cancelled__(tmp_path):
    """A working-order row whose execution was booked and whose deal no read
    lists is a vanished position: the verdict retires it like one, never as an
    unfilled cancel."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/old-1', 'get'): OrderNotFoundError(
            "API error occured: error.not-found.dealId", ref_type='deal_id',
        ),
        ('positions', 'get'): {'positions': []},
    })
    __test_helper_seed_executed_working_row(ctx, 'entry_booked')
    row = ctx.get_order('coid-w')
    assert row is not None
    verdict = asyncio.run(broker._confirm_missing_cancelled(row))
    assert verdict.resolution is MissingResolution.CLOSED
    assert 'position_vanished_unattributed' in _event_kinds(ctx, 'coid-w')
    store.close()


@pytest.mark.parametrize('kind', ['working', 'position'])
def __test_missing_queued_entry_row_past_the_lookback_is_never_cancelled__(tmp_path, kind):
    """A row whose entry was queued for its price, its deal gone, no read lists a
    deal back-linking it and the queued activity is older than the venue's
    lookback: the execution was read, so the terminal verdict retires the row
    as a vanished position, never as an unfilled cancel."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/old-1', 'get'): OrderNotFoundError(
            "API error occured: error.not-found.dealId", ref_type='deal_id',
        ),
        ('positions', 'get'): {'positions': []},
    })
    executed_at = (datetime.now(timezone.utc) - timedelta(days=2)).strftime(
        '%Y-%m-%dT%H:%M:%S.000')
    ctx.upsert_order('coid-w', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L', filled_qty=0.0,
                     exchange_order_id='old-1',
                     extras={'kind': kind,
                             'missing_pending_since': time.time() - 3600.0,
                             EXTRAS_KEY_ENTRY_PRICE_PENDING: executed_at})
    ctx.add_ref('coid-w', 'deal_id', 'old-1')
    row = ctx.get_order('coid-w')
    assert row is not None
    verdict = asyncio.run(broker._confirm_missing_cancelled(row))
    assert verdict.resolution is MissingResolution.CLOSED
    assert 'position_vanished_unattributed' in _event_kinds(ctx, 'coid-w')
    store.close()


@pytest.mark.parametrize('reduction_after_s, expected', [
    (0.0, (['coid-w'], [])),
    (3600.0, ([], [])),
    (None, ([], ['coid-w'])),
])
def __test_netting_candidates_judge_a_queued_working_execution_by_its_time__(
        tmp_path, reduction_after_s, expected):
    """An own opposite working order whose execution was read but is still queued
    for its price executed: it is own execution evidence for a reduction at the
    venue time of its execution, never a resting order. A reduction an hour
    later is not its netting, and a queued time that cannot be read only makes
    the reduction ambiguous."""
    broker, store, ctx = _make_broker(tmp_path)
    executed_at = (datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.000')
                   if reduction_after_s is not None else 'not-a-date')
    ctx.upsert_order('coid-p', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long', filled_qty=1.0,
                     exchange_order_id='p1',
                     extras={'kind': 'position', 'entry_filled_at': time.time()})
    ctx.upsert_order('coid-w', symbol='EURUSD', side='sell', qty=1.0,
                     state='confirmed', pine_entry_id='Short', filled_qty=0.0,
                     exchange_order_id='w1',
                     extras={'kind': 'working', EXTRAS_KEY_ENTRY_PRICE_PENDING: executed_at})
    row = ctx.get_order('coid-p')
    assert row is not None
    activity_ts = time.time() + (reduction_after_s or 0.0)
    assert broker._own_netting_candidates(row, activity_ts, 1.0, {}) == expected
    store.close()


@pytest.mark.parametrize('booking', ['priced_copy_of_queued', 'activity_read_late'])
@pytest.mark.parametrize('reduction_at, expected', [
    ('booking', ([], [])),
    ('execution', (['coid-w'], [])),
])
def __test_netting_candidates_judge_a_late_booked_execution_by_its_venue_time__(
        tmp_path, booking, reduction_at, expected):
    """An own opposite working order executed an hour ago and its entry was
    booked only now: its priced copy arrived late after it was queued, or its
    activity was read late. The booking stamp is local time; a manual
    reduction at booking time is not its netting, while one at the venue time
    of its execution is."""
    broker, store, ctx = _make_broker(tmp_path)
    now = time.time()
    executed_ts = now - 3600.0
    executed_at = datetime.fromtimestamp(executed_ts, timezone.utc).strftime(
        '%Y-%m-%dT%H:%M:%S.000')
    if booking == 'priced_copy_of_queued':
        extras = {'kind': 'working', EXTRAS_KEY_ENTRY_PRICE_PENDING: executed_at}
        book_entry(extras, now)
    else:
        extras = {'kind': 'working'}
        book_entry(extras, now, executed_at)
    ctx.upsert_order('coid-p', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long', filled_qty=1.0,
                     exchange_order_id='p1',
                     extras={'kind': 'position', 'entry_filled_at': executed_ts - 60.0})
    ctx.upsert_order('coid-w', symbol='EURUSD', side='sell', qty=1.0,
                     state='confirmed', pine_entry_id='Short', filled_qty=0.0,
                     exchange_order_id='w1', extras=extras)
    ctx._store._conn.execute(
        "UPDATE orders SET created_ts_ms = ? WHERE client_order_id = ?",
        (int((executed_ts - 120.0) * 1000), 'coid-w'),
    )
    row = ctx.get_order('coid-p')
    assert row is not None
    activity_ts = now if reduction_at == 'booking' else executed_ts
    assert broker._own_netting_candidates(row, activity_ts, 1.0, {}) == expected
    store.close()


@pytest.mark.parametrize('executed', ['entry_queued', 'entry_booked'])
def __test_startup_keeps_an_executed_working_row_until_its_deal_appears__(tmp_path, executed):
    """A fresh start whose snapshots show neither the executed working order
    nor the deal it opened keeps the row live; the next poll's snapshot, which
    lists the back-linked deal, moves the row onto it."""
    broker, store, ctx = _make_broker(tmp_path)
    __test_helper_seed_executed_working_row(ctx, executed)
    broker._retire_startup_orphans({}, {}, closed_deals=set(), activities=[])
    kept = ctx.get_order('coid-w')
    assert kept is not None and kept.closed_ts_ms is None
    kinds = _event_kinds(ctx, 'coid-w')
    assert 'startup_executed_working_row_kept' in kinds
    assert 'startup_orphan_retired' not in kinds
    assert 'working_order_vanished_unattributed' not in kinds
    snapshot = {
        'new-1': {'position': {'dealId': 'new-1', 'workingOrderId': 'old-1',
                               'size': 1.0, 'direction': 'BUY',
                               'level': 77573.65},
                  'market': {'epic': 'BTCUSD'}},
    }
    asyncio.run(_drain_agen(broker._reconcile_snapshot(snapshot, {})))
    migrated = ctx.get_order('coid-w')
    assert migrated is not None and migrated.closed_ts_ms is None
    assert migrated.exchange_order_id == 'new-1'
    assert (((migrated.extras or {}).get('entry_filled_at') is not None)
            is (executed == 'entry_booked'))
    store.close()


def __test_startup_keeps_a_queued_entry_position_missing_from_its_snapshot__(tmp_path):
    """A position row whose entry is queued for its price, its deal missing from
    the startup snapshot, is kept live: the engine holds none of its exposure,
    and the next poll whose snapshot lists the deal still finds the row owning
    it, its entry owed. Neither silent residue nor a vanished position."""
    broker, store, ctx = _make_broker(tmp_path)
    executed_at = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.000')
    ctx.upsert_order('coid-p', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L', filled_qty=0.0,
                     exchange_order_id='deal-1',
                     extras={'kind': 'position',
                             EXTRAS_KEY_ENTRY_PRICE_PENDING: executed_at})
    ctx.add_ref('coid-p', 'deal_id', 'deal-1')
    broker._retire_startup_orphans({}, {}, closed_deals=set(), activities=[])
    row = ctx.get_order('coid-p')
    assert row is not None and row.closed_ts_ms is None
    kinds = _event_kinds(ctx, 'coid-p')
    assert 'startup_queued_entry_position_kept' in kinds
    assert 'position_vanished_unattributed' not in kinds
    assert 'startup_orphan_retired' not in kinds
    snapshot = {
        'deal-1': {'position': {'dealId': 'deal-1', 'size': 1.0, 'direction': 'BUY',
                                'level': 77573.65},
                   'market': {'epic': 'BTCUSD'}},
    }
    asyncio.run(_drain_agen(broker._reconcile_snapshot(snapshot, {})))
    owned = ctx.get_order('coid-p')
    assert owned is not None and owned.closed_ts_ms is None
    assert owned.exchange_order_id == 'deal-1'
    assert (owned.extras or {}).get(EXTRAS_KEY_ENTRY_PRICE_PENDING) == executed_at
    store.close()


def __test_snapshot_pass_migrates_a_working_row_whose_execution_is_queued__(tmp_path):
    """The per-poll snapshot pass moves a working-order row whose execution is
    queued for its price onto the live deal back-linking it, the entry left
    unbooked for its priced activity or the snapshot fallback."""
    broker, store, ctx = _make_broker(tmp_path)
    __test_helper_seed_executed_working_row(ctx, 'entry_queued')
    snapshot = {
        'new-1': {'position': {'dealId': 'new-1', 'workingOrderId': 'old-1',
                               'size': 1.0, 'direction': 'BUY',
                               'level': 77573.65},
                  'market': {'epic': 'BTCUSD'}},
    }
    asyncio.run(_drain_agen(broker._reconcile_snapshot(snapshot, {})))
    migrated = ctx.get_order('coid-w')
    assert migrated is not None and migrated.exchange_order_id == 'new-1'
    assert (migrated.extras or {}).get('entry_filled_at') is None
    store.close()


def __test_snapshot_pass_migrates_an_unbooked_rekeyed_market_entry__(tmp_path):
    """The per-poll snapshot pass moves an unbooked accepted market entry onto
    the live deal back-linking it, the fill left to that deal's activity."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-m', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L',
                     exchange_order_id='old-1', extras={'kind': 'position'})
    ctx.add_ref('coid-m', 'deal_id', 'old-1')
    snapshot = {
        'new-1': {'position': {'dealId': 'new-1', 'workingOrderId': 'old-1',
                               'size': 1.0, 'direction': 'BUY',
                               'level': 77573.65},
                  'market': {'epic': 'BTCUSD'}},
    }
    asyncio.run(_drain_agen(broker._reconcile_snapshot(snapshot, {})))
    migrated = ctx.get_order('coid-m')
    assert migrated is not None and migrated.exchange_order_id == 'new-1'
    assert (migrated.extras or {}).get('entry_filled_at') is None
    store.close()


def __test_helper_seed_migrated_unbooked_entry(ctx):
    """Seed an accepted, unbooked market entry already moved onto its live deal."""
    ctx.upsert_order('coid-m', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L',
                     exchange_order_id='new-1', extras={'kind': 'position'})
    ctx.add_ref('coid-m', 'deal_id', 'new-1')


def __test_helper_unbooked_snapshot(size=1.0):
    return {'new-1': {'position': {'dealId': 'new-1', 'workingOrderId': 'old-1',
                                   'size': size, 'direction': 'BUY',
                                   'level': 77573.65},
                      'market': {'epic': 'BTCUSD'}}}


def __test_unbooked_entry_on_its_live_deal_is_booked_from_the_snapshot__(tmp_path):
    """An accepted market entry moved onto the deal back-linking it has no
    confirmed fill. No activity announcing it, the deal listed at the full
    requested size past the grace is booked once from the snapshot, at the
    deal's level, with the exposure cursor and the stamp written together;
    the activity arriving late is a suppressed replay."""
    broker, store, ctx = _make_broker(tmp_path)
    __test_helper_seed_migrated_unbooked_entry(ctx)
    snapshot = __test_helper_unbooked_snapshot()
    assert _reconcile_events(broker, snapshot) == []
    broker._unannounced_fills_seen['coid-m'] -= _UNANNOUNCED_FILL_GRACE_S

    events = _reconcile_events(broker, snapshot)
    assert len(events) == 1
    event = events[0]
    assert event.event_type == 'filled' and event.leg_type == LegType.ENTRY
    assert event.fill_qty == pytest.approx(1.0)
    assert event.journal_fill_qty == pytest.approx(1.0)
    assert event.fill_price == pytest.approx(77573.65)
    row = ctx.get_order('coid-m')
    assert row is not None and row.filled_qty == pytest.approx(1.0)
    assert (row.extras or {}).get('entry_filled_at') is not None
    assert _reconcile_events(broker, snapshot) == [], "a booked fill is never booked twice"

    late_activity = {
        'dateUTC': '2026-04-21T09:00:00.000', 'dealId': 'new-1',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER', 'epic': 'BTCUSD',
        'details': {'direction': 'BUY', 'level': 77573.65, 'size': 1.0,
                    'workingOrderId': 'old-1'},
    }
    assert asyncio.run(_drain_agen(broker._process_activity([late_activity]))) == []
    row = ctx.get_order('coid-m')
    assert row is not None and row.filled_qty == pytest.approx(1.0)
    store.close()


def __test_unbooked_entry_waits_for_its_activity_on_a_size_mismatch__(tmp_path):
    """A live deal whose size differs from the requested quantity does not
    prove what the unbooked entry filled: nothing is booked from it."""
    broker, store, ctx = _make_broker(tmp_path)
    __test_helper_seed_migrated_unbooked_entry(ctx)
    snapshot = __test_helper_unbooked_snapshot(size=1.5)
    assert _reconcile_events(broker, snapshot) == []
    broker._unannounced_fills_seen['coid-m'] = 0.0
    assert _reconcile_events(broker, snapshot) == []
    assert 'coid-m' not in broker._unannounced_fills_seen
    row = ctx.get_order('coid-m')
    assert row is not None and row.filled_qty == 0.0
    assert (row.extras or {}).get('entry_filled_at') is None
    store.close()


def __test_smaller_live_deal_books_no_fill_of_an_unbooked_entry__(tmp_path):
    """A live deal smaller than the requested quantity proves no entry fill
    either: its size is its open exposure, not the unfilled rest. Repeated
    snapshots past the grace book nothing, so the deal's activity books the
    fill once."""
    broker, store, ctx = _make_broker(tmp_path)
    __test_helper_seed_migrated_unbooked_entry(ctx)
    snapshot = __test_helper_unbooked_snapshot(size=0.6)
    assert _reconcile_events(broker, snapshot) == []
    broker._unannounced_fills_seen['coid-m'] = 0.0
    assert _reconcile_events(broker, snapshot) == []
    assert _reconcile_events(broker, snapshot) == []
    row = ctx.get_order('coid-m')
    assert row is not None and row.filled_qty == 0.0
    assert (row.extras or {}).get('entry_filled_at') is None
    assert 'partial_fill_detected' not in _event_kinds(ctx, 'coid-m')
    store.close()


def __test_helper_working_fill_snapshot(level):
    position = {'dealId': 'deal-W', 'size': 1.0, 'direction': 'BUY'}
    if level is not None:
        position['level'] = level
    return {'deal-W': {'position': position, 'market': {'epic': 'EURUSD'}}}


def __test_unpriced_snapshot_promotes_no_working_entry__(tmp_path):
    """A working order the snapshot shows executed, but without the deal's
    level, is not promoted: the book drops an unpriced fill, and stamping it
    booked would suppress the priced fill. The next priced snapshot books
    the entry once."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-work', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-W', extras={'kind': 'working'})
    assert _reconcile_events(broker, __test_helper_working_fill_snapshot(None)) == []
    row = ctx.get_order('coid-work')
    assert row is not None and (row.extras or {}).get('kind') == 'working'
    assert (row.extras or {}).get('entry_filled_at') is None
    assert row.filled_qty == 0.0

    events = _reconcile_events(broker, __test_helper_working_fill_snapshot(1.105))
    assert len(events) == 1
    assert events[0].leg_type == LegType.ENTRY
    assert events[0].fill_price == pytest.approx(1.105)
    assert events[0].fill_qty == pytest.approx(1.0)
    assert _reconcile_events(broker, __test_helper_working_fill_snapshot(1.105)) == []
    store.close()


def __test_unpriced_snapshot_books_no_confirmed_entry_fill__(tmp_path):
    """The snapshot fallback for a confirmed entry no activity announced
    books nothing while neither the confirm nor the deal prices the fill;
    the elapsed grace is kept, so the first priced snapshot books it once."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-m', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L', filled_qty=1.0,
                     exchange_order_id='new-1', extras={'kind': 'position'})
    unpriced = __test_helper_unbooked_snapshot()
    del unpriced['new-1']['position']['level']
    assert _reconcile_events(broker, unpriced) == []
    broker._unannounced_fills_seen['coid-m'] -= _UNANNOUNCED_FILL_GRACE_S
    assert _reconcile_events(broker, unpriced) == []
    row = ctx.get_order('coid-m')
    assert row is not None and (row.extras or {}).get('entry_filled_at') is None
    assert 'coid-m' in broker._unannounced_fills_seen

    events = _reconcile_events(broker, __test_helper_unbooked_snapshot())
    assert len(events) == 1
    assert events[0].fill_price == pytest.approx(77573.65)
    assert _reconcile_events(broker, __test_helper_unbooked_snapshot()) == []
    store.close()


def __test_unpriced_entry_activity_is_deferred__(tmp_path):
    """An entry activity no source prices is deferred, not consumed: the
    entry is not stamped booked, and its priced copy books it once."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-m', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L', filled_qty=1.0,
                     exchange_order_id='new-1', extras={'kind': 'position'})
    ctx.add_ref('coid-m', 'deal_id', 'new-1')
    unpriced = {
        'dateUTC': '2026-04-21T09:00:00.000', 'dealId': 'new-1',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER', 'epic': 'BTCUSD',
        'details': {'direction': 'BUY', 'size': 1.0},
    }
    assert asyncio.run(_drain_agen(broker._process_activity([unpriced]))) == []
    row = ctx.get_order('coid-m')
    assert row is not None and (row.extras or {}).get('entry_filled_at') is None
    assert 'activity_entry_deferred_no_price' in _event_kinds(ctx, 'coid-m')

    priced = {**unpriced, 'details': {**unpriced['details'], 'level': 77573.65}}
    events = asyncio.run(_drain_agen(broker._process_activity([priced])))
    assert len(events) == 1
    assert events[0].leg_type == LegType.ENTRY
    assert events[0].fill_price == pytest.approx(77573.65)
    assert asyncio.run(_drain_agen(broker._process_activity([priced]))) == []
    store.close()


@pytest.mark.parametrize('bad_level', ['NaN', 'inf', '-inf', float('nan')])
def __test_non_finite_entry_activity_price_is_deferred__(tmp_path, bad_level):
    """A non-finite activity price is no price: the entry is deferred, not
    stamped booked, and its priced copy books it once."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-m', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L', filled_qty=1.0,
                     exchange_order_id='new-1', extras={'kind': 'position'})
    ctx.add_ref('coid-m', 'deal_id', 'new-1')
    unpriced = {
        'dateUTC': '2026-04-21T09:00:00.000', 'dealId': 'new-1',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER', 'epic': 'BTCUSD',
        'details': {'direction': 'BUY', 'size': 1.0, 'level': bad_level},
    }
    assert asyncio.run(_drain_agen(broker._process_activity([unpriced]))) == []
    row = ctx.get_order('coid-m')
    assert row is not None and (row.extras or {}).get('entry_filled_at') is None
    assert 'activity_entry_deferred_no_price' in _event_kinds(ctx, 'coid-m')

    priced = {**unpriced, 'details': {**unpriced['details'], 'level': 77573.65}}
    events = asyncio.run(_drain_agen(broker._process_activity([priced])))
    assert len(events) == 1
    assert events[0].leg_type == LegType.ENTRY
    assert events[0].fill_price == pytest.approx(77573.65)
    store.close()


def __test_reduction_waits_behind_an_unpriced_entry__(tmp_path):
    """A priced reduction of a deal whose entry activity is deferred for its
    price waits for the entry, across polls and a restart: the entry books
    first, the reduction once, and the journal ends at the venue's 0.6."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-m', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L', filled_qty=1.0,
                     exchange_order_id='new-1', extras={'kind': 'position'})
    ctx.add_ref('coid-m', 'deal_id', 'new-1')
    opened_at = datetime.now(timezone.utc) - timedelta(seconds=30)
    entry = {
        'dateUTC': opened_at.strftime('%Y-%m-%dT%H:%M:%S.000'), 'dealId': 'new-1',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER', 'epic': 'BTCUSD',
        'details': {'direction': 'BUY', 'size': 1.0},
    }
    reduction = {
        'dateUTC': (opened_at + timedelta(seconds=5)).strftime('%Y-%m-%dT%H:%M:%S.000'),
        'dealId': 'new-1', 'type': 'POSITION', 'status': 'EXECUTED', 'source': 'SYSTEM',
        'epic': 'BTCUSD', 'details': {'direction': 'SELL', 'size': 0.4, 'level': 77600.0},
    }
    snapshot = {'new-1': {'position': {'dealId': 'new-1', 'direction': 'BUY',
                                       'size': 0.6, 'level': 0.0}}}
    first = asyncio.run(_drain_agen(broker._process_activity(
        [entry, reduction], positions_by_deal=snapshot)))
    assert first == []
    assert 'activity_held_entry_price_pending' in _event_kinds(ctx, 'coid-m')
    held_deals, _ = broker._pending_activity_keys()
    assert 'new-1' in held_deals
    assert broker._oldest_pending_activity_ts() is not None

    # A fresh process: none of the in-memory activity cursor survives.
    restarted = _FakeBroker(config=_make_config(),
                            responses={('markets/EURUSD', 'get'): _RULES_RESP})
    restarted._account_id = 'capitalcom-demo-test-account'
    restarted.store_ctx = ctx2 = ctx
    priced_entry = {**entry, 'details': {**entry['details'], 'level': 77573.65}}
    events = asyncio.run(_drain_agen(restarted._process_activity(
        [priced_entry, reduction], positions_by_deal=snapshot)))
    fills = [(e.leg_type, e.fill_qty) for e in events if e.event_type == 'filled']
    assert fills == [(LegType.ENTRY, 1.0), (LegType.CLOSE, 0.4)]
    row = ctx2.get_order('coid-m')
    assert row is not None
    assert row.filled_qty == pytest.approx(0.6)
    assert EXTRAS_KEY_ENTRY_PRICE_PENDING not in (row.extras or {})
    assert asyncio.run(_drain_agen(restarted._process_activity(
        [priced_entry, reduction], positions_by_deal=snapshot))) == []
    store.close()


def __test_snapshot_booked_entry_keeps_its_held_reduction_in_reach__(tmp_path):
    """The entry activity is deferred for its price, a later read returns only
    the priced 0.4 reduction (held behind the entry), and the snapshot then
    books the entry: the held reduction stays owed, so the next read still
    reaches back to it and lets it pass the watermark, and it books once.
    The journal ends at the venue's 0.6."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-m', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L', filled_qty=1.0,
                     exchange_order_id='new-1', extras={'kind': 'position'})
    ctx.add_ref('coid-m', 'deal_id', 'new-1')
    opened_at = datetime.now(timezone.utc) - timedelta(seconds=180)
    entry = {
        'dateUTC': opened_at.strftime('%Y-%m-%dT%H:%M:%S.000'), 'dealId': 'new-1',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER', 'epic': 'BTCUSD',
        'details': {'direction': 'BUY', 'size': 1.0},
    }
    reduced_at = opened_at + timedelta(seconds=5)
    reduction = {
        'dateUTC': reduced_at.strftime('%Y-%m-%dT%H:%M:%S.000'),
        'dealId': 'new-1', 'type': 'POSITION', 'status': 'EXECUTED', 'source': 'SYSTEM',
        'epic': 'BTCUSD', 'details': {'direction': 'SELL', 'size': 0.4, 'level': 77600.0},
    }
    later = {
        'dateUTC': (reduced_at + timedelta(seconds=120)).strftime('%Y-%m-%dT%H:%M:%S.000'),
        'dealId': 'foreign-9', 'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER',
        'epic': 'BTCUSD', 'details': {'direction': 'BUY', 'size': 1.0, 'level': 77650.0},
    }
    listed = {'new-1': {'market': {'epic': 'BTCUSD'},
                        'position': {'dealId': 'new-1', 'direction': 'BUY',
                                     'size': 0.6, 'level': 77573.65}}}
    assert asyncio.run(_drain_agen(broker._process_activity([entry]))) == []
    assert asyncio.run(_drain_agen(broker._process_activity(
        [reduction], positions_by_deal=listed))) == []
    assert 'activity_held_entry_price_pending' in _event_kinds(ctx, 'coid-m')
    # A newer row moves the watermark past the held reduction.
    asyncio.run(_drain_agen(broker._process_activity([later])))

    assert _reconcile_events(broker, listed) == []
    broker._unannounced_fills_seen['coid-m'] -= _UNANNOUNCED_FILL_GRACE_S
    booked = _reconcile_events(broker, listed)
    assert [(e.leg_type, e.fill_qty) for e in booked if e.event_type == 'filled'] == [
        (LegType.ENTRY, 1.0)]
    row = ctx.get_order('coid-m')
    assert row is not None and EXTRAS_KEY_ENTRY_PRICE_PENDING not in (row.extras or {})

    oldest = broker._oldest_pending_activity_ts()
    assert oldest is not None and oldest <= _parse_iso_timestamp(reduction['dateUTC'])
    _, owed = broker._pending_activity_keys()
    assert _close_identity(reduction) in owed

    events = asyncio.run(_drain_agen(broker._process_activity(
        [reduction, later], positions_by_deal=listed)))
    assert [(e.leg_type, e.fill_qty) for e in events if e.event_type == 'filled'] == [
        (LegType.CLOSE, 0.4)]
    row = ctx.get_order('coid-m')
    assert row is not None and row.filled_qty == pytest.approx(0.6)
    assert broker._pending_activity_keys()[1] == set()
    assert asyncio.run(_drain_agen(broker._process_activity(
        [reduction, later], positions_by_deal=listed))) == []
    store.close()


def __test_terminal_close_waits_behind_an_owed_reduction__(tmp_path):
    """A 0.2 reduction is held behind an entry deferred for its price, the
    snapshot books the 1.0 entry, and the next read returns only the terminal
    0.8 close: the close waits behind the owed reduction (owed itself), so it
    cannot tear the row down first. The read returning both books 0.2, then
    0.8, and a replay books nothing."""
    broker, store, ctx = _make_broker(tmp_path)
    entry, _ = __test_helper_defer_entry_for_its_price(broker, ctx, 'new-1')
    reduction = __test_helper_reduction('new-1', entry, size=0.2)
    terminal = {**__test_helper_reduction('new-1', reduction, size=0.8)}
    listed = {'new-1': {'market': {'epic': 'BTCUSD'},
                        'position': {'dealId': 'new-1', 'direction': 'BUY',
                                     'size': 0.8, 'level': 77573.65}}}
    assert asyncio.run(_drain_agen(broker._process_activity(
        [reduction], positions_by_deal=listed))) == []
    assert _reconcile_events(broker, listed) == []
    broker._unannounced_fills_seen['coid-m'] -= _UNANNOUNCED_FILL_GRACE_S
    booked = _reconcile_events(broker, listed)
    assert [(e.leg_type, e.fill_qty) for e in booked if e.event_type == 'filled'] == [
        (LegType.ENTRY, 1.0)]

    assert asyncio.run(_drain_agen(broker._process_activity([terminal]))) == []
    assert 'activity_held_behind_owed_fill' in _event_kinds(ctx, 'coid-m')
    row = ctx.get_order('coid-m')
    assert row is not None and row.filled_qty == pytest.approx(1.0)
    assert (row.extras or {}).get('natural_close_at') is None
    _, owed = broker._pending_activity_keys()
    assert {_close_identity(reduction), _close_identity(terminal)} <= owed

    events = asyncio.run(_drain_agen(broker._process_activity([reduction, terminal])))
    assert [(e.leg_type, e.fill_qty) for e in events if e.event_type == 'filled'] == [
        (LegType.CLOSE, 0.2), (LegType.CLOSE, 0.8)]
    assert broker._pending_activity_keys()[1] == set()
    assert asyncio.run(_drain_agen(broker._process_activity([reduction, terminal]))) == []
    store.close()


def __test_helper_owe_reduction_and_terminal_close(broker, ctx):
    """Owe a 0.2 reduction and the terminal 0.8 close of a booked 1.0 entry.

    The reduction is held behind the entry deferred for its price, the
    snapshot books the entry, and a read returning only the terminal close
    holds it behind the owed reduction.

    :return: The reduction and the terminal close activities.
    """
    entry, _ = __test_helper_defer_entry_for_its_price(broker, ctx, 'new-1')
    reduction = __test_helper_reduction('new-1', entry, size=0.2)
    terminal = __test_helper_reduction('new-1', reduction, size=0.8)
    listed = {'new-1': {'market': {'epic': 'BTCUSD'},
                        'position': {'dealId': 'new-1', 'direction': 'BUY',
                                     'size': 0.8, 'level': 77573.65}}}
    assert asyncio.run(_drain_agen(broker._process_activity(
        [reduction], positions_by_deal=listed))) == []
    assert _reconcile_events(broker, listed) == []
    broker._unannounced_fills_seen['coid-m'] -= _UNANNOUNCED_FILL_GRACE_S
    booked = _reconcile_events(broker, listed)
    assert [(e.leg_type, e.fill_qty) for e in booked if e.event_type == 'filled'] == [
        (LegType.ENTRY, 1.0)]
    assert asyncio.run(_drain_agen(broker._process_activity([terminal]))) == []
    _, owed = broker._pending_activity_keys()
    assert {_close_identity(reduction), _close_identity(terminal)} <= owed
    return reduction, terminal


def __test_owed_terminal_close_keeps_waiting_on_a_repeated_read__(tmp_path):
    """The terminal 0.8 close is owed behind the owed 0.2 reduction, and a
    second read again returns only the terminal close: being owed itself does
    not let it pass the earlier owed reduction, so it books nothing and the
    row stays up. The reduction then books 0.2, and the close 0.8."""
    broker, store, ctx = _make_broker(tmp_path)
    reduction, terminal = __test_helper_owe_reduction_and_terminal_close(broker, ctx)

    assert asyncio.run(_drain_agen(broker._process_activity([terminal]))) == []
    row = ctx.get_order('coid-m')
    assert row is not None and row.filled_qty == pytest.approx(1.0)
    assert (row.extras or {}).get('natural_close_at') is None

    events = asyncio.run(_drain_agen(broker._process_activity([reduction])))
    assert [(e.leg_type, e.fill_qty) for e in events if e.event_type == 'filled'] == [
        (LegType.CLOSE, 0.2)]
    events = asyncio.run(_drain_agen(broker._process_activity([terminal])))
    assert [(e.leg_type, e.fill_qty) for e in events if e.event_type == 'filled'] == [
        (LegType.CLOSE, 0.8)]
    row = ctx.get_order('coid-m')
    assert row is not None and (row.extras or {}).get('natural_close_at') is not None
    assert broker._pending_activity_keys()[1] == set()
    store.close()


def __test_close_booked_while_another_fill_is_owed_keeps_the_row_up__(tmp_path):
    """Both closes are owed and the deal is gone from ``/positions``. A read
    returning only the 0.2 reduction books it, but the owed 0.8 close is still
    readable: neither the activity pass nor the snapshot pass tears the row
    down (the teardown would settle the 0.8 unbooked). The read returning the
    0.8 books it and tears the row down; a replay books nothing."""
    broker, store, ctx = _make_broker(tmp_path)
    reduction, terminal = __test_helper_owe_reduction_and_terminal_close(broker, ctx)

    events = asyncio.run(_drain_agen(broker._process_activity([reduction], positions_by_deal={})))
    assert [(e.leg_type, e.fill_qty) for e in events if e.event_type == 'filled'] == [
        (LegType.CLOSE, 0.2)]
    row = ctx.get_order('coid-m')
    assert row is not None and (row.extras or {}).get('natural_close_at') is None
    assert (row.extras or {}).get('close_event_yielded_at') is not None
    broker._current_poll_id += 1
    assert _reconcile_events(broker, {}) == []
    row = ctx.get_order('coid-m')
    assert row is not None and (row.extras or {}).get('natural_close_at') is None
    assert 'owed_fills_settled_by_close' not in _event_kinds(ctx, 'coid-m')

    events = asyncio.run(_drain_agen(broker._process_activity([terminal], positions_by_deal={})))
    assert [(e.leg_type, e.fill_qty) for e in events if e.event_type == 'filled'] == [
        (LegType.CLOSE, 0.8)]
    row = ctx.get_order('coid-m')
    assert row is not None and (row.extras or {}).get('natural_close_at') is not None
    assert broker._pending_activity_keys()[1] == set()
    assert asyncio.run(_drain_agen(broker._process_activity(
        [reduction, terminal], positions_by_deal={}))) == []
    store.close()


def __test_helper_close_reads(pattern, count):
    """The indexes of the closes each read of a delivery-queue case returns."""
    every = list(range(count))
    if pattern == 'together':
        return [every]
    if pattern == 'one_by_one':
        return [[index] for index in every]
    if pattern == 'reverse':
        return [[index] for index in reversed(every)]
    if pattern == 'last_twice_first':
        return [[count - 1], [count - 1]] + [[index] for index in every]
    raise AssertionError(pattern)


def __test_helper_delivery_cases():
    """Every delivery-queue case: ``(entry, sizes, pattern, restart, closing, confirmed)``.

    * ``entry``: ``priced`` books the entry from its first read; ``unpriced``
      queues it until a last read prices it; ``snapshot`` queues it and the
      snapshot fallback books it after the first read.
    * ``sizes``: the closes of the 1.0 deal in venue order, terminal when
      they add up to 1.0.
    * ``pattern``: which closes each read returns
      (:func:`__test_helper_close_reads`); a priced entry queues nothing, so
      only in-order reads apply to it.
    * ``restart``: a fresh process before every read.
    * ``closing``: an own close of the deal was accepted once the entry was
      booked (the snapshot pass would synthesize its fill).
    * ``confirmed``: the fill the row holds before the entry's activity is
      read, ``1.0`` for a confirm that reported it, ``0.0`` for a market
      entry the venue accepted without opening it at once. The snapshot
      books an unconfirmed entry only from a deal listed at its full size,
      which a deal already reduced is not, so ``snapshot`` runs confirmed
      only.
    """
    cases = []
    for entry in ('priced', 'unpriced', 'snapshot'):
        patterns = (('together', 'one_by_one') if entry == 'priced'
                    else ('together', 'one_by_one', 'reverse', 'last_twice_first'))
        for sizes in ((1.0,), (0.4,), (0.2, 0.8), (0.2, 0.3), (0.2, 0.3, 0.5), (0.1, 0.2, 0.3)):
            terminal = abs(sum(sizes) - 1.0) < 1e-9
            for pattern in patterns:
                for restart in (False, True):
                    for closing in ((False, True) if terminal and entry != 'unpriced'
                                    else (False,)):
                        for confirmed in ((1.0,) if entry == 'snapshot' else (1.0, 0.0)):
                            cases.append((entry, sizes, pattern, restart, closing, confirmed))
    return cases


@pytest.mark.parametrize('entry,sizes,pattern,restart,closing,confirmed',
                         __test_helper_delivery_cases())
def __test_delivery_queue_books_every_fill_once_in_venue_order__(
        tmp_path, entry, sizes, pattern, restart, closing, confirmed):
    """The deal's fills reach the engine exactly once, entry first and then
    every close in venue order, whatever the reads return: an entry priced
    late or booked by the snapshot, one to three closes, partial or terminal,
    split across reads in any order, a restart between any two reads, with or
    without the fill confirmed on the row before. After every read the
    snapshot pass and, once the deal is gone, the grace-expiry disappearance
    verdict run too: none of them books a fill out of order, and neither a
    teardown nor a terminal disappearance verdict comes while a fill is still
    owed."""
    responses = {
        ('error', 'positions/new-1', 'get'): OrderNotFoundError(
            "API error occured: error.not-found.dealId", ref_type='deal_id'),
        ('positions', 'get'): {'positions': []},
        ('confirms/close-ref', 'get'): {'dealStatus': 'ACCEPTED', 'level': 77000.0},
    }
    broker, store, ctx = _make_broker(tmp_path, responses=responses)
    ctx.upsert_order('coid-m', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L', filled_qty=confirmed,
                     exchange_order_id='new-1', extras={'kind': 'position'})
    ctx.add_ref('coid-m', 'deal_id', 'new-1')
    opened_at = datetime.now(timezone.utc) - timedelta(seconds=120)
    unpriced = {
        'dateUTC': opened_at.strftime('%Y-%m-%dT%H:%M:%S.000'), 'dealId': 'new-1',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER', 'epic': 'BTCUSD',
        'details': {'direction': 'BUY', 'size': 1.0},
    }
    priced = {**unpriced, 'details': {**unpriced['details'], 'level': 77573.65}}
    closes = [{
        'dateUTC': (opened_at + timedelta(seconds=5 * (index + 1))).strftime(
            '%Y-%m-%dT%H:%M:%S.000'),
        'dealId': 'new-1', 'type': 'POSITION', 'status': 'EXECUTED', 'source': 'SYSTEM',
        'epic': 'BTCUSD', 'details': {'direction': 'SELL', 'size': size, 'level': 77600.0},
    } for index, size in enumerate(sizes)]
    terminal = abs(sum(sizes) - 1.0) < 1e-9
    expected = [(LegType.ENTRY, 1.0)] + [(LegType.CLOSE, size) for size in sizes]
    delivered: list = []
    horizon = -1

    def listing(level=0.0):
        # The venue has executed every close up to the latest one a read returned.
        left = 1.0 - sum(sizes[:horizon + 1])
        if left <= 1e-9:
            return {}
        return {'new-1': {'market': {'epic': 'BTCUSD'},
                          'position': {'dealId': 'new-1', 'direction': 'BUY',
                                       'size': round(left, 9), 'level': level}}}

    def collect(events):
        delivered.extend((e.leg_type, round(float(e.fill_qty or 0.0), 9))
                         for e in events if e.event_type == 'filled')
        assert delivered == expected[:len(delivered)], delivered
        current = ctx.get_order('coid-m')
        assert current is not None
        if (current.extras or {}).get('natural_close_at') is not None:
            assert delivered == expected, delivered

    def fresh_broker():
        restarted = _FakeBroker(config=_make_config(), responses={
            ('markets/EURUSD', 'get'): _RULES_RESP, **responses})
        restarted._account_id = 'capitalcom-demo-test-account'
        restarted.store_ctx = ctx
        return restarted

    def read(activities):
        nonlocal broker, horizon
        if restart:
            broker = fresh_broker()
        horizon = max([horizon] + [closes.index(a) for a in activities if a in closes])
        collect(asyncio.run(_drain_agen(broker._process_activity(
            activities, positions_by_deal=listing()))))
        probe()

    def probe():
        broker._current_poll_id += 1
        collect(_reconcile_events(broker, listing()))
        current = ctx.get_order('coid-m')
        if (listing() or current is None or current.closed_ts_ms is not None
                or (current.extras or {}).get('natural_close_at') is not None):
            return
        broker._rewrite_extras('coid-m', lambda extras: extras.__setitem__(
            'missing_pending_since', time.time() - 3600.0))
        verdict = asyncio.run(broker._confirm_missing_cancelled(ctx.get_order('coid-m')))
        broker._rewrite_extras('coid-m', lambda extras: extras.pop('missing_pending_since', None))
        collect([])
        # A terminal verdict retires the row: it may come only once every fill
        # of the deal has been delivered.
        if verdict.resolution in (MissingResolution.CLOSED, MissingResolution.CANCELLED):
            assert delivered == expected, (verdict.resolution, delivered)

    def accept_own_close():
        current = ctx.get_order('coid-m')
        if (closing and current is not None
                and (current.extras or {}).get('natural_close_at') is None):
            ctx.upsert_order('coid-m', state='closing')
            broker._rewrite_extras('coid-m', lambda extras: extras.__setitem__(
                'close_deal_reference', 'close-ref'))

    reads = __test_helper_close_reads(pattern, len(closes))
    if entry == 'priced':
        for number, indexes in enumerate(reads):
            read([priced] + [closes[index] for index in indexes])
            if number == 0:
                accept_own_close()
    elif entry == 'unpriced':
        for indexes in reads:
            read([unpriced] + [closes[index] for index in indexes])
        read([priced] + closes)
    else:
        first = closes[:-1] if terminal else closes
        read([unpriced] + first)
        broker._unannounced_fills_seen['coid-m'] = time.time() - 2 * _UNANNOUNCED_FILL_GRACE_S
        collect(_reconcile_events(broker, listing(77573.65)))
        assert delivered == expected[:1]
        accept_own_close()
        for indexes in reads:
            read([closes[index] for index in indexes])
        read(closes)

    assert delivered == expected
    read([priced] + closes)
    assert delivered == expected
    row = ctx.get_order('coid-m')
    assert row is not None
    assert broker._pending_activity_keys() == (set(), set())
    assert ((row.extras or {}).get('natural_close_at') is not None) is terminal
    if not terminal:
        assert row.filled_qty == pytest.approx(1.0 - sum(sizes))
    store.close()


@pytest.mark.parametrize('confirmed_qty', [0.0, 1.0])
def __test_startup_keeps_a_reduction_behind_an_unpriced_entry__(tmp_path, confirmed_qty):
    """The process restarts while a reduction waits behind an entry deferred
    for its price, and its ``/positions`` read, well after the reduction,
    lists the deal at 0.6. With no confirmed fill on the exposure cursor the
    adopted size holds neither, so startup leaves the reduction to the poll:
    the priced entry books 1.0, then the reduction 0.4. With the confirmed
    fill on the cursor the adopted size holds both: startup judges the
    reduction and stamps the entry accounted, and the poll books nothing.
    Either way 0.6 is left, the venue's size."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-m', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L', filled_qty=confirmed_qty,
                     exchange_order_id='new-1', extras={'kind': 'position'})
    ctx.add_ref('coid-m', 'deal_id', 'new-1')
    opened_at = datetime.now(timezone.utc) - timedelta(seconds=30)
    entry = {
        'dateUTC': opened_at.strftime('%Y-%m-%dT%H:%M:%S.000'), 'dealId': 'new-1',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER', 'epic': 'BTCUSD',
        'details': {'direction': 'BUY', 'size': 1.0},
    }
    reduction = {
        'dateUTC': (opened_at + timedelta(seconds=5)).strftime('%Y-%m-%dT%H:%M:%S.000'),
        'dealId': 'new-1', 'type': 'POSITION', 'status': 'EXECUTED', 'source': 'SYSTEM',
        'epic': 'BTCUSD', 'details': {'direction': 'SELL', 'size': 0.4, 'level': 77600.0},
    }
    listed = {'market': {'epic': 'BTCUSD'},
              'position': {'dealId': 'new-1', 'direction': 'BUY', 'size': 0.6, 'level': 0.0}}
    snapshot = {'new-1': listed}
    assert asyncio.run(_drain_agen(broker._process_activity(
        [entry, reduction], positions_by_deal=snapshot))) == []

    restarted = _FakeBroker(config=_make_config(),
                            responses={('markets/EURUSD', 'get'): _RULES_RESP})
    restarted._account_id = 'capitalcom-demo-test-account'
    restarted.store_ctx = ctx
    read_started_at = time.time() + 3600.0
    assert (_parse_iso_timestamp(reduction['dateUTC'])
            < restarted._venue_time_floor(read_started_at))
    closed_deals, reports = restarted._account_downtime_closes(
        [entry, reduction], snapshot, read_started_at)
    assert reports == []
    restarted._stamp_surviving_entry_fills(snapshot)
    accounted = _activity_fingerprint(reduction) in restarted._activity_cursor.seen_fingerprints
    assert accounted is (confirmed_qty > 0.0)
    assert closed_deals == ({'new-1'} if confirmed_qty > 0.0 else set())

    priced_entry = {**entry, 'details': {**entry['details'], 'level': 77573.65}}
    events = asyncio.run(_drain_agen(restarted._process_activity(
        [priced_entry, reduction], positions_by_deal=snapshot)))
    fills = [(e.leg_type, e.fill_qty) for e in events if e.event_type == 'filled']
    assert fills == ([] if confirmed_qty > 0.0
                     else [(LegType.ENTRY, 1.0), (LegType.CLOSE, 0.4)])
    assert asyncio.run(_drain_agen(restarted._process_activity(
        [priced_entry, reduction], positions_by_deal=snapshot))) == []
    row = ctx.get_order('coid-m')
    assert row is not None
    assert row.filled_qty == pytest.approx(0.6)
    store.close()


def __test_helper_defer_entry_for_its_price(broker, ctx, deal_id, *, state='confirmed'):
    """Seed a confirmed 1.0 market entry on ``deal_id`` whose activity is deferred for its price.

    :return: The unpriced entry activity and its priced copy.
    """
    ctx.upsert_order('coid-m', symbol='BTCUSD', side='buy', qty=1.0,
                     state=state, pine_entry_id='L', filled_qty=1.0,
                     exchange_order_id=deal_id, extras={'kind': 'position'})
    ctx.add_ref('coid-m', 'deal_id', deal_id)
    opened_at = datetime.now(timezone.utc) - timedelta(seconds=30)
    entry = {
        'dateUTC': opened_at.strftime('%Y-%m-%dT%H:%M:%S.000'), 'dealId': deal_id,
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER', 'epic': 'BTCUSD',
        'details': {'direction': 'BUY', 'size': 1.0},
    }
    assert asyncio.run(_drain_agen(broker._process_activity([entry]))) == []
    row = ctx.get_order('coid-m')
    assert row is not None and (row.extras or {}).get(EXTRAS_KEY_ENTRY_PRICE_PENDING)
    return entry, {**entry, 'details': {**entry['details'], 'level': 77573.65}}


def __test_helper_reduction(deal_id, entry, size=0.4):
    """A priced SYSTEM reduction of ``deal_id`` five seconds after ``entry``."""
    reduced_at = _parse_iso_timestamp(entry['dateUTC']) + 5.0
    return {
        'dateUTC': datetime.fromtimestamp(reduced_at, timezone.utc).strftime(
            '%Y-%m-%dT%H:%M:%S.000'),
        'dealId': deal_id, 'type': 'POSITION', 'status': 'EXECUTED', 'source': 'SYSTEM',
        'epic': 'BTCUSD', 'details': {'direction': 'SELL', 'size': size, 'level': 77600.0},
    }


def __test_rekeyed_entry_deferred_for_its_price_stays_unbooked__(tmp_path):
    """The snapshot pass moves a market entry whose activity is deferred for
    its price onto the deal back-linking it: the move does not stamp the
    entry booked (the engine never received it), the deferred activity under
    the old deal stays past the watermark, a reduction of the new deal waits
    behind it, and the priced entry then books 1.0 before the 0.4."""
    broker, store, ctx = _make_broker(tmp_path)
    entry, priced_entry = __test_helper_defer_entry_for_its_price(broker, ctx, 'old-1')
    listed = {'new-1': {'position': {'dealId': 'new-1', 'workingOrderId': 'old-1',
                                     'size': 0.6, 'direction': 'BUY', 'level': 77573.65},
                        'market': {'epic': 'BTCUSD'}}}
    assert _reconcile_events(broker, listed) == []
    row = ctx.get_order('coid-m')
    assert row is not None and row.exchange_order_id == 'new-1'
    assert (row.extras or {}).get('entry_filled_at') is None
    held_deals, _ = broker._pending_activity_keys()
    assert held_deals == {'old-1', 'new-1'}

    reduction = __test_helper_reduction('new-1', entry)
    assert asyncio.run(_drain_agen(broker._process_activity(
        [reduction], positions_by_deal=listed))) == []
    assert 'activity_held_entry_price_pending' in _event_kinds(ctx, 'coid-m')

    events = asyncio.run(_drain_agen(broker._process_activity(
        [priced_entry, reduction], positions_by_deal=listed)))
    assert [(e.leg_type, e.fill_qty) for e in events if e.event_type == 'filled'] == [
        (LegType.ENTRY, 1.0), (LegType.CLOSE, 0.4)]
    row = ctx.get_order('coid-m')
    assert row is not None and row.filled_qty == pytest.approx(0.6)
    store.close()


def __test_missing_entry_deferred_for_its_price_moves_unbooked__(tmp_path):
    """The grace-expiry probe moves a filled market entry whose activity is
    deferred for its price onto the live deal back-linking it without
    stamping the entry booked, and so does the write-time deal probe."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/old-1', 'get'): OrderNotFoundError(
            "API error occured: error.not-found.dealId", ref_type='deal_id',
        ),
        ('positions', 'get'): {'positions': [
            {'position': {'dealId': 'new-1', 'workingOrderId': 'old-1',
                          'size': 1.0, 'direction': 'BUY', 'level': 77573.65},
             'market': {'epic': 'BTCUSD'}},
        ]},
        ('history/activity', 'get'): {'activities': []},
    })
    __test_helper_defer_entry_for_its_price(broker, ctx, 'old-1')
    broker._rewrite_extras('coid-m', lambda extras: extras.__setitem__(
        'missing_pending_since', time.time() - 3600.0))
    row = ctx.get_order('coid-m')
    assert row is not None
    verdict = asyncio.run(broker._confirm_missing_cancelled(row))
    assert verdict.resolution is MissingResolution.STILL_PRESENT
    moved = ctx.get_order('coid-m')
    assert moved is not None and moved.exchange_order_id == 'new-1'
    assert (moved.extras or {}).get('entry_filled_at') is None
    store.close()

    broker, store, ctx = _make_broker(tmp_path / 'write-probe', responses={
        ('positions', 'get'): {'positions': [
            {'position': {'dealId': 'new-1', 'workingOrderId': 'old-1',
                          'size': 1.0, 'direction': 'BUY', 'level': 77573.65},
             'market': {'epic': 'BTCUSD'}},
        ]},
        ('history/activity', 'get'): {'activities': []},
    })
    __test_helper_defer_entry_for_its_price(broker, ctx, 'old-1')
    row = ctx.get_order('coid-m')
    assert row is not None
    verdict, deal = asyncio.run(broker._resolve_own_deal(row, 'old-1'))
    assert deal == 'new-1'
    moved = ctx.get_order('coid-m')
    assert moved is not None and moved.exchange_order_id == 'new-1'
    assert (moved.extras or {}).get('entry_filled_at') is None
    store.close()


def __test_working_promotion_waits_for_an_entry_with_held_fills__(tmp_path):
    """A working order whose execution activity is deferred for its price,
    with a fill of its deal held behind it: the snapshot's deal size is net of
    that fill, so the working-to-position promotion books nothing."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-w', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L', exchange_order_id='wo-1',
                     extras={'kind': 'working',
                             EXTRAS_KEY_ENTRY_PRICE_PENDING: '2026-04-21T09:00:00.000',
                             EXTRAS_KEY_DEFERRED_CLOSES: {'close-x': '2026-04-21T09:00:05.000'}})
    ctx.add_ref('coid-w', 'deal_id', 'wo-1')
    listed = {'wo-1': {'position': {'dealId': 'wo-1', 'size': 0.6, 'direction': 'BUY',
                                    'level': 77573.65},
                       'market': {'epic': 'BTCUSD'}}}
    assert _reconcile_events(broker, listed) == []
    row = ctx.get_order('coid-w')
    assert row is not None and (row.extras or {}).get('kind') == 'working'
    assert (row.extras or {}).get('entry_filled_at') is None
    store.close()


def __test_vanished_closing_row_books_no_close_before_its_unpriced_entry__(tmp_path):
    """Our close of an entry whose activity is deferred for its price lands
    and the deal vanishes: no close is booked from the DELETE's confirm (the
    engine never received the entry), and the priced entry still books."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('confirms/ref-close', 'get'): {'dealStatus': 'ACCEPTED', 'level': 77600.0},
    })
    entry, priced_entry = __test_helper_defer_entry_for_its_price(
        broker, ctx, 'new-1', state='closing')
    broker._rewrite_extras('coid-m', lambda extras: extras.__setitem__(
        'close_deal_reference', 'ref-close'))
    assert _reconcile_events(broker, {}) == []
    row = ctx.get_order('coid-m')
    assert row is not None and row.filled_qty == pytest.approx(1.0)
    assert (row.extras or {}).get('natural_close_at') is None
    events = asyncio.run(_drain_agen(broker._process_activity([priced_entry])))
    assert [(e.leg_type, e.fill_qty) for e in events if e.event_type == 'filled'] == [
        (LegType.ENTRY, 1.0)]
    store.close()


def __test_teardown_settles_an_entry_deferred_for_its_price__(tmp_path):
    """A deal gone while its entry activity waits for a price and a reduction
    waits behind it is torn down with neither booked: a priced copy of the
    entry read afterwards is a suppressed replay, the reduction is no longer
    owed, and the read stops reaching back to them."""
    broker, store, ctx = _make_broker(tmp_path)
    entry, priced_entry = __test_helper_defer_entry_for_its_price(broker, ctx, 'new-1')
    reduction = __test_helper_reduction('new-1', entry)
    assert asyncio.run(_drain_agen(broker._process_activity([reduction]))) == []
    assert broker._oldest_pending_activity_ts() is not None
    row = ctx.get_order('coid-m')
    assert row is not None
    broker._tear_down_natural_close(row)
    assert 'owed_fills_settled_by_close' in _event_kinds(ctx, 'coid-m')
    assert broker._oldest_pending_activity_ts() is None
    assert broker._pending_activity_keys() == (set(), set())
    events = asyncio.run(_drain_agen(broker._process_activity([priced_entry, reduction])))
    assert [e for e in events if e.event_type == 'filled'] == []
    row = ctx.get_order('coid-m')
    assert row is not None and row.filled_qty == 0.0
    store.close()


def __test_leg_close_of_a_resend_matches_its_residual_size__(tmp_path):
    """A replay re-sends the open residual (40 units) under an attempt coid:
    the fill of exactly that size reports the attempt coid, a fill of the
    first send's whole size does not."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path)
    asyncio.run(broker.close_leg('EURUSD', 'L1', 40, 'pcl:Long:L1#r1'))
    row = ctx.get_order('coid-entry')
    assert row is not None
    residual = __test_helper_leg_close_activity()
    residual['details'] = {**residual['details'], 'size': 0.4}
    assert broker._own_close_leg_coid(row, residual) == 'pcl:Long:L1#r1'
    assert broker._own_close_leg_coid(row, __test_helper_leg_close_activity()) is None
    store.close()


def __test_close_fitting_two_different_leg_closes_keeps_the_entry_coid__(tmp_path):
    """Two leg closes of different close-leg rows fit one close: which one
    executed is unknown, so the fill names neither."""
    broker, store, ctx = __test_helper_leg_close_setup(tmp_path, responses={
        ('error', 'positions/L1', 'delete'): ExchangeConnectionError('drop'),
    })
    for coid in ('pcl:Long:L1', 'pcl:Other:L1'):
        with pytest.raises(OrderDispositionUnknownError):
            asyncio.run(broker.close_leg('EURUSD', 'L1', 100, coid))
    events = asyncio.run(_drain_agen(broker._process_activity(
        [__test_helper_leg_close_activity()])))
    assert [ev.order.client_order_id for ev in events] == ['coid-entry']
    store.close()


def __test_amend_bracket_sends_full_replacement_levels__(tmp_path):
    broker, store, _ = _make_broker(tmp_path, responses={
        ('positions/L1', 'put'): {'dealReference': 'am'},
        ('confirms/am', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    asyncio.run(broker.amend_bracket(
        'EURUSD', 'L1', side='sell',
        tp_price=1.2, sl_price=1.05, trail_offset=None, qty=1.0, coid='c1',
    ))
    call = [c for c in broker._calls if c[0] == 'positions/L1'][0]
    assert call[2] == {'profitLevel': 1.2, 'trailingStop': False,
                       'stopLevel': 1.05}
    store.close()


def __test_amend_bracket_audit_failure_still_reads_the_confirm__(tmp_path):
    """The amend's audit cannot be journaled after the PUT went out: the
    amend still settles from its confirm (a REJECTED one is a typed reject)
    instead of escaping as a raw storage error."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/L1', 'put'): {'dealReference': 'am'},
        ('confirms/am', 'get'): {'dealStatus': 'REJECTED', 'reason': 'ATTACHED_ORDER_LEVEL_ERROR'},
    })
    log_event = ctx.log_event

    def failing(kind, *args, **kwargs):
        if kind == 'one_way_bracket_amend':
            raise sqlite3.OperationalError("disk I/O error")
        return log_event(kind, *args, **kwargs)

    ctx.log_event = failing
    with pytest.raises(ExchangeOrderRejectedError):
        asyncio.run(broker.amend_bracket(
            'EURUSD', 'L1', side='sell',
            tp_price=1.2, sl_price=1.05, trail_offset=None, qty=1.0, coid='c1',
        ))
    assert ('confirms/am', 'get') in {(c[0], c[1]) for c in broker._calls}
    store.close()


def __test_bracket_matches_reads_the_bracket_the_row_holds__(tmp_path):
    """The fate of an amend without an answer is read from the position row itself."""
    def matches(position: dict | None, **levels) -> bool | None:
        rows = [] if position is None else [
            {'position': {'dealId': 'L1', **position}, 'market': {'epic': 'EURUSD'}}]
        broker, store, _ = _make_broker(
            tmp_path, responses={('positions', 'get'): {'positions': rows}})
        wanted = dict(tp_price=None, sl_price=None, trail_offset=None)
        wanted.update(levels)
        try:
            return asyncio.run(broker.bracket_matches(
                'EURUSD', 'L1', side='sell', qty=1.0, **wanted))
        finally:
            store.close()

    fixed = {'stopLevel': 1.05, 'profitLevel': 1.2, 'trailingStop': False}
    assert matches(fixed, tp_price=1.2, sl_price=1.05)
    assert not matches(fixed, tp_price=1.2, sl_price=1.06)
    assert not matches(fixed, sl_price=1.05)  # the row holds a profit level too
    assert not matches(fixed)  # a clear did not take effect
    assert matches({}) and not matches({}, sl_price=1.05)
    # A trailing stop is its flag and distance; the stop level moves.
    # (The fixture's price tick is 0.01: levels within half of it are equal.)
    trailing = {'stopLevel': 1.09, 'trailingStop': True, 'stopDistance': 0.02}
    assert matches(trailing, sl_price=1.05, trail_offset=0.02)
    assert not matches(trailing, sl_price=1.05, trail_offset=0.05)
    assert not matches(trailing, sl_price=1.09)
    # A trailing row that does not report its distance proves no distance:
    # the read cannot tell (None), while a level it does report still decides.
    unreported = {'stopLevel': 1.09, 'trailingStop': True}
    assert matches(unreported, trail_offset=0.02) is None
    assert matches(unreported, trail_offset=0.05) is None
    assert matches(unreported, tp_price=1.2, trail_offset=0.02) is False
    # A row that is gone holds nothing and matches no write.
    assert not matches(None)


def __test_amend_bracket_all_none_clears_explicitly__(tmp_path):
    broker, store, _ = _make_broker(tmp_path, responses={
        ('positions/L1', 'put'): {},
    })
    asyncio.run(broker.amend_bracket(
        'EURUSD', 'L1', side='sell',
        tp_price=None, sl_price=None, trail_offset=None, qty=1.0, coid='c1',
    ))
    call = [c for c in broker._calls if c[0] == 'positions/L1'][0]
    # Full replacement: explicit nulls/false — an empty body would no-op.
    assert call[2] == {'profitLevel': None, 'trailingStop': False,
                       'stopLevel': None}
    store.close()


def __test_amend_bracket_trailing_takes_stop_slot__(tmp_path):
    broker, store, _ = _make_broker(tmp_path, responses={
        ('positions/L1', 'put'): {},
    })
    asyncio.run(broker.amend_bracket(
        'EURUSD', 'L1', side='sell',
        tp_price=None, sl_price=1.05, trail_offset=0.002, qty=1.0, coid='c1',
    ))
    call = [c for c in broker._calls if c[0] == 'positions/L1'][0]
    assert call[2]['trailingStop'] is True
    assert call[2]['stopDistance'] == 0.002
    assert 'stopLevel' not in call[2]  # trailing owns the stop slot
    store.close()


def __test_amend_bracket_not_found_is_benign__(tmp_path):
    broker, store, _ = _make_broker(tmp_path, responses={
        ('error', 'positions/L1', 'put'): OrderNotFoundError(
            'error.not-found.dealId', ref_type='deal_id'),
    })
    asyncio.run(broker.amend_bracket(
        'EURUSD', 'L1', side='sell',
        tp_price=1.2, sl_price=None, trail_offset=None, qty=1.0, coid='c1',
    ))
    store.close()


def __test_amend_bracket_on_a_vanished_leg_reports_nothing_written__(tmp_path):
    """A PUT the venue answers with ``error.not-found.dealId`` wrote nothing:
    the amend returns ``False``, so the core records no protection on the
    leg id."""
    broker, store, _ = _make_broker(tmp_path, responses={
        ('error', 'positions/L1', 'put'): OrderNotFoundError(
            'error.not-found.dealId', ref_type='deal_id'),
    })
    written = asyncio.run(broker.amend_bracket(
        'EURUSD', 'L1', side='sell',
        tp_price=1.2, sl_price=None, trail_offset=None, qty=1.0, coid='c1',
    ))
    assert written is False
    store.close()


def __test_amend_bracket_confirmed_write_reports_written__(tmp_path):
    """An accepted amend is a plain confirmation (``None``), never ``False``."""
    broker, store, _ = _make_broker(tmp_path, responses={
        ('positions/L1', 'put'): {'dealReference': 'am'},
        ('confirms/am', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    written = asyncio.run(broker.amend_bracket(
        'EURUSD', 'L1', side='sell',
        tp_price=1.2, sl_price=None, trail_offset=None, qty=1.0, coid='c1',
    ))
    assert written is None
    store.close()


def __test_amend_bracket_on_a_leg_closed_before_its_confirm_reports_nothing_written__(
        tmp_path):
    """The venue answers a PUT on a position its stop or limit already closed
    with a REJECTED confirm carrying ``POSITION_NOT_FOUND`` (measured live):
    the leg is gone, not refused a level, so the amend returns ``False``
    instead of raising a reject the attach path would flatten on."""
    broker, store, _ = _make_broker(tmp_path, responses={
        ('positions/L1', 'put'): {'dealReference': 'am'},
        ('confirms/am', 'get'): {'dealStatus': 'REJECTED',
                                 'rejectReason': 'POSITION_NOT_FOUND'},
    })
    written = asyncio.run(broker.amend_bracket(
        'EURUSD', 'L1', side='sell',
        tp_price=1.2, sl_price=None, trail_offset=None, qty=1.0, coid='c1',
    ))
    assert written is False
    store.close()


def __test_amend_bracket_confirm_without_a_verdict_is_an_unknown_outcome__(tmp_path):
    """A confirm that is neither ACCEPTED nor REJECTED proves no outcome: the
    write may still be in effect, so the amend is reported as of unknown
    disposition rather than confirmed."""
    for case, confirm in enumerate(({}, {'dealStatus': None}, {'dealStatus': 'PENDING'})):
        broker, store, _ = _make_broker(tmp_path / str(case), responses={
            ('positions/L1', 'put'): {'dealReference': 'am'},
            ('confirms/am', 'get'): confirm,
        })
        with pytest.raises(OrderDispositionUnknownError):
            asyncio.run(broker.amend_bracket(
                'EURUSD', 'L1', side='sell',
                tp_price=1.2, sl_price=None, trail_offset=None, qty=1.0, coid='c1',
            ))
        store.close()


def __test_amend_bracket_rejected_confirm_raises__(tmp_path):
    broker, store, _ = _make_broker(tmp_path, responses={
        ('positions/L1', 'put'): {'dealReference': 'am'},
        ('confirms/am', 'get'): {'dealStatus': 'REJECTED',
                                 'reason': 'distance too small'},
    })
    with pytest.raises(ExchangeOrderRejectedError):
        asyncio.run(broker.amend_bracket(
            'EURUSD', 'L1', side='sell',
            tp_price=1.2, sl_price=None, trail_offset=None, qty=1.0, coid='c1',
        ))
    store.close()


def __test_amend_bracket_transport_maps_to_disposition_unknown__(tmp_path):
    from pynecore.core.broker.exceptions import ExchangeConnectionError
    broker, store, _ = _make_broker(tmp_path, responses={
        ('error', 'positions/L1', 'put'): ExchangeConnectionError('drop'),
    })
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.amend_bracket(
            'EURUSD', 'L1', side='sell',
            tp_price=1.2, sl_price=None, trail_offset=None, qty=1.0, coid='c1',
        ))
    store.close()


class _RestPathBroker(_FakeBroker):
    """A :class:`_FakeBroker` whose ``_call`` runs the real async wrapper and
    exception mapper, and whose ``__call__`` runs the real REST helper for the
    endpoints in ``rest_endpoints`` (answered by the patched HTTP client);
    every other endpoint keeps its canned response."""

    rest_endpoints: frozenset[tuple[str, str]] = frozenset()

    async def _call(self, endpoint, *, data=None, method='post'):
        return await CapitalCom._call(self, endpoint, data=data, method=method)

    def _call_with_account_write_lock(self, endpoint, *, data=None, method='post'):
        return self(endpoint, data=data, method=method)

    def __call__(self, endpoint, *, data=None, method='post', _level=0):
        if (endpoint, method) in self.rest_endpoints:
            return CapitalCom.__call__(self, endpoint, data=data, method=method, _level=_level)
        return self._fake_response(endpoint, data=data, method=method)


def __test_amend_bracket_malformed_put_response_is_an_unknown_outcome__(
        tmp_path, monkeypatch):
    """An HTTP 200 PUT whose JSON body is not an object carries no API verdict,
    and the write may have landed: the amend is of unknown disposition, never
    a definitive reject the attach path would flatten on."""
    broker, store, _ = _make_broker(tmp_path)
    broker.__class__ = _RestPathBroker
    broker.rest_endpoints = frozenset({('positions/L1', 'put')})
    monkeypatch.setattr(
        _HTTP_CLIENT, "put", lambda url, **kwargs: _MockHttpResponse(200, [], {}),
    )
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.amend_bracket(
            'EURUSD', 'L1', side='sell',
            tp_price=1.2, sl_price=None, trail_offset=None, qty=1.0, coid='c1',
        ))
    store.close()


def __test_amend_bracket_malformed_confirm_response_is_an_unknown_outcome__(
        tmp_path, monkeypatch):
    """An HTTP 200 confirm whose JSON body is not an object proves no outcome of
    the PUT that already went out: the amend is of unknown disposition."""
    broker, store, _ = _make_broker(tmp_path, responses={
        ('positions/L1', 'put'): {'dealReference': 'am'},
    })
    broker.__class__ = _RestPathBroker
    broker.rest_endpoints = frozenset({('confirms/am', 'get')})
    monkeypatch.setattr(
        _HTTP_CLIENT, "get", lambda url, **kwargs: _MockHttpResponse(200, [], {}),
    )
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.amend_bracket(
            'EURUSD', 'L1', side='sell',
            tp_price=1.2, sl_price=None, trail_offset=None, qty=1.0, coid='c1',
        ))
    store.close()


def __test_amend_bracket_api_error_on_the_put_stays_a_reject__(tmp_path, monkeypatch):
    """An unmapped API error code the venue answered the PUT with is still a
    definitive refusal of the amend."""
    broker, store, _ = _make_broker(tmp_path)
    broker.__class__ = _RestPathBroker
    broker.rest_endpoints = frozenset({('positions/L1', 'put')})
    monkeypatch.setattr(
        _HTTP_CLIENT, "put",
        lambda url, **kwargs: _MockHttpResponse(400, {'errorCode': 'error.unknown.thing'}, {}),
    )
    with pytest.raises(ExchangeOrderRejectedError):
        asyncio.run(broker.amend_bracket(
            'EURUSD', 'L1', side='sell',
            tp_price=1.2, sl_price=None, trail_offset=None, qty=1.0, coid='c1',
        ))
    store.close()


def __test_amend_bracket_undecodable_put_response_is_an_unknown_outcome__(
        tmp_path, monkeypatch):
    """An HTTP 200 PUT whose body is not valid UTF-8 carries no API verdict,
    and the write may have landed: the amend is of unknown disposition, never
    a raw decoding error."""
    broker, store, _ = _make_broker(tmp_path)
    broker.__class__ = _RestPathBroker
    broker.rest_endpoints = frozenset({('positions/L1', 'put')})
    monkeypatch.setattr(
        _HTTP_CLIENT, "put",
        lambda url, **kwargs: httpx.Response(200, content=b'{"dealReference": "\xff"}'),
    )
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.amend_bracket(
            'EURUSD', 'L1', side='sell',
            tp_price=1.2, sl_price=None, trail_offset=None, qty=1.0, coid='c1',
        ))
    store.close()


def __test_amend_bracket_undecodable_confirm_response_is_an_unknown_outcome__(
        tmp_path, monkeypatch):
    """An HTTP 200 confirm whose body is not valid UTF-8 proves no outcome of
    the PUT that already went out: the amend is of unknown disposition."""
    broker, store, _ = _make_broker(tmp_path, responses={
        ('positions/L1', 'put'): {'dealReference': 'am'},
    })
    broker.__class__ = _RestPathBroker
    broker.rest_endpoints = frozenset({('confirms/am', 'get')})
    monkeypatch.setattr(
        _HTTP_CLIENT, "get",
        lambda url, **kwargs: httpx.Response(200, content=b'{"dealStatus": "\xff"}'),
    )
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.amend_bracket(
            'EURUSD', 'L1', side='sell',
            tp_price=1.2, sl_price=None, trail_offset=None, qty=1.0, coid='c1',
        ))
    store.close()


def __test_amend_bracket_throttled_confirm_is_an_unknown_outcome__(tmp_path, monkeypatch):
    """A throttle on the confirm GET says nothing about the PUT that already
    went out: the amend is of unknown disposition, not the venue refusing the
    write, so the core keeps the write unsettled."""
    broker, store, _ = _make_broker(tmp_path, responses={
        ('positions/L1', 'put'): {'dealReference': 'am'},
    })
    broker.__class__ = _RestPathBroker
    broker.rest_endpoints = frozenset({('confirms/am', 'get')})
    monkeypatch.setattr(
        _HTTP_CLIENT, "get",
        lambda url, **kwargs: _MockHttpResponse(
            429, {'errorCode': 'error.too-many.requests'}, {}),
    )
    with pytest.raises(OrderDispositionUnknownError) as excinfo:
        asyncio.run(broker.amend_bracket(
            'EURUSD', 'L1', side='sell',
            tp_price=1.2, sl_price=None, trail_offset=None, qty=1.0, coid='c1',
        ))
    assert isinstance(excinfo.value.__cause__, ExchangeRateLimitError)
    store.close()


def __test_amend_bracket_throttled_put_stays_a_rate_limit__(tmp_path, monkeypatch):
    """A throttle on the PUT itself means the venue did not take the write:
    it stays a rate-limit verdict."""
    broker, store, _ = _make_broker(tmp_path)
    broker.__class__ = _RestPathBroker
    broker.rest_endpoints = frozenset({('positions/L1', 'put')})
    monkeypatch.setattr(
        _HTTP_CLIENT, "put",
        lambda url, **kwargs: _MockHttpResponse(
            429, {'errorCode': 'error.too-many.requests'}, {}),
    )
    with pytest.raises(ExchangeRateLimitError):
        asyncio.run(broker.amend_bracket(
            'EURUSD', 'L1', side='sell',
            tp_price=1.2, sl_price=None, trail_offset=None, qty=1.0, coid='c1',
        ))
    store.close()


def _quote_with_min_distance(mid: float) -> dict:
    """A market reply quoting ``mid`` with a 0.005 bracket-distance minimum
    and a 0.00001 price tick."""
    return {
        'dealingRules': {
            'minStepDistance': {'value': 0.00001},
            'minSizeIncrement': {'value': 0.01},
            'minDealSize': {'value': 0.01},
            'minNormalStopOrLimitDistance': {'value': 0.005},
        },
        'instrument': {'lotSize': 0.01},
        'snapshot': {'bid': mid, 'offer': mid},
    }


def _guarded_leg_broker(tmp_path, *, sl, tp, mid=1.10000):
    """A broker whose own position row ``L1`` holds a confirmed bracket of
    ``sl`` / ``tp``, set while the quote was ``mid``."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _quote_with_min_distance(mid),
        ('positions/L1', 'put'): {'dealReference': 'am'},
        ('confirms/am', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='L1', extras={'kind': 'position'})
    ctx.add_ref('coid-entry', 'deal_id', 'L1')
    asyncio.run(broker.amend_bracket(
        'EURUSD', 'L1', side='sell', tp_price=tp, sl_price=sl,
        trail_offset=None, qty=1.0, coid='c-attach'))
    broker._calls.clear()
    return broker, store


def _amend_puts(broker) -> list:
    return [c[2] for c in broker._calls if c[0] == 'positions/L1' and c[1] == 'put']


def __test_amend_bracket_does_not_check_a_stop_a_trail_supersedes__(tmp_path):
    """A merged amend can carry one exit's ``sl_price`` and another's
    ``trail_offset``: the trail takes the stop slot and the fixed stop is
    never sent, so its distance is no reason to refuse the amend."""
    broker, store, _ = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _quote_with_min_distance(1.10000),
        ('positions/L1', 'put'): {},
    })
    asyncio.run(broker.amend_bracket(
        'EURUSD', 'L1', side='sell',
        tp_price=None, sl_price=1.09990, trail_offset=0.002, qty=1.0, coid='c1',
    ))
    [body] = _amend_puts(broker)
    assert body['trailingStop'] is True and 'stopLevel' not in body
    store.close()


def __test_amend_bracket_restating_a_held_stop_skips_the_distance_check__(tmp_path):
    """The leg holds exit A's stop 1.09; the price has since moved to 1.093,
    inside the minimum distance. Retiring a take-profit-only co-owner re-sends
    the stop unchanged: it sets nothing new, so the pre-check must not refuse
    it, and the PUT restates it."""
    broker, store = _guarded_leg_broker(tmp_path, sl=1.09, tp=1.12)
    broker._responses[('markets/EURUSD', 'get')] = _quote_with_min_distance(1.093)

    asyncio.run(broker.amend_bracket(
        'EURUSD', 'L1', side='sell', tp_price=None, sl_price=1.09,
        trail_offset=None, qty=1.0, coid='c-retire'))

    assert _amend_puts(broker) == [
        {'profitLevel': None, 'trailingStop': False, 'stopLevel': 1.09}]
    store.close()


def __test_amend_bracket_restating_a_held_take_profit_skips_the_distance_check__(
        tmp_path):
    """The same for the take-profit: an unchanged ``profitLevel`` the price
    has come close to is restated, not refused."""
    broker, store = _guarded_leg_broker(tmp_path, sl=1.08, tp=1.097, mid=1.09)
    broker._responses[('markets/EURUSD', 'get')] = _quote_with_min_distance(1.095)

    asyncio.run(broker.amend_bracket(
        'EURUSD', 'L1', side='sell', tp_price=1.097, sl_price=None,
        trail_offset=None, qty=1.0, coid='c-retire'))

    assert _amend_puts(broker) == [
        {'profitLevel': 1.097, 'trailingStop': False, 'stopLevel': None}]
    store.close()


def __test_amend_bracket_still_checks_a_changed_level__(tmp_path):
    """Only the level the leg holds is exempt: a new stop inside the minimum
    distance is refused before the PUT, as is a stop on a leg whose levels
    are not known."""
    broker, store = _guarded_leg_broker(tmp_path, sl=1.09, tp=1.12)
    broker._responses[('markets/EURUSD', 'get')] = _quote_with_min_distance(1.093)

    with pytest.raises(InvalidStopDistanceError):
        asyncio.run(broker.amend_bracket(
            'EURUSD', 'L1', side='sell', tp_price=None, sl_price=1.0905,
            trail_offset=None, qty=1.0, coid='c-new'))
    with pytest.raises(InvalidStopDistanceError):
        asyncio.run(broker.amend_bracket(
            'EURUSD', 'L2', side='sell', tp_price=None, sl_price=1.09,
            trail_offset=None, qty=1.0, coid='c-unknown'))

    assert _amend_puts(broker) == []
    store.close()


def __test_amend_bracket_venue_reject_of_a_restated_level_still_raises__(tmp_path):
    """Whether the venue accepts a restated level the price has come close to
    is its own call: its reject is mapped like any other, never swallowed."""
    broker, store = _guarded_leg_broker(tmp_path, sl=1.09, tp=1.12)
    broker._responses[('markets/EURUSD', 'get')] = _quote_with_min_distance(1.093)
    broker._responses[('confirms/am', 'get')] = {
        'dealStatus': 'REJECTED', 'reason': 'distance too small'}

    with pytest.raises(ExchangeOrderRejectedError):
        asyncio.run(broker.amend_bracket(
            'EURUSD', 'L1', side='sell', tp_price=None, sl_price=1.09,
            trail_offset=None, qty=1.0, coid='c-retire'))
    store.close()


def __test_amend_bracket_checks_the_distance_of_the_fresh_market_reply__(tmp_path):
    """The cached rules still quote a 0.005 minimum distance, but the fresh
    market reply the pre-check reads its quote from has lowered it to 0.001:
    a stop 0.003 from that quote is checked against the fresh minimum and
    sent, not refused against the stale one."""
    broker, store, _ = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _quote_with_min_distance(1.10000),
        ('positions/L1', 'put'): {'dealReference': 'am'},
        ('confirms/am', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    stale = asyncio.run(broker._get_instrument_rules('EURUSD'))
    assert stale.min_stop_or_limit_distance == 0.005
    fresh = _quote_with_min_distance(1.10000)
    fresh['dealingRules']['minNormalStopOrLimitDistance'] = {'value': 0.001}
    broker._responses[('markets/EURUSD', 'get')] = fresh

    asyncio.run(broker.amend_bracket(
        'EURUSD', 'L1', side='sell', tp_price=None, sl_price=1.09700,
        trail_offset=None, qty=1.0, coid='c1'))

    assert _amend_puts(broker) == [
        {'profitLevel': None, 'trailingStop': False, 'stopLevel': 1.09700}]
    store.close()


def _position_row(deal_id, *, direction='BUY', size=1.0, created_s=0,
                  working_order_id=None):
    position = {'dealId': deal_id, 'direction': direction, 'size': size,
                'level': 1.10, 'upl': 0.0,
                'createdDateUTC': f'2026-07-10T10:00:{created_s:02d}.000'}
    if working_order_id is not None:
        position['workingOrderId'] = working_order_id
    return {'market': {'epic': 'EURUSD'}, 'position': position}


def _own_entry_row(ctx, coid, pine_entry_id, exchange_order_id, *, kind='position',
                   extras=None):
    ctx.upsert_order(
        coid, symbol='EURUSD', side='buy', qty=1.0, state='confirmed',
        pine_entry_id=pine_entry_id, exchange_order_id=exchange_order_id,
        filled_qty=1.0 if kind == 'position' else 0.0,
        extras={'kind': kind, 'entry_filled_at': 1700000000.0, **(extras or {})},
    )
    ctx.add_ref(coid, 'deal_id', exchange_order_id)


def __test_fetch_raw_positions_attributes_each_own_leg_to_its_entry__(tmp_path):
    """A hedging leg carries the Pine entry whose own dispatch opened it.

    The deal is tied to the entry row through the confirm's ``dealId`` (the
    row's ``exchange_order_id``), or through the working order the deal's
    ``workingOrderId`` back-links. A deal the journal ties to two entries, to
    a row without an entry id, or only to an orphan-close seed row is left
    unattributed; a deal no own row produced is not returned at all.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'get'): {'positions': [
            _position_row('D1', created_s=1),
            _position_row('D2', created_s=2, working_order_id='WO2'),
            _position_row('D3', created_s=3, working_order_id='WO3'),
            _position_row('D4', created_s=4),
            _position_row('D5', created_s=5),
            _position_row('MANUAL', created_s=6),
            _position_row('ADOPTED', created_s=7),
        ]},
    })
    _hedged(broker)
    _own_entry_row(ctx, 'c1', 'L1', 'D1')
    _own_entry_row(ctx, 'c2', 'L2', 'WO2', kind='working')
    # Two own rows tie D3 to two different entries: ambiguous.
    _own_entry_row(ctx, 'c3a', 'L3', 'D3')
    _own_entry_row(ctx, 'c3b', 'L4', 'WO3', kind='working')
    _own_entry_row(ctx, 'c4', None, 'D4')
    _own_entry_row(ctx, 'c5', 'Exit-From', 'D5', extras={'orphan_close_synthetic': True})
    _own_entry_row(ctx, 'c7', 'L7', 'ADOPTED', extras={ADOPTED_STARTUP_EXTRA_KEY: True})
    legs = asyncio.run(broker.fetch_raw_positions('EURUSD'))
    assert {leg.leg_id: leg.entry_id for leg in legs} == {
        'D1': 'L1', 'D2': 'L2', 'D3': None, 'D4': None, 'D5': None,
    }
    store.close()


def __test_fetch_raw_positions_attributes_legs_of_one_entry_alike__(tmp_path):
    """Several deals of one entry (a pyramided id, or one working order) all carry it."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'get'): {'positions': [
            _position_row('D1', created_s=1),
            _position_row('D2', created_s=2),
            _position_row('D3', created_s=3, working_order_id='WO'),
            _position_row('D4', created_s=4, working_order_id='WO'),
        ]},
    })
    _hedged(broker)
    _own_entry_row(ctx, 'c1', 'Long', 'D1')
    _own_entry_row(ctx, 'c2', 'Long', 'D2')
    _own_entry_row(ctx, 'c3', 'Long', 'WO', kind='working')
    legs = asyncio.run(broker.fetch_raw_positions('EURUSD'))
    assert [(leg.leg_id, leg.entry_id) for leg in legs] == [
        ('D1', 'Long'), ('D2', 'Long'), ('D3', 'Long'), ('D4', 'Long'),
    ]
    store.close()


def __test_fetch_raw_positions_leaves_legs_unattributed_off_hedging__(tmp_path):
    """Outside hedging mode (no one-way emulator) no leg is attributed."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'get'): {'positions': [_position_row('D1')]},
    })
    _own_entry_row(ctx, 'c1', 'L1', 'D1')
    legs = asyncio.run(broker.fetch_raw_positions('EURUSD'))
    assert [(leg.leg_id, leg.entry_id) for leg in legs] == [('D1', None)]
    store.close()


def __test_fetch_raw_positions_attribution_survives_a_restart__(tmp_path):
    """A fresh process of the run adopts the live entry rows, and with them the attribution."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'get'): {'positions': [_position_row('D1')]},
    })
    _hedged(broker)
    _own_entry_row(ctx, 'c1', 'L1', 'D1')
    store.close()
    store, reopened = _open_store_ctx(tmp_path, broker)
    assert reopened.run_instance_id != ctx.run_instance_id
    legs = asyncio.run(broker.fetch_raw_positions('EURUSD'))
    assert [(leg.leg_id, leg.entry_id) for leg in legs] == [('D1', 'L1')]
    store.close()


_PYRAMID_LEVELS = {'L1': (1.30, 1.00), 'L2': (1.25, 1.05), 'L3': (1.20, 1.08)}


def _pyramid_broker(tmp_path, *, extra_legs=()):
    deals = ['D1', 'D2', 'D3', *extra_legs]
    responses = {
        ('positions', 'get'): {'positions': [
            _position_row(deal, created_s=n) for n, deal in enumerate(deals, start=1)
        ]},
    }
    responses.update({(f'positions/{deal}', 'put'): {} for deal in deals})
    broker, store, ctx = _make_broker(tmp_path, responses=responses)
    _hedged(broker)
    for n in (1, 2, 3):
        _own_entry_row(ctx, f'c{n}', f'L{n}', f'D{n}')
    return broker, store, ctx


def _exit_env(entry, tp, sl):
    return DispatchEnvelope(
        intent=ExitIntent(pine_id=f'{entry}-X', from_entry=entry, symbol='EURUSD',
                          side='sell', qty=1.0, tp_price=tp, sl_price=sl),
        run_tag='test', bar_ts_ms=1700000000000,
    )


def _cancel_env(entry):
    return DispatchEnvelope(
        intent=CancelIntent(pine_id=f'{entry}-X', symbol='EURUSD', from_entry=entry),
        run_tag='test', bar_ts_ms=1700000000000,
    )


def _leg_puts(broker):
    return [(c[0].removeprefix('positions/'), c[2]) for c in broker._calls
            if c[1] == 'put' and c[0].startswith('positions/')]


def _put(tp, sl):
    return {'profitLevel': tp, 'trailingStop': False, 'stopLevel': sl}


def __test_hedged_pyramid_each_deal_carries_its_own_exits_levels__(tmp_path):
    """Three pyramided entries, one deal each: every deal gets its own exit's levels.

    Retiring one exit clears only its own deal; the other deals are not written.
    """
    broker, store, ctx = _pyramid_broker(tmp_path)
    eng = OneWayEmulator(store_ctx=ctx)
    for entry, (tp, sl) in _PYRAMID_LEVELS.items():
        res = asyncio.run(eng.run_exit_bracket(_exit_env(entry, tp, sl), broker))
        assert res.legs == (f'D{entry.removeprefix("L")}',)
    assert _leg_puts(broker) == [
        ('D1', _put(1.30, 1.00)), ('D2', _put(1.25, 1.05)), ('D3', _put(1.20, 1.08)),
    ]
    broker._calls.clear()
    res = asyncio.run(eng.run_exit_bracket_clear(_cancel_env('L2'), broker))
    assert res.legs == ('D2',)
    assert _leg_puts(broker) == [('D2', _put(None, None))]
    store.close()


def __test_hedged_unattributed_deal_keeps_remaining_exits_levels_on_retire__(tmp_path):
    """A deal no single entry owns carries the merge of every exit; retiring one re-asserts the rest.

    The retirement's amend carries levels (not the all-``None`` clear) and is
    written as the deal's whole protection.
    """
    broker, store, ctx = _pyramid_broker(tmp_path, extra_legs=('D4',))
    _own_entry_row(ctx, 'c4', None, 'D4')
    eng = OneWayEmulator(store_ctx=ctx)
    asyncio.run(eng.run_exit_bracket(_exit_env('L1', 1.30, 1.00), broker))
    asyncio.run(eng.run_exit_bracket(_exit_env('L3', 1.20, 1.08), broker))
    assert _leg_puts(broker) == [
        ('D1', _put(1.30, 1.00)), ('D4', _put(1.30, 1.00)),
        ('D3', _put(1.20, 1.08)), ('D4', _put(1.20, 1.08)),
    ]
    broker._calls.clear()
    res = asyncio.run(eng.run_exit_bracket_clear(_cancel_env('L3'), broker))
    assert set(res.legs) == {'D3', 'D4'}
    assert sorted(_leg_puts(broker)) == [
        ('D3', _put(None, None)), ('D4', _put(1.30, 1.00)),
    ]
    store.close()


def __test_native_failsafe_fans_over_hedging_legs__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions', 'get'): {'positions': [
            {'market': {'epic': 'EURUSD'},
             'position': {'dealId': 'A', 'direction': 'BUY', 'size': 1.0,
                          'level': 1.10,
                          'createdDateUTC': '2026-07-10T10:00:00.000'}},
            {'market': {'epic': 'EURUSD'},
             'position': {'dealId': 'B', 'direction': 'BUY', 'size': 2.0,
                          'level': 1.12,
                          'createdDateUTC': '2026-07-10T10:00:01.000'}},
            # Someone else's long on the same epic: never the bot's to protect.
            {'market': {'epic': 'EURUSD'},
             'position': {'dealId': 'F', 'direction': 'BUY', 'size': 5.0,
                          'level': 1.11,
                          'createdDateUTC': '2026-07-10T09:00:00.000'}},
        ]},
        ('positions/A', 'put'): {},
        ('positions/B', 'put'): {},
    })
    _hedged(broker)
    for coid, deal_id, qty in (('coid-entry', 'A', 1.0), ('coid-entry-2', 'B', 2.0)):
        ctx.upsert_order(
            coid, symbol='EURUSD', side='buy', qty=qty, state='confirmed',
            pine_entry_id='Long', exchange_order_id=deal_id, filled_qty=qty,
            extras={'kind': 'position', 'entry_filled_at': 1700000000.0},
        )
        ctx.add_ref(coid, 'deal_id', deal_id)
    snapshot = NativeBracketSnapshot(
        parent_entry_dispatch_ref='coid-entry', symbol='EURUSD',
        parent_side='long', stop_level=1.05, profit_level=None,
        trailing_stop=None, generation=1,
    )
    asyncio.run(broker.publish_native_failsafe_sl(snapshot))
    puts = [c for c in broker._calls if c[1] == 'put']
    assert {c[0] for c in puts} == {'positions/A', 'positions/B'}
    assert all(c[2]['stopLevel'] == 1.05 for c in puts)
    store.close()


def __test_close_leg_executed_of_an_open_row_is_nothing__(tmp_path):
    """A position row still open was closed by none of its DELETEs.

    The DELETE removes the whole row or nothing, so the restart replay may
    re-send the close of a row it still sees open: the answer is 0, read from
    no venue call.
    """
    broker, store, _ctx = _make_broker(tmp_path)
    calls_before = len(broker._calls)
    executed = asyncio.run(broker.close_leg_executed(
        'EURUSD', 'deal-L', ['pcl:Long:deal-L', 'pcl:Long:deal-L#r1'], 0))
    assert executed == 0
    assert len(broker._calls) == calls_before
    store.close()


def __test_reconcile_skips_core_close_leg_rows__(tmp_path):
    """G4 immunity: a live core close-leg ledger row (no exchange order id)
    must never be stamped ``missing_pending_since`` nor emit events when the
    exchange snapshot is empty."""
    broker, store, ctx = _make_broker(tmp_path)
    create_close_leg_row(
        ctx, coid='pcl:Long:L1', symbol='EURUSD', side='sell', qty=1.0,
        intent_key='Long\x00', pine_entry_id='Long',
        parent_close_coid='pcl:Long', leg_id='L1', leg_volume=100,
        leg_pre_volume=100,
    )
    events = asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))
    assert events == []
    row = ctx.get_order('pcl:Long:L1')
    assert row is not None and row.state == STATE_CLOSE_LEG
    assert not (row.extras or {}).get('missing_pending_since')
    store.close()


def __test_late_same_direction_open_activity_routes_as_entry__(tmp_path):
    """Regression (measured on demo 2026-07-10): Capital.com stamps the
    entry-fill activity up to 60+ s after the deal, which used to trip the
    ``created_ts_ms + 60`` fallback and route the bot's OWN entry fill as
    a manual close — a sign-flip in position accounting. The activity's
    trade direction (same as the row's) must win over the time heuristic."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0, filled_qty=1.0,
        state='confirmed', pine_entry_id='L1',
        exchange_order_id='deal-L', extras={'kind': 'position'},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    # Activity stamped 61+ s after row creation, direction == row side.
    from datetime import datetime, timedelta, UTC as _UTC
    row = ctx.get_order('coid-entry')
    late_iso = (
        datetime.fromtimestamp(row.created_ts_ms / 1000.0, _UTC)
        + timedelta(seconds=61.4)
    ).strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3]
    open_activity = {
        'dateUTC': late_iso, 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER',
        'epic': 'EURUSD', 'details': {'direction': 'BUY', 'size': 1.0},
        'size': 1.0, 'level': 1.17500,
    }
    events = asyncio.run(_drain_agen(broker._process_activity([open_activity])))
    assert len(events) == 1
    assert events[0].leg_type == LegType.ENTRY, (
        f"late-stamped same-direction open activity must stay ENTRY, got "
        f"{events[0].leg_type!r}"
    )
    store.close()


def __test_opposite_direction_close_without_stamp_routes_as_close__(tmp_path):
    """The trade-direction discriminator classifies an opposite-direction
    USER activity as a close even when ``entry_filled_at`` was never
    stamped (entry activity rolled out of the 60 s window before a
    restart) — deterministic where the old path relied on the fragile
    time fallback."""
    broker, store, ctx = _make_broker(tmp_path)
    quarantined = _capture_quarantine(broker)
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0, filled_qty=1.0,
        state='confirmed', pine_entry_id='L1',
        exchange_order_id='deal-L', extras={'kind': 'position'},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    close_activity = {
        'dateUTC': '2026-07-10T12:00:00.000', 'dealId': 'deal-L',
        'type': 'POSITION', 'status': 'ACCEPTED', 'source': 'USER',
        'epic': 'EURUSD', 'details': {'direction': 'SELL', 'size': 1.0},
        'size': 1.0, 'level': 1.17820,
    }
    events = asyncio.run(_drain_agen(broker._process_activity([close_activity])))
    assert len(events) == 1
    assert events[0].leg_type == LegType.CLOSE
    assert events[0].order.side == 'sell'
    # No own close explains the USER close: it is booked, then reported.
    assert len(quarantined) == 1
    store.close()


# === Position-row disappearance probe & promotion-window exit wait ===

from pynecore.core.broker.disappearance import MissingResolution  # noqa: E402
from pynecore.core.broker.exceptions import OrderSkippedByPlugin  # noqa: E402


def _exit_envelope_for(from_entry='Long'):
    return DispatchEnvelope(
        intent=ExitIntent(
            pine_id='TP_SL', from_entry=from_entry, symbol='EURUSD',
            side='sell', qty=1.0, tp_price=1.2, sl_price=1.05,
        ),
        run_tag='test', bar_ts_ms=1700000000000,
    )


def __test_execute_exit_waits_for_working_to_position_promotion__(tmp_path):
    """A confirmed working row for the entry means the promotion is in flight.

    A STOP/LIMIT working order that just executed leaves a window where the
    fill is booked but the activity poll has not yet rewritten the row to
    the position deal. With no position-kind row findable, the exit path
    used to fall through to the bracket-attach-reject shape and issue a
    defensive market close against a healthy just-filled position (the
    hole was masked live only by stale rejected residue rows shadowing the
    lookup — cycle 81). The exit must wait for the promotion instead.
    """
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-wo', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='wo-1', extras={'kind': 'working'})
    with pytest.raises(OrderSkippedByPlugin, match='mid promotion'):
        asyncio.run(broker.execute_exit(_exit_envelope_for()))
    store.close()


def __test_missing_position_row_probe_still_present_keeps_the_row__(tmp_path):
    """A live ``GET /positions/{dealId}`` answer overrides the stale snapshot.

    The bulk ``/positions`` snapshot omitted a freshly promoted position
    for well past the grace window (cycle 81): the absence-only verdict
    retired the just-promoted row and the engine external-cleared a live
    venue position out of the book. A position row's grace-expiry verdict
    must probe the deal directly and keep the row when the deal exists.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/pos-1', 'get'): {'position': {'dealId': 'pos-1'}},
    })
    ctx.upsert_order('coid-p', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='pos-1', extras={'kind': 'position'})
    row = ctx.get_order('coid-p')
    assert row is not None
    verdict = asyncio.run(broker._confirm_missing_cancelled(row))
    assert verdict.resolution is MissingResolution.STILL_PRESENT
    store.close()


def __test_missing_position_row_probe_not_found_confirms_the_cancel__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/pos-1', 'get'): OrderNotFoundError(
            "API error occured: error.not-found.dealId", ref_type='deal_id',
        ),
    })
    ctx.upsert_order('coid-p', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='pos-1', extras={'kind': 'position'})
    row = ctx.get_order('coid-p')
    assert row is not None
    verdict = asyncio.run(broker._confirm_missing_cancelled(row))
    assert verdict.resolution is MissingResolution.CANCELLED
    store.close()


def __test_missing_position_row_probe_transport_fault_defers__(tmp_path):
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/pos-1', 'get'): httpx.ConnectError('boom'),
    })
    ctx.upsert_order('coid-p', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='pos-1', extras={'kind': 'position'})
    row = ctx.get_order('coid-p')
    assert row is not None
    verdict = asyncio.run(broker._confirm_missing_cancelled(row))
    assert verdict.resolution is MissingResolution.INCONCLUSIVE
    store.close()


def __test_missing_working_row_verdict_stays_probe_free__(tmp_path):
    """Working-order rows keep the snapshot-authoritative verdict."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-w', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='wo-1', extras={'kind': 'working'})
    row = ctx.get_order('coid-w')
    assert row is not None
    verdict = asyncio.run(broker._confirm_missing_cancelled(row))
    assert verdict.resolution is MissingResolution.CANCELLED
    assert not any(c[0].startswith('positions/') for c in broker._calls)
    store.close()


def __test_startup_pass_retires_rejected_residue_without_exchange_id__(tmp_path):
    """A rejected row with no exchange id exists on no venue — retire it.

    Such residue lingered live across runs for days and its state shadowed
    the exit path's close-in-flight probe (cycle 81's skip storm printed a
    five-day-old rejected row's state).
    """
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-rej', symbol='EURUSD', side='buy', qty=1.0,
                     state='rejected', pine_entry_id='Long',
                     extras={'kind': 'position'})
    ctx.upsert_order('coid-live', symbol='EURUSD', side='buy', qty=1.0,
                     state='disposition_unknown', pine_entry_id='Short',
                     extras={'kind': 'position'})
    broker._retire_startup_orphans({}, {})
    live = {r.client_order_id for r in ctx.iter_live_orders()}
    assert 'coid-rej' not in live
    # A no-id row in any OTHER state is an in-flight dispatch — untouched.
    assert 'coid-live' in live
    store.close()


# === Re-keyed market entry: workingOrderId back-link migration ===

def __test_missing_position_probe_follows_the_workingorder_backlink__(tmp_path):
    """A not-found dealId with a live back-linked position is a re-key.

    The venue can run even a MARKET entry through its working-order
    machinery: the confirm's dealId executes as a working order and the
    position opens under a FRESH dealId whose payload back-links the old
    one in ``workingOrderId`` (cycle 84). The grace-expiry verdict must
    migrate the row onto the live deal instead of conceding the cancel.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/old-1', 'get'): OrderNotFoundError(
            "API error occured: error.not-found.dealId", ref_type='deal_id',
        ),
        ('positions', 'get'): {'positions': [
            {'position': {'dealId': 'new-1', 'workingOrderId': 'old-1',
                          'size': 1.0, 'direction': 'BUY', 'level': 77573.65},
             'market': {'epic': 'BTCUSD'}},
        ]},
    })
    ctx.upsert_order('coid-m', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L',
                     exchange_order_id='old-1', filled_qty=1.0,
                     extras={'kind': 'position', 'entry_filled_at': 123.0})
    ctx.add_ref('coid-m', 'deal_id', 'old-1')
    row = ctx.get_order('coid-m')
    assert row is not None
    verdict = asyncio.run(broker._confirm_missing_cancelled(row))
    assert verdict.resolution is MissingResolution.STILL_PRESENT
    migrated = ctx.get_order('coid-m')
    assert migrated is not None and migrated.exchange_order_id == 'new-1'
    assert (migrated.extras or {}).get('missing_pending_since') is None
    store.close()


def __test_missing_position_probe_no_backlink_retires_unattributed__(tmp_path):
    """A filled row whose deal is gone AND unlinked, with no close activity,
    is retired with an ERROR and an audit event — never reported as a cancel
    or an intervention: nothing shows who closed it."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'positions/old-1', 'get'): OrderNotFoundError(
            "API error occured: error.not-found.dealId", ref_type='deal_id',
        ),
        ('positions', 'get'): {'positions': []},
    })
    ctx.upsert_order('coid-m', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L',
                     exchange_order_id='old-1', filled_qty=1.0,
                     extras={'kind': 'position'})
    row = ctx.get_order('coid-m')
    assert row is not None
    quarantined = _capture_quarantine(broker)
    verdict = asyncio.run(broker._confirm_missing_cancelled(row))
    assert verdict.resolution is MissingResolution.CLOSED
    assert quarantined == []
    kinds = [r['kind'] for r in ctx._store._conn.execute(
        "SELECT kind FROM events WHERE run_instance_id = ?",
        (ctx.run_instance_id,),
    )]
    assert 'position_vanished_unattributed' in kinds
    store.close()


def __test_snapshot_pass_migrates_a_rekeyed_market_entry_row__(tmp_path):
    """The per-poll snapshot pass migrates a filled position-kind row whose
    dealId vanished but back-links from a live position — well before the
    missing grace can expire."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-m', symbol='BTCUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L',
                     exchange_order_id='old-1', filled_qty=1.0,
                     extras={'kind': 'position', 'entry_filled_at': 123.0})
    ctx.add_ref('coid-m', 'deal_id', 'old-1')
    snapshot = {
        'new-1': {'position': {'dealId': 'new-1', 'workingOrderId': 'old-1',
                               'size': 1.0, 'direction': 'BUY',
                               'level': 77573.65},
                  'market': {'epic': 'BTCUSD'}},
    }
    asyncio.run(_drain_agen(broker._reconcile_snapshot(snapshot, {})))
    migrated = ctx.get_order('coid-m')
    assert migrated is not None and migrated.exchange_order_id == 'new-1'
    store.close()


class _GatewayResponse:
    """An httpx-shaped response whose body is not JSON (a proxy error page)."""

    headers: dict = {}

    def __init__(self, status_code: int, text: str):
        self.status_code = status_code
        self.text = text
        self.is_error = status_code >= 400

    def json(self):
        raise json.JSONDecodeError("Expecting value", self.text, 0)


_NGINX_504 = (
    "<html>\r\n<head><title>504 Gateway Time-out</title></head>\r\n<body>\r\n"
    "<center><h1>504 Gateway Time-out</h1></center>\r\n<hr><center>nginx</center>"
    "\r\n</body>\r\n</html>\r\n"
)


def __test_gateway_error_page_is_a_retryable_transport_error__(monkeypatch):
    """A 5xx / non-JSON body is a transport fault, never an API verdict.

    Measured live (capitalcom cycle 111): the venue's nginx answered GET
    /positions with a 504 HTML page; raised as a plain ``CapitalComError`` it
    bypassed the sync engine's connection-error handling and crashed the run,
    and the same page on the next start's OHLCV download aborted the cycle
    instead of waiting for the venue.
    """
    from pynecore.core.plugin import is_retryable_provider_error
    from pynecore_capitalcom.exceptions import CapitalComTransportError

    broker = CapitalCom(config=_make_config())
    monkeypatch.setattr(_HTTP_CLIENT, 'get', lambda _url, **_kw: _GatewayResponse(504, _NGINX_504))
    with pytest.raises(CapitalComTransportError, match="HTTP 504"):
        broker('positions', method='get')
    try:
        broker('positions', method='get')
    except CapitalComTransportError as exc:
        assert is_retryable_provider_error(exc)
        assert "\r\n" not in str(exc)

    # A 200 with a non-JSON body (interstitial) is the same fault.
    monkeypatch.setattr(_HTTP_CLIENT, 'get', lambda _url, **_kw: _GatewayResponse(200, "<html>x</html>"))
    with pytest.raises(CapitalComTransportError, match="non-JSON"):
        broker('positions', method='get')


def __test_gateway_error_page_reaches_the_engine_as_a_connection_error__(monkeypatch):
    """On the async broker path the transport error maps to ``ExchangeConnectionError``."""
    from pynecore.core.broker.exceptions import ExchangeConnectionError
    from pynecore_capitalcom.exceptions import CapitalComTransportError

    broker = CapitalCom(config=_make_config())
    assert isinstance(
        broker._map_exception(CapitalComTransportError("gateway")),
        ExchangeConnectionError,
    )
    monkeypatch.setattr(_HTTP_CLIENT, 'get', lambda _url, **_kw: _GatewayResponse(504, _NGINX_504))
    with pytest.raises(ExchangeConnectionError, match="HTTP 504"):
        asyncio.run(broker._call('positions', method='get'))


def __test_gateway_5xx_with_a_json_body_is_still_a_transport_error__(monkeypatch):
    """A 5xx is a transport fault even when the gateway happens to emit JSON."""
    from pynecore_capitalcom.exceptions import CapitalComApiError, CapitalComTransportError

    class _JsonGateway(_GatewayResponse):
        def json(self):
            return {'errorCode': 'error.gateway.unavailable'}

    broker = CapitalCom(config=_make_config())
    monkeypatch.setattr(_HTTP_CLIENT, 'get', lambda _url, **_kw: _JsonGateway(503, '{}'))
    with pytest.raises(CapitalComTransportError, match="HTTP 503") as info:
        broker('positions', method='get')
    assert not isinstance(info.value, CapitalComApiError)


class _WindowedActivityBroker(_FakeBroker):
    """Fake venue whose activity feed honours ``lastPeriod`` like the real one."""

    def __init__(self, *, activities, config=None):
        super().__init__(config=config, responses={
            ('positions', 'get'): {'positions': []},
            ('workingorders', 'get'): {'workingOrders': []},
        })
        self._activities = activities

    async def _call(self, endpoint, *, data=None, method='post'):
        if endpoint != 'history/activity':
            return await super()._call(endpoint, data=data, method=method)
        self._calls.append((endpoint, method, data))
        oldest = time.time() - float((data or {})['lastPeriod'])
        return {'activities': [
            a for a in self._activities
            if datetime.strptime(a['dateUTC'], '%Y-%m-%dT%H:%M:%S.%f')
            .replace(tzinfo=timezone.utc).timestamp() >= oldest
        ]}


def __test_activity_poll_after_an_outage_reaches_back_to_the_last_read__(tmp_path):
    """A fill logged while the poll could not read still reaches the engine.

    Measured live (cycle 276, 2026-10-13): a 76s REST outage outlasted the
    poll's fixed 60s activity window, the market entry's fill activity fell
    out of it, and the engine never booked the fill — the next opposite
    entry then netted against the unbooked position.
    """
    now = time.time()
    fill_at = datetime.fromtimestamp(now - 80.0, timezone.utc)
    broker = _WindowedActivityBroker(
        config=_make_config(),
        activities=[{
            'dateUTC': fill_at.strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3],
            'dealId': 'deal-S', 'type': 'POSITION', 'status': 'EXECUTED',
            'source': 'USER', 'size': 1.0, 'level': 1.10,
        }],
    )
    store, ctx = _open_store_ctx(tmp_path, broker)
    try:
        ctx.upsert_order('coid-S', symbol='EURUSD', side='sell', qty=1.0,
                         state='confirmed', pine_entry_id='S',
                         extras={'kind': 'position', 'order_type': 'market'})
        ctx.add_ref('coid-S', 'deal_id', 'deal-S')
        ctx.set_exchange_id('coid-S', 'deal-S')
        broker._activity_polled_at = now - 85.0

        events = asyncio.run(_drain_agen(broker._poll_once()))

        fills = [ev for ev in events if ev.event_type == 'filled']
        assert len(fills) == 1
        assert fills[0].pine_id == 'S'
        assert fills[0].leg_type is LegType.ENTRY
        # Back to the steady-state window once the gap is covered.
        assert asyncio.run(_drain_agen(broker._poll_once())) == []
        assert broker._calls[-1][2]['lastPeriod'] <= 62
    finally:
        ctx.close()
        store.close()


def __test_activity_poll_whose_batch_failed_keeps_reaching_back__(tmp_path):
    """A read whose batch could not be processed does not shorten the next
    read's window: the fill it returned comes back and is booked once."""
    now = time.time()
    fill_at = datetime.fromtimestamp(now - 80.0, timezone.utc)
    broker = _WindowedActivityBroker(
        config=_make_config(),
        activities=[{
            'dateUTC': fill_at.strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3],
            'dealId': 'deal-S', 'type': 'POSITION', 'status': 'EXECUTED',
            'source': 'USER', 'size': 1.0, 'level': 1.10,
        }],
    )
    store, ctx = _open_store_ctx(tmp_path, broker)
    try:
        ctx.upsert_order('coid-S', symbol='EURUSD', side='sell', qty=1.0,
                         state='confirmed', pine_entry_id='S',
                         extras={'kind': 'position', 'order_type': 'market'})
        ctx.add_ref('coid-S', 'deal_id', 'deal-S')
        ctx.set_exchange_id('coid-S', 'deal-S')
        broker._activity_polled_at = now - 85.0
        convert = broker._activity_to_event

        def failing_convert(*args, **kwargs):
            raise sqlite3.OperationalError("disk I/O error")

        broker._activity_to_event = failing_convert
        with pytest.raises(sqlite3.OperationalError):
            asyncio.run(_drain_agen(broker._poll_once()))
        broker._activity_to_event = convert

        events = asyncio.run(_drain_agen(broker._poll_once()))

        assert broker._calls[-1][2]['lastPeriod'] >= 80
        fills = [ev for ev in events if ev.event_type == 'filled']
        assert [(ev.pine_id, ev.leg_type) for ev in fills] == [('S', LegType.ENTRY)]
        assert asyncio.run(_drain_agen(broker._poll_once())) == []
    finally:
        ctx.close()
        store.close()


# noinspection PyProtectedMember
def __test_call_refuses_order_writes_while_venue_writes_blocked__(monkeypatch):
    """The transport chokepoint refuses every order mutation under the latch.

    POST / PUT / DELETE raise :class:`VenueWritesQuarantinedError` before
    anything reaches ``httpx``, while reads and the login bootstrap keep
    going out: ingestion and session upkeep continue during the quarantine.
    """
    broker = _FakeBroker(config=_make_config())
    broker.security_token = 'sec-tok'
    broker.cst_token = 'cst-tok'
    broker._session_token_expiry_ts = 0.0  # skip proactive refresh
    broker.venue_writes_blocked = lambda: True
    sent: list[tuple[str, str]] = []

    def recorder(method):
        def send(url, **_kwargs):
            sent.append((method, url.rsplit('/api/v1/', 1)[-1]))
            return _MockHttpResponse(200, {'ok': True}, {})
        return send

    for method in ('get', 'post', 'put', 'delete'):
        monkeypatch.setattr(_HTTP_CLIENT, method, recorder(method))

    refused = [
        ('positions', 'post', {'epic': 'EURUSD'}),
        ('workingorders', 'POST', {'epic': 'EURUSD'}),
        ('positions/deal-1', 'put', {'stopLevel': 1.0}),
        ('workingorders/deal-2', 'delete', None),
        ('positions/deal-3', 'delete', None),
    ]
    for endpoint, method, data in refused:
        with pytest.raises(VenueWritesQuarantinedError):
            broker(endpoint, data=data, method=method)
    with pytest.raises(VenueWritesQuarantinedError):
        broker('positions', data={'epic': 'EURUSD'})  # default method is POST
    assert sent == []

    assert broker('positions', method='get') == {'ok': True}
    assert broker('session', data={'identifier': 'x'}) == {'ok': True}
    assert sent == [('get', 'positions'), ('post', 'session')]

    broker.venue_writes_blocked = lambda: False
    broker('positions/deal-1', data={'stopLevel': 1.0}, method='put')
    assert sent[-1] == ('put', 'positions/deal-1')


# noinspection PyProtectedMember
def __test_trailing_monitor_stays_pending_while_venue_writes_blocked__(
        tmp_path, monkeypatch,
):
    """The activation PUT refused by the quarantine keeps the row ``pending``.

    Runs the real ``_call`` -> account-lock -> ``__call__`` path: the
    refusal must not escape the poll, must not advance the trailing state
    machine, and nothing may reach the wire. Once the latch clears, the
    next poll sends the PUT.
    """
    monkeypatch.setenv('HOME', str(tmp_path))
    broker = CapitalCom(config=_make_config())
    broker._account_id = 'capitalcom-demo-test-account'
    broker.security_token = 'sec-tok'
    broker.cst_token = 'cst-tok'
    broker._session_token_expiry_ts = 0.0  # skip proactive refresh
    broker.venue_writes_blocked = lambda: True
    store, ctx = _open_store_ctx(tmp_path, broker)
    puts: list[str] = []

    def fake_put(url, **_kwargs):
        puts.append(url)
        return _MockHttpResponse(200, {'dealReference': 'putref'}, {})

    def fake_get(url, **_kwargs):
        assert url.endswith('/confirms/putref')
        return _MockHttpResponse(200, {'dealStatus': 'ACCEPTED'}, {})

    monkeypatch.setattr(_HTTP_CLIENT, 'put', fake_put)
    monkeypatch.setattr(_HTTP_CLIENT, 'get', fake_get)
    try:
        ctx.upsert_order('sl-coid', symbol='EURUSD', side='sell', qty=1.0,
                         state='confirmed', pine_entry_id='Long',
                         from_entry='Long', trailing_distance=0.005,
                         extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                                 'trail_state': 'pending',
                                 'trail_activation_price': 1.15})
        positions = {'deal-L': {
            'market': {'epic': 'EURUSD', 'bid': 1.1502, 'offer': 1.1504},
            'position': {'trailingStop': False},
        }}

        asyncio.run(broker._trailing_activation_monitor(positions))
        asyncio.run(broker._trailing_activation_monitor(positions))
        row = ctx.get_order('sl-coid')
        assert row is not None
        assert (row.extras or {}).get('trail_state') == 'pending'
        assert puts == []

        broker.venue_writes_blocked = lambda: False
        asyncio.run(broker._trailing_activation_monitor(positions))
        row = ctx.get_order('sl-coid')
        assert row is not None
        assert (row.extras or {}).get('trail_state') == 'activating'
        assert len(puts) == 1 and puts[0].endswith('/positions/deal-L')
    finally:
        ctx.close()
        store.close()


# noinspection PyProtectedMember
def __test_call_refuses_write_when_quarantine_latches_during_refresh__(monkeypatch):
    """A quarantine latched while the request waits on a re-login still wins.

    The proactive session refresh is blocking I/O; ingestion can latch the
    external-intervention quarantine meanwhile. The write must be refused
    at the send, not only at the entry of ``__call__``.
    """
    broker = _FakeBroker(config=_make_config())
    broker.security_token = 'sec-tok'
    broker.cst_token = 'cst-tok'
    blocked = [False]
    broker.venue_writes_blocked = lambda: blocked[0]

    def refresh():
        blocked[0] = True

    broker._refresh_session_if_stale = refresh
    sent: list[str] = []

    def put(url, **_kwargs):
        sent.append(url)
        return _MockHttpResponse(200, {'dealReference': 'ref'}, {})

    monkeypatch.setattr(_HTTP_CLIENT, 'put', put)
    with pytest.raises(VenueWritesQuarantinedError):
        broker('positions/deal-1', data={'stopLevel': 1.0}, method='put')
    assert sent == []


def __test_trailing_monitor_activation_keeps_live_take_profit__(tmp_path):
    """The full-replacement activation PUT carries the bot's own take-profit."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'putref'},
        ('confirms/putref', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order('tp-coid', symbol='EURUSD', side='sell', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     from_entry='Long', tp_level=1.17,
                     extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L'})
    ctx.upsert_order('sl-coid', symbol='EURUSD', side='sell', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     from_entry='Long', trailing_distance=0.005,
                     extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                             'trail_state': 'pending',
                             'trail_activation_price': 1.15})
    positions = {'deal-L': {
        'market': {'epic': 'EURUSD', 'bid': 1.1502, 'offer': 1.1504},
        'position': {'trailingStop': False, 'profitLevel': 1.17},
    }}

    asyncio.run(broker._trailing_activation_monitor(positions))
    puts = [c for c in broker._calls if c[:2] == ('positions/deal-L', 'put')]
    assert len(puts) == 1
    assert puts[0][2] == {
        'trailingStop': True, 'stopDistance': pytest.approx(0.005),
        'profitLevel': pytest.approx(1.17),
    }
    row = ctx.get_order('sl-coid')
    assert row is not None
    assert (row.extras or {}).get('trail_state') == 'activating'
    store.close()


def __test_trailing_monitor_rejected_activation_stays_pending__(tmp_path):
    """A ``REJECTED`` confirm keeps the row ``pending`` so the next tick retries."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): [{'dealReference': 'ref-1'},
                                      {'dealReference': 'ref-2'}],
        ('confirms/ref-1', 'get'): {'dealStatus': 'REJECTED',
                                    'rejectReason': 'RISK_CHECK'},
        ('confirms/ref-2', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order('sl-coid', symbol='EURUSD', side='sell', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     from_entry='Long', trailing_distance=0.005,
                     extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                             'trail_state': 'pending',
                             'trail_activation_price': 1.15})
    positions = {'deal-L': {
        'market': {'epic': 'EURUSD', 'bid': 1.1502, 'offer': 1.1504},
        'position': {'trailingStop': False},
    }}

    asyncio.run(broker._trailing_activation_monitor(positions))
    row = ctx.get_order('sl-coid')
    assert row is not None
    assert (row.extras or {}).get('trail_state') == 'pending'

    asyncio.run(broker._trailing_activation_monitor(positions))
    row = ctx.get_order('sl-coid')
    assert row is not None
    assert (row.extras or {}).get('trail_state') == 'activating'
    puts = [c for c in broker._calls if c[:2] == ('positions/deal-L', 'put')]
    assert len(puts) == 2
    store.close()


# --- Whole-row exit over a same-id pyramid: one bracket per deal ---
#
# Capital.com opens every market entry as its own deal, so a Pine entry id
# the script pyramids under holds several deals. A whole-row
# ``strategy.exit(from_entry=...)`` covers every open trade of the id: the
# same levels go onto each deal (measured live: capitalcom cycle 356, the
# second ``L1`` fill made the exit grow to 0.01 and the run died on a
# "full-row only" capability error).

_PYRAMID_ATTACH = {
    ('positions/deal-1', 'put'): {'dealReference': 'attach'},
    ('positions/deal-2', 'put'): {'dealReference': 'attach'},
    ('confirms/attach', 'get'): {'dealStatus': 'ACCEPTED'},
}


def _seed_pyramid_deal(ctx, coid: str, deal_id: str, qty: float = 1.0) -> None:
    """A confirmed position row opened under Pine entry id ``Long``."""
    ctx.upsert_order(coid, symbol='EURUSD', side='buy', qty=qty,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id=deal_id,
                     extras={'kind': 'position', 'entry_filled_at': 1.0})
    ctx.add_ref(coid, 'deal_id', deal_id)


def _pyramid_exit_env(qty: float, *, tp: float | None = 1.2, sl: float | None = 1.05,
                      bar_ts_ms: int = 1700000000000) -> DispatchEnvelope:
    return DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Long-X', from_entry='Long', symbol='EURUSD',
            side='sell', qty=qty, tp_price=tp, sl_price=sl,
        ),
        run_tag='test', bar_ts_ms=bar_ts_ms,
    )


def _bracket_puts(broker) -> list[tuple[str, dict]]:
    return [(c[0], c[2]) for c in broker._calls
            if c[0].startswith('positions/') and c[1] == 'put']


def _live_legs(ctx) -> dict[tuple[str, str], str]:
    """``(parent_deal_id, leg_kind) -> client_order_id`` of every live leg row."""
    legs: dict[tuple[str, str], str] = {}
    for row in ctx.iter_live_orders():
        extras = row.extras or {}
        if extras.get('leg_kind') in ('tp', 'sl'):
            key = (str(extras.get('parent_deal_id')), str(extras.get('leg_kind')))
            assert key not in legs, f"two live {key} legs on one deal"
            legs[key] = row.client_order_id
    return legs


def _incident_state(tmp_path):
    """L1 filled as deal-1 with its bracket, then a same-id add filled as deal-2."""
    broker, store, ctx = _make_broker(tmp_path, responses=dict(_PYRAMID_ATTACH))
    _seed_pyramid_deal(ctx, 'coid-1', 'deal-1')
    old_env = _pyramid_exit_env(1.0)
    asyncio.run(broker.execute_exit(old_env))
    _seed_pyramid_deal(ctx, 'coid-2', 'deal-2')
    broker._calls.clear()
    return broker, store, ctx, old_env


def __test_execute_exit_protects_every_deal_of_a_pyramided_entry__(tmp_path):
    """A whole-row exit over two deals of one entry id brackets both."""
    broker, store, ctx = _make_broker(tmp_path, responses=dict(_PYRAMID_ATTACH))
    _seed_pyramid_deal(ctx, 'coid-1', 'deal-1')
    _seed_pyramid_deal(ctx, 'coid-2', 'deal-2')

    legs = asyncio.run(broker.execute_exit(_pyramid_exit_env(2.0)))

    assert [leg.id for leg in legs] == [
        'deal-1:tp', 'deal-1:sl', 'deal-2:tp', 'deal-2:sl']
    assert _bracket_puts(broker) == [
        ('positions/deal-1', {'profitLevel': 1.2, 'stopLevel': 1.05}),
        ('positions/deal-2', {'profitLevel': 1.2, 'stopLevel': 1.05}),
    ]
    live = _live_legs(ctx)
    assert set(live) == {('deal-1', 'tp'), ('deal-1', 'sl'),
                         ('deal-2', 'tp'), ('deal-2', 'sl')}
    assert len(set(live.values())) == 4
    for (deal_id, _), coid in live.items():
        row = ctx.get_order(coid)
        assert row is not None and row.state == 'confirmed'
        assert row.extras['parent_coid'] == {'deal-1': 'coid-1', 'deal-2': 'coid-2'}[deal_id]
    store.close()


def __test_modify_exit_over_a_same_id_pyramid_add_brackets_both_deals__(tmp_path):
    """The cycle-356 shape: the exit grows from one deal to two.

    The modify re-attaches the exit to both deals without clearing the first
    deal's protection, and the first deal's legs keep their rows.
    """
    broker, store, ctx, old_env = _incident_state(tmp_path)
    before = _live_legs(ctx)

    new_env = _pyramid_exit_env(2.0, tp=1.21, sl=1.06, bar_ts_ms=1700000060000)
    legs = asyncio.run(broker.modify_exit(old_env, new_env))

    assert [leg.id for leg in legs] == [
        'deal-1:tp', 'deal-1:sl', 'deal-2:tp', 'deal-2:sl']
    assert _bracket_puts(broker) == [
        ('positions/deal-1', {'profitLevel': 1.21, 'stopLevel': 1.06}),
        ('positions/deal-2', {'profitLevel': 1.21, 'stopLevel': 1.06}),
    ]
    live = _live_legs(ctx)
    assert live[('deal-1', 'tp')] == before[('deal-1', 'tp')]
    assert live[('deal-1', 'sl')] == before[('deal-1', 'sl')]
    assert {('deal-2', 'tp'), ('deal-2', 'sl')} <= set(live)
    tp_row = ctx.get_order(live[('deal-1', 'tp')])
    assert tp_row is not None and tp_row.tp_level == 1.21
    store.close()


def __test_tp_fill_on_one_deal_keeps_the_sibling_deal_protected__(tmp_path):
    """One deal's take-profit closes only that deal; its sibling stays protected.

    The fill flags only the closed deal's rows, and the exit shrinking to the
    surviving deal rewrites that deal's legs in place without clearing them.
    """
    broker, store, ctx, old_env = _incident_state(tmp_path)
    grown = _pyramid_exit_env(2.0, bar_ts_ms=1700000060000)
    asyncio.run(broker.modify_exit(old_env, grown))
    deal2_legs = {k: v for k, v in _live_legs(ctx).items() if k[0] == 'deal-2'}
    broker._calls.clear()

    activity = {
        'dateUTC': '2026-04-21T10:00:00.000', 'dealId': 'deal-1',
        'type': 'POSITION', 'status': 'EXECUTED', 'source': 'TP',
        'epic': 'EURUSD', 'direction': 'BUY', 'size': 1.0, 'level': 1.2,
    }

    async def drain():
        return [ev async for ev in broker._process_activity([activity])]

    events = asyncio.run(drain())
    assert [(ev.leg_type, ev.pine_id, ev.order.id) for ev in events] == [
        (LegType.TAKE_PROFIT, 'Long', 'deal-1')]
    assert _bracket_puts(broker) == []
    for coid in deal2_legs.values():
        row = ctx.get_order(coid)
        assert row is not None and row.closed_ts_ms is None
        assert (row.extras or {}).get('natural_close_at') is None
    assert [r.exchange_order_id for r in
            broker._find_active_entry_rows('Long')] == ['deal-2']

    shrunk = _pyramid_exit_env(1.0, bar_ts_ms=1700000120000)
    legs = asyncio.run(broker.modify_exit(grown, shrunk))
    assert [leg.id for leg in legs] == ['deal-2:tp', 'deal-2:sl']
    assert _bracket_puts(broker) == [
        ('positions/deal-2', {'profitLevel': 1.2, 'stopLevel': 1.05})]
    live = _live_legs(ctx)
    assert {k: v for k, v in live.items() if k[0] == 'deal-2'} == deal2_legs
    store.close()


def __test_level_amend_of_a_pyramided_exit_reaches_every_deal__(tmp_path):
    """A level-only amend of an exit spanning two deals moves both deals."""
    broker, store, ctx = _make_broker(tmp_path, responses=dict(_PYRAMID_ATTACH))
    _seed_pyramid_deal(ctx, 'coid-1', 'deal-1')
    _seed_pyramid_deal(ctx, 'coid-2', 'deal-2')
    env = _pyramid_exit_env(2.0)
    asyncio.run(broker.execute_exit(env))
    before = _live_legs(ctx)
    broker._calls.clear()

    moved = _pyramid_exit_env(2.0, tp=1.22, sl=1.07, bar_ts_ms=1700000060000)
    asyncio.run(broker.modify_exit(env, moved))

    assert _bracket_puts(broker) == [
        ('positions/deal-1', {'profitLevel': 1.22, 'stopLevel': 1.07}),
        ('positions/deal-2', {'profitLevel': 1.22, 'stopLevel': 1.07}),
    ]
    assert _live_legs(ctx) == before
    store.close()


def __test_pyramided_exit_dropping_its_take_profit_retires_the_tp_legs__(tmp_path):
    """A re-attach without a TP clears it on every deal and closes the TP rows."""
    broker, store, ctx = _make_broker(tmp_path, responses=dict(_PYRAMID_ATTACH))
    _seed_pyramid_deal(ctx, 'coid-1', 'deal-1')
    _seed_pyramid_deal(ctx, 'coid-2', 'deal-2')
    env = _pyramid_exit_env(2.0)
    asyncio.run(broker.execute_exit(env))
    tp_coids = [v for k, v in _live_legs(ctx).items() if k[1] == 'tp']
    broker._calls.clear()

    stop_only = _pyramid_exit_env(2.0, tp=None, bar_ts_ms=1700000060000)
    asyncio.run(broker.modify_exit(env, stop_only))

    assert _bracket_puts(broker) == [
        ('positions/deal-1', {'stopLevel': 1.05}),
        ('positions/deal-2', {'stopLevel': 1.05}),
    ]
    assert set(_live_legs(ctx)) == {('deal-1', 'sl'), ('deal-2', 'sl')}
    for coid in tp_coids:
        row = ctx.get_order(coid)
        assert row is not None and row.closed_ts_ms is not None
    store.close()


def __test_cancel_of_a_pyramided_exit_clears_every_deal__(tmp_path):
    """``strategy.cancel`` of the exit clears the bracket of every deal."""
    broker, store, ctx, old_env = _incident_state(tmp_path)
    asyncio.run(broker.modify_exit(
        old_env, _pyramid_exit_env(2.0, bar_ts_ms=1700000060000)))
    broker._calls.clear()

    cancel = DispatchEnvelope(
        intent=CancelIntent(pine_id='Long-X', symbol='EURUSD', from_entry='Long'),
        run_tag='test', bar_ts_ms=1700000120000,
    )
    assert asyncio.run(broker.execute_cancel(cancel)) is True

    puts = _bracket_puts(broker)
    assert {path for path, _ in puts} == {'positions/deal-1', 'positions/deal-2'}
    final_by_deal = {path: body for path, body in puts}
    assert final_by_deal == {
        'positions/deal-1': {'stopLevel': None},
        'positions/deal-2': {'stopLevel': None},
    }
    assert _live_legs(ctx) == {}
    store.close()


def __test_pyramided_exit_waits_for_a_promoting_entry_order__(tmp_path):
    """The venue holds less than the exit while a same-id entry order promotes.

    Protecting only the visible deal would leave the promoted one bare: no
    later exit change follows to cover it. The exit waits, nothing is written.
    """
    broker, store, ctx = _make_broker(tmp_path, responses={
        **_PYRAMID_ATTACH,
        ('positions', 'get'): _venue_positions(
            {'dealId': 'deal-1', 'size': 1.0, 'direction': 'BUY'},
        ),
    })
    _seed_pyramid_deal(ctx, 'coid-1', 'deal-1')
    ctx.upsert_order('coid-wo', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='wo-2', extras={'kind': 'working'})

    with pytest.raises(OrderSkippedByPlugin) as exc:
        asyncio.run(broker.execute_exit(_pyramid_exit_env(2.0)))
    assert exc.value.reason == 'close_in_flight'
    assert _bracket_puts(broker) == []
    assert _live_legs(ctx) == {}
    store.close()


def __test_pyramided_exit_covers_the_oldest_deals_while_the_book_lags__(tmp_path):
    """The venue holds a deal the Pine book has not booked: the oldest are covered."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        **_PYRAMID_ATTACH,
        ('positions', 'get'): _venue_positions(
            {'dealId': 'deal-1', 'size': 1.0, 'direction': 'BUY'},
            {'dealId': 'deal-2', 'size': 1.0, 'direction': 'BUY'},
        ),
    })
    _seed_pyramid_deal(ctx, 'coid-1', 'deal-1')
    _seed_pyramid_deal(ctx, 'coid-2', 'deal-2')

    legs = asyncio.run(broker.execute_exit(_pyramid_exit_env(1.0)))

    assert [leg.id for leg in legs] == ['deal-1:tp', 'deal-1:sl']
    assert [path for path, _ in _bracket_puts(broker)] == ['positions/deal-1']
    store.close()


def __test_startup_keeps_the_exit_envelope_while_a_sibling_deal_is_protected__(tmp_path):
    """A deal closed during downtime does not end the exit protecting its sibling."""
    broker, store, ctx = _make_broker(tmp_path)
    _seed_pyramid_deal(ctx, 'coid-1', 'deal-gone')
    _seed_pyramid_deal(ctx, 'coid-2', 'deal-live')
    for coid, deal_id, parent in (('tp-1', 'deal-gone', 'coid-1'),
                                  ('tp-2', 'deal-live', 'coid-2')):
        ctx.upsert_order(
            coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
            intent_key='Long-X\0Long\0TP', pine_entry_id='Long',
            from_entry='Long', tp_level=1.2,
            extras={'leg_kind': 'tp', 'parent_coid': parent,
                    'parent_deal_id': deal_id},
        )
    ctx.record_envelope('Long-X\0Long', bar_ts_ms=1_700_000_000_000, retry_seq=0)

    broker._retire_startup_orphans({'deal-live': {'position': {'dealId': 'deal-live'}}}, {})

    assert set(_live_legs(ctx)) == {('deal-live', 'tp')}
    envelopes = [row['intent_key'] for row in store._conn.execute(
        "SELECT intent_key FROM envelopes WHERE run_id = ?", (ctx.run_id,))]
    assert 'Long-X\0Long' in envelopes
    store.close()


def __test_pyramided_exit_moving_to_a_pending_trail_clears_the_old_levels__(tmp_path):
    """A re-attach with nothing for the venue yet still clears the old levels.

    A trailing stop waiting for its activation has no PUT of its own, but the
    deals still carry the exit's earlier TP / SL: full replacement clears
    them, and the stop legs keep their rows as pending trails.
    """
    broker, store, ctx = _make_broker(tmp_path, responses=dict(_PYRAMID_ATTACH))
    _seed_pyramid_deal(ctx, 'coid-1', 'deal-1')
    _seed_pyramid_deal(ctx, 'coid-2', 'deal-2')
    env = _pyramid_exit_env(2.0)
    asyncio.run(broker.execute_exit(env))
    sl_coids = {k[0]: v for k, v in _live_legs(ctx).items() if k[1] == 'sl'}
    broker._calls.clear()

    trail = DispatchEnvelope(
        intent=ExitIntent(
            pine_id='Long-X', from_entry='Long', symbol='EURUSD', side='sell',
            qty=2.0, trail_price=1.15, trail_offset=0.005,
        ),
        run_tag='test', bar_ts_ms=1700000060000,
    )
    asyncio.run(broker.modify_exit(env, trail))

    assert _bracket_puts(broker) == [
        ('positions/deal-1', {'profitLevel': None, 'stopLevel': None}),
        ('positions/deal-2', {'profitLevel': None, 'stopLevel': None}),
    ]
    live = _live_legs(ctx)
    assert set(live) == {('deal-1', 'sl'), ('deal-2', 'sl')}
    for deal_id, coid in sl_coids.items():
        assert live[(deal_id, 'sl')] == coid
        row = ctx.get_order(coid)
        assert row is not None and (row.extras or {}).get('trail_state') == 'pending'
    store.close()


# === Order poll outage visibility ==========================================

def __test_order_poll_outage_is_logged_once_and_its_recovery_too__(monkeypatch, caplog):
    # The poll is the venue's only order channel: its outage must show in the
    # plugin's own log, without one line per failed poll.
    class _Done(Exception):
        pass

    broker = _FakeBroker(config=_make_config())
    outcomes = iter([ExchangeConnectionError("venue down")] * 3 + [None, _Done()])

    async def _poll_once():
        outcome = next(outcomes)
        if outcome is not None:
            raise outcome
        return
        yield

    async def _no_wait(_seconds):
        return None

    monkeypatch.setattr(broker, '_poll_once', _poll_once)
    monkeypatch.setattr(activity_module.asyncio, 'sleep', _no_wait)

    async def _run():
        stream = broker.watch_orders()
        with pytest.raises(_Done):
            await stream.__anext__()

    with caplog.at_level(logging.DEBUG, logger='pynecore_capitalcom.activity'):
        asyncio.run(_run())
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert warnings == [
        "Capital.com order poll failed (transient, 1 consecutive): venue down",
        "Capital.com order poll recovered after 3 failed poll(s)",
    ]
    debug = [r.getMessage() for r in caplog.records if r.levelno == logging.DEBUG]
    assert len([m for m in debug if 'order poll failed' in m]) == 2


def _fail_log_once(ctx, failing_kind: str) -> None:
    """Make the next ``failing_kind`` audit write of ``ctx`` raise, once."""
    log_event = ctx.log_event

    def failing(kind, *args, **kwargs):
        if kind == failing_kind:
            del ctx.log_event
            raise sqlite3.OperationalError("disk I/O error")
        return log_event(kind, *args, **kwargs)

    ctx.log_event = failing


def __test_reconcile_corrected_reverse_rejection_is_one_transaction__(tmp_path):
    """Rejecting a corrected partial close whose target kept its size is
    all-or-nothing: a failed audit write leaves it parked and unresolved,
    and the next pass rejects it once with the park resolution."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order(
        'partial-cmd', symbol='EURUSD', side='sell', qty=1.0,
        state='disposition_unknown', pine_entry_id='Long',
        extras={
            'kind': 'partial_close_emulated',
            'target_deal_id': 'deal-L',
            'target_direction': 'BUY',
            'pre_target_units': 200,
            'intent_units': 100,
            'corrected_reverse_deal_id': 'reverse',
        },
    )
    ctx.record_park(coid='partial-cmd', key='Long', kind='new')
    listed = {'deal-L': _live_position(size=2.0)}

    _fail_log_once(ctx, 'partial_close_target_unchanged_after_correction')
    with pytest.raises(sqlite3.OperationalError):
        asyncio.run(broker._resolve_partial_close_dispositions(listed))
    row = ctx.get_order('partial-cmd')
    assert row is not None and row.state == 'disposition_unknown'
    assert row.closed_ts_ms is None

    asyncio.run(broker._resolve_partial_close_dispositions(listed))
    row = ctx.get_order('partial-cmd')
    assert row is not None and row.state == 'rejected' and row.closed_ts_ms is not None
    assert ctx.replay()[1]['partial-cmd'].resolution == 'rejected'
    assert _event_kinds(ctx, 'partial-cmd').count(
        'partial_close_target_unchanged_after_correction') == 1
    store.close()


def __test_parked_submission_rejected_on_retry_is_one_transaction__(tmp_path):
    """A REJECTED confirm on the retry closes the row and records the park
    resolution together: a failed audit write leaves the row parked, and the
    next pass settles it once."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('confirms/o-ref-5', 'get'): {
            'dealStatus': 'REJECTED',
            'rejectReason': 'RISK_CHECK',
        },
    })
    ctx.upsert_order('coid-rej', symbol='EURUSD', side='sell', qty=1.0,
                     state='disposition_unknown', pine_entry_id='S',
                     extras={'kind': 'working', 'order_type': 'limit',
                             'deal_reference': 'o-ref-5'})
    ctx.record_park(coid='coid-rej', key='S', kind='new')

    _fail_log_once(ctx, 'parked_submission_rejected_on_retry')
    with pytest.raises(sqlite3.OperationalError):
        asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))
    row = ctx.get_order('coid-rej')
    assert row is not None and row.state == 'disposition_unknown'
    assert row.closed_ts_ms is None

    assert asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {}))) == []
    row = ctx.get_order('coid-rej')
    assert row is not None and row.state == 'rejected' and row.closed_ts_ms is not None
    assert ctx.replay()[1]['coid-rej'].resolution == 'rejected'
    assert _event_kinds(ctx, 'coid-rej').count('parked_submission_rejected_on_retry') == 1
    store.close()


def __test_bracket_leg_resolution_is_one_transaction__(tmp_path):
    """A bracket leg leaves ``disposition_unknown`` only together with its
    close and audit: a failed write keeps it parked, the next snapshot
    resolves it, and the parent's park gets its resolution."""
    broker, store, ctx = _make_broker(tmp_path)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx)
    ctx.set_order_state(tp_coid, 'disposition_unknown')
    ctx.set_order_state(sl_coid, 'disposition_unknown')
    ctx.record_park(e_coid, 'Bracket\x00Long')

    _fail_log_once(ctx, 'bracket_disposition_resolved')
    with pytest.raises(sqlite3.OperationalError):
        asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))
    for coid in (tp_coid, sl_coid):
        row = ctx.get_order(coid)
        assert row is not None and row.state == 'disposition_unknown'
        assert row.closed_ts_ms is None

    asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))
    for coid in (tp_coid, sl_coid):
        row = ctx.get_order(coid)
        assert row is not None and row.state == 'rejected' and row.closed_ts_ms is not None
    resolutions = {p.coid: p.resolution for p in ctx.iter_pending_resolutions()}
    assert resolutions.get(e_coid) == 'rejected'
    store.close()


def __test_bracket_attach_rollback_is_one_transaction__(tmp_path):
    """Retiring the persist-first leg rows of a dead attach is all-or-nothing:
    no leg is left ``rejected`` but live when a write fails part-way."""
    broker, store, ctx = _make_broker(tmp_path)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx)
    for coid in (tp_coid, sl_coid):
        ctx.set_order_state(coid, 'submitted')
    intent = ExitIntent(
        pine_id='TP_SL', from_entry='Long', symbol='EURUSD',
        side='sell', qty=1.0, tp_price=1.2, sl_price=1.05,
    )

    def rollback():
        broker._rollback_bracket_legs(
            intent=intent, parent_coid=e_coid, deal_id='deal-L',
            tp_coid=tp_coid, sl_coid=sl_coid, reason='put_failed',
        )

    _fail_log_once(ctx, 'bracket_attach_rollback')
    with pytest.raises(sqlite3.OperationalError):
        rollback()
    for coid in (tp_coid, sl_coid):
        row = ctx.get_order(coid)
        assert row is not None and row.state == 'submitted' and row.closed_ts_ms is None

    rollback()
    for coid in (tp_coid, sl_coid):
        row = ctx.get_order(coid)
        assert row is not None and row.state == 'rejected' and row.closed_ts_ms is not None
    assert _event_kinds(ctx, e_coid).count('bracket_attach_rollback') == 1
    store.close()


@pytest.mark.parametrize('parent_present', [False, True])
def __test_bracket_parent_resolution_failure_leaves_legs_parked__(tmp_path, parent_present):
    """The legs' verdicts and their parent's aggregated park resolution are
    one transaction: a failed parent write leaves both legs parked, and the
    next snapshot resolves them together with the parent's park."""
    broker, store, ctx = _make_broker(tmp_path)
    e_coid, tp_coid, sl_coid = _seed_bracket_setup(ctx)
    ctx.set_order_state(tp_coid, 'disposition_unknown')
    ctx.set_order_state(sl_coid, 'disposition_unknown')
    ctx.record_park(e_coid, 'Bracket\x00Long')
    positions = {'deal-L': _live_position(size=1.0)} if parent_present else {}
    record_resolution = ctx.record_resolution

    def failing(coid, resolution):
        if coid == e_coid:
            del ctx.record_resolution
            raise sqlite3.OperationalError("disk I/O error")
        return record_resolution(coid, resolution)

    ctx.record_resolution = failing
    with pytest.raises(sqlite3.OperationalError):
        asyncio.run(_drain_agen(broker._reconcile_snapshot(positions, {})))
    for coid in (tp_coid, sl_coid):
        row = ctx.get_order(coid)
        assert row is not None and row.state == 'disposition_unknown'
        assert row.closed_ts_ms is None

    asyncio.run(_drain_agen(broker._reconcile_snapshot(positions, {})))
    for coid in (tp_coid, sl_coid):
        row = ctx.get_order(coid)
        assert row is not None and row.state == 'rejected' and row.closed_ts_ms is not None
    resolutions = {p.coid: p.resolution for p in ctx.iter_pending_resolutions()}
    assert resolutions.get(e_coid) == 'rejected'
    store.close()


def _seed_amendable_bracket(ctx):
    """An entry on ``deal-L`` with a confirmed TP 1.179 / SL 1.174 bracket."""
    ctx.upsert_order(
        'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
        state='confirmed', pine_entry_id='Long', exchange_order_id='deal-L',
        sl_level=1.17400, tp_level=1.17900,
        extras={'kind': 'position', 'confirm_level': 1.17500},
    )
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    for coid, level in (('coid-tp-old', {'tp_level': 1.17900}),
                        ('coid-sl-old', {'sl_level': 1.17400})):
        ctx.upsert_order(
            coid, symbol='EURUSD', side='sell', qty=1.0, state='confirmed',
            pine_entry_id='Long', from_entry='Long', **level,
            extras={'leg_kind': 'tp' if 'tp_level' in level else 'sl',
                    'parent_deal_id': 'deal-L', 'parent_coid': 'coid-entry'},
        )
    old_env = DispatchEnvelope(
        intent=ExitIntent(pine_id='Bracket', from_entry='Long', symbol='EURUSD',
                          side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    new_env = DispatchEnvelope(
        intent=ExitIntent(pine_id='Bracket', from_entry='Long', symbol='EURUSD',
                          side='sell', qty=1.0, tp_price=1.18000, sl_price=1.17300),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    return old_env, new_env


def __test_modify_exit_mirror_failure_leaves_legs_for_the_snapshot__(tmp_path):
    """An accepted amend whose leg mirror fails part-way leaves no leg at the
    old level beside a leg at the new one: nothing re-runs the mirror, so the
    legs go to the snapshot in ``disposition_unknown`` at the attempted target
    and the amend is parked (a typed unknown disposition the engine parks on,
    never a raw storage error that ends the live sync); the next poll resolves
    both legs and the park against the venue's levels."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-ok'},
        ('confirms/modify-ok', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    old_env, new_env = _seed_amendable_bracket(ctx)
    upsert_order = ctx.upsert_order

    def failing(coid, **fields):
        if coid == 'coid-sl-old' and fields.get('state') == 'confirmed':
            del ctx.upsert_order
            raise sqlite3.OperationalError("disk I/O error")
        return upsert_order(coid, **fields)

    ctx.upsert_order = failing
    with pytest.raises(OrderDispositionUnknownError) as parked:
        asyncio.run(broker.modify_exit(old_env, new_env))
    assert parked.value.client_order_id == 'coid-entry'
    assert parked.value.predecessor_cancel_ids == ()
    assert isinstance(parked.value.__cause__, sqlite3.OperationalError)

    tp_row = ctx.get_order('coid-tp-old')
    sl_row = ctx.get_order('coid-sl-old')
    assert tp_row is not None and sl_row is not None
    assert (tp_row.state, sl_row.state) == ('disposition_unknown', 'disposition_unknown')
    assert tp_row.tp_level == pytest.approx(1.18000)
    assert sl_row.sl_level == pytest.approx(1.17300)
    command = ctx.get_order(new_env.client_order_id(KIND_MODIFY_EXIT))
    assert command is not None and command.state == 'disposition_unknown'
    ctx.record_park('coid-entry', new_env.intent.intent_key)

    positions = {'deal-L': _live_position(size=1.0, stop_level=1.17300,
                                          profit_level=1.18000)}
    asyncio.run(_drain_agen(broker._reconcile_snapshot(positions, {})))
    for coid in ('coid-tp-old', 'coid-sl-old'):
        row = ctx.get_order(coid)
        assert row is not None and row.closed_ts_ms is None
        assert row.state == 'confirmed'
    resolutions = {p.coid: p.resolution for p in ctx.iter_pending_resolutions()}
    assert resolutions.get('coid-entry') == 'attached'
    store.close()


from pynecore.core.broker.position import BrokerPosition  # noqa: E402
from pynecore.core.broker.sync_engine import OrderSyncEngine  # noqa: E402


def __test_engine_parks_an_accepted_amend_whose_mirror_write_failed__(tmp_path):
    """The same failed mirror write, driven through the Core sync engine's
    diff: the engine dispatches the amend, the plugin's typed unknown
    disposition parks it (the diff returns, the live sync goes on), and the
    park is released once the venue snapshot resolved it."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-ok'},
        ('confirms/modify-ok', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    old_env, new_env = _seed_amendable_bracket(ctx)
    old_intent, new_intent = old_env.intent, new_env.intent
    key = new_intent.intent_key
    engine = OrderSyncEngine(broker=broker, position=BrokerPosition(), symbol='EURUSD',
                             run_tag=ctx.run_tag, mintick=0.00001, store_ctx=ctx)
    engine._active_intents[key] = old_intent
    upsert_order = ctx.upsert_order

    def failing(coid, **fields):
        if coid == 'coid-sl-old' and fields.get('state') == 'confirmed':
            del ctx.upsert_order
            raise sqlite3.OperationalError("disk I/O error")
        return upsert_order(coid, **fields)

    ctx.upsert_order = failing
    engine._diff_and_dispatch([new_intent])

    assert [call[:2] for call in broker._calls].count(('positions/deal-L', 'put')) == 1
    assert engine._active_intents[key] == new_intent
    assert 'coid-entry' in engine._pending_verification
    assert engine._modify_old_intents.get(key) == old_intent
    _, parked = ctx.replay()
    assert parked['coid-entry'].dispatch_kind == 'modify'
    assert parked['coid-entry'].resolution is None

    positions = {'deal-L': _live_position(size=1.0, stop_level=1.17300,
                                          profit_level=1.18000)}
    asyncio.run(_drain_agen(broker._reconcile_snapshot(positions, {})))
    engine._verify_pending_dispatches()
    assert 'coid-entry' not in engine._pending_verification
    assert 'coid-entry' in engine._consumed_attached_coids
    assert key not in engine._modify_old_intents
    assert engine._active_intents[key] == new_intent
    store.close()


@pytest.mark.parametrize('failures', [1, 2, 0], ids=['mirror', 'mirror_and_park', 'deal_reference'])
def __test_accepted_amend_whose_journal_writes_failed_is_settled_by_the_running_process__(
        tmp_path, failures):
    """The venue took the bracket amend, but its mirror write fails, and with
    ``mirror_and_park`` the park write after it as well; with
    ``deal_reference`` the journal's write of the amend's reference, before
    the mirror, fails instead. The engine parks the
    amend under the position's entry either way, never under the command, and
    one poll settles everything from the positions snapshot: an uncommitted
    park is committed first, the legs take the venue's levels, the engine's
    park is released, and the command row leaves the live set."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-ok'},
        ('confirms/modify-ok', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    old_env, new_env = _seed_amendable_bracket(ctx)
    old_intent, new_intent = old_env.intent, new_env.intent
    key = new_intent.intent_key
    engine = OrderSyncEngine(broker=broker, position=BrokerPosition(), symbol='EURUSD',
                             run_tag=ctx.run_tag, mintick=0.00001, store_ctx=ctx)
    engine._active_intents[key] = old_intent
    upsert_order = ctx.upsert_order
    left = [failures]

    def failing(coid, **fields):
        if coid == 'coid-sl-old' and left[0] > 0:
            left[0] -= 1
            if left[0] == 0:
                del ctx.upsert_order
            raise sqlite3.OperationalError("disk I/O error")
        return upsert_order(coid, **fields)

    if failures:
        ctx.upsert_order = failing
    else:
        add_ref = ctx.add_ref

        def failing_ref(coid, ref_type, *args, **kwargs):
            if ref_type == 'deal_reference':
                del ctx.add_ref
                raise sqlite3.OperationalError("disk I/O error")
            return add_ref(coid, ref_type, *args, **kwargs)

        ctx.add_ref = failing_ref
    engine._diff_and_dispatch([new_intent])

    assert [call[:2] for call in broker._calls].count(('positions/deal-L', 'put')) == 1
    _, parked = ctx.replay()
    assert list(parked) == ['coid-entry']
    assert 'coid-entry' in engine._pending_verification

    positions = {'deal-L': _live_position(size=1.0, stop_level=1.17300,
                                          profit_level=1.18000)}
    asyncio.run(_drain_agen(broker._reconcile_snapshot(positions, {})))
    engine._verify_pending_dispatches()
    assert 'coid-entry' not in engine._pending_verification
    assert key not in engine._modify_old_intents
    assert broker._deferred_parks == {}
    legs = {row.client_order_id: row for row in ctx.iter_live_orders()
            if (row.extras or {}).get('leg_kind')}
    assert legs['coid-tp-old'].state == 'confirmed' and legs['coid-tp-old'].tp_level == 1.18
    assert legs['coid-sl-old'].state == 'confirmed' and legs['coid-sl-old'].sl_level == 1.173
    assert [row.client_order_id for row in ctx.iter_live_orders()
            if (row.extras or {}).get('kind') == 'modify_exit'] == []
    store.close()


@pytest.mark.parametrize('broken_at', ['deal_reference', 'deal_reference_marked', 'mirror',
                                       'completion'])
def __test_accepted_amend_whose_park_never_committed_is_settled_after_a_restart__(
        tmp_path, broken_at):
    """The venue took the bracket amend, then the storage breaks: at the
    journal's write of the amend's reference, inside the leg mirror, or at the
    command's completion after the mirror committed. The park of the amend
    cannot commit either, and the process dies with it still deferred, the
    engine's park on the position's entry persisted. With
    ``deal_reference_marked`` the journal's own mark of the command as
    ``disposition_unknown`` landed before the process died, while the legs'
    park did not. The restart re-derives
    the outcome from the venue and the journal: the legs take the levels the
    positions snapshot holds, the entry's park is resolved, and the command
    leaves the live set, each once."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-ok'},
        ('confirms/modify-ok', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    old_env, new_env = _seed_amendable_bracket(ctx)
    command_coid = new_env.client_order_id(KIND_MODIFY_EXIT)
    broken = [False]

    def breaks(name, method):
        def write(*args, **kwargs):
            if not broken[0]:
                if broken_at.startswith('deal_reference'):
                    broken[0] = name == 'add_ref' and args[1] == 'deal_reference'
                elif broken_at == 'mirror':
                    broken[0] = name == 'set_risk'
                else:
                    broken[0] = (name == 'upsert_order' and args[0] == command_coid
                                 and kwargs.get('state') == 'confirmed')
            if broken[0]:
                raise sqlite3.OperationalError("disk I/O error")
            return method(*args, **kwargs)
        return write

    for name in ('upsert_order', 'set_order_state', 'add_ref', 'log_event', 'set_risk'):
        setattr(ctx, name, breaks(name, getattr(ctx, name)))
    with pytest.raises(OrderDispositionUnknownError) as parked:
        asyncio.run(broker.modify_exit(old_env, new_env))
    assert parked.value.client_order_id == 'coid-entry'
    assert list(broker._deferred_parks) == [command_coid]
    for name in ('upsert_order', 'set_order_state', 'add_ref', 'log_event', 'set_risk'):
        delattr(ctx, name)
    # The engine's park on the entry committed; the process dies here.
    ctx.record_park('coid-entry', new_env.intent.intent_key, kind='modify')
    if broken_at == 'deal_reference_marked':
        with ctx.transaction():
            ctx.add_ref(command_coid, 'deal_reference', 'modify-ok')
            ctx.set_order_state(command_coid, 'disposition_unknown')
    ctx.close()

    positions_resp = {'positions': [_live_position(size=1.0, stop_level=1.17300,
                                                   profit_level=1.18000)]}
    restarted = _FakeBroker(config=_make_config(), responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions', 'get'): positions_resp,
        ('workingorders', 'get'): {'workingOrders': []},
        ('history/activity', 'get'): {'activities': []},
        ('confirms/modify-ok', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    restarted._account_id = 'capitalcom-demo-test-account'
    restarted.store_ctx = ctx = store.open_run(
        RunIdentity(strategy_id="test", symbol="EURUSD", timeframe="60",
                    account_id="test-account", label=None),
        script_source="// test",
    )
    asyncio.run(restarted._recover_in_flight_submissions())
    positions = {'deal-L': positions_resp['positions'][0]}
    for _ in range(2):
        asyncio.run(_drain_agen(restarted._reconcile_snapshot(positions, {})))

    legs = {row.client_order_id: row for row in ctx.iter_live_orders()
            if (row.extras or {}).get('leg_kind')}
    assert sorted(legs) == ['coid-sl-old', 'coid-tp-old']
    assert legs['coid-tp-old'].state == 'confirmed'
    assert legs['coid-tp-old'].tp_level == pytest.approx(1.18000)
    assert legs['coid-sl-old'].state == 'confirmed'
    assert legs['coid-sl-old'].sl_level == pytest.approx(1.17300)
    resolutions = {p.coid: p.resolution for p in ctx.iter_pending_resolutions()}
    assert resolutions.get('coid-entry') == 'attached'
    assert [row.client_order_id for row in ctx.iter_live_orders()
            if (row.extras or {}).get('kind') == KIND_MODIFY_EXIT] == []
    assert [c[:2] for c in restarted._calls].count(('positions/deal-L', 'put')) == 0
    store.close()


def __test_amend_to_a_pending_trail_whose_completion_failed_is_released_after_a_restart__(
        tmp_path):
    """The amend replaces the fixed bracket with a locally pending trailing
    stop: the venue accepts the clear and the leg mirror commits, then the
    command's completion and the park after it fail, and the process dies.
    No leg of this amend goes to the leg resolver (the pending trail is
    local), so once the snapshot shows the venue holding no stop and no
    take-profit, the restart completes the command and resolves the engine's
    park on the entry in the same pass."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-ok'},
        ('confirms/modify-ok', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    old_env, _ = _seed_amendable_bracket(ctx)
    new_env = DispatchEnvelope(
        intent=ExitIntent(pine_id='Bracket', from_entry='Long', symbol='EURUSD',
                          side='sell', qty=1.0, trail_price=1.17800, trail_offset=0.00200),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    command_coid = new_env.client_order_id(KIND_MODIFY_EXIT)
    broken = [False]

    def breaks(name, method):
        def write(*args, **kwargs):
            if not broken[0]:
                broken[0] = (name == 'upsert_order' and args[0] == command_coid
                             and kwargs.get('state') == 'confirmed')
            if broken[0]:
                raise sqlite3.OperationalError("disk I/O error")
            return method(*args, **kwargs)
        return write

    names = ('upsert_order', 'set_order_state', 'add_ref', 'log_event', 'set_risk')
    for name in names:
        setattr(ctx, name, breaks(name, getattr(ctx, name)))
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))
    for name in names:
        delattr(ctx, name)
    ctx.record_park('coid-entry', new_env.intent.intent_key, kind='modify')
    ctx.close()

    positions_resp = {'positions': [_live_position(size=1.0)]}
    restarted = _FakeBroker(config=_make_config(), responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions', 'get'): positions_resp,
        ('workingorders', 'get'): {'workingOrders': []},
        ('history/activity', 'get'): {'activities': []},
        ('confirms/modify-ok', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    restarted._account_id = 'capitalcom-demo-test-account'
    restarted.store_ctx = ctx = store.open_run(
        RunIdentity(strategy_id="test", symbol="EURUSD", timeframe="60",
                    account_id="test-account", label=None),
        script_source="// test",
    )
    asyncio.run(restarted._recover_in_flight_submissions())
    positions = {'deal-L': positions_resp['positions'][0]}
    for _ in range(2):
        asyncio.run(_drain_agen(restarted._reconcile_snapshot(positions, {})))

    resolutions = {p.coid: p.resolution for p in ctx.iter_pending_resolutions()}
    assert resolutions.get('coid-entry') == 'attached'
    assert [row.client_order_id for row in ctx.iter_live_orders()
            if (row.extras or {}).get('kind') == KIND_MODIFY_EXIT] == []
    trail = [row for row in ctx.iter_live_orders()
             if (row.extras or {}).get('leg_kind') == 'sl']
    assert len(trail) == 1 and (trail[0].extras or {}).get('trail_state') == 'pending'
    assert [row for row in ctx.iter_live_orders()
            if (row.extras or {}).get('leg_kind') == 'tp'] == []
    store.close()


def __test_restarted_pending_trail_amend_the_bot_activated_meanwhile_completes__(tmp_path):
    """The restart of the pending-trailing amend whose completion failed
    (see above) cannot write the command's completion on the first matching
    snapshot either. The price then crosses the activation level and the
    bot's own activation monitor sends the native trailing stop. The next
    snapshot shows exactly that stop: the amend is complete and the engine's
    park on the entry attached, never refused and retried."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-ok'},
        ('confirms/modify-ok', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    old_env, _ = _seed_amendable_bracket(ctx)
    new_env = DispatchEnvelope(
        intent=ExitIntent(pine_id='Bracket', from_entry='Long', symbol='EURUSD',
                          side='sell', qty=1.0, trail_price=1.17800, trail_offset=0.00200),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    command_coid = new_env.client_order_id(KIND_MODIFY_EXIT)
    broken = [False]

    def breaks(name, method):
        def write(*args, **kwargs):
            if not broken[0]:
                broken[0] = (name == 'upsert_order' and args[0] == command_coid
                             and kwargs.get('state') == 'confirmed')
            if broken[0]:
                raise sqlite3.OperationalError("disk I/O error")
            return method(*args, **kwargs)
        return write

    names = ('upsert_order', 'set_order_state', 'add_ref', 'log_event', 'set_risk')
    for name in names:
        setattr(ctx, name, breaks(name, getattr(ctx, name)))
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))
    for name in names:
        delattr(ctx, name)
    ctx.record_park('coid-entry', new_env.intent.intent_key, kind='modify')
    ctx.close()

    cleared = _live_position(size=1.0)
    cleared['market'].update(bid=1.17850, offer=1.17852)
    restarted = _FakeBroker(config=_make_config(), responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17850, 1.17852),
        ('positions', 'get'): {'positions': [_live_position(size=1.0)]},
        ('workingorders', 'get'): {'workingOrders': []},
        ('history/activity', 'get'): {'activities': []},
        ('confirms/modify-ok', 'get'): {'dealStatus': 'ACCEPTED'},
        ('positions/deal-L', 'put'): {'dealReference': 'activate-ok'},
        ('confirms/activate-ok', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    restarted._account_id = 'capitalcom-demo-test-account'
    restarted.store_ctx = ctx = store.open_run(
        RunIdentity(strategy_id="test", symbol="EURUSD", timeframe="60",
                    account_id="test-account", label=None),
        script_source="// test",
    )
    asyncio.run(restarted._recover_in_flight_submissions())
    upsert_order = ctx.upsert_order

    def completion_fails(coid, **fields):
        if coid == command_coid and fields.get('state') == 'confirmed':
            raise sqlite3.OperationalError("disk I/O error")
        return upsert_order(coid, **fields)

    ctx.upsert_order = completion_fails
    asyncio.run(_drain_agen(restarted._reconcile_snapshot({'deal-L': cleared}, {})))
    del ctx.upsert_order
    command = ctx.get_order(command_coid)
    assert command is not None and command.state == 'disposition_unknown'
    asyncio.run(restarted._trailing_activation_monitor({'deal-L': cleared}))
    assert [c[:2] for c in restarted._calls].count(('positions/deal-L', 'put')) == 1

    trailing = _live_position(size=1.0, stop_level=1.17650, trailing=True,
                              stop_distance=0.00200)
    trailing['market'].update(bid=1.17850, offer=1.17852)
    for _ in range(2):
        asyncio.run(_drain_agen(restarted._reconcile_snapshot({'deal-L': trailing}, {})))

    command = ctx.get_order(command_coid)
    assert command is not None and command.state != 'rejected'
    assert command.closed_ts_ms is not None
    resolutions = {p.coid: p.resolution for p in ctx.iter_pending_resolutions()}
    assert resolutions.get('coid-entry') == 'attached'
    assert [c[:2] for c in restarted._calls].count(('positions/deal-L', 'put')) == 1
    store.close()


@pytest.mark.parametrize('history', ['fresh', 'earlier_activation'])
@pytest.mark.parametrize('restart', [False, True], ids=['running', 'restart'])
@pytest.mark.parametrize('held', ['stop', 'native_trail'])
def __test_amend_to_a_pending_trail_the_venue_no_longer_holds_reaches_a_verdict__(
        tmp_path, restart, held, history):
    """The amend replaces the fixed bracket with a locally pending trailing
    stop: the venue accepts the clear and the leg mirror commits, then the
    command's completion fails. The venue then holds a stop the bot did not
    send. The running process and the restart reach the same verdict: the
    command is refused (the engine retries the amend), the engine's park on
    the entry is resolved, and the protection guard judges the foreign stop
    instead of waiting for a command that would never settle. With
    ``earlier_activation`` the journal holds the bot's activation of an
    earlier amend's pending trail under the same stop leg and at the same
    price: that activation is no evidence for this amend."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-ok'},
        ('confirms/modify-ok', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    old_env, _ = _seed_amendable_bracket(ctx)
    if history == 'earlier_activation':
        ctx.log_event('trailing_activation_triggered', client_order_id='coid-sl-old',
                      exchange_order_id=None,
                      payload={'mid': 1.17850, 'activation_price': 1.17800,
                               'trail_command_coid': 'an-earlier-amend'})
    new_env = DispatchEnvelope(
        intent=ExitIntent(pine_id='Bracket', from_entry='Long', symbol='EURUSD',
                          side='sell', qty=1.0, trail_price=1.17800, trail_offset=0.00200),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    command_coid = new_env.client_order_id(KIND_MODIFY_EXIT)
    broken = [False]

    def breaks(name, method):
        def write(*args, **kwargs):
            if not broken[0]:
                broken[0] = (name == 'upsert_order' and args[0] == command_coid
                             and kwargs.get('state') == 'confirmed')
            if broken[0]:
                raise sqlite3.OperationalError("disk I/O error")
            return method(*args, **kwargs)
        return write

    names = ('upsert_order', 'set_order_state', 'add_ref', 'log_event', 'set_risk')
    for name in names:
        setattr(ctx, name, breaks(name, getattr(ctx, name)))
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))
    for name in names:
        delattr(ctx, name)
    ctx.record_park('coid-entry', new_env.intent.intent_key, kind='modify')
    position = (_live_position(size=1.0, stop_level=1.17300) if held == 'stop'
                else _live_position(size=1.0, stop_level=1.17300, trailing=True,
                                    stop_distance=0.00200))
    if restart:
        ctx.close()
        broker = _FakeBroker(config=_make_config(), responses={
            ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
            ('positions', 'get'): {'positions': [position]},
            ('workingorders', 'get'): {'workingOrders': []},
            ('history/activity', 'get'): {'activities': []},
            ('confirms/modify-ok', 'get'): {'dealStatus': 'ACCEPTED'},
        })
        broker._account_id = 'capitalcom-demo-test-account'
        broker.store_ctx = ctx = store.open_run(
            RunIdentity(strategy_id="test", symbol="EURUSD", timeframe="60",
                        account_id="test-account", label=None),
            script_source="// test",
        )
        asyncio.run(broker._recover_in_flight_submissions())
    for _ in range(3):
        asyncio.run(_drain_agen(broker._reconcile_snapshot({'deal-L': position}, {})))

    command = ctx.get_order(command_coid)
    assert command is not None and command.state == 'rejected'
    assert command.closed_ts_ms is not None
    resolutions = {p.coid: p.resolution for p in ctx.iter_pending_resolutions()}
    assert resolutions.get('coid-entry') == 'rejected'
    entry = ctx.get_order('coid-entry')
    assert entry is not None and 'position:deal-L' in (entry.extras or {}).get(
        'held_edit_verdicts', {})
    assert [c[:2] for c in broker._calls].count(('positions/deal-L', 'put')) == (
        0 if restart else 1)
    store.close()


@pytest.mark.parametrize('venue', ['old_bracket', 'position_closed'])
def __test_parked_amend_the_venue_does_not_hold_leaves_the_live_set__(tmp_path, venue):
    """The amend's PUT timed out, so the amend is parked. The venue kept the
    old bracket, or the position closed. Once the snapshot settled the legs
    (the engine retries a refused amend under a new command), the parked
    command leaves the live set: left live, it would keep the protection
    guard off the position for good, also across a restart."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('error', 'positions/deal-L', 'put'): httpx.TimeoutException("read timeout"),
    })
    old_env, new_env = _seed_amendable_bracket(ctx)
    command_coid = new_env.client_order_id(KIND_MODIFY_EXIT)
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.modify_exit(old_env, new_env))
    command = ctx.get_order(command_coid)
    assert command is not None and command.state == 'disposition_unknown'
    ctx.record_park('coid-entry', new_env.intent.intent_key, kind='modify')

    positions = ({'deal-L': _live_position(size=1.0, stop_level=1.17400,
                                           profit_level=1.17900)}
                 if venue == 'old_bracket' else {})
    for _ in range(2):
        asyncio.run(_drain_agen(broker._reconcile_snapshot(positions, {})))

    resolutions = {p.coid: p.resolution for p in ctx.iter_pending_resolutions()}
    assert resolutions.get('coid-entry') == 'rejected'
    command = ctx.get_order(command_coid)
    assert command is not None and command.closed_ts_ms is not None
    assert [row.client_order_id for row in ctx.iter_live_orders()
            if (row.extras or {}).get('kind') == KIND_MODIFY_EXIT] == []
    store.close()


#: The bracket amends of the modify-exit sweep, from the TP 1.179 / SL 1.174
#: bracket of :func:`_seed_amendable_bracket`.
_SWEEP_AMENDS = {
    'fixed': {'tp_price': 1.18000, 'sl_price': 1.17300},
    'native_trail': {'tp_price': 1.18000, 'trail_offset': 0.00200},
    'pending_trail': {'trail_price': 1.17800, 'trail_offset': 0.00200},
    'remove_tp': {'sl_price': 1.17300},
    'tp_and_pending_trail': {'tp_price': 1.18000, 'trail_price': 1.17800,
                             'trail_offset': 0.00200},
}


#: The sweep's venue states where the bot's activation monitor sent a pending
#: trailing stop: journaled at once, or after its journal write failed twice.
_SWEEP_ACTIVATED = ('activated', 'activated_unjournaled')


def _sweep_venue_position(amend: dict, venue: str) -> dict | None:
    """The position the venue shows after the amend, ``None`` when it is gone.

    ``request`` holds the requested bracket (a pending trailing stop is local,
    so the venue holds no stop for it), ``old`` the bracket before the amend,
    ``foreign`` the requested take-profit beside a stop nobody of the bot sent,
    ``activated`` the native trailing stop the bot's activation monitor sent
    for a pending one, with the price past its activation level
    (``activated_unjournaled`` as well).
    """
    if venue == 'gone':
        return None
    if venue == 'old':
        return _live_position(size=1.0, stop_level=1.17400, profit_level=1.17900)
    tp = amend.get('tp_price')
    if venue == 'foreign':
        return _live_position(size=1.0, stop_level=1.16000, profit_level=tp)
    if venue in _SWEEP_ACTIVATED:
        position = _live_position(size=1.0, stop_level=1.17650, profit_level=tp,
                                  trailing=True, stop_distance=amend['trail_offset'])
        position['market'].update(bid=1.17850, offer=1.17852)
        return position
    if amend.get('trail_offset') is not None and amend.get('trail_price') is None:
        return _live_position(size=1.0, stop_level=1.17300, profit_level=tp, trailing=True,
                              stop_distance=amend['trail_offset'])
    return _live_position(size=1.0, stop_level=amend.get('sl_price'), profit_level=tp)


def _sweep_amend_verdict(tmp_path, shape: str, venue: str, failure: str,
                         restart: bool) -> tuple:
    """Run one amend of the sweep to its terminal verdict.

    The amend fails at ``failure``: ``put_timeout`` (the PUT's outcome is
    unknown), ``mirror`` (the venue took it, the leg mirror fails, the park
    commits), ``mirror_and_park`` (the park fails as well) or ``completion``
    (the mirror commits, then the command's completion and the park fail).
    The engine's park on the entry commits; then either the running process
    or a restart polls the venue three times. With ``activated`` the bot's
    activation monitor first sends the pending trailing stop, before any poll;
    with ``activated_unjournaled`` the venue accepts it, but the journal write
    of the activation fails, and fails again at the first poll.

    :return: The command's state, whether it left the live set, the engine's
        resolution of the entry's park and the number of PUTs the restart or
        the polls sent after the amend.
    """
    tmp_path.mkdir()
    bid = 1.17850 if venue in _SWEEP_ACTIVATED else 1.17500
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('positions/deal-L', 'put'): {'dealReference': 'modify-ok'},
        ('confirms/modify-ok', 'get'): {'dealStatus': 'ACCEPTED'},
        **({('error', 'positions/deal-L', 'put'): httpx.TimeoutException("read timeout")}
           if failure == 'put_timeout' else {}),
    })
    old_env, _ = _seed_amendable_bracket(ctx)
    new_env = DispatchEnvelope(
        intent=ExitIntent(pine_id='Bracket', from_entry='Long', symbol='EURUSD',
                          side='sell', qty=1.0, **_SWEEP_AMENDS[shape]),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    command_coid = new_env.client_order_id(KIND_MODIFY_EXIT)
    names = ('upsert_order', 'set_order_state', 'add_ref', 'log_event', 'set_risk')
    broken = [False]
    left = [1]

    def breaks(name, method):
        def write(*args, **kwargs):
            if failure == 'mirror':
                if name == 'set_risk' and left[0]:
                    left[0] -= 1
                    raise sqlite3.OperationalError("disk I/O error")
                return method(*args, **kwargs)
            if not broken[0]:
                if failure == 'mirror_and_park':
                    broken[0] = name == 'set_risk'
                else:
                    broken[0] = (name == 'upsert_order' and args[0] == command_coid
                                 and kwargs.get('state') == 'confirmed')
            if broken[0]:
                raise sqlite3.OperationalError("disk I/O error")
            return method(*args, **kwargs)
        return write

    if failure != 'put_timeout':
        for name in names:
            setattr(ctx, name, breaks(name, getattr(ctx, name)))
    with pytest.raises(OrderDispositionUnknownError) as parked:
        asyncio.run(broker.modify_exit(old_env, new_env))
    assert parked.value.client_order_id == 'coid-entry'
    if failure != 'put_timeout':
        for name in names:
            delattr(ctx, name)
    ctx.record_park('coid-entry', new_env.intent.intent_key, kind='modify')
    position = _sweep_venue_position(_SWEEP_AMENDS[shape], venue)
    positions = {'deal-L': position} if position is not None else {}
    puts_before = [c[:2] for c in broker._calls].count(('positions/deal-L', 'put'))
    if restart:
        ctx.close()
        broker = _FakeBroker(config=_make_config(), responses={
            ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(bid, bid + 0.00002),
            ('positions', 'get'): {'positions': list(positions.values())},
            ('workingorders', 'get'): {'workingOrders': []},
            ('history/activity', 'get'): {'activities': []},
            ('confirms/modify-ok', 'get'): {'dealStatus': 'ACCEPTED'},
            ('positions/deal-L', 'put'): {'dealReference': 'modify-ok'},
        })
        broker._account_id = 'capitalcom-demo-test-account'
        broker.store_ctx = ctx = store.open_run(
            RunIdentity(strategy_id="test", symbol="EURUSD", timeframe="60",
                        account_id="test-account", label=None),
            script_source="// test",
        )
        puts_before = 0
        asyncio.run(broker._recover_in_flight_submissions())
    else:
        broker._responses[('markets/EURUSD', 'get')] = _rules_resp_with_snapshot(
            bid, bid + 0.00002)
    activation_failures = [2 if venue == 'activated_unjournaled' else 0]
    log_event = ctx.log_event

    def activation_journal(kind, *args, **kwargs):
        if kind == 'trailing_activation_triggered' and activation_failures[0]:
            activation_failures[0] -= 1
            raise sqlite3.OperationalError("disk I/O error")
        return log_event(kind, *args, **kwargs)

    ctx.log_event = activation_journal
    if venue in _SWEEP_ACTIVATED:
        crossed = _sweep_venue_position(_SWEEP_AMENDS[shape], 'request')
        assert crossed is not None
        crossed['market'].update(bid=1.17850, offer=1.17852)
        asyncio.run(broker._trailing_activation_monitor({'deal-L': crossed}))
    for _ in range(3):
        asyncio.run(_drain_agen(broker._reconcile_snapshot(positions, {})))
        if position is not None:
            asyncio.run(broker._trailing_activation_monitor(positions))
    assert activation_failures == [0]
    del ctx.log_event
    command = ctx.get_order(command_coid)
    assert command is not None
    resolutions = {p.coid: p.resolution for p in ctx.iter_pending_resolutions()}
    verdict = (
        command.state, command.closed_ts_ms is not None, resolutions.get('coid-entry'),
        [c[:2] for c in broker._calls].count(('positions/deal-L', 'put')) - puts_before,
    )
    store.close()
    return verdict


_SWEEP_CASES = [
    (shape, venue, failure)
    for shape in _SWEEP_AMENDS
    for venue in ('request', 'old', 'foreign', 'gone')
    for failure in ('put_timeout', 'mirror', 'mirror_and_park', 'completion')
] + [(shape, venue, 'completion') for shape in ('pending_trail', 'tp_and_pending_trail')
      for venue in _SWEEP_ACTIVATED]


@pytest.mark.parametrize(('shape', 'venue', 'failure'), _SWEEP_CASES,
                         ids=['-'.join(case) for case in _SWEEP_CASES])
def __test_unsettled_amend_reaches_the_same_verdict_running_and_after_a_restart__(
        tmp_path, shape, venue, failure):
    """Every bracket amend shape, every venue outcome and every point where
    the amend's journal stops: the running process and a restart reach one
    terminal verdict, and no command stays live. The venue holding the
    requested bracket (or the trailing stop the bot activated from it)
    completes the command and resolves the engine's park on the entry as
    attached; any other venue state resolves the park as rejected, and the
    engine retries the amend. A leg the amend removes, or a stop it replaces
    with a local pending trail, is refused once parked at the snapshot, so
    the engine sends the full-replacement amend once more; legs the
    committed mirror already wrote are parked from the bracket they hold
    and are not refused. Only the activation monitor writes to the venue."""
    running = _sweep_amend_verdict(tmp_path / 'running', shape, venue, failure, False)
    restarted = _sweep_amend_verdict(tmp_path / 'restart', shape, venue, failure, True)
    assert running == restarted
    state, closed, resolution, puts = running
    assert closed
    assert puts == (1 if venue in _SWEEP_ACTIVATED else 0)
    if venue == 'request' or venue in _SWEEP_ACTIVATED:
        assert state != 'rejected'
        retried = (failure != 'completion'
                   and shape in ('pending_trail', 'remove_tp', 'tp_and_pending_trail'))
        assert resolution == ('rejected' if retried else 'attached')
    else:
        assert resolution == 'rejected'


def __test_failsafe_sl_put_whose_audit_write_failed_is_put_again_by_the_engine__(tmp_path):
    """The fail-safe stop PUT landed, but its audit write fails: the engine
    counts the dispatch as a failed PUT (no raw error leaves the sync) and its
    retry, on the next drive, puts the same stop again and succeeds. The PUT is
    a full replacement, so the repeat changes nothing on the venue."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'r1'},
        ('confirms/r1', 'get'): {'dealStatus': 'ACCEPTED', 'status': 'AMENDED'},
    })
    _seed_failsafe_entry(ctx)
    engine = OrderSyncEngine(broker=broker, position=BrokerPosition(), symbol='EURUSD',
                             run_tag=ctx.run_tag, mintick=0.00001, store_ctx=ctx)
    engine.set_native_bracket_dispatcher(
        lambda snapshot: engine._run_async(broker.publish_native_failsafe_sl(snapshot)))
    manager = engine._native_failsafe_manager
    manager.register_parent(parent_entry_dispatch_ref='coid-entry', symbol='EURUSD',
                            parent_side='long', mintick=0.00001)
    manager.recompute_worst_sl(parent_entry_dispatch_ref='coid-entry',
                               active_sl_levels=[1.09], now_ms=1_000.0)
    log_event = ctx.log_event

    def failing(kind, *args, **kwargs):
        if kind == 'native_failsafe_sl_put':
            del ctx.log_event
            raise sqlite3.OperationalError("disk I/O error")
        return log_event(kind, *args, **kwargs)

    ctx.log_event = failing
    engine.drive_native_failsafe(now_ms=1_000.0)
    state = manager.get_state('coid-entry')
    assert state is not None
    assert state.last_failure_reason == 'dispatcher-exception:OperationalError'
    assert state.pending_retry

    engine.drive_native_failsafe(now_ms=2_000.0)
    puts = [c for c in broker._calls if c[:2] == ('positions/deal-L', 'put')]
    assert [c[2]['stopLevel'] for c in puts] == [1.09, 1.09]
    assert not state.pending_put
    assert state.health is not FailsafeHealth.DEGRADED
    assert manager.pending_dispatch() == []
    store.close()


def __test_modify_exit_ambiguous_leg_parking_is_one_transaction__(tmp_path):
    """Parking the legs of an ambiguous amend is all-or-nothing: a write
    failing part-way never leaves a leg at the attempted target but still
    ``confirmed``, where the resolver would never look at it again."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
        ('error', 'positions/deal-L', 'put'): httpx.TimeoutException("read timeout"),
    })
    old_env, new_env = _seed_amendable_bracket(ctx)
    set_order_state = ctx.set_order_state

    def failing(coid, state, *args, **kwargs):
        if coid == 'coid-sl-old' and state == 'disposition_unknown':
            del ctx.set_order_state
            raise sqlite3.OperationalError("disk I/O error")
        return set_order_state(coid, state, *args, **kwargs)

    ctx.set_order_state = failing
    states_after_failed_write: list[tuple] = []
    park_after_venue_write = broker._park_after_venue_write

    def observed(key, write):
        # The record of the own write is journaled through the same retry; only
        # the amend's park is observed.
        if not key.startswith('own-write-evidence:'):
            tp, sl = ctx.get_order('coid-tp-old'), ctx.get_order('coid-sl-old')
            states_after_failed_write.append(
                (tp.state, sl.state, tp.tp_level, sl.sl_level) if tp and sl else None)
        park_after_venue_write(key, write)

    broker._park_after_venue_write = observed
    # The PUT may have landed, so the failed write parks the amend as unknown,
    # under the position's entry, and the park is written again.
    with pytest.raises(OrderDispositionUnknownError) as parked:
        asyncio.run(broker.modify_exit(old_env, new_env))
    assert parked.value.client_order_id == 'coid-entry'

    # The failed write left nothing behind: both legs confirmed at their old levels.
    assert len(states_after_failed_write) == 1
    tp_state, sl_state, tp_level, sl_level = states_after_failed_write[0]
    assert (tp_state, sl_state) == ('confirmed', 'confirmed')
    assert tp_level == pytest.approx(1.17900)
    assert sl_level == pytest.approx(1.17400)
    # The park written again moves both legs together.
    tp_row = ctx.get_order('coid-tp-old')
    sl_row = ctx.get_order('coid-sl-old')
    assert tp_row is not None and sl_row is not None
    assert (tp_row.state, sl_row.state) == ('disposition_unknown', 'disposition_unknown')
    store.close()


def __test_accepted_bracket_with_failed_leg_bookkeeping_parks_for_the_snapshot__(tmp_path):
    """The legs' post-PUT bookkeeping is one transaction: when it fails, no
    leg is left ``submitted`` beside a confirmed one (settled by no pass in a
    running process). The legs go to the snapshot in ``disposition_unknown``,
    the exit parks, and the venue's levels resolve both legs and the park."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'attach'},
        ('confirms/attach', 'get'): {'dealStatus': 'ACCEPTED'},
    })
    ctx.upsert_order('coid-entry', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     exchange_order_id='deal-L', extras={'kind': 'position'})
    ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
    env = DispatchEnvelope(
        intent=ExitIntent(pine_id='TP_SL', from_entry='Long', symbol='EURUSD',
                          side='sell', qty=1.0, tp_price=1.2, sl_price=1.05),
        run_tag='test', bar_ts_ms=1700000000000,
    )
    set_order_state = ctx.set_order_state
    failed: list[str] = []

    def failing(coid, state, *args, **kwargs):
        row = ctx.get_order(coid)
        leg_kind = (row.extras or {}).get('leg_kind') if row is not None else None
        if state == 'confirmed' and leg_kind == 'sl' and not failed:
            failed.append(coid)
            raise sqlite3.OperationalError("disk I/O error")
        return set_order_state(coid, state, *args, **kwargs)

    ctx.set_order_state = failing
    with pytest.raises(OrderDispositionUnknownError):
        asyncio.run(broker.execute_exit(env))
    ctx.set_order_state = set_order_state

    legs = [r for r in ctx.iter_live_orders() if (r.extras or {}).get('leg_kind')]
    assert sorted((r.extras or {})['leg_kind'] for r in legs) == ['sl', 'tp']
    assert {r.state for r in legs} == {'disposition_unknown'}
    ctx.record_park('coid-entry', env.intent.intent_key)

    positions = {'deal-L': _live_position(size=1.0, stop_level=1.05, profit_level=1.2)}
    asyncio.run(_drain_agen(broker._reconcile_snapshot(positions, {})))
    for row in legs:
        current = ctx.get_order(row.client_order_id)
        assert current is not None and current.state == 'confirmed'
        assert current.closed_ts_ms is None
    resolutions = {p.coid: p.resolution for p in ctx.iter_pending_resolutions()}
    assert resolutions.get('coid-entry') == 'attached'
    store.close()


def __test_startup_orphan_retirement_is_one_transaction_per_row__(tmp_path):
    """Retiring a vanished own position at startup is one write: when the row
    retirement fails, its audit is not left behind beside a live row, and the
    next start retires it with one audit."""
    broker, store, ctx = _make_broker(tmp_path)
    ctx.upsert_order('coid-m', symbol='EURUSD', side='buy', qty=1.0,
                     state='confirmed', pine_entry_id='L', intent_key='L-key',
                     exchange_order_id='gone-1', filled_qty=1.0,
                     extras={'kind': 'position'})
    close_order = ctx.close_order

    def failing(coid, *args, **kwargs):
        if coid == 'coid-m':
            del ctx.close_order
            raise sqlite3.OperationalError("disk I/O error")
        return close_order(coid, *args, **kwargs)

    ctx.close_order = failing
    with pytest.raises(sqlite3.OperationalError):
        broker._retire_startup_orphans({}, {})
    row = ctx.get_order('coid-m')
    assert row is not None and row.closed_ts_ms is None and abs(row.filled_qty - 1.0) < 1e-9
    assert _event_kinds(ctx, 'coid-m').count('position_vanished_unattributed') == 0

    broker._retire_startup_orphans({}, {})
    row = ctx.get_order('coid-m')
    assert row is not None and row.closed_ts_ms is not None
    assert _event_kinds(ctx, 'coid-m').count('position_vanished_unattributed') == 1
    store.close()


# --- A write's confirm proves its outcome only with an explicit verdict ---
#
# ``GET /confirms/{dealReference}`` follows a write that already went out. A
# confirm read that fails (throttled, refused with an API code, unparseable)
# says nothing about the write, and a confirm without an ``ACCEPTED`` /
# ``REJECTED`` ``dealStatus`` proves no outcome either: each write path keeps
# its write unsettled on such an answer instead of reading it as a verdict.

_NO_VERDICT_CONFIRMS = (
    {},
    {'dealStatus': None},
    {'dealStatus': 7},
    {'dealStatus': 'PENDING'},
)


def __test_amend_bracket_refused_confirm_read_is_an_unknown_outcome__(tmp_path, monkeypatch):
    """An API error code the venue answers the confirm GET with refuses the
    GET, not the PUT that already went out: the amend is of unknown
    disposition, never the venue refusing the write."""
    broker, store, _ = _make_broker(tmp_path, responses={
        ('positions/L1', 'put'): {'dealReference': 'am'},
    })
    broker.__class__ = _RestPathBroker
    broker.rest_endpoints = frozenset({('confirms/am', 'get')})
    monkeypatch.setattr(
        _HTTP_CLIENT, "get",
        lambda url, **kwargs: _MockHttpResponse(
            400, {'errorCode': 'error.validation.reference'}, {}),
    )
    with pytest.raises(OrderDispositionUnknownError) as excinfo:
        asyncio.run(broker.amend_bracket(
            'EURUSD', 'L1', side='sell',
            tp_price=1.2, sl_price=None, trail_offset=None, qty=1.0, coid='c1',
        ))
    assert isinstance(excinfo.value.__cause__, ExchangeOrderRejectedError)
    store.close()


def __test_rest_call_non_object_root_is_a_transport_fault__(monkeypatch):
    """A JSON body whose root is not an object carries no API verdict, like a
    body that is not JSON: on the broker path it maps to a connection fault,
    which every write site reads as an unknown outcome."""
    broker = _FakeBroker(config=_make_config())
    monkeypatch.setattr(
        _HTTP_CLIENT, "get", lambda url, **kwargs: _MockHttpResponse(200, [], {}),
    )
    with pytest.raises(CapitalComError) as excinfo:
        broker("positions", method="get")
    assert isinstance(broker._map_exception(excinfo.value), ExchangeConnectionError)


def __test_execute_entry_confirm_without_a_verdict_parks_as_unknown__(tmp_path):
    """A confirm that is neither ACCEPTED nor REJECTED, or an ACCEPTED one
    naming no deal, does not prove the entry: the dispatch parks for recovery
    instead of being journaled confirmed without a venue id."""
    for case, confirm in enumerate((*_NO_VERDICT_CONFIRMS,
                                    {'dealStatus': 'ACCEPTED', 'status': 'OPEN'})):
        broker, store, ctx = _make_broker(tmp_path / str(case), responses={
            ('positions', 'post'): {'dealReference': 'ref-nv'},
            ('confirms/ref-nv', 'get'): dict(confirm, level=1.1, size=1.0),
        })
        with pytest.raises(OrderDispositionUnknownError) as exc:
            asyncio.run(broker.execute_entry(_entry_envelope()))
        row = ctx.get_order(exc.value.client_order_id)
        assert row is not None and row.state == 'disposition_unknown', confirm
        store.close()


def __test_execute_entry_market_confirm_without_a_usable_fill_parks_as_unknown__(tmp_path):
    """An ACCEPTED market confirm whose level or size is missing, malformed,
    zero or negative proves the deal but not the fill: the dispatch parks for
    the snapshot-driven recovery instead of booking a zero price or the
    requested quantity."""
    bad_values = (None, 'garbage', 0, -1.0, float('nan'))
    cases = ([{'level': bad, 'size': 1.0} for bad in bad_values]
             + [{'level': 1.1, 'size': bad} for bad in bad_values])
    for case, fill in enumerate(cases):
        confirm = {'dealStatus': 'ACCEPTED', 'status': 'OPEN', 'dealId': 'deal-mf'}
        confirm.update({key: value for key, value in fill.items() if value is not None})
        broker, store, ctx = _make_broker(tmp_path / str(case), responses={
            ('positions', 'post'): {'dealReference': 'ref-mf'},
            ('confirms/ref-mf', 'get'): confirm,
        })
        with pytest.raises(OrderDispositionUnknownError) as exc:
            asyncio.run(broker.execute_entry(_entry_envelope()))
        row = ctx.get_order(exc.value.client_order_id)
        assert row is not None and row.state == 'disposition_unknown', fill
        assert row.filled_qty == 0.0, fill
        assert ctx.find_by_ref('deal_reference', 'ref-mf') is not None, fill
        store.close()


def __test_execute_entry_throttled_or_refused_confirm_read_parks_as_unknown__(tmp_path):
    """A throttle or a mapped API refusal on the confirm GET is about the GET:
    the POST may have landed, so the dispatch parks for recovery instead of
    escaping as a rate limit or a terminal reject."""
    for case, error in enumerate((
            ExchangeRateLimitError('error.too-many.requests', retry_after=1.0),
            ExchangeOrderRejectedError('error.validation.reference'),
    )):
        broker, store, ctx = _make_broker(tmp_path / str(case), responses={
            ('positions', 'post'): {'dealReference': 'ref-t'},
            ('error', 'confirms/ref-t', 'get'): error,
        })
        with pytest.raises(OrderDispositionUnknownError) as exc:
            asyncio.run(broker.execute_entry(_entry_envelope()))
        row = ctx.get_order(exc.value.client_order_id)
        assert row is not None and row.state == 'disposition_unknown'
        store.close()


def __test_parked_submission_confirm_without_a_verdict_stays_parked__(tmp_path):
    """The parked-submission retry takes a deal over only on an ACCEPTED
    confirm; a verdict-less one naming a deal leaves the row parked."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('confirms/o-ref-nv', 'get'): {'affectedDeals': [{'dealId': 'deal-W9'}]},
    })
    ctx.upsert_order('coid-limit', symbol='EURUSD', side='sell', qty=1.0,
                     state='disposition_unknown', pine_entry_id='S-OCA',
                     extras={'kind': 'working', 'order_type': 'limit',
                             'deal_reference': 'o-ref-nv'})
    ctx.add_ref('coid-limit', 'deal_reference', 'o-ref-nv')
    ctx.record_park(coid='coid-limit', key='S-OCA', kind='new')

    asyncio.run(_drain_agen(broker._reconcile_snapshot(
        {}, {'deal-W9': {'workingOrderData': {'dealId': 'deal-W9'}}},
    )))

    row = ctx.get_order('coid-limit')
    assert row is not None and row.state == 'disposition_unknown'
    assert row.exchange_order_id is None
    assert ctx.find_by_ref('deal_id', 'deal-W9') is None
    store.close()


def __test_parked_submission_throttled_confirm_read_does_not_abort_the_poll__(tmp_path):
    """A throttled confirm retry leaves the row parked for the next poll."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('error', 'confirms/o-ref-th', 'get'): ExchangeRateLimitError(
            'error.too-many.requests', retry_after=1.0),
    })
    ctx.upsert_order('coid-limit', symbol='EURUSD', side='sell', qty=1.0,
                     state='disposition_unknown', pine_entry_id='S-OCA',
                     extras={'kind': 'working', 'order_type': 'limit',
                             'deal_reference': 'o-ref-th'})
    ctx.add_ref('coid-limit', 'deal_reference', 'o-ref-th')
    ctx.record_park(coid='coid-limit', key='S-OCA', kind='new')

    asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))

    row = ctx.get_order('coid-limit')
    assert row is not None and row.state == 'disposition_unknown'
    store.close()


def __test_execute_exit_bracket_confirm_without_a_verdict_flips_legs_to_unknown__(tmp_path):
    """A bracket-attach confirm that is neither ACCEPTED nor REJECTED does not
    prove the protection landed: the legs go to ``disposition_unknown`` for
    the snapshot to resolve, as after an unreadable confirm."""
    for case, confirm in enumerate(_NO_VERDICT_CONFIRMS):
        broker, store, ctx = _make_broker(tmp_path / str(case), responses={
            ('positions/deal-L', 'put'): {'dealReference': 'attach-nv'},
            ('confirms/attach-nv', 'get'): confirm,
        })
        ctx.upsert_order(
            'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
            state='confirmed', pine_entry_id='Long',
            exchange_order_id='deal-L',
            extras={'kind': 'position', 'confirm_level': 1.17500},
        )
        env = DispatchEnvelope(
            intent=ExitIntent(
                pine_id='Bracket', from_entry='Long', symbol='EURUSD',
                side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
            ),
            run_tag='test', bar_ts_ms=1700000000000,
        )
        with pytest.raises(OrderDispositionUnknownError):
            asyncio.run(broker.execute_exit(env))
        for coid in (env.client_order_id('t'), env.client_order_id('s')):
            row = ctx.get_order(coid)
            assert row is not None and row.closed_ts_ms is None
            assert row.state == 'disposition_unknown', (confirm, row.state)
        store.close()


def __test_modify_exit_confirm_without_a_verdict_flips_legs_to_disposition_unknown__(
        tmp_path):
    """A modify-exit confirm that is neither ACCEPTED nor REJECTED does not
    prove the replacement bracket landed: the legs are parked for the
    snapshot, as after an unreadable confirm, and nothing is mirrored."""
    for case, confirm in enumerate(_NO_VERDICT_CONFIRMS):
        broker, store, ctx = _make_broker(tmp_path / str(case), responses={
            ('markets/EURUSD', 'get'): _rules_resp_with_snapshot(1.17500, 1.17502),
            ('positions/deal-L', 'put'): {'dealReference': 'amend-nv'},
            ('confirms/amend-nv', 'get'): confirm,
        })
        ctx.upsert_order(
            'coid-entry', symbol='EURUSD', side='buy', qty=1.0,
            state='confirmed', pine_entry_id='Long',
            exchange_order_id='deal-L',
            sl_level=1.17400, tp_level=1.17900,
            extras={'kind': 'position', 'confirm_level': 1.17500},
        )
        ctx.add_ref('coid-entry', 'deal_id', 'deal-L')
        ctx.upsert_order(
            'coid-tp-old', symbol='EURUSD', side='sell', qty=1.0,
            state='confirmed', pine_entry_id='Long', from_entry='Long',
            tp_level=1.17900,
            extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L',
                    'parent_coid': 'coid-entry'},
        )
        ctx.upsert_order(
            'coid-sl-old', symbol='EURUSD', side='sell', qty=1.0,
            state='confirmed', pine_entry_id='Long', from_entry='Long',
            sl_level=1.17400,
            extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                    'parent_coid': 'coid-entry'},
        )
        old_env = DispatchEnvelope(
            intent=ExitIntent(
                pine_id='Bracket', from_entry='Long', symbol='EURUSD',
                side='sell', qty=1.0, tp_price=1.17900, sl_price=1.17400,
            ),
            run_tag='test', bar_ts_ms=1700000000000,
        )
        new_env = DispatchEnvelope(
            intent=ExitIntent(
                pine_id='Bracket', from_entry='Long', symbol='EURUSD',
                side='sell', qty=1.0, tp_price=1.18000, sl_price=1.17300,
            ),
            run_tag='test', bar_ts_ms=1700000000000,
        )
        with pytest.raises(OrderDispositionUnknownError):
            asyncio.run(broker.modify_exit(old_env, new_env))
        for coid in ('coid-tp-old', 'coid-sl-old'):
            row = ctx.get_order(coid)
            assert row is not None and row.state == 'disposition_unknown', confirm
            assert row.closed_ts_ms is None
        store.close()


def __test_execute_cancel_bracket_leg_confirm_without_a_verdict_keeps_the_leg__(tmp_path):
    """A bracket-leg clear whose confirm is neither ACCEPTED nor REJECTED does
    not prove the level is gone: the cancel is of unknown disposition and the
    leg row stays live, so a level the venue may still hold is never
    forgotten."""
    for case, confirm in enumerate(_NO_VERDICT_CONFIRMS):
        broker, store, ctx = _make_broker(tmp_path / str(case), responses={
            ('positions/deal-L', 'put'): {'dealReference': 'cxl-nv'},
            ('confirms/cxl-nv', 'get'): confirm,
        })
        ctx.upsert_order('coid-tp', symbol='EURUSD', side='sell', qty=1.0,
                         state='confirmed', pine_entry_id='Long',
                         from_entry='Long',
                         extras={'leg_kind': 'tp', 'parent_deal_id': 'deal-L'})
        env = DispatchEnvelope(
            intent=CancelIntent(pine_id='Long', symbol='EURUSD',
                                from_entry='Long'),
            run_tag='test', bar_ts_ms=1700000000000,
        )
        with pytest.raises(OrderDispositionUnknownError):
            asyncio.run(broker.execute_cancel(env))
        row = ctx.get_order('coid-tp')
        assert row is not None and row.closed_ts_ms is None, confirm
        store.close()


def __test_trailing_monitor_refused_confirm_read_stays_pending__(tmp_path):
    """An API error on the activation's confirm GET does not escape the
    monitor: the activation is not proven, so the row stays ``pending`` and
    the next tick retries it."""
    broker, store, ctx = _make_broker(tmp_path, responses={
        ('positions/deal-L', 'put'): {'dealReference': 'ref-api'},
        ('error', 'confirms/ref-api', 'get'): CapitalComApiError(
            'API error occured: error.service.unavailable',
            error_code='error.service.unavailable'),
    })
    ctx.upsert_order('sl-coid', symbol='EURUSD', side='sell', qty=1.0,
                     state='confirmed', pine_entry_id='Long',
                     from_entry='Long', trailing_distance=0.005,
                     extras={'leg_kind': 'sl', 'parent_deal_id': 'deal-L',
                             'trail_state': 'pending',
                             'trail_activation_price': 1.15})
    positions = {'deal-L': {
        'market': {'epic': 'EURUSD', 'bid': 1.1502, 'offer': 1.1504},
        'position': {'trailingStop': False},
    }}

    asyncio.run(broker._trailing_activation_monitor(positions))
    row = ctx.get_order('sl-coid')
    assert row is not None and (row.extras or {}).get('trail_state') == 'pending'
    store.close()


def __test_vanished_closing_row_is_not_priced_from_an_unproven_confirm__(tmp_path):
    """The close price comes from the confirm only on an ACCEPTED verdict with
    a finite, positive level; a verdict-less, unpriced or unreadable confirm
    falls back to the live mid."""
    market = dict(_RULES_RESP)
    market['snapshot'] = {'bid': 1.2000, 'offer': 1.2002}
    cases: tuple[dict, ...] = (
        {('confirms/c-ref', 'get'): {'level': 1.2345}},
        {('confirms/c-ref', 'get'): {'dealStatus': 'ACCEPTED', 'level': 'NaN'}},
        {('confirms/c-ref', 'get'): {'dealStatus': 'ACCEPTED', 'level': 'garbage'}},
        {('error', 'confirms/c-ref', 'get'): ExchangeRateLimitError(
            'error.too-many.requests', retry_after=1.0)},
    )
    for case, confirm in enumerate(cases):
        broker, store, ctx = _make_broker(tmp_path / str(case), responses={
            ('markets/EURUSD', 'get'): market,
            **confirm,
        })
        _seed_closing_position(ctx, close_ref='c-ref')
        events = asyncio.run(_drain_agen(broker._reconcile_snapshot({}, {})))
        assert len(events) == 1, confirm
        assert events[0].fill_price == pytest.approx(1.2001), confirm
        payloads = _event_payloads(ctx, 'closing_row_vanished_close_yielded')
        assert payloads[0]['price_source'] == 'mid_proxy'
        store.close()
