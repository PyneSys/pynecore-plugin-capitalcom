"""
@pyne

Closes of the run's own position that the venue executed while no process ran.

The startup pass folds them into the journal (the exposure cursor, the booked
closes, the processed activities), so no poll ever reads them again, and the
engine adopts the venue size that already holds them. The engine still has the
trades they closed in the statistics it restored, so each own, venue or dealing
desk close is recorded with its judging and delivered flagged
``journaled_before_restart`` ahead of every other event, at every start, until
the engine holds its receipt. Someone else's close is reported, never
delivered; a close the startup snapshot does not hold yet is the poll's.
"""
import asyncio
import json
import time
from datetime import UTC, datetime

import pytest

from pynecore.core.broker.models import LegType, OrderType
from pynecore.core.broker.run_identity import RunIdentity
from pynecore.core.broker.storage import BrokerStore, FillReceipt, RunContext

from pynecore_capitalcom import CapitalCom, CapitalComConfig
from pynecore_capitalcom.helpers import (
    EXTRAS_KEY_ENTRY_PRICE_PENDING,
    EXTRAS_KEY_OWN_CLOSES,
    STARTUP_CLOSE_FILL_EVENT,
    _parse_iso_timestamp,
)
from pynecore_capitalcom.models import _activity_fingerprint


def main():
    pass


_RULES_RESP = {
    'dealingRules': {
        'minStepDistance': {'value': 0.01},
        'minSizeIncrement': {'value': 0.01},
        'minDealSize': {'value': 0.01},
        'minNormalStopOrLimitDistance': {'value': 0.0001},
    },
    'instrument': {'lotSize': 0.01},
}


class _FakeBroker(CapitalCom):
    """Capital.com plugin with canned per-endpoint responses."""

    def __init__(self, *, responses):
        super().__init__(config=CapitalComConfig(demo=True, user_email='test@example.com',
                                                 api_key='k', api_password='p'))
        self._responses: dict = responses
        self._calls: list = []

    def _fake_response(self, endpoint, *, data=None, method='post'):
        self._calls.append((endpoint, method, data))
        return self._responses.get((endpoint, method), {})

    def _call_serialized_write(self, endpoint, *, data=None, method='post'):
        return self._fake_response(endpoint, data=data, method=method)

    async def _call(self, endpoint, *, data=None, method='post'):
        return self._fake_response(endpoint, data=data, method=method)


def _open(tmp_path) -> tuple[BrokerStore, RunContext]:
    store = BrokerStore(tmp_path / 'broker.sqlite', plugin_name=CapitalCom.plugin_name)
    identity = RunIdentity(strategy_id='test', symbol='EURUSD', timeframe='60',
                           account_id='acc', label=None)
    return store, store.open_run(identity, script_source='// test')


def _start(ctx: RunContext, *, positions, activities) -> tuple[_FakeBroker, list]:
    """A fresh process of the run through its startup passes, as ``connect`` runs them."""
    broker = _FakeBroker(responses={
        ('markets/EURUSD', 'get'): _RULES_RESP,
        ('positions', 'get'): {'positions': positions},
        ('workingorders', 'get'): {'workingOrders': []},
        ('history/activity', 'get'): {'activities': activities},
    })
    broker.symbol = 'EURUSD'
    broker._account_id = 'capitalcom-demo-test-account'
    broker.store_ctx = ctx
    broker._level_edit_settle_s = 0.0
    latched: list = []
    broker.quarantine_sink = lambda reason, context, *, kind, cause=None: latched.append(
        (reason, context, kind))
    asyncio.run(broker._load_activity_cursor_from_events())
    broker._send_pending_manual_close_reports()
    broker._reload_netting_pending()
    asyncio.run(broker._recover_in_flight_submissions())
    return broker, latched


def _restart(store: BrokerStore, ctx: RunContext, **venue) -> tuple[_FakeBroker, RunContext]:
    """The next process instance of the same run starts over the same store."""
    ctx.close()
    identity = RunIdentity(strategy_id='test', symbol='EURUSD', timeframe='60',
                           account_id='acc', label=None)
    fresh_ctx = store.open_run(identity, script_source='// test')
    broker, _latched = _start(fresh_ctx, **venue)
    return broker, fresh_ctx


def _seed_position(ctx, *, coid='coid-entry', deal_id='deal-L', qty=2.0, side='buy',
                   extras=None):
    """A filled bot position row, as the entry path leaves it."""
    ctx.upsert_order(coid, symbol='EURUSD', side=side, qty=qty, filled_qty=qty,
                     state='confirmed', pine_entry_id='Long', intent_key='Long',
                     exchange_order_id=deal_id,
                     extras={'kind': 'position', 'entry_filled_at': time.time(),
                             **(extras or {})})
    ctx.add_ref(coid, 'deal_id', deal_id)


def _raw(deal_id, direction, size):
    """One ``GET /positions`` row on EURUSD."""
    return {'market': {'epic': 'EURUSD', 'bid': 1.111, 'offer': 1.113},
            'position': {'dealId': deal_id, 'direction': direction, 'size': size,
                         'createdDateUTC': '2026-10-15T10:00:00.000'}}


def _now_iso(offset_s: float = 0.0) -> str:
    stamp = datetime.fromtimestamp(time.time() + offset_s, UTC)
    return stamp.strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3]


def _close_activity(*, source='SL', size=2.0, level: float | None = 1.12, offset_s=-30.0):
    details: dict = {'direction': 'SELL', 'size': size}
    if level is not None:
        details['level'] = level
    return {'dateUTC': _now_iso(offset_s), 'dealId': 'deal-L', 'type': 'POSITION',
            'status': 'EXECUTED', 'source': source, 'epic': 'EURUSD', 'details': details}


def _records(ctx) -> list[dict]:
    return [payload for _ik, _coid, _oid, payload
            in ctx.iter_events_by_kind_for_run_id(STARTUP_CLOSE_FILL_EVENT)]


def _events(ctx, kind: str) -> list[dict]:
    return [json.loads(row['payload'] or '{}') for row in ctx._store._conn.execute(
        "SELECT payload FROM events WHERE run_instance_id = ? AND kind = ? ORDER BY id",
        (ctx.run_instance_id, kind))]


async def _first_of_poll(broker):
    """The first event the order stream yields, the poll then abandoned at that yield."""
    stream = broker._poll_once()
    try:
        return await anext(stream)
    finally:
        await stream.aclose()


def __test_a_stop_that_flattened_the_position_while_down_reaches_the_engine__(tmp_path):
    """The stop closed the whole deal: its fill goes out flagged, as the poll would build it."""
    store, ctx = _open(tmp_path)
    _seed_position(ctx)
    stop = _close_activity(level=1.0995)

    broker, latched = _start(ctx, positions=[], activities=[stop])

    assert latched == []
    assert ctx.get_order('coid-entry').closed_ts_ms is not None, "the orphan pass still retires"
    [event] = broker._restart_held_closes
    assert event.journaled_before_restart
    assert event.event_type == 'filled'
    assert event.fill_id == _activity_fingerprint(stop)
    assert (event.order.side, event.fill_qty, event.journal_fill_qty, event.fill_price) == (
        'sell', 2.0, 2.0, 1.0995)
    assert (event.pine_id, event.from_entry, event.leg_type) == ('Long', None, LegType.STOP_LOSS)
    assert (event.order.id, event.order.client_order_id) == ('deal-L', 'coid-entry')
    assert event.order.order_type is OrderType.MARKET
    assert event.timestamp == pytest.approx(_parse_iso_timestamp(stop['dateUTC']), abs=1e-3)
    assert event.order.timestamp == event.timestamp
    assert event.fee == 0.0

    # Ahead of every read of the poll; a stream abandoned at that yield
    # delivers it again, and one that resumes delivers it once.
    assert broker._calls[-1][0] == 'history/activity'
    calls = len(broker._calls)
    assert asyncio.run(_first_of_poll(broker)) is event
    assert len(broker._calls) == calls, "no venue read before the inherited close"
    assert asyncio.run(_first_of_poll(broker)) is event

    async def whole_poll():
        return [e async for e in broker._poll_once()]

    assert [e for e in asyncio.run(whole_poll()) if e.journaled_before_restart] == [event]
    assert broker._restart_held_closes == []
    assert [e for e in asyncio.run(whole_poll()) if e.journaled_before_restart] == []
    store.close()


@pytest.mark.parametrize('source, verdict, leg', [
    ('TP', 'venue', LegType.TAKE_PROFIT),
    ('CLOSE_OUT', 'venue', LegType.CLOSE),
    ('SYSTEM', 'venue', LegType.CLOSE),
    ('DEALER', 'dealer', LegType.CLOSE),
])
def __test_a_venue_or_dealing_desk_close_while_down_reaches_the_engine__(
        tmp_path, source, verdict, leg):
    store, ctx = _open(tmp_path)
    _seed_position(ctx)
    close = _close_activity(source=source)

    broker, _latched = _start(ctx, positions=[], activities=[close])

    [event] = broker._restart_held_closes
    assert (event.leg_type, event.fill_qty, event.journaled_before_restart) == (leg, 2.0, True)
    [record] = _records(ctx)
    assert record['verdict'] == verdict
    store.close()


def __test_an_own_close_sent_before_the_stop_reaches_the_engine_once__(tmp_path):
    """The bot's own DELETE left before the process stopped; its activity came after."""
    store, ctx = _open(tmp_path)
    sent_at = time.time() - 40.0
    _seed_position(ctx, extras={EXTRAS_KEY_OWN_CLOSES: [
        {'full': True, 'size': None, 'sent_at': sent_at, 'done_at': sent_at + 20.0,
         'matched': []}]})
    close = _close_activity(source='USER')

    broker, latched = _start(ctx, positions=[], activities=[close])

    assert latched == [], "the bot's own close is no intervention"
    [event] = broker._restart_held_closes
    assert (event.leg_type, event.fill_qty, event.fill_price) == (LegType.CLOSE, 2.0, 1.12)
    assert [r['verdict'] for r in _records(ctx)] == ['own']
    store.close()


def __test_a_partial_close_the_snapshot_holds_reaches_the_engine_and_the_rest_stays__(tmp_path):
    """The venue still lists 1.5 of the 2.0: the 0.5 close is the adopted size's own."""
    store, ctx = _open(tmp_path)
    _seed_position(ctx)
    close = _close_activity(source='SYSTEM', size=0.5, level=1.13)

    broker, _latched = _start(ctx, positions=[_raw('deal-L', 'BUY', 1.5)], activities=[close])

    row = ctx.get_order('coid-entry')
    assert row.closed_ts_ms is None and row.filled_qty == pytest.approx(1.5)
    [event] = broker._restart_held_closes
    assert (event.leg_type, event.fill_qty, event.journal_fill_qty, event.fill_price) == (
        LegType.CLOSE, 0.5, 0.5, 1.13)
    assert event.journaled_before_restart
    store.close()


def __test_a_close_the_startup_snapshot_does_not_hold_is_left_to_the_poll__(tmp_path):
    """The snapshot still lists the full size: the poll books the close as any other."""
    store, ctx = _open(tmp_path)
    _seed_position(ctx)
    close = _close_activity(source='SYSTEM', size=0.5, offset_s=-1.0)

    broker, _latched = _start(ctx, positions=[_raw('deal-L', 'BUY', 2.0)], activities=[close])

    assert broker._restart_held_closes == []
    assert _records(ctx) == []
    store.close()


def __test_a_process_that_stopped_before_the_engine_took_the_close_owes_it_still__(tmp_path):
    """Judged, recorded and consumed by one process, received by none: the next start sends it
    again, flagged, until the engine's receipt exists; then never again."""
    store, ctx = _open(tmp_path)
    _seed_position(ctx)
    stop = _close_activity()
    venue = {'positions': [], 'activities': [stop]}

    first, _latched = _start(ctx, **venue)
    [owed] = first._restart_held_closes

    second, ctx = _restart(store, ctx, **venue)
    assert _events(ctx, 'startup_close_accounted') == [], "the close is not judged twice"
    [again] = second._restart_held_closes
    assert again.journaled_before_restart
    assert (again.fill_id, again.fill_qty, again.fill_price, again.timestamp) == (
        owed.fill_id, owed.fill_qty, owed.fill_price, owed.timestamp)
    assert (again.pine_id, again.leg_type, again.order.side) == (
        owed.pine_id, owed.leg_type, owed.order.side)
    assert len(_records(ctx)) == 1, "one record per close, whatever the restarts"

    ctx.record_fill_receipts([FillReceipt(again.fill_id or '', booked=True, fee=0.0)])
    third, ctx = _restart(store, ctx, **venue)
    assert third._restart_held_closes == []
    store.close()


def __test_a_close_the_engine_took_before_a_restart_is_not_delivered_again__(tmp_path):
    """The poll booked the close and the engine took it: a later start sends nothing."""
    store, ctx = _open(tmp_path)
    _seed_position(ctx)
    stop = _close_activity(offset_s=-20.0)
    live, _latched = _start(ctx, positions=[_raw('deal-L', 'BUY', 2.0)], activities=[])

    async def poll():
        return [event async for event in live._process_activity([stop], {})]

    [booked] = asyncio.run(poll())
    assert not booked.journaled_before_restart
    ctx.record_fill_receipts([FillReceipt(booked.fill_id or '', booked=True, fee=0.0)])

    restarted, ctx = _restart(store, ctx, positions=[], activities=[stop])
    assert restarted._restart_held_closes == []
    assert _records(ctx) == []
    store.close()


def __test_a_recorded_close_the_engine_received_is_not_delivered_again__(tmp_path):
    """The receipt exists before the next start reads the record: nothing goes out."""
    store, ctx = _open(tmp_path)
    _seed_position(ctx)
    stop = _close_activity()
    first, _latched = _start(ctx, positions=[], activities=[stop])
    [owed] = first._restart_held_closes
    ctx.record_fill_receipts([FillReceipt(owed.fill_id or '', booked=True, fee=0.0)])

    second, ctx = _restart(store, ctx, positions=[], activities=[stop])
    assert second._restart_held_closes == []
    store.close()


def __test_someone_elses_close_while_down_is_reported_and_not_delivered__(tmp_path):
    """No own close explains the USER close: an intervention, never the run's fill."""
    store, ctx = _open(tmp_path)
    _seed_position(ctx)
    close = _close_activity(source='USER')

    broker, latched = _start(ctx, positions=[], activities=[close])

    assert len(latched) == 1
    assert [r['verdict'] for r in _events(ctx, 'startup_close_accounted')] == ['foreign']
    assert broker._restart_held_closes == []
    assert _records(ctx) == []
    store.close()


def __test_an_unpriced_close_while_down_is_not_delivered__(tmp_path):
    """No source prices the close: a fill at no price is never sent."""
    store, ctx = _open(tmp_path)
    _seed_position(ctx)
    close = _close_activity(source='CLOSE_OUT', level=None)

    broker, _latched = _start(ctx, positions=[], activities=[close])

    assert [r['verdict'] for r in _events(ctx, 'startup_close_accounted')] == ['venue']
    assert broker._restart_held_closes == []
    assert _records(ctx) == []
    store.close()


@pytest.mark.parametrize('unbooked', ['price_pending', 'empty_cursor'])
def __test_the_close_of_an_entry_the_engine_never_took_is_not_delivered__(tmp_path, unbooked):
    """The entry is queued for its price, or its exposure cursor is empty: no restored trade
    is the close's."""
    store, ctx = _open(tmp_path)
    if unbooked == 'price_pending':
        _seed_position(ctx, extras={'entry_filled_at': None,
                                    EXTRAS_KEY_ENTRY_PRICE_PENDING: _now_iso(-60.0)})
    else:
        _seed_position(ctx)
        ctx.upsert_order('coid-entry', filled_qty=0.0)
    close = _close_activity(source='SL')

    broker, _latched = _start(ctx, positions=[], activities=[close])

    assert broker._restart_held_closes == []
    assert _records(ctx) == []
    store.close()


@pytest.mark.parametrize('broken', ['fill_price', 'fill_qty', 'fill_id', 'leg_type'])
def __test_a_record_without_a_deliverable_fill_is_skipped__(tmp_path, broken):
    """A record that names no price, quantity, fill id or close leg sends nothing."""
    store, ctx = _open(tmp_path)
    _seed_position(ctx)
    first, _latched = _start(ctx, positions=[], activities=[_close_activity()])
    [record] = _records(ctx)
    ctx.log_event(STARTUP_CLOSE_FILL_EVENT, exchange_order_id='deal-L', payload={
        **record, 'fill_id': f"{record['fill_id']}-broken",
        broken: 'entry' if broken == 'leg_type' else (None if broken == 'fill_id' else 0.0)})
    ctx.record_fill_receipts([FillReceipt(record['fill_id'], booked=True, fee=0.0)])

    second, ctx = _restart(store, ctx, positions=[], activities=[])
    assert second._restart_held_closes == []
    store.close()


def __test_a_reconnect_queues_nothing__(tmp_path):
    """A reconnect's engine never re-adopts the venue size: no close goes out flagged."""
    store, ctx = _open(tmp_path)
    _seed_position(ctx)
    stop = _close_activity()
    first, _latched = _start(ctx, positions=[], activities=[stop])
    first._restart_held_closes.clear()
    first._connection_generation = 1

    asyncio.run(first._recover_in_flight_submissions())

    assert first._restart_held_closes == []
    store.close()
