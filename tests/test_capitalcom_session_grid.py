"""
@pyne

4-hour, daily and weekly bars cut by the trading day: the grid itself, the download, the
rebuild of a file that holds the venue's UTC-cut bars, and the live feed.

The venue is a synthetic hourly forex book. Its longer timeframes are cut by the UTC clock,
as Capital.com cuts them, so a test fails when a venue bar slips into the result.
"""
import asyncio
from datetime import UTC, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
import websockets

import pynecore_capitalcom.provider as provider_module
import pynecore_capitalcom.streaming as streaming_module
from pynecore.core.ohlcv import OHLCVReader
from pynecore.core.syminfo import SymInfo, SymInfoAnchor, SymInfoInterval, SymInfoSession
from pynecore.types.ohlcv import AskOHLC, OHLCV
from pynecore_capitalcom import CapitalCom, CapitalComConfig
from pynecore_capitalcom.exceptions import HistoricalPricesNotFoundError
from pynecore_capitalcom.grid import DAY_MS, HOUR_MS, SessionGrid, merge_bars, needs_session_grid

__test_helper_NY = ZoneInfo('America/New_York')
__test_helper_STEP = {'MINUTE_30': HOUR_MS // 2, 'HOUR': HOUR_MS, 'HOUR_4': 4 * HOUR_MS,
                      'DAY': DAY_MS, 'WEEK': 7 * DAY_MS}


def main():
    pass


def __test_helper_ms(*wall, tz=UTC):
    return int(datetime(*wall, tzinfo=tz).timestamp() * 1000)


def __test_helper_info(ticker='EURUSD', kind='forex', rows=None, anchors=()):
    """Symbol info in New York time; the default table is forex with its 5-minute pause."""
    if rows is None:
        rows = [(6, time(17, 0), time(16, 59, 50)),
                *((day, time(17, 5), time(16, 59, 50)) for day in range(4))]
    return SymInfo(
        prefix='CAPITALCOM', description=ticker, ticker=ticker, currency='USD',
        basecurrency=None, period='1D', type=kind, volumetype='tick', mintick=0.00001,
        pricescale=100000, minmove=1, pointvalue=1.0, mincontract=1.0,
        opening_hours=[SymInfoInterval(day, start, end) for day, start, end in rows],
        session_starts=[SymInfoSession(day, start) for day, start, _end in rows],
        session_ends=[SymInfoSession((day + (end <= start)) % 7, end) for day, start, end in rows],
        session_anchors=[SymInfoAnchor(day, opened) for day, opened in anchors],
        timezone='US/Eastern')


def __test_helper_book(start_ms, end_ms, step_ms=HOUR_MS, trades=None):
    """Bars whose prices name their time, in the forex week unless ``trades`` says otherwise."""
    def forex(wall):
        minutes = wall.weekday() * 1440 + wall.hour * 60
        return minutes < 4 * 1440 + 17 * 60 or minutes >= 6 * 1440 + 17 * 60

    book = []
    for stamp in range(start_ms, end_ms, step_ms):
        if (trades or forex)(datetime.fromtimestamp(stamp / 1000, __test_helper_NY)):
            base = 1.0 + (stamp // step_ms % 997) / 1000
            book.append(OHLCV(stamp, base, base + 0.002, base - 0.003, base + 0.001, 10.0,
                              ask=AskOHLC(base + 0.01, base + 0.012, base + 0.007, base + 0.011)))
    return book


def __test_helper_merge(pieces, open_of):
    merged = []
    for piece in pieces:
        opened = open_of(piece.timestamp)
        if merged and merged[-1].timestamp == opened:
            merged[-1] = merge_bars(merged[-1], piece, opened)
        else:
            merged.append(merge_bars(None, piece, opened))
    return merged


def __test_helper_trading_day_open(stamp):
    """17:00 New York at or before a moment: the open of its forex day."""
    wall = datetime.fromtimestamp(stamp / 1000, __test_helper_NY)
    day = wall.date() if wall.hour >= 17 else wall.date() - timedelta(days=1)
    return int(datetime.combine(day, time(17), __test_helper_NY).timestamp() * 1000)


class __test_helper_Venue(CapitalCom):
    """Capital.com with a synthetic history and no network."""

    def __init__(self, timeframe, book, ohlcv_dir=None, reaches_from=0, info=None):
        super().__init__(symbol='EURUSD', timeframe=timeframe, ohlcv_dir=ohlcv_dir,
                         config=CapitalComConfig(user_email='a@b.c', api_key='k', api_password='p'))
        self.book = book
        self.reaches_from = reaches_from
        self.now_ms = book[-1].timestamp + HOUR_MS
        self._sym_info = info or globals()['__test_helper_info']()
        self.cst_token = self.security_token = 'token'
        self.asked = []

    def get_symbol_info(self, force_update=False):
        return self._sym_info

    def get_historical_prices(self, time_from=None, time_to=None, limit=1000, resolution=None):
        resolution = resolution or self.xchg_timeframe
        self.asked.append(resolution)
        step = globals()['__test_helper_STEP'][resolution]
        source = [bar for bar in self.book if bar.timestamp <= self.now_ms]
        if step <= HOUR_MS:
            bars = [bar for bar in source if bar.timestamp >= self.reaches_from]
        else:
            shift = 3 * DAY_MS if resolution == 'WEEK' else 0
            bars = globals()['__test_helper_merge'](
                source, lambda stamp: (stamp + shift) // step * step - shift)
        start = int(time_from.replace(tzinfo=UTC).timestamp() * 1000)
        page = [bar for bar in bars if start <= bar.timestamp < start + limit * step][:limit]
        if not page:
            raise HistoricalPricesNotFoundError('error.prices.not-found')
        return {'prices': [{
            'snapshotTimeUTC': datetime.fromtimestamp(bar.timestamp / 1000, UTC).strftime('%Y-%m-%dT%H:%M:%S'),
            **{f'{side}Price': {'bid': getattr(bar, side), 'ask': getattr(bar.ask, side)}
               for side in ('open', 'high', 'low', 'close')},
            'lastTradedVolume': bar.volume} for bar in page]}


def __test_helper_stored(provider):
    with OHLCVReader(provider.ohlcv_path) as reader:
        return list(reader)


def __test_helper_values(bars):
    return [(bar.timestamp, *(round(value, 5) for value in bar[1:6])) for bar in bars]


@pytest.fixture
def __test_helper_clock(monkeypatch):
    def freeze(provider):
        monkeypatch.setattr(provider_module, 'epoch_time', lambda: provider.now_ms / 1000)
        monkeypatch.setattr(streaming_module, 'epoch_time', lambda: provider.now_ms / 1000)
    return freeze


# Three weeks around the end of New York's summer time (2026-11-01)
__test_helper_FROM = __test_helper_ms(2026, 10, 18, 17, tz=__test_helper_NY)
__test_helper_TO = __test_helper_ms(2026, 11, 13, 17, tz=__test_helper_NY)


def __test_needs_session_grid__():
    """Only the timeframes the venue cuts elsewhere than TradingView are built."""
    assert all(needs_session_grid('EURUSD', timeframe) for timeframe in ('240', '1D', '1W'))
    assert not any(needs_session_grid('EURUSD', timeframe) for timeframe in ('1', '5', '15', '30', '60'))
    assert not any(needs_session_grid('BTCUSD', timeframe) for timeframe in ('1', '30', '60'))
    assert needs_session_grid('AAPL', '60') and not needs_session_grid('AAPL', '30')


def __test_daily_bars_follow_the_trading_day__(tmp_path, __test_helper_clock):
    """A forex week has five daily bars, opened at 17:00 New York on both sides of the
    clock change; the forming one is left out."""
    provider = __test_helper_Venue('1D', __test_helper_book(__test_helper_FROM, __test_helper_TO), tmp_path)
    provider.now_ms = __test_helper_ms(2026, 11, 12, 12, tz=__test_helper_NY)
    __test_helper_clock(provider)
    with provider:
        provider.download_ohlcv(datetime(2026, 10, 18, 12), datetime(2026, 12, 1))
    expected = __test_helper_merge(provider.book, __test_helper_trading_day_open)[:-2]
    got = __test_helper_stored(provider)
    assert __test_helper_values(got) == __test_helper_values(expected)
    walls = [datetime.fromtimestamp(bar.timestamp / 1000, __test_helper_NY) for bar in got]
    assert {wall.hour for wall in walls} == {17}
    assert {wall.weekday() for wall in walls} == {6, 0, 1, 2, 3}
    assert got[0].ask is not None and round(got[0].ask.close - got[0].close, 5) == 0.01
    assert set(provider.asked) == {'HOUR'}


def __test_four_hour_and_weekly_bars__(tmp_path, __test_helper_clock):
    """4-hour bars start at the trading day's open, weekly ones on Sunday evening."""
    book = __test_helper_book(__test_helper_FROM, __test_helper_TO)
    for timeframe in ('240', '1W'):
        provider = __test_helper_Venue(timeframe, book, tmp_path)
        __test_helper_clock(provider)
        with provider:
            provider.download_ohlcv(datetime(2026, 10, 18, 12), datetime(2026, 12, 1))

        def open_of(stamp):
            day = __test_helper_trading_day_open(stamp)
            if timeframe == '240':
                return day + (stamp - day) // (4 * HOUR_MS) * 4 * HOUR_MS
            wall = datetime.fromtimestamp(day / 1000, __test_helper_NY)
            sunday = wall.date() - timedelta(days=(wall.weekday() + 1) % 7)
            return int(datetime.combine(sunday, time(17), __test_helper_NY).timestamp() * 1000)

        assert (__test_helper_values(__test_helper_stored(provider))
                == __test_helper_values(__test_helper_merge(book, open_of)))


def __test_end_date_inside_a_bar__(tmp_path, __test_helper_clock):
    """A past end date does not cut the bar it falls in."""
    book = __test_helper_book(__test_helper_FROM, __test_helper_TO)
    provider = __test_helper_Venue('1D', book, tmp_path)
    __test_helper_clock(provider)
    with provider:
        provider.download_ohlcv(datetime(2026, 10, 18, 12), datetime(2026, 10, 21, 12))
    expected = __test_helper_merge(book, __test_helper_trading_day_open)[:3]
    assert __test_helper_values(__test_helper_stored(provider)) == __test_helper_values(expected)


def __test_venue_bars_before_the_hourly_history__(tmp_path, __test_helper_clock):
    """Where the hourly history does not reach, the venue's days stand in on the trading
    day they cover most of: Sunday's two hours go into Monday."""
    book = __test_helper_book(__test_helper_FROM, __test_helper_TO)
    reaches = __test_helper_ms(2026, 11, 4, 3)
    provider = __test_helper_Venue('1D', book, tmp_path, reaches_from=reaches)
    __test_helper_clock(provider)
    with provider:
        provider.download_ohlcv(datetime(2026, 10, 18, 12), datetime(2026, 12, 1))
    got = __test_helper_stored(provider)
    full = __test_helper_merge(book, __test_helper_trading_day_open)
    assert [bar.timestamp for bar in got] == [bar.timestamp for bar in full]
    # The first day the hourly bars cover whole
    whole = next(i for i, bar in enumerate(full) if bar.timestamp >= reaches)
    assert __test_helper_values(got[whole:]) == __test_helper_values(full[whole:])


def __test_utc_cut_file_is_rebuilt__(tmp_path, __test_helper_clock):
    """Continuing a file of the venue's own UTC days turns the whole file into trading
    days, the part older than the hourly history included."""
    book = __test_helper_book(__test_helper_FROM, __test_helper_TO)
    provider = __test_helper_Venue('1D', book, tmp_path, reaches_from=__test_helper_ms(2026, 10, 28))
    __test_helper_clock(provider)
    old = __test_helper_merge([bar for bar in book if bar.timestamp < __test_helper_ms(2026, 11, 6)],
                              lambda stamp: stamp // DAY_MS * DAY_MS)
    with provider:
        provider.save_ohlcv_data(old)
    with provider as writer:
        provider.resume_timestamp = writer.end_timestamp
        provider.download_ohlcv(datetime.fromtimestamp(writer.end_timestamp / 1000, UTC), datetime(2026, 12, 1))
        provider.resume_timestamp = None
    full = __test_helper_merge(book, __test_helper_trading_day_open)
    got = __test_helper_stored(provider)
    assert [bar.timestamp for bar in got] == [bar.timestamp for bar in full]
    assert __test_helper_values(got[9:]) == __test_helper_values(full[9:])

    # Continued again, it is an ordinary file: nothing is stored twice or rebuilt
    asked = len(provider.asked)
    with provider as writer:
        provider.resume_timestamp = writer.end_timestamp
        provider.download_ohlcv(datetime.fromtimestamp(writer.end_timestamp / 1000, UTC), datetime(2026, 12, 1))
        provider.resume_timestamp = None
    assert __test_helper_stored(provider) == got
    assert len(provider.asked) - asked <= 2


def __test_measured_share_session__():
    """A share with a measured TradingView session: the day has the exchange's hours only,
    hourly bars start at half past, both from half-hour bars."""
    rows = [(day, time(20, 0), time(19, 55)) for day in (6, 0, 1, 2, 3)]
    info = __test_helper_info('AAPL', 'stock', rows, [(day, time(9, 30)) for day in range(5)])
    start = __test_helper_ms(2026, 11, 16, 20, tz=__test_helper_NY)
    book = __test_helper_book(start, start + DAY_MS, HOUR_MS // 2, trades=lambda wall: True)
    opened = __test_helper_ms(2026, 11, 17, 9, 30, tz=__test_helper_NY)

    daily = SessionGrid(info, '1D')
    assert daily.source == '30'
    regular = [bar for bar in book if opened <= bar.timestamp < opened + 13 * HOUR_MS // 2]
    assert daily.build(book) == __test_helper_merge(regular, lambda stamp: opened)
    assert daily.end_of(opened) == opened + 13 * HOUR_MS // 2

    hourly = SessionGrid(info, '60')
    assert {bar.timestamp % HOUR_MS for bar in hourly.build(book)[1:-1]} == {HOUR_MS // 2}


def __test_market_of_another_region_off_its_table__():
    """An hour outside the hours counts to the session next to it, so a week in which only
    one region changed its clocks has no extra day."""
    rows = [(day, time(2, 0), time(16, 0)) for day in range(5)]
    grid = SessionGrid(__test_helper_info('DE40', 'index', rows), '1D')
    opened = __test_helper_ms(2026, 11, 17, 2, tz=__test_helper_NY)
    assert grid.open_of_piece(opened - HOUR_MS) == opened
    assert grid.open_of_piece(opened + 14 * HOUR_MS) == opened


def __test_bar_close_follows_the_clock_change__():
    """A day of a market open all week lasts 25 hours when the clocks go back; the clock
    timeframes keep their length."""
    rows = [(day, time(17, 0), time(17, 0)) for day in range(7)]
    info = __test_helper_info('BTCUSD', 'crypto', rows, [(day, time(17, 0)) for day in range(7)])
    provider = __test_helper_Venue('1D', __test_helper_book(__test_helper_FROM, __test_helper_TO), info=info)
    saturday = __test_helper_ms(2026, 10, 31, 17, tz=__test_helper_NY)
    assert provider.bar_close_ms(saturday, '1D') == saturday + 25 * HOUR_MS
    assert provider.bar_close_ms(saturday + 25 * HOUR_MS, '1D') == saturday + 49 * HOUR_MS
    minute = __test_helper_Venue('1', provider.book, info=info)
    assert minute.session_grid() is None
    assert minute.bar_close_ms(saturday, '1') == saturday + 60_000


def __test_backfill_returns_closed_session_bars__(__test_helper_clock):
    """The history query of the live stream hands on trading days, never the forming one,
    and is asked in the source timeframe."""
    book = __test_helper_book(__test_helper_FROM, __test_helper_TO)
    provider = __test_helper_Venue('1D', book)
    __test_helper_clock(provider)
    full = __test_helper_merge(book, __test_helper_trading_day_open)
    since = full[10].timestamp

    provider.now_ms = full[12].timestamp + DAY_MS - 1000
    bars = asyncio.run(provider.backfill_closed_bars('EURUSD', '1D', since))
    assert __test_helper_values(bars) == __test_helper_values(full[11:12])
    provider.now_ms += 16_000
    bars = asyncio.run(provider.backfill_closed_bars('EURUSD', '1D', since))
    assert __test_helper_values(bars) == __test_helper_values(full[11:13])
    assert all(bar.is_closed for bar in bars) and set(provider.asked) == {'HOUR'}


def __test_live_forming_bar_starts_from_the_history__(monkeypatch, __test_helper_clock):
    """A stream joined in the middle of a day goes on from the day's own open, extremes and
    volume, and subscribes to quotes alone: the socket's candles are UTC days."""
    book = __test_helper_book(__test_helper_FROM, __test_helper_TO)
    provider = __test_helper_Venue('1D', book)
    __test_helper_clock(provider)
    opened = __test_helper_ms(2026, 11, 10, 17, tz=__test_helper_NY)
    provider.now_ms = opened + 6 * HOUR_MS + 1000
    so_far = __test_helper_merge([bar for bar in book if opened <= bar.timestamp <= provider.now_ms],
                                 lambda stamp: opened)[0]
    frames: asyncio.Queue = asyncio.Queue()
    sent = []

    class Socket:
        close_code = None

        def __aiter__(self):
            return self

        async def __anext__(self):
            return await frames.get()

        async def send(self, raw):
            sent.append(streaming_module.json.loads(raw)['destination'])

        async def close(self, code=1000, reason=None):
            self.close_code = code

    async def open_socket(*_args, **_kwargs):
        return Socket()

    monkeypatch.setattr(websockets, 'connect', open_socket)

    def quote(stamp, bid):
        return streaming_module.json.dumps({'destination': 'quote', 'payload': {
            'epic': 'EURUSD', 'bid': bid, 'ofr': bid + 0.01, 'timestamp': stamp}})

    async def scenario():
        await provider.connect()
        try:
            frames.put_nowait(quote(provider.now_ms, 9.0))
            first = await asyncio.wait_for(provider.watch_ohlcv('EURUSD', '1D'), 5)
            frames.put_nowait(quote(opened + DAY_MS + 6 * 60_000, 0.5))
            second = await asyncio.wait_for(provider.watch_ohlcv('EURUSD', '1D'), 5)
        finally:
            await provider.disconnect()
        return first, second

    first, second = asyncio.run(scenario())
    assert (first.timestamp, first.is_closed) == (opened, False)
    assert (first.open, first.high, first.low, first.close) == (so_far.open, 9.0, so_far.low, 9.0)
    assert first.volume == so_far.volume + 1
    assert second[:6] == (opened + DAY_MS, 0.5, 0.5, 0.5, 0.5, 1.0)
    assert 'marketData.subscribe' in sent
    assert not [name for name in sent if name.startswith('OHLC')]
