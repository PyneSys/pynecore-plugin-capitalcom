"""Provider-side surface: timeframe converters, symbol metadata, REST OHLCV.

Carries everything that produces *historical* market data + symbol info
through the synchronous REST API. Live WebSocket streaming lives in
``streaming.py``; the order-execution path lives in ``execution.py``.

State touched: ``_instrument_rules_cache`` (TTL-bounded per-epic cache),
``_last_bar_ohlcv`` / ``_last_bar_timestamp`` (seeding the live synth
pipeline at the end of warm-up so the very first quote can produce an
intra-bar update).
"""
import logging
from abc import ABC
from datetime import UTC, datetime, time, timedelta
from decimal import Decimal
from time import time as epoch_time
from typing import Callable
from zoneinfo import ZoneInfo

import httpx

from pynecore.core.broker.models import (
    CapabilityLevel,
    ExchangeCapabilities,
    Quote,
)
from pynecore.core.ohlcv import OHLCVReader
from pynecore.core.plugin import override
from pynecore.core.syminfo import SymInfo, SymInfoAnchor
from pynecore.core.week_sessions import DAY_SECONDS, week_to_sessions
from pynecore.lib.timeframe import in_seconds
from pynecore.types.ohlcv import OHLCV, AskOHLC

from ._base import _CapitalComBase
from .exceptions import CapitalComTransportError, HistoricalPricesNotFoundError
from .grid import DAY_MS, HOUR_MS, SessionGrid, needs_session_grid, utc_naive
from .helpers import (
    OPENING_HOURS_DAYS,
    TIMEFRAMES,
    TIMEFRAMES_INV,
    TRADINGVIEW_SESSION_ANCHORS,
    TYPES,
    _INSTRUMENT_RULES_TTL_S,
    _parse_opening_hours_segment,
    _regular_week_opening_hours,
    _seconds_of_day,
    _wire_float,
)
from .models import _InstrumentRules

logger = logging.getLogger(__name__)


#: The longest a market may be closed for (a holiday beside a weekend). A longer hole at
#: the start means the venue no longer has the source bars.
_SOURCE_GAP_MS = 5 * DAY_MS


def _utc_now() -> datetime:
    """The current instant; the week whose dates resolve DST in symbol-info conversions."""
    return datetime.now(UTC)


def _clock(second: int) -> time:
    """The time of day ``second`` seconds after midnight."""
    return time(second // 3600, second % 3600 // 60, second % 60)


def _price_bar(price: dict) -> OHLCV:
    """A row of the ``/prices`` response as a bar with its ask side."""
    opened, high, low, close = (
        price[side] for side in ('openPrice', 'highPrice', 'lowPrice', 'closePrice'))
    moment = datetime.fromisoformat(price['snapshotTimeUTC']).replace(tzinfo=UTC)
    return OHLCV(
        timestamp=int(moment.timestamp()) * 1000,
        open=float(opened['bid']), high=float(high['bid']),
        low=float(low['bid']), close=float(close['bid']),
        volume=float(price.get('lastTradedVolume') or 0.0),
        ask=AskOHLC(float(opened['ask']), float(high['ask']), float(low['ask']), float(close['ask'])),
    )


class _ProviderMixin(_CapitalComBase, ABC):
    """Provider mix-in: timeframe converters, symbol metadata, REST OHLCV."""

    # --- timeframe helpers --------------------------------------------------

    @classmethod
    @override
    def to_tradingview_timeframe(cls, timeframe: str) -> str:
        """Convert Capital.com timeframe format to TradingView format."""
        try:
            return TIMEFRAMES_INV[timeframe.upper()]
        except KeyError:
            raise ValueError(f"Invalid Capital.com timeframe format: {timeframe}")

    @classmethod
    @override
    def to_exchange_timeframe(cls, timeframe: str) -> str:
        """Convert TradingView timeframe format to Capital.com format."""
        try:
            return TIMEFRAMES[timeframe]
        except KeyError:
            raise ValueError(f"Unsupported timeframe for Capital.com: {timeframe}")

    # --- market-data helpers ------------------------------------------------

    def get_market_details(
            self,
            search_term: str | None = None,
            symbols: list[str] | None = None,
    ) -> dict:
        """Get and search market details."""
        data = {}
        if search_term:
            data['searchTerm'] = search_term
        if symbols:
            data['epics'] = ','.join(symbols)
        res: dict = self('markets', data=data, method='get')
        return res

    def get_single_market_details(self) -> dict:
        """Get market details of the plugin's current symbol."""
        assert self.symbol is not None
        return self('markets/' + self.symbol, method='get')

    def get_historical_prices(
            self,
            time_from: datetime | None = None,
            time_to: datetime | None = None,
            limit: int = 1000,
            resolution: str | None = None,
    ) -> dict:
        """Get historical prices of the plugin's current symbol.

        :param time_from: The start time (interpreted as UTC).
        :param time_to: The end time (interpreted as UTC).
        :param limit: The maximum number of candles to return.
        :param resolution: Capital.com resolution (e.g. ``DAY``); defaults to the
                           plugin's own exchange timeframe.
        """
        assert self.symbol is not None
        resolution = resolution or self.xchg_timeframe
        assert resolution is not None
        params = {'resolution': resolution, 'max': limit}
        if time_from is not None:
            params['from'] = time_from.isoformat()
        if time_to is not None:
            params['to'] = time_to.isoformat()
        res: dict = self('prices/' + self.symbol, data=params, method='get')
        return res

    @override
    def get_list_of_symbols(self, *args, search_term: str | None = None) -> list[str]:
        """Get list of symbols, optionally filtered by ``search_term``."""
        res: dict = self.get_market_details(search_term=search_term)
        markets = [m['epic'] for m in res['markets']]
        markets.sort()
        return markets

    @override
    def update_symbol_info(self) -> SymInfo:
        """Update symbol info, including opening hours and sessions."""
        market_details = self.get_single_market_details()
        instrument = market_details['instrument']

        opening_hours_data, replaced_days = _regular_week_opening_hours(
            instrument['openingHours'])
        if replaced_days:
            logger.warning(
                "Capital.com opening hours of %s deviate on %s from the regular weekdays "
                "(a holiday week); the weekly template uses the regular shape there",
                instrument['epic'], ', '.join(replaced_days))

        tz = opening_hours_data['zone']

        # Anchor a (source_day, source_time) pair on a real date in the
        # source tz so the conversion captures BOTH the time-of-day and
        # the day shift (e.g. Tokyo Mon 09:00 → US/Eastern Sun 19:00).
        # ``datetime.combine`` with ``ZoneInfo`` resolves DST on the
        # target date itself, not on ``now()``.
        now_utc = _utc_now()

        def to_local_dt(_t: time, _tz: str, _day_val: int, days: int = 0) -> datetime:
            now_src = now_utc.astimezone(ZoneInfo(_tz))
            target_date = (now_src + timedelta(
                days=(_day_val - now_src.weekday()) % 7 + days,
            )).date()
            src_dt = datetime.combine(target_date, _t, tzinfo=ZoneInfo(_tz))
            return src_dt.astimezone(ZoneInfo(self.timezone))

        def localize(week_open: int, week_close: int) -> tuple[datetime, datetime]:
            # Both ends hang on the date of the open: the fetched week starts today,
            # so the weekday of the close alone may name a date a week off.
            day, open_second = divmod(week_open, DAY_SECONDS)
            days, close_second = divmod(week_close - day * DAY_SECONDS, DAY_SECONDS)
            return (to_local_dt(_clock(open_second), tz, day),
                    to_local_dt(_clock(close_second), tz, day, days))

        spans: list[tuple[int, int]] = []
        for day_index, day in enumerate(OPENING_HOURS_DAYS):
            for oh in opening_hours_data[day]:
                parsed = _parse_opening_hours_segment(oh)
                if parsed is None:
                    continue
                start_second = _seconds_of_day(parsed[0])
                # Midnight is the end of the source day here, never its start:
                # ``"17:00 - 00:00"`` runs to 24:00, ``"00:00 - 00:00"`` all day.
                end_second = _seconds_of_day(parsed[1], end=True)
                if end_second <= start_second:
                    end_second += DAY_SECONDS
                midnight = day_index * DAY_SECONDS
                spans.append((midnight + start_second, midnight + end_second))
        opening_hours, session_starts, session_ends = week_to_sessions(spans, localize)

        # Measured TradingView session opens, converted like the opening hours: the
        # DST of each real date in this week, the weekday shift included.
        session_anchors: list[SymInfoAnchor] = []
        anchor_table = TRADINGVIEW_SESSION_ANCHORS.get(instrument['epic'])
        if anchor_table is not None:
            anchor_tz, anchor_opens = anchor_table
            for anchor_day, anchor_time in anchor_opens:
                anchor_dt = to_local_dt(anchor_time, anchor_tz, anchor_day)
                session_anchors.append(SymInfoAnchor(day=anchor_dt.weekday(), time=anchor_dt.time()))
            session_anchors.sort()

        dealing_rules = market_details['dealingRules']
        mintick = dealing_rules['minStepDistance']["value"]
        decimal_mintick = Decimal(str(mintick))
        decimal_exponent = decimal_mintick.as_tuple().exponent
        if not isinstance(decimal_exponent, int):
            raise ValueError("Capital.com minStepDistance must be finite")
        decimal_places = max(0, -decimal_exponent)
        pricescale = 10 ** decimal_places
        minmove = int(decimal_mintick * pricescale)

        # minDealSize is the smallest tradable amount — TV's mincontract
        # definition. 0.0 lets the provider chain fall back to volume
        # analysis / heuristics when the API omits it.
        try:
            mincontract = float(dealing_rules['minDealSize']['value'])
        except (KeyError, TypeError, ValueError):
            mincontract = 0.0

        # Symbol info must not depend on the instance timeframe, so the average
        # spread is always measured on the last 1000 daily closes.
        res = self.get_historical_prices(resolution=self.to_exchange_timeframe('1D'))
        avg_spred_summ = 0.0
        for p in res['prices']:
            spread = abs(p['closePrice']['bid'] - p['closePrice']['ask'])
            avg_spred_summ += spread
        avg_spred = avg_spred_summ / len(res['prices'])

        sym_info = SymInfo(
            prefix='CAPITALCOM',
            description=instrument['name'],
            ticker=instrument['epic'],
            currency=instrument['currency'],
            basecurrency=instrument['symbol'].split('/')[0] if '/' in instrument['symbol'] else None,
            period=self.timeframe or "1D",
            type=TYPES[instrument['type']] if instrument['type'] in TYPES else 'other',
            mintick=mintick,
            pricescale=pricescale,
            minmove=minmove,
            pointvalue=instrument['lotSize'],
            mincontract=mincontract,
            timezone=self.timezone,
            opening_hours=opening_hours,
            session_starts=session_starts,
            session_ends=session_ends,
            session_anchors=session_anchors,
            avg_spread=avg_spred,
        )
        # Cache for the feed-staleness watchdog to consult: it suppresses
        # its WS close while the market is in a known-closed window.
        self._sym_info = sym_info
        return sym_info

    @override
    def get_symbol_info(self, force_update=False) -> SymInfo:
        """Wrap the base implementation so the feed-staleness watchdog always
        sees a populated ``_sym_info``.

        The base ``get_symbol_info`` short-circuits to ``SymInfo.load_toml``
        when the cached TOML exists, bypassing ``update_symbol_info`` and
        therefore the ``self._sym_info = sym_info`` write above. On any
        subsequent run with a cached symbol file ``_market_open_now``
        would then see ``_sym_info is None`` and treat every period as
        open, disabling the session gate of the feed-staleness watchdog.
        """
        sym_info = super().get_symbol_info(force_update=force_update)
        minmove = int(sym_info.minmove)
        pricescale = int(sym_info.pricescale)
        if minmove != sym_info.minmove or pricescale != sym_info.pricescale:
            raise ValueError("Capital.com tick grid must contain integer values")
        sym_info.minmove = minmove
        sym_info.pricescale = pricescale
        self._sym_info = sym_info
        return sym_info

    @override
    def download_ohlcv(self, time_from: datetime, time_to: datetime,
                       on_progress: Callable[[datetime], None] | None = None,
                       limit: int | None = None, with_extra: bool = False):
        """Download OHLCV data between ``time_from`` and ``time_to``.

        The Capital.com REST ``/prices`` endpoint includes the currently-
        forming open bar as the last entry of the response. We drop it
        here so warmup gets fully-closed bars only — otherwise the very
        next WS push (the close of that same bar) would arrive with the
        same timestamp as the last warmup bar and the script_runner
        would have to treat it as an in-place refinement, which makes
        the logged bar_index appear stuck at the warmup boundary.

        The response carries bid and ask OHLC together, so every bar is
        stored with its ask side and ``with_extra`` has nothing to gate.
        """
        assert self.timeframe is not None
        grid = self.session_grid()
        if grid is not None:
            self._download_session_bars(grid, time_from, time_to, on_progress, limit or 1000)
            return

        tf = time_from.replace(tzinfo=None)
        tt = (time_to if time_to is not None else datetime.now(UTC)).replace(tzinfo=None)

        # Bars that close *after* this cutoff are still forming — drop them.
        interval = timedelta(seconds=in_seconds(self.timeframe))
        now_naive = datetime.now(UTC).replace(tzinfo=None)

        try:
            previous_tf: datetime | None = None
            while tf < tt:
                if on_progress:
                    on_progress(tf)

                # Stuck-cursor guard: Capital occasionally returns the
                # same forming bar (or empty payload) and ``tf`` would
                # oscillate at the same position forever. Bail out
                # rather than spin — the caller (``run.py`` retry loop /
                # ``data.py`` bar-count check) decides what to do next.
                if previous_tf is not None and tf <= previous_tf:
                    break
                previous_tf = tf

                ps = self._price_page(tf, limit or 1000)
                if not ps:
                    # A confirmed empty venue range ends this download while
                    # preserving every bar already written.
                    break

                for p in ps:
                    t = datetime.fromisoformat(p['snapshotTimeUTC'])

                    if t > tt:
                        raise StopIteration
                    if t + interval > now_naive:
                        # Still-forming bar — its close has not happened
                        # yet, so it is not historical data. Capital.com
                        # places the open bar at the END of its REST
                        # response, so any subsequent entry would also be
                        # in the future: stop the outer download here and
                        # let the WS feed deliver the close on the bar
                        # boundary. Using ``continue`` would risk an
                        # infinite loop if ``tf`` failed to advance past
                        # the partial bar on a re-request.
                        raise StopIteration
                    ohlcv = _price_bar(p)
                    self.save_ohlcv_data(ohlcv)
                    # Seed the live synth pipeline so the very first WS
                    # quote can produce an intra-bar update — without this
                    # the spinner would stay empty until the first
                    # ``ohlc.event`` (bar close) populates a baseline.
                    # ``_last_bar_ohlcv``'s timestamp matches the last
                    # warmup bar, so script_runner sees the synth as an
                    # intra-bar update (``is_new_bar=False``) and does
                    # not advance ``bar_index``.
                    self._last_bar_ohlcv = ohlcv
                    self._last_bar_timestamp = ohlcv.timestamp // 1000
                    # Advance the pagination cursor one full timeframe past
                    # the last stored bar. ``/prices`` treats ``from`` as
                    # inclusive, so ``t + interval`` starts the next page at
                    # the first not-yet-stored slot with neither overlap nor
                    # an off-by-one skip. A hardcoded one-minute step here
                    # under-advanced on every non-1m timeframe.
                    tf = t + interval

        except StopIteration:
            pass

        if on_progress:
            on_progress(tt)

    def _price_page(self, time_from: datetime, limit: int, resolution: str | None = None) -> list[dict]:
        """One page of ``/prices``, empty when the venue has no bar in its range.

        :param time_from: The start, naive UTC, inclusive.
        :param limit: The most bars to return.
        :param resolution: Capital.com resolution; defaults to the plugin's own.
        :raises CapitalComTransportError: When the request did not reach the venue (no DNS
            yet after a host reboot, a refused or dropped connection, a timeout). ``pyne run``
            retries that error instead of aborting the start.
        """
        try:
            if resolution is None:
                res = self.get_historical_prices(time_from=time_from, limit=limit)
            else:
                res = self.get_historical_prices(
                    time_from=time_from, limit=limit, resolution=resolution)
        except HistoricalPricesNotFoundError:
            return []
        except httpx.TransportError as e:
            raise CapitalComTransportError(
                f"Capital.com HTTP transport error on prices/{self.symbol}: "
                f"{str(e) or type(e).__name__}"
            ) from e
        return res.get('prices') or []

    # --- bars cut by the trading day ---------------------------------------

    def session_grid(self) -> SessionGrid | None:
        """The grid of the plugin's bars; ``None`` when the venue's own bars are used."""
        assert self.symbol is not None and self.timeframe is not None
        if not needs_session_grid(self.symbol, self.timeframe):
            return None
        sym_info = self._sym_info
        if sym_info is None:
            sym_info = self.update_symbol_info() if self.ohlcv_path is None else self.get_symbol_info()
        cached = self._session_grid
        if cached is None or cached[0] is not sym_info:
            cached = self._session_grid = (sym_info, SessionGrid(sym_info, self.timeframe))
        return cached[1]

    def _walk_prices(self, timeframe: str, start_ms: int, end_ms: int, limit: int = 1000,
                     on_progress: Callable[[datetime], None] | None = None) -> list[OHLCV]:
        """The venue's bars of a timeframe that open in ``[start_ms, end_ms)``.

        Pages without a bar before the first one are stepped over: the venue keeps its
        shorter timeframes for a shorter time.

        :param timeframe: The timeframe in TradingView format.
        :param start_ms: The first opening wanted.
        :param end_ms: Where to stop.
        :param limit: Bars per request.
        :param on_progress: Receives the time reached.
        """
        resolution = self.to_exchange_timeframe(timeframe)
        step_ms = int(in_seconds(timeframe)) * 1000
        bars: list[OHLCV] = []
        cursor = start_ms
        while cursor < end_ms:
            if on_progress:
                on_progress(utc_naive(cursor))
            page = [bar for bar in map(_price_bar, self._price_page(utc_naive(cursor), limit, resolution))
                    if bar.timestamp >= cursor]
            if page:
                bars.extend(bar for bar in page if bar.timestamp < end_ms)
                cursor = page[-1].timestamp + step_ms
            elif bars:
                break
            else:
                cursor += limit * step_ms
        return bars

    def closed_session_bars(self, grid: SessionGrid, since_ms: int, now_ms: float) -> list[OHLCV]:
        """The closed bars of a grid that open after ``since_ms``, from the venue's history.

        :param grid: The bars to build.
        :param since_ms: The opening of the last bar the caller has.
        :param now_ms: The current time, Unix milliseconds.
        """
        source = self._walk_prices(grid.source, since_ms, int(now_ms))
        return [bar for bar in grid.closed(grid.build(source), source, now_ms)
                if bar.timestamp > since_ms]

    def forming_session_bar(self, grid: SessionGrid, now_ms: float) -> OHLCV | None:
        """What the venue's history has of the bar forming now."""
        opened = grid.open_of(int(now_ms))
        if opened is None or opened > now_ms or grid.end_of(opened) <= now_ms:
            return None
        built = grid.build(self._walk_prices(grid.source, opened, int(now_ms)))
        return built[-1] if built and built[-1].timestamp == opened else None

    def _download_session_bars(self, grid: SessionGrid, time_from: datetime, time_to: datetime,
                               on_progress: Callable[[datetime], None] | None, limit: int) -> None:
        """The download of a timeframe whose bars are cut by the trading day.

        Where the venue has no source bars any more, its own bars of the timeframe stand
        in, stamped with the trading day they cover most of. A file that still holds bars
        cut by the UTC day is rebuilt from its start instead of continued: the two kinds
        do not fit one series. Its own bars then fill in where the source does not reach.
        """
        now_ms = epoch_time() * 1000
        from_ms = int(time_from.replace(tzinfo=time_from.tzinfo or UTC).timestamp() * 1000)
        to_ms = min(int(time_to.replace(tzinfo=time_to.tzinfo or UTC).timestamp() * 1000), int(now_ms))

        venue: list[OHLCV] = []
        rebuild = self.resume_timestamp is not None and grid.is_venue_cut(self.resume_timestamp)
        if rebuild:
            assert self.ohlcv_path is not None
            with OHLCVReader(self.ohlcv_path) as reader:
                assert reader.start_timestamp is not None
                venue = list(reader.read_from(reader.start_timestamp))
            from_ms = min(from_ms, venue[0].timestamp)
            logger.warning(
                "The %s bars of %s in %s are cut by the UTC day; they are rebuilt by the "
                "trading day", self.timeframe, self.symbol, self.ohlcv_path.name)

        first = grid.open_of_venue_bar(from_ms) if rebuild else grid.open_of(from_ms)
        first = from_ms if first is None else min(first, from_ms)
        # The last bar opens by ``to_ms`` and is built whole
        last = grid.open_of(to_ms)
        until = to_ms + 1 if last is None or last > to_ms else max(to_ms + 1, grid.end_of(last))
        # An hour the market opens early at (see SessionGrid) lies before the open
        source = self._walk_prices(
            grid.source, first - 2 * HOUR_MS, min(until, int(now_ms)), limit, on_progress)
        built = grid.build(source)
        reached = source[0].timestamp if source else to_ms
        if not rebuild and reached > first + _SOURCE_GAP_MS:
            assert self.timeframe is not None
            venue = self._walk_prices(self.timeframe, first, reached, limit)
        bars = [bar for bar in grid.join(built, source, venue) if first <= bar.timestamp <= to_ms]
        if bars and built and bars[-1].timestamp == built[-1].timestamp:
            bars = grid.closed(bars, source, now_ms)
        elif bars and grid.end_of(bars[-1].timestamp) > now_ms:
            bars = bars[:-1]

        if bars:
            if rebuild:
                assert self.ohlcv_file is not None
                self.ohlcv_file.truncate()
                self.resume_timestamp = None
            self.save_ohlcv_data(bars)
            self._last_bar_ohlcv = bars[-1]
            self._last_bar_timestamp = bars[-1].timestamp // 1000
        if on_progress:
            on_progress(utc_naive(to_ms))

    # --- BrokerPlugin: capabilities + read-only state ----------------------

    def get_capabilities(self) -> ExchangeCapabilities:
        """Declared capabilities per the research dossier §3.

        See :class:`~pynecore.core.broker.models.CapabilityLevel` for the
        semantics of each level. Capital.com specifics:

        - ``tp_sl_bracket = NATIVE`` — a single ``POST /positions`` call
          atomically attaches the TP/SL as *position attributes* (full-row,
          see ``partial_qty_bracket_exit``).
        - ``partial_qty_bracket_exit = SOFTWARE`` — Capital.com has no
          native multi-leg bracket inside a single position (empirically
          validated, see ``partial-qty-bracket-exit-plan.md`` §9 #18:
          opposite-direction WO trigger nets the parent but the WO's
          TP/SL are NOT inherited onto the remainder; §9 #16/#17:
          orphaned WO opens a fresh reverse position once the parent is
          flat — never safe to park). The sync engine arms an in-memory
          leg state machine per ``strategy.exit`` call and dispatches a
          partial close through ``execute_close`` when the price crosses
          the trigger level. The §2.6 native fail-safe stop manager
          publishes the worst remaining SL onto the parent's position
          attributes via ``PUT /positions/{dealId}`` so engine downtime
          is bounded to the worst-SL drawdown.
        - ``partial_qty_bracket_exit_pyramiding = SOFTWARE`` — multi-row
          reduction routing is empirically resolved (§9 #13): an
          opposite-direction ``POST`` nets the aggregated position and the
          server reduces the oldest ``dealId`` first (FIFO), so the engine
          drives a single delta close against the summed parent with no
          client-side per-``dealId`` routing. Each pyramiding parent keeps
          its own §2.6 fail-safe state on its own ``dealId``.
        - ``trailing_stop = NATIVE`` — server-side, points-only via
          ``trailingStop=true, stopDistance``. Mutually exclusive with
          ``guaranteedStop``.
        - ``stop_limit_order = SOFTWARE`` — a working order is a plain STOP
          or LIMIT; there is no stop-limit type. The sync engine watches the
          stop on the chart price (BID bars) and sends the LIMIT when it
          triggers.
        - ``oca_cancel = SOFTWARE`` — Capital.com has no exchange-side OCA
          group between independent working orders; the sync engine emits
          cancels itself when one leg fills. The position-attribute bracket
          is a separate capability covered by ``tp_sl_bracket``, not OCA.
        - ``amend_order = PARTIAL_NATIVE`` — ``PUT /workingorders/{id}``
          and ``PUT /positions/{id}`` amend level / SL / TP / risk flags
          in-place, but ``size`` is **not** amendable on either endpoint.
          Size changes need cancel+recreate.
        - ``cancel_all = SOFTWARE`` — no batch endpoint on Capital.com,
          but Pine ``strategy.cancel_all()`` is delivered end-to-end: the
          position drops every tracked entry/exit dict, and the sync
          engine's diff loop dispatches one ``DELETE /workingorders/{id}``
          per previously active intent on the next ``sync()``.
        - ``reduce_only = SOFTWARE`` — upheld via the one-way netting
          model: an opposite-side ``POST /positions`` reduces / closes the
          existing row instead of opening a counter-leg. Declaring
          UNSUPPORTED here would break the validator and prevent any
          script that touches ``strategy.exit`` / ``strategy.close``.
        - ``watch_orders = SOFTWARE`` — no WebSocket order channel; the
          plugin emulates one with an AsyncIterator that fuses
          ``GET /positions`` + ``GET /workingorders`` +
          ``GET /history/activity`` snapshots. Cadence and backoff are
          internal module constants in ``helpers.py`` — deliberately NOT
          user-configurable (see the ``config.py`` module docstring).
        - ``fetch_position = NATIVE`` — ``GET /positions`` returns the
          live position(s) directly.
        - ``idempotency = SOFTWARE`` — the server generates the
          ``dealReference``; the plugin dedups locally using its SQLite
          store keyed by :attr:`DispatchEnvelope.client_order_id`.
          Restart-safe recovery is intact; the exchange does not enforce
          dedup at the API.
        - ``short_selling = NATIVE`` — CFD venue: a SELL ``POST /positions``
          on a flat or smaller-long book opens/flips to a short row
          natively.
        """
        return ExchangeCapabilities(
            stop_order=CapabilityLevel.NATIVE,
            trailing_stop=CapabilityLevel.NATIVE,
            tp_sl_bracket=CapabilityLevel.NATIVE,
            partial_qty_bracket_exit=CapabilityLevel.SOFTWARE,
            partial_qty_bracket_exit_pyramiding=CapabilityLevel.SOFTWARE,
            oca_cancel=CapabilityLevel.SOFTWARE,
            amend_order=CapabilityLevel.PARTIAL_NATIVE,
            cancel_all=CapabilityLevel.SOFTWARE,
            reduce_only=CapabilityLevel.SOFTWARE,
            # A position row's stop / profit level covers the whole row. A leg
            # that needs less protected (an opposing leg partly offsets it)
            # is left to the core, which keeps the row's bracket off it.
            sized_leg_bracket=CapabilityLevel.SOFTWARE,
            watch_orders=CapabilityLevel.SOFTWARE,
            fetch_position=CapabilityLevel.NATIVE,
            idempotency=CapabilityLevel.SOFTWARE,
            short_selling=CapabilityLevel.NATIVE,
            stop_limit_order=CapabilityLevel.SOFTWARE,
        )

    async def _fetch_market(
            self, epic: str,
    ) -> tuple[_InstrumentRules, Quote | None]:
        """Pull ``/markets/{epic}`` once and parse out everything callers
        need.

        Returns the parsed :class:`_InstrumentRules` (also stored in the
        TTL cache under ``epic``) plus the snapshot quote
        (``snapshot.bid`` / ``snapshot.offer``) — ``None`` when the response
        omits a tradable snapshot. The consumers split here:
        :meth:`_get_instrument_rules` only takes the rules, while
        :meth:`_get_current_mid_price` and :meth:`get_quote` only take the
        quote; sharing this
        single call keeps the bracket-distance pre-check from doubling
        the network round-trip when both are needed in the same flow.

        The bracket-distance minimum is quoted under venue-dependent field
        names and units. Every market observed live quotes
        ``minStopOrProfitDistance`` with a ``PERCENTAGE`` unit (BTCUSD /
        EURUSD / GOLD / US500 measured 2026-07-11); the IG-style
        ``minNormalStopOrLimitDistance`` is preferred where present since
        it is specific to the normal (non-guaranteed) bracket this plugin
        issues. The guaranteed-stop minimums
        (``minControlledRiskStopDistance`` / ``minGuaranteedStopDistance``)
        are much wider and only apply to guaranteed stops, which the
        plugin never requests — falling back to them would pre-reject
        perfectly valid normal-bracket orders, so they are deliberately
        NOT read. The unit is stored alongside the value; conversion to a
        price-space distance happens at validation time against the live
        mid (:meth:`._InstrumentRules.min_bracket_distance_at`).
        """
        now = epoch_time()
        details = await self._call('markets/' + epic, method='get')
        dealing = details.get('dealingRules') or {}
        snapshot = details.get('snapshot') or {}
        # The SIZE grid is ``minSizeIncrement`` — ``minStepDistance`` is the
        # PRICE step (order-level distance) and must not be used here: on
        # e.g. BTCUSD it is 0.05 while the real size increment is 0.0001,
        # so quantizing a small crypto size against it collapses to 0.
        # ``minDealSize`` doubles as the fallback grid (the increment
        # equals the minimum on every venue-quoted instrument observed).
        lot_step = float(
            (dealing.get('minSizeIncrement') or {}).get('value', 0.0)
            or (dealing.get('minDealSize') or {}).get('value', 0.0)
            or 0.01
        )
        min_size = float((dealing.get('minDealSize') or {}).get('value', lot_step))
        max_size = float((dealing.get('maxDealSize') or {}).get('value', 0.0))
        min_distance = 0.0
        min_distance_unit = 'POINTS'
        for distance_field in (
                'minNormalStopOrLimitDistance', 'minStopOrProfitDistance',
        ):
            rule = dealing.get(distance_field) or {}
            value = float(rule.get('value') or 0.0)
            if value > 0.0:
                min_distance = value
                min_distance_unit = str(rule.get('unit') or 'POINTS').upper()
                break
        price_tick = _wire_float(
            (dealing.get('minStepDistance') or {}).get('value'), finite=True,
        )
        rules = _InstrumentRules(
            epic=epic,
            lot_step=lot_step if lot_step > 0.0 else 0.01,
            min_size=min_size,
            max_size=max_size,
            min_stop_or_limit_distance=min_distance,
            min_stop_or_limit_distance_unit=min_distance_unit,
            fetched_at=now,
            price_tick=price_tick if price_tick is not None and price_tick > 0.0 else 0.0,
        )
        self._instrument_rules_cache[epic] = rules
        bid_raw = snapshot.get('bid')
        offer_raw = snapshot.get('offer')
        quote: Quote | None = None
        if isinstance(bid_raw, (int, float)) and isinstance(offer_raw, (int, float)):
            quote = Quote(bid=float(bid_raw), ask=float(offer_raw))
        return rules, quote

    async def _get_instrument_rules(self, epic: str) -> _InstrumentRules:
        """Return cached dealing rules for ``epic``, fetching on first use
        or after the TTL window elapses.

        The plugin rounds every ``size`` field through ``lot_step`` before
        hitting the exchange: Capital.com rejects non-multiples with
        ``error.invalid.size``, and an implicit rounding at the REST
        boundary is a silent data-loss bug waiting to happen. The cache
        honours the internal :data:`_INSTRUMENT_RULES_TTL_S` so the
        bracket-distance minimum widening during volatile sessions
        does not get masked by a stale entry.

        :param epic: Capital.com market identifier (e.g. ``"EURUSD"``).
        :return: A :class:`_InstrumentRules` with the four fields the
            execute path actually uses, plus the freshness timestamp.
        """
        now = epoch_time()
        cached = self._instrument_rules_cache.get(epic)
        if cached is not None and now - cached.fetched_at < _INSTRUMENT_RULES_TTL_S:
            return cached
        rules, _ = await self._fetch_market(epic)
        return rules

    async def _get_current_mid_price(self, epic: str) -> float | None:
        """Always-fresh ``snapshot.bid + snapshot.offer`` mid for the
        proactive bracket-distance pre-check.

        Capital.com validates ``stopLevel``/``profitLevel`` against the
        live quote rather than the entry's fill price, so the pre-check
        must read a fresh snapshot every time. ``None`` propagates to the
        validators as "no anchor — let the broker decide", keeping the
        REST round-trip authoritative when the snapshot block is missing.

        Side effect: the underlying ``/markets/{epic}`` call also refreshes
        the :class:`_InstrumentRules` cache, so a subsequent
        :meth:`_get_instrument_rules` in the same flow is a cache hit.
        """
        _, quote = await self._fetch_market(epic)
        return (quote.bid + quote.ask) / 2.0 if quote is not None else None

    async def get_quote(self, symbol: str) -> Quote | None:
        """Fresh ``snapshot.bid`` / ``snapshot.offer`` of ``symbol``'s market.

        Read before the engine sends a limit entry that the venue refused
        as marketable (``error.validation.limit.price``) at market: the
        market order may only go while the quote is still within the limit.
        Always a REST read, never the streamed quote.
        """
        _, quote = await self._fetch_market(symbol)
        return quote
