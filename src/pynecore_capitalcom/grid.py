"""Where a bar of the chart starts and ends when Capital.com's own bars do not say it.

Capital.com cuts its daily bars by the UTC day, so a forex week has six of them, one for
the two hours of Sunday. TradingView cuts daily, weekly and 4-hour bars by the market's
trading day (17:00 to 17:00 New York for forex), and the runtime reads the calendar the
same way. The plugin therefore builds these timeframes from the venue's shorter bars.

A bar's time comes from the core's own rule (:meth:`Resampler.get_bar_time`), so a
downloaded daily bar and one the runtime aggregates from the same intraday bars agree.

An epic with a measured TradingView session (:data:`~.helpers.TRADINGVIEW_SESSION_ANCHORS`)
that starts at half past gets its 60-minute bars built too: TradingView's run from that
start (09:30, 10:30 for AAPL), the venue's from the full hour.
"""
from bisect import bisect_right
from collections.abc import Iterable
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from pynecore.core.resampler import Resampler, crosses_midnight
from pynecore.core.syminfo import SymInfo, resolve_session_anchors
from pynecore.lib.timeframe import in_seconds
from pynecore.types.ohlcv import AskOHLC, OHLCV

from .helpers import TRADINGVIEW_SESSION_ANCHORS, TRADINGVIEW_DAY_HOURS

HOUR_MS = 3_600_000
DAY_MS = 24 * HOUR_MS

#: Timeframes every symbol's bars are built for
SESSION_TIMEFRAMES = ('240', '1D', '1W')
#: Timeframes built only for a symbol whose measured session start is off their UTC grid
ANCHORED_TIMEFRAMES = ('30', '60')

#: The moment of a venue bar that lies in the trading day it stands for. At 15:00 UTC
#: every market that trades on a UTC day is in the session of that date; three days
#: into a week it is Wednesday or Thursday, whichever day the venue starts it on.
_VENUE_BAR_MOMENT_MS = {'1D': 15 * HOUR_MS, '1W': 3 * DAY_MS}

#: How far around a moment the nearest session is looked for
_NEAREST_SESSION_DAYS = 4


def needs_session_grid(epic: str, timeframe: str) -> bool:
    """Whether the venue's own bars of a timeframe are cut elsewhere than TradingView's.

    :param epic: The Capital.com epic.
    :param timeframe: The timeframe in TradingView format.
    """
    if timeframe in SESSION_TIMEFRAMES:
        return True
    if timeframe not in ANCHORED_TIMEFRAMES or epic not in TRADINGVIEW_SESSION_ANCHORS:
        return False
    _tz, anchors = TRADINGVIEW_SESSION_ANCHORS[epic]
    return any(opened.minute % int(timeframe) for _day, opened in anchors)


def merge_bars(bar: OHLCV | None, piece: OHLCV, open_ms: int) -> OHLCV:
    """Add a venue bar to the bar it is a part of.

    :param bar: The bar so far, ``None`` before its first piece.
    :param piece: The next venue bar.
    :param open_ms: The bar's timestamp.
    :return: The bar with the piece in it. Its ask side stays only while every piece has one.
    """
    if bar is None:
        return piece._replace(timestamp=open_ms)
    ask = None
    if bar.ask is not None and piece.ask is not None:
        ask = AskOHLC(bar.ask.open, max(bar.ask.high, piece.ask.high),
                      min(bar.ask.low, piece.ask.low), piece.ask.close)
    return bar._replace(high=max(bar.high, piece.high), low=min(bar.low, piece.low),
                        close=piece.close, volume=bar.volume + piece.volume, ask=ask)


class SessionGrid:
    """The bars of one symbol and timeframe, cut by the trading day.

    :ivar source: The timeframe the bars are built from, in TradingView format.
    :ivar source_ms: Its length in milliseconds.
    """

    def __init__(self, syminfo: SymInfo, timeframe: str) -> None:
        """
        :param syminfo: The symbol, with its trading hours.
        :param timeframe: The timeframe in TradingView format.
        """
        self.timeframe = timeframe
        self._timeframe_ms = int(in_seconds(timeframe)) * 1000
        self._modifier = timeframe[-1] if timeframe[-1] in 'DW' else ''
        self._resampler = Resampler.get_resampler(timeframe)
        self._tz = ZoneInfo(syminfo.timezone)
        self._hours = syminfo.opening_hours
        opens, origins = resolve_session_anchors(
            syminfo.session_anchors, syminfo.session_starts, self._hours)
        self._starts = (opens if self._modifier else origins) or None
        self._day_hours = TRADINGVIEW_DAY_HOURS.get(syminfo.ticker) if self._modifier else None

        minutes = [origin.time.minute for origin in (*opens, *origins)]
        self.source = next(source for source in ('60', '30', '15')
                           if source == '15' or not any(m % int(source) for m in minutes))
        self.source_ms = int(self.source) * 60_000
        self._sessions: tuple[date, list[tuple[int, int]]] | None = None

    def _sessions_around(self, time_ms: int) -> list[tuple[int, int]]:
        """The scheduled sessions of the days around a moment, in order."""
        around = datetime.fromtimestamp(time_ms / 1000, self._tz).date()
        cached = self._sessions
        if cached is not None and cached[0] == around:
            return cached[1]
        sessions: list[tuple[int, int]] = []
        for offset in range(-_NEAREST_SESSION_DAYS, _NEAREST_SESSION_DAYS + 1):
            day = around + timedelta(days=offset)
            for row in self._hours:
                if row.day != day.weekday():
                    continue
                ends = day + timedelta(days=1) if crosses_midnight(row.start, row.end) else day
                opened = datetime.combine(day, row.start, self._tz).timestamp()
                closed = datetime.combine(ends, row.end, self._tz).timestamp()
                sessions.append((int(opened * 1000), int(closed * 1000)))
        sessions.sort()
        self._sessions = (around, sessions)
        return sessions

    def _inside(self, time_ms: int) -> int:
        """The moment itself, or the nearest one the market is scheduled to be open at.

        The table states one week for the whole year. A market of another region opens an
        hour earlier or later on it while only one of the two is on summer time, and such
        an hour belongs to the session next to it.
        """
        sessions = self._sessions_around(time_ms)
        index = bisect_right(sessions, time_ms, key=lambda session: session[0])
        before = max((closed for _opened, closed in sessions[:index]), default=None)
        if before is not None and time_ms < before:
            return time_ms
        after = sessions[index][0] if index < len(sessions) else None
        if before is None:
            return time_ms if after is None else after
        if after is None or time_ms - before < after - time_ms:
            return before - 1
        return after

    def open_of(self, time_ms: int) -> int | None:
        """The timestamp of the bar a moment falls in.

        :param time_ms: The moment, Unix milliseconds.
        :return: The bar's open, ``None`` when TradingView's session leaves the moment out.
        """
        if self._day_hours is not None:
            tz, opened, closed = self._day_hours
            wall = datetime.fromtimestamp(time_ms / 1000, ZoneInfo(tz)).time()
            if not opened <= wall < closed:
                return None
        return self._resampler.get_bar_time(
            self._inside(time_ms), tz=self._tz, session_starts=self._starts,
            opening_hours=self._hours)

    def open_of_piece(self, start_ms: int) -> int | None:
        """The timestamp of the bar a source bar is a part of.

        Its middle decides: a session may open or close a few minutes inside the bar.
        """
        return self.open_of(start_ms + self.source_ms // 2)

    def open_of_venue_bar(self, start_ms: int) -> int:
        """The timestamp of a bar the venue cut itself, where no source bars reach back to.

        A daily or weekly bar gets the open of the trading day or week it stands for,
        a shorter one keeps its own.
        """
        moment = _VENUE_BAR_MOMENT_MS.get(self.timeframe)
        if moment is None:
            return start_ms
        opened = self.open_of(start_ms + moment)
        return start_ms if opened is None else opened

    def is_venue_cut(self, start_ms: int) -> bool:
        """Whether a stored bar is one the venue cut by the UTC clock, off this grid."""
        unit = DAY_MS if self._modifier else self._timeframe_ms
        return start_ms % unit == 0 and self.open_of(start_ms + self.source_ms // 2) != start_ms

    def next_open(self, open_ms: int) -> int:
        """When the bar after the one opening at ``open_ms`` opens, if the market goes on.

        A day or a week lasts from wall-clock time to wall-clock time, an hour more or less
        when the clocks change. A shorter bar ends early where the trading day does.
        """
        if self._modifier:
            wall = datetime.fromtimestamp(open_ms / 1000, self._tz).replace(tzinfo=None)
            following = wall + timedelta(milliseconds=self._timeframe_ms)
            return int(following.replace(tzinfo=self._tz).timestamp() * 1000)
        for start in range(open_ms + self.source_ms, open_ms + self._timeframe_ms, self.source_ms):
            opened = self.open_of_piece(start)
            if opened is not None and opened > open_ms:
                return opened
        return open_ms + self._timeframe_ms

    def end_of(self, open_ms: int) -> int:
        """When the bar opening at ``open_ms`` is over: its last session's end.

        :param open_ms: The bar's timestamp.
        :return: The end, Unix milliseconds.
        """
        # The bar's last source bar is found by walking them: a week has at most 169 at
        # an hour each, and the gap after it is skipped with it
        last = open_ms
        limit = open_ms + max(self._timeframe_ms, DAY_MS) + DAY_MS
        for start in range(open_ms, limit, self.source_ms):
            if self.open_of_piece(start) == open_ms and self._is_open(start):
                last = start
        end = last + self.source_ms
        for opened, closed in self._sessions_around(last):
            if opened < end and last < closed < end:
                end = closed
        return end

    def _is_open(self, start_ms: int) -> bool:
        """Whether a source bar's span touches a scheduled session."""
        if not self._hours:
            return True
        return any(opened < start_ms + self.source_ms and start_ms < closed
                   for opened, closed in self._sessions_around(start_ms))

    def build(self, source: Iterable[OHLCV]) -> list[OHLCV]:
        """Build the bars from source bars.

        :param source: Bars of the source timeframe, oldest first.
        :return: The bars, oldest first; the last one holds what the source has of it.
        """
        built: list[OHLCV] = []
        for piece in source:
            opened = self.open_of_piece(piece.timestamp)
            if opened is None:
                continue
            if built and built[-1].timestamp == opened:
                built[-1] = merge_bars(built[-1], piece, opened)
            else:
                built.append(merge_bars(None, piece, opened))
        return built

    def closed(self, built: list[OHLCV], source: list[OHLCV], now_ms: float) -> list[OHLCV]:
        """The bars of :meth:`build` that can no longer change.

        :param built: The built bars.
        :param source: What they were built from.
        :param now_ms: The current time, Unix milliseconds.
        """
        if not built:
            return built
        over = max(self.end_of(built[-1].timestamp), source[-1].timestamp + self.source_ms)
        return built if over <= now_ms else built[:-1]

    def join(self, built: list[OHLCV], source: list[OHLCV], venue: list[OHLCV]) -> list[OHLCV]:
        """Put the venue's own bars before the built ones, where the source does not reach.

        The first built bar is left out when the source starts in the middle of it and the
        venue's bars reach further back.

        :param built: The built bars.
        :param source: What they were built from.
        :param venue: The venue's bars of the timeframe, oldest first.
        :return: The bars, oldest first.
        """
        if (built and venue and source[0].timestamp >= built[0].timestamp + self.source_ms
                and venue[0].timestamp < source[0].timestamp):
            built = built[1:]
        first = built[0].timestamp if built else None
        older: list[OHLCV] = []
        for bar in venue:
            opened = self.open_of_venue_bar(bar.timestamp)
            if first is not None and (
                    opened >= first or (not self._modifier and bar.timestamp + self._timeframe_ms > first)):
                break
            if older and older[-1].timestamp == opened:
                older[-1] = merge_bars(older[-1], bar, opened)
            elif not older or opened > older[-1].timestamp:
                older.append(merge_bars(None, bar, opened))
        return older + built


def utc_naive(time_ms: int) -> datetime:
    """The naive UTC datetime the venue's ``from`` parameter takes."""
    return datetime.fromtimestamp(time_ms / 1000, UTC).replace(tzinfo=None)
