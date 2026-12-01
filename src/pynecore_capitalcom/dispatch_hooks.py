"""Plugin-side dispatch hook implementations for the Core ``DispatchJournal``.

Each hook class is constructed once per dispatch by the matching
``execute_*`` / ``modify_*`` orchestrator in ``execution.py`` and hands
the persist-first state machine to
:class:`pynecore.core.broker.journal.DispatchJournal`. The journal owns
every ``upsert_order`` / ``add_ref`` / ``log_event`` / state transition
along the lifecycle; the hook only owns the wire format
(endpoint / body / response parsing) and the reject classification.

These hooks live in their own module (rather than inside ``execution.py``)
so the dispatch surface stays small and the ~2700-line execution mix-in
shrinks as each path migrates.
"""
import logging
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from time import time as epoch_time
from typing import TYPE_CHECKING

import httpx

from pynecore.core.broker.exceptions import (
    BrokerError,
    ExchangeConnectionError,
    ExchangeOrderRejectedError,
    InsufficientMarginError,
    MarketClosedError,
    OrderDispositionUnknownError,
)
from pynecore.core.broker.journal import (
    CancelOutcome,
    CancelReasonPath,
    CloseOutcome,
    ModifyEntryOutcome,
    ModifyExitOutcome,
)
from pynecore.core.broker.store_helpers import (
    ENTRY_KIND_POSITION,
    ENTRY_KIND_WORKING,
    PENDING_DISPATCH_STATES,
    mark_disposition_unknown,
)
from pynecore.core.broker.models import (
    CancelDispositionOutcome,
    CancelIntent,
    CloseIntent,
    EntryIntent,
    ExchangeOrder,
    ExitIntent,
    OrderStatus,
    OrderType,
)

from .exceptions import CapitalComApiError, CapitalComError, OrderNotFoundError
from ._base import CapitalComHookCollaborator
from .delivery import entry_executed
from .helpers import (
    EXTRAS_KEY_CANCEL_REQUESTED,
    EXTRAS_KEY_CLOSE_LEG_DISPATCHED,
    EXTRAS_KEY_TAKE_OVER_UNPROVEN,
    EXTRAS_KEY_TAKEN_OVER_AT,
    EXTRAS_KEY_TRAIL_COMMAND,
    _confirm_verdict,
    _extract_reject_reason,
    _is_funds_reject,
    _is_market_closed_reject,
    _is_position_gone_reject,
    _retire_parked_partial_close_exposure,
    _venue_rendered_level,
    _wire_float,
    _wire_id,
)
from .models import _DealVerdict, _bracket_leg_id

if TYPE_CHECKING:
    from pynecore.core.broker.storage import OrderRow, RunContext

    from .models import _InstrumentRules

logger = logging.getLogger(__name__)


class _CapitalComModifyEntryHooks:
    """Hook set for the working-order amend dispatch.

    Conforms structurally to
    :class:`pynecore.core.broker.journal.ModifyEntryDispatchHooks`. The
    journal calls hooks by method name (Protocol semantics) so no
    explicit ``isinstance`` is needed.

    Construction captures the per-dispatch wire data (endpoint, PUT
    body, target row). The amend target — the working order itself —
    lives outside the journal's command-row scope; the hook mutates
    its ``exchange_order_id``-keyed row directly via
    ``store.upsert_order`` after the confirm GET so the engine-facing
    :meth:`exchange_order_from_state` can build an
    :class:`ExchangeOrder` from it without a second REST call.
    """

    def __init__(
            self,
            *,
            plugin: CapitalComHookCollaborator,
            target_row: 'OrderRow',
            new_level: float,
            order_type: OrderType,
    ) -> None:
        self._plugin = plugin
        self._target_row = target_row
        self._new_level = new_level
        self._order_type = order_type
        # The grid level the venue kept an off-grid amend at, once its
        # confirm echoed one (:func:`_venue_rendered_level`).
        self._rendered_level: float | None = None

    async def submit_amend(
            self, *, coid: str, target_coid: str,
            old_intent: EntryIntent, new_intent: EntryIntent,
    ) -> ModifyEntryOutcome:
        """PUT ``/workingorders/{dealId}`` with the new level and confirm.

        Capital.com lets us atomically rewrite the level of a pending
        working order — cheaper and safer than cancel+create. ``size``
        and order-type changes are caught by the orchestrator's
        cancel+create fallback before this hook runs, so by the time
        we get here the only thing changing is the level.

        Network failures on either the PUT or the confirms GET map to
        :class:`OrderDispositionUnknownError` — recovery on next start
        re-evaluates against the broker's authoritative view.
        """
        if target_coid != self._target_row.client_order_id:
            raise ValueError(
                f"Modify-entry target mismatch: hook has "
                f"{self._target_row.client_order_id!r}, journal supplied "
                f"{target_coid!r}"
            )
        if old_intent.order_type != self._order_type:
            raise ValueError(
                f"Modify-entry order type mismatch: hook has "
                f"{self._order_type.value!r}, old intent has "
                f"{old_intent.order_type.value!r}"
            )
        new_intent_level = (
            new_intent.limit
            if new_intent.order_type == OrderType.LIMIT else new_intent.stop
        )
        if new_intent_level is None or abs(new_intent_level - self._new_level) > 1e-9:
            raise ValueError(
                f"Modify-entry level mismatch: hook has {self._new_level!r}, "
                f"new intent has {new_intent_level!r}"
            )

        deal_id = self._target_row.exchange_order_id
        body = {'level': self._new_level}
        old_level = (
            old_intent.limit
            if old_intent.order_type == OrderType.LIMIT else old_intent.stop
        )

        # The level is the bot's own order state: the working-order guard
        # expects it before the PUT leaves, so the venue showing it is never
        # read as someone else's edit, and the venue still showing the old
        # level is never read as one either.
        with self._plugin.working_order_write(
                self._target_row, self._new_level, previous_level=old_level,
        ) as guard_write:
            try:
                put_resp = await guard_write.send(self._plugin.call_api(
                    f'workingorders/{deal_id}', data=body, method='put',
                ))
            except (httpx.TimeoutException, httpx.RequestError,
                    ConnectionError, ExchangeConnectionError) as net:
                raise OrderDispositionUnknownError(
                    f"Capital PUT workingorders/{deal_id} ambiguous: {net}",
                    client_order_id=coid,
                    cause=net if isinstance(net, Exception) else None,
                    predecessor_cancel_ids=(),
                ) from net

            deal_ref = put_resp.get('dealReference')
            if not deal_ref:
                raise OrderDispositionUnknownError(
                    f"Capital PUT workingorders/{deal_id}: no dealReference "
                    f"in response",
                    client_order_id=coid,
                    predecessor_cancel_ids=(),
                )

            # The reference is durable before its confirm is read, so a
            # restart's recovery can ask the venue about this amend.
            if self._plugin.store_ctx is not None:
                self._plugin.store_ctx.add_ref(coid, 'deal_reference', str(deal_ref))
            try:
                confirm = await self._plugin.call_api(
                    f'confirms/{deal_ref}', method='get',
                )
            except (httpx.TimeoutException, httpx.RequestError,
                    ConnectionError, BrokerError, CapitalComError) as net:
                # Every failure of the GET (a throttle, a mapped refusal, an
                # unparseable body included) is about the GET: the PUT went
                # out and may be in effect.
                raise OrderDispositionUnknownError(
                    f"Capital GET confirms/{deal_ref} ambiguous after "
                    f"working-order amend: {net}",
                    client_order_id=coid,
                    cause=net if isinstance(net, Exception) else None,
                    predecessor_cancel_ids=(),
                ) from net

            deal_status = _confirm_verdict(confirm)
            if deal_status is None:
                # No verdict: the order may still rest at its old level, and
                # executing there must not be booked against the new one.
                raise OrderDispositionUnknownError(
                    f"Capital GET confirms/{deal_ref} gave no verdict after "
                    f"working-order amend: {confirm!r}",
                    client_order_id=coid,
                    predecessor_cancel_ids=(),
                )
            if deal_status == 'REJECTED':
                guard_write.refused()
                reason = _extract_reject_reason(confirm)
                if _is_market_closed_reject(reason):
                    raise MarketClosedError(
                        f"Capital working-order amend declined, market closed: {reason}",
                    )
                if _is_funds_reject(reason):
                    raise InsufficientMarginError(
                        f"Capital reject on working-order amend: {reason}",
                    )
                raise ExchangeOrderRejectedError(
                    f"Capital confirm REJECTED on working-order amend: {reason}",
                )

            echoed_level_raw = confirm.get('level')
            if echoed_level_raw is None:
                echoed_level_raw = put_resp.get('level')
            echoed_level = _wire_float(echoed_level_raw, finite=True)
            if echoed_level is None:
                echoed_level = self._new_level
            # The venue keeps a level between two ticks at a grid neighbour:
            # its echo of this amend is the level the guard accepts.
            try:
                tick = (await self._plugin.instrument_rules(self._target_row.symbol)).price_tick
            except (BrokerError, CapitalComError, httpx.HTTPError):
                tick = 0.0
            rendered = _venue_rendered_level(echoed_level_raw, self._new_level, tick)
            self._rendered_level = rendered
            if rendered is not None:
                levels = guard_write.levels
                guard_write.levels = (replace(levels, stop=rendered) if levels.stop is not None
                                      else replace(levels, limit=rendered))
            guard_write.accepted()

        # Mirror the new level onto the target row so the engine sees it
        # immediately. The target row lives outside the journal's
        # command-row scope, so the hook owns this write.
        # Unjournaled, the amend parks; the poll's resolver (or a restart's
        # recovery) mirrors the level the venue holds (``_mirror_amended_level``).
        if self._plugin.store_ctx is not None:
            with _parked_on_journal_failure(coid, "the amended entry level"):
                existing = self._plugin.store_ctx.get_order(
                    self._target_row.client_order_id,
                )
                merged_extras = dict((existing.extras or {}) if existing else {})
                merged_extras['amended_level'] = echoed_level
                self._plugin.store_ctx.upsert_order(
                    self._target_row.client_order_id,
                    extras=merged_extras,
                )

        return ModifyEntryOutcome(
            server_ref=str(deal_ref),
            new_level=echoed_level,
            raw=confirm,
        )

    def exchange_order_from_state(
            self, *, row: 'OrderRow', new_intent: EntryIntent,
            outcome: ModifyEntryOutcome,
    ) -> list[ExchangeOrder]:
        """Build the engine-facing :class:`ExchangeOrder` for the amended order.

        ``row`` is the journal's *command* row (the modify dispatch
        record); the engine wants the *target* working order back. Read
        the latest target row directly from the store so its echoed
        level (mirrored by :meth:`submit_amend`) is included.
        """
        expected = self._rendered_level if self._rendered_level is not None else self._new_level
        if abs(outcome.new_level - expected) > 1e-9:
            raise RuntimeError(
                f"Modify-entry outcome mismatch: expected {expected!r}, "
                f"got {outcome.new_level!r}"
            )
        if row.symbol != new_intent.symbol:
            raise RuntimeError(
                f"Modify-entry command symbol {row.symbol!r} does not match "
                f"intent symbol {new_intent.symbol!r}"
            )
        target = (
            self._plugin.store_ctx.get_order(self._target_row.client_order_id)
            if self._plugin.store_ctx is not None else self._target_row
        )
        if target is None:
            target = self._target_row
        return [ExchangeOrder(
            id=target.exchange_order_id or '',
            symbol=target.symbol,
            side=target.side,
            order_type=new_intent.order_type,
            qty=target.qty,
            filled_qty=target.filled_qty,
            remaining_qty=max(0.0, target.qty - target.filled_qty),
            price=new_intent.limit,
            stop_price=new_intent.stop,
            average_fill_price=None,
            status=OrderStatus.OPEN,
            timestamp=target.updated_ts_ms / 1000.0,
            fee=0.0,
            fee_currency='',
            reduce_only=False,
            client_order_id=target.client_order_id,
        )]


@contextmanager
def _parked_on_journal_failure(coid: str, what: str) -> Iterator[None]:
    """Raise a storage failure after an accepted venue write as a typed park.

    The command is marked ``disposition_unknown``, which the poll's resolvers
    settle from venue data; a raw storage error would leave it pending for a
    restart's recovery only.

    :param coid: The command's client order id.
    :param what: The state the failed write journals, for the message.
    """
    try:
        yield
    except sqlite3.Error as failed:
        logger.error("%s of %s could not be journaled (%s); parked", what, coid, failed)
        raise OrderDispositionUnknownError(
            f"{what} of {coid} landed on the venue, but could not be journaled: {failed}",
            client_order_id=coid,
            cause=failed,
        ) from failed


def _unbooked_working_entry(row: 'OrderRow') -> bool:
    """Whether ``row`` is a resting entry order whose execution no read has shown.

    A ``DELETE`` answering 404 says the order is gone, not how: an executed
    order answers it too. A taken-over order
    (:data:`~pynecore_capitalcom.helpers.EXTRAS_KEY_TAKEN_OVER_AT`) may have
    executed before its id was known, and only the snapshot loop books that,
    onto this row; an own order's execution activity may not be read yet, and
    the activity bridge finds the order's row only while it is live. Either
    way closing the row on the 404 alone would lose the execution, and its
    entry would go out again.

    :param row: The entry row.
    :return: ``True`` for a working row without an execution read
        (:func:`~pynecore_capitalcom.delivery.entry_executed`).
    """
    extras = row.extras or {}
    return (extras.get('kind') == ENTRY_KIND_WORKING
            and extras.get('entry_filled_at') is None
            and not entry_executed(extras))


def _surviving_sister_levels(
        store_ctx: 'RunContext | None', row: 'OrderRow',
        parent_deal_id: str, leg_kind: str,
) -> dict:
    """Bracket fields a single-leg clear must re-send for the other leg.

    ``PUT /positions/{dealId}`` replaces every bracket field, so clearing one
    leg with a body naming only that leg would clear its sister as well. The
    sister's live journal row tells what the venue carries for it: a fixed
    level, a native trailing stop (active, or accepted by the activation
    monitor), or nothing. A stop leg waiting for its trailing activation
    still carries its fixed stop level on the venue when the exit had one.

    :param store_ctx: The run journal.
    :param row: The leg row being cleared.
    :param parent_deal_id: The position both legs sit on.
    :param leg_kind: ``'tp'`` or ``'sl'`` — the leg being cleared.
    :return: The sister's PUT fields; empty when it has none on the venue.
    """
    if store_ctx is None:
        return {}
    sister_kind = 'sl' if leg_kind == 'tp' else 'tp'
    for other in store_ctx.iter_live_orders():
        extras = other.extras or {}
        if (other.client_order_id == row.client_order_id
                or extras.get('leg_kind') != sister_kind
                or str(extras.get('parent_deal_id')) != parent_deal_id
                or other.state not in ('confirmed', 'disposition_unknown')):
            continue
        if sister_kind == 'tp':
            return ({'profitLevel': float(other.tp_level)}
                    if other.tp_level is not None else {})
        trail_state = extras.get('trail_state')
        if other.trailing_stop or trail_state == 'activating':
            distance = (other.trailing_distance
                        if other.trailing_distance is not None
                        else _wire_float(extras.get('trail_offset'), finite=True))
            if distance is None:
                return {}
            return {'trailingStop': True, 'stopDistance': float(distance)}
        if other.sl_level is not None:
            return {'stopLevel': float(other.sl_level)}
        return {}
    return {}


class _CapitalComCancelHooks:
    """Hook set for the cancel dispatch's per-target sweep.

    Conforms structurally to
    :class:`pynecore.core.broker.journal.CancelDispatchHooks`. The
    journal owns the command-row lifecycle (``submitted`` → ``confirmed``
    + ``close_order``); this hook owns the wire format for every target
    type the per-target loop encounters:

    * **Working order** with an ``exchange_order_id`` → DELETE
      ``/workingorders/{dealId}``. ``OrderNotFoundError`` is absorbed
      as the benign already-gone path (the broker had already cancelled
      it, typically because the underlying market closed or another
      cancel landed first).
    * **Bracket leg** (``leg_kind in {'tp','sl'}``) with a matching
      ``from_entry`` cancel → PUT ``/positions/{parent_deal_id}`` with
      ``profitLevel: null`` or ``stopLevel: null``. Trailing SLs add
      ``trailingStop: False`` so the native trailing mechanism stops
      managing the parent. The PUT replaces every bracket field, so a
      sister leg that stays live is re-sent with its own level.
    * **Bracket leg** picked up by an entry cancel (``from_entry is
      None``) → silent skip; TV semantics: ``strategy.cancel(entry_id)``
      after the entry filled must leave the protective bracket alive.
    * **Filled position** (``kind == 'position'``, or a working-order row
      whose execution was read,
      :func:`~pynecore_capitalcom.delivery.entry_executed`) → silent
      ``cancel_noop`` audit event; never DELETE a filled position from
      a cancel intent.
    * **Entry submission without a deal id yet** (a pending dispatch
      state: ``submitted``, ``server_ref_seen``, ``disposition_unknown``)
      → the cancel is stamped on the row
      (:data:`~pynecore_capitalcom.helpers.EXTRAS_KEY_CANCEL_REQUESTED`)
      and the row stays pending, so the resolver that learns its deal id
      DELETEs the working order instead of promoting it, and one that
      finds it never landed rejects it.
    * **Held take-over** (stamped
      :data:`~pynecore_capitalcom.helpers.EXTRAS_KEY_TAKE_OVER_UNPROVEN`) →
      silent skip, the row stays live until the bot has proven its fill from
      the venue's history (:mod:`~pynecore_capitalcom.order_history`). A working order
      the poll stamps while its DELETE is in flight is held the same way
      when the answer comes back: the row is read again, under the store's
      write lock, before it is closed, and a held row is left live and
      listed in :attr:`~_CapitalComCancelHooks.held_coids`. A row whose
      fill the poll booked while the DELETE was in flight is a filled
      position by then: ``cancel_noop``, never closed.
    * **Resting entry with no execution read** whose DELETE answers 404 →
      the order may have executed (:func:`_unbooked_working_entry`). The row
      is closed only when the venue's activity shows the order ended without
      a fill; otherwise it stays live, a ``cancel_unsettled_execution`` event
      is logged, and it is listed in
      :attr:`~_CapitalComCancelHooks.unsettled_coids`. The poll books an
      execution the activity shows, and the disappearance verdict reads the
      history before it calls the order cancelled.

    The hook closes each target row it actively swept (DELETE landed,
    PUT-null landed, or broker reported already-gone). Skipped rows
    stay live. The :class:`CancelOutcome.reason_path` reflects the
    aggregate verdict: ``deleted`` if anything was actively swept,
    ``already_gone`` if every wire call hit a 404, ``noop`` only when
    no live row matched the intent at all.
    """

    def __init__(
            self,
            *,
            plugin: CapitalComHookCollaborator,
    ) -> None:
        self._plugin = plugin
        #: Targets found held after their DELETE: the cancel did not settle them.
        self.held_coids: list[str] = []
        #: Resting entries with no execution read whose DELETE answered 404
        #: without the venue's word that the order ended unfilled: left live,
        #: the cancel unsettled.
        self.unsettled_coids: list[str] = []

    async def submit_cancel(
            self, *, coid: str, intent: CancelIntent,
            targets: list['OrderRow'],
    ) -> CancelOutcome:
        """Sweep every target row and return an aggregated outcome.

        The journal already persisted the command row plus the
        ``dispatch_submitted`` audit event before calling this method.
        On per-target completion the hook closes the target row and
        logs the matching ``cancelled`` / ``cancel_already_gone`` /
        ``cancel_noop`` event so the audit trail stays compatible with
        the pre-journal implementation. Network failures on a wire
        call (or on the confirm read after a bracket-leg PUT) raise
        :class:`OrderDispositionUnknownError`; the journal flips the
        command row to ``disposition_unknown`` and recovery on next start
        re-evaluates. A bracket-leg PUT the venue confirms ``REJECTED``
        leaves the leg row live and raises
        :class:`ExchangeOrderRejectedError`.
        """
        store_ctx = self._plugin.store_ctx
        applied: list[str] = []
        swept_count = 0
        already_gone_count = 0

        if not targets:
            return CancelOutcome(
                succeeded=True, reason_path='noop',
                cleared_legs=0, applied_target_coids=[],
            )

        for row in targets:
            extras = row.extras or {}
            if extras.get(EXTRAS_KEY_TAKE_OVER_UNPROVEN) is not None:
                # A take-over whose fill could not be proven: its working
                # order executed, so the DELETE would answer 404 and the
                # already-gone path would close the row and release the entry
                # for a second send. ``execute_cancel`` keeps such rows out of
                # the sweep; the row stays until the bot proves its fill.
                continue
            if (row.state in PENDING_DISPATCH_STATES
                    and not row.exchange_order_id
                    and extras.get('kind') in (ENTRY_KIND_WORKING,
                                               ENTRY_KIND_POSITION)):
                # A pending submission: the POST may well have landed, but
                # its answer never came (a confirms glitch, or a process
                # that ended before it), so there is no deal id to DELETE
                # yet. Skipping it would LOSE the cancel — the resolver
                # later learns the id and the order goes live although
                # Pine already cancelled it (measured live: Capital.com
                # resting lane, cycle 136 — a stop entry POSTed into a 504
                # outage was cancelled three bars later as ``noop``,
                # confirmed on the retry and filled). Moving the row to a
                # state of its own loses it as well: no resolver looks a
                # row up outside the pending states (measured live,
                # 2026-08-17: an inherited ``submitted`` stop moved to
                # ``cancel_pending`` stayed live for three months). Stamp
                # the request on the row and leave its state; the resolver
                # DELETEs the working order the moment the id lands (a
                # market entry that turns out filled makes the cancel a
                # no-op, as after any other fill).
                if store_ctx is not None:
                    merged = dict(extras)
                    merged[EXTRAS_KEY_CANCEL_REQUESTED] = {
                        'cancel_coid': coid,
                        'intent_key': intent.intent_key,
                    }
                    store_ctx.upsert_order(row.client_order_id, extras=merged)
                    store_ctx.log_event(
                        'cancel_deferred_parked',
                        client_order_id=row.client_order_id,
                        intent_key=intent.intent_key,
                        payload={'deal_reference': extras.get('deal_reference')},
                    )
                continue
            if row.state not in ('submitted', 'server_ref_seen', 'confirmed'):
                continue

            leg_kind = extras.get('leg_kind')

            # Bracket leg: ``execute_exit`` stamps ``leg_kind`` ('tp'/'sl')
            # plus ``parent_deal_id`` and stores no ``exchange_order_id``
            # because the level is a position attribute, not an order. The
            # cancel must clear that one level on the parent position via
            # PUT — DELETE on the bracket row id is not a thing.
            #
            # Gate on ``intent.from_entry is not None``: bracket rows store
            # ``pine_entry_id = intent.from_entry`` (the entry id), so an
            # entry-side ``CancelIntent(pine_id='Long', from_entry=None)``
            # would otherwise match the bracket and clear protective exits
            # from a still-open position. Only ``strategy.cancel(exit_id)``
            # carries a non-None ``from_entry`` and should remove brackets.
            if leg_kind in ('tp', 'sl') and intent.from_entry is not None:
                parent_deal_id = extras.get('parent_deal_id')
                if not parent_deal_id:
                    if store_ctx is not None:
                        store_ctx.set_order_state(
                            row.client_order_id, 'cancel_pending',
                        )
                    continue
                # ``stopLevel: null`` / ``profitLevel: null`` clears the
                # leg. A trailing SL needs the ``trailingStop: False`` flag
                # too: clearing ``stopLevel`` alone does not disable the
                # native trailing mechanism, so without this the broker
                # would keep the trailing stop active even after the local
                # row is closed. ``PUT /positions/{dealId}`` replaces every
                # bracket field (verified 2026-05-25, a field the body omits
                # is cleared), so the sister leg that stays live is re-sent
                # with its own level.
                body: dict
                if leg_kind == 'tp':
                    body = {'profitLevel': None}
                else:
                    body = {'stopLevel': None}
                    if row.trailing_distance or extras.get('trail_offset'):
                        body['trailingStop'] = False
                body.update(_surviving_sister_levels(
                    store_ctx, row, str(parent_deal_id), leg_kind,
                ))
                target_already_gone = False
                reject_reason: str | None = None
                try:
                    with self._plugin.protection_write(
                            str(parent_deal_id), body,
                    ) as protection:
                        resp = await protection.send(self._plugin.call_api(
                            f'positions/{parent_deal_id}',
                            data=body, method='put',
                        ))
                        # Mirror the confirm round-trip ``execute_exit`` /
                        # ``modify_exit`` already perform after every bracket
                        # PUT — Capital.com's confirms endpoint is TTL-bounded
                        # and the activity stream uses it as the truth source.
                        new_ref = (resp or {}).get('dealReference') \
                            if isinstance(resp, dict) else None
                        confirm: dict = {}
                        if new_ref:
                            try:
                                confirm = await self._plugin.call_api(
                                    f'confirms/{new_ref}', method='get',
                                )
                            except (httpx.TimeoutException, httpx.RequestError,
                                    ConnectionError, CapitalComError,
                                    BrokerError) as net:
                                # The PUT was answered, only its verdict could
                                # not be read (a confirm 404 is the TTL, not a
                                # gone position): the leg stays live and the
                                # cancel is ambiguous.
                                raise OrderDispositionUnknownError(
                                    f"Capital cancel-sweep confirm {new_ref} for "
                                    f"positions/{parent_deal_id} ambiguous: {net}",
                                    client_order_id=coid,
                                    cause=net if isinstance(net, Exception) else None,
                                ) from net
                        verdict = _confirm_verdict(confirm) if new_ref else 'ACCEPTED'
                        if verdict is None:
                            # No verdict: the level may still stand, so the
                            # leg stays live and the cancel is ambiguous.
                            raise OrderDispositionUnknownError(
                                f"Capital cancel-sweep confirm {new_ref} for "
                                f"positions/{parent_deal_id} gave no verdict: {confirm!r}",
                                client_order_id=coid,
                            )
                        if verdict == 'REJECTED':
                            protection.refused()
                            reject_reason = _extract_reject_reason(confirm)
                        else:
                            protection.accepted()
                except (httpx.TimeoutException, httpx.RequestError,
                        ConnectionError, ExchangeConnectionError) as net:
                    raise OrderDispositionUnknownError(
                        f"Capital PUT positions/{parent_deal_id} ambiguous "
                        f"during cancel sweep: {net}",
                        client_order_id=coid,
                        cause=net if isinstance(net, Exception) else None,
                    ) from net
                except OrderNotFoundError:
                    target_already_gone = True
                if reject_reason is not None and _is_position_gone_reject(reject_reason):
                    # The venue closed the position (its stop or limit fired)
                    # before the sweep reached it: the bracket went with it,
                    # exactly like the 404 above. Capital answers this with a
                    # REJECTED confirm; capitalcom cycle 348 died on it.
                    reject_reason = None
                    target_already_gone = True
                if target_already_gone:
                    # Position already gone — bracket is gone with it.
                    if store_ctx is not None:
                        store_ctx.log_event(
                            'cancel_already_gone',
                            client_order_id=row.client_order_id,
                            exchange_order_id=str(parent_deal_id),
                            intent_key=intent.intent_key,
                        )
                if reject_reason is not None:
                    # The venue kept the leg: it stays live locally, and the
                    # journal marks the cancel rejected.
                    if store_ctx is not None:
                        store_ctx.log_event(
                            'cancel_rejected',
                            client_order_id=row.client_order_id,
                            exchange_order_id=str(parent_deal_id),
                            intent_key=intent.intent_key,
                            payload={'leg_kind': leg_kind, 'reason': reject_reason},
                        )
                    if _is_market_closed_reject(reject_reason):
                        raise MarketClosedError(
                            f"Capital bracket-leg cancel on positions/{parent_deal_id} "
                            f"declined, market closed: {reject_reason}",
                        )
                    raise ExchangeOrderRejectedError(
                        f"Capital bracket-leg cancel on positions/{parent_deal_id} "
                        f"REJECTED: {reject_reason}",
                    )
                if store_ctx is not None:
                    store_ctx.close_order(row.client_order_id)
                    store_ctx.log_event(
                        'cancelled',
                        client_order_id=row.client_order_id,
                        exchange_order_id=str(parent_deal_id),
                        intent_key=intent.intent_key,
                        payload={'leg_kind': leg_kind,
                                 'cleared_via': 'put_position'},
                    )
                applied.append(row.client_order_id)
                if target_already_gone:
                    already_gone_count += 1
                else:
                    swept_count += 1
                continue
            if leg_kind in ('tp', 'sl'):
                # Bracket row picked up by an entry cancel (pine_entry_id
                # match). TV semantics: cancel(entry_id) is a no-op — the
                # protective exit must survive. Skip without touching the
                # broker or the local state.
                continue

            if not row.exchange_order_id:
                # Only a pending submission lacks its deal id on this venue,
                # and the branch above stamped it: there is nothing to DELETE.
                continue

            kind = extras.get('kind', 'working')

            # Filled position: TV-verified semantics for ``strategy.cancel``
            # after the entry has filled is a no-op — never close the
            # position from a cancel intent. (Same rule as
            # ``Position._remove_order_by_id`` upstream; this is the
            # broker-side guard against a stale/ambiguous cancel intent
            # still reaching the plugin.) A working-order row whose execution
            # was read (:func:`~pynecore_capitalcom.delivery.entry_executed`)
            # is a filled position too: its order is gone, so no DELETE is
            # sent for it.
            if kind == 'position' or entry_executed(extras):
                if store_ctx is not None:
                    store_ctx.log_event(
                        'cancel_noop',
                        client_order_id=row.client_order_id,
                        exchange_order_id=row.exchange_order_id,
                        intent_key=intent.intent_key,
                        payload={'reason': 'already_filled',
                                 'pine_id': intent.pine_id,
                                 'from_entry': intent.from_entry},
                    )
                continue

            # Working order: real DELETE.
            target_already_gone = False
            try:
                with self._plugin.own_cancel(row.client_order_id) as sent_at:
                    await self._plugin.call_api(
                        f'workingorders/{row.exchange_order_id}', method='delete',
                    )
            except (httpx.TimeoutException, httpx.RequestError,
                    ConnectionError, ExchangeConnectionError) as net:
                raise OrderDispositionUnknownError(
                    f"Capital DELETE workingorders/{row.exchange_order_id} "
                    f"ambiguous during cancel sweep: {net}",
                    client_order_id=coid,
                    cause=net if isinstance(net, Exception) else None,
                ) from net
            except OrderNotFoundError:
                target_already_gone = True
                if store_ctx is not None:
                    store_ctx.log_event(
                        'cancel_already_gone',
                        client_order_id=row.client_order_id,
                        exchange_order_id=row.exchange_order_id,
                        intent_key=intent.intent_key,
                    )
            else:
                # The venue still had the order resting when it took the
                # DELETE: evidence the close attribution may need later.
                self._plugin.stamp_own_cancel_accepted(row.client_order_id, sent_at)
            # A 404 is also what an executed order answers, and a row closed
            # now loses that execution (see ``_unbooked_working_entry``).
            # Only the venue's word that the order ended without a fill
            # retires such a row.
            gone_outcome: CancelDispositionOutcome | None = None
            if target_already_gone and _unbooked_working_entry(row):
                # An earlier DELETE of this order the venue accepted while it
                # was still resting cancelled it: the 404 now is that cancel.
                gone_outcome = (
                    CancelDispositionOutcome.CANCEL_CONFIRMED
                    if self._plugin.own_cancel_accepted(row.client_order_id)
                    else await self._plugin.classify_cancel_via_activity(
                        str(row.exchange_order_id)))
            if store_ctx is not None:
                # The row read before the request is stale. The poll may have
                # stamped it as a held take-over while the DELETE was in
                # flight (its order had executed), or booked its fill onto
                # it: closing it would release the entry for a second send,
                # or retire a live position. A row still on its working
                # order's ``dealId`` whose execution was read
                # (:func:`~pynecore_capitalcom.delivery.entry_executed`) is a
                # live position too: the 404 is its execution.
                with store_ctx.transaction():
                    current = store_ctx.get_order(row.client_order_id)
                    current_extras = (current.extras or {}) if current is not None else {}
                    held = current_extras.get(EXTRAS_KEY_TAKE_OVER_UNPROVEN) is not None
                    filled = (current is not None
                              and (current_extras.get('kind') == ENTRY_KIND_POSITION
                                   or entry_executed(current_extras)))
                    unsettled = (not held and not filled and current is not None
                                 and target_already_gone and _unbooked_working_entry(current)
                                 and gone_outcome not in (
                                     CancelDispositionOutcome.CANCEL_CONFIRMED,
                                     CancelDispositionOutcome.TOO_LATE_TO_CANCEL))
                    if filled and not held:
                        store_ctx.log_event(
                            'cancel_noop',
                            client_order_id=row.client_order_id,
                            exchange_order_id=current.exchange_order_id
                            if current is not None else None,
                            intent_key=intent.intent_key,
                            payload={'reason': 'already_filled',
                                     'pine_id': intent.pine_id,
                                     'from_entry': intent.from_entry},
                        )
                    elif unsettled:
                        store_ctx.log_event(
                            'cancel_unsettled_execution',
                            client_order_id=row.client_order_id,
                            exchange_order_id=row.exchange_order_id,
                            intent_key=intent.intent_key,
                            payload={'activity_outcome': gone_outcome.value
                                     if gone_outcome is not None else None},
                        )
                    elif not held:
                        store_ctx.close_order(row.client_order_id)
                        store_ctx.log_event(
                            'cancelled',
                            client_order_id=row.client_order_id,
                            exchange_order_id=row.exchange_order_id,
                            intent_key=intent.intent_key,
                        )
                if held and current is not None:
                    self._plugin.hold_take_over_dispatch(current, 'cancel')
                    self.held_coids.append(row.client_order_id)
                    continue
                if filled:
                    continue
                if unsettled:
                    self.unsettled_coids.append(row.client_order_id)
                    continue
            applied.append(row.client_order_id)
            if target_already_gone:
                already_gone_count += 1
            else:
                swept_count += 1

        reason_path: CancelReasonPath
        if swept_count > 0:
            reason_path = 'deleted'
        elif already_gone_count > 0:
            reason_path = 'already_gone'
        else:
            # Every matched row was a filled position, bracket-on-entry
            # cancel skip, or cancel_pending deferral — no wire call
            # produced a verdict, so report ``noop`` for the dispatch as
            # a whole. The audit chain still carries the per-row
            # ``cancel_noop`` events.
            reason_path = 'noop'

        return CancelOutcome(
            succeeded=True,
            reason_path=reason_path,
            cleared_legs=len(applied),
            applied_target_coids=applied,
        )

    @staticmethod
    def exchange_order_from_state(
            *, row: 'OrderRow', intent: CancelIntent,
            outcome: CancelOutcome,
    ) -> ExchangeOrder:
        """Synthesise a :class:`ExchangeOrder` for the cancel command row.

        The engine's cancel signature returns ``bool``, so this synthetic
        order is only used by callers that want a uniform object shape
        through the journal — the orchestrator in ``execute_cancel``
        discards it and returns ``True``.
        """
        if outcome.reason_path not in ('deleted', 'already_gone', 'noop'):
            raise RuntimeError(
                f"Unsupported Capital.com cancel outcome: {outcome.reason_path!r}"
            )
        return ExchangeOrder(
            id=row.client_order_id,
            symbol=intent.symbol,
            side=row.side,
            order_type=OrderType.MARKET,
            qty=row.qty,
            filled_qty=0.0,
            remaining_qty=0.0,
            price=None,
            stop_price=None,
            average_fill_price=None,
            status=OrderStatus.CANCELLED,
            timestamp=row.updated_ts_ms / 1000.0,
            fee=0.0,
            fee_currency='',
            reduce_only=False,
            client_order_id=row.client_order_id,
        )


class _CapitalComCloseHooks:
    """Hook set for the close dispatch.

    Conforms structurally to
    :class:`pynecore.core.broker.journal.CloseDispatchHooks`. Two wire
    shapes:

    * **Full close** — issue ``DELETE /positions/{dealId}`` for every
      target position. The DELETE is synchronous; no confirm GET, no
      ``dealReference``. The hook advances each target row to
      ``closing`` and logs a per-target ``close_dispatched`` event so
      the activity stream can later promote the row to ``closed``.
    * **Partial close** — Capital.com has no native partial-close
      endpoint, so the plugin emulates it by issuing an opposite-side
      ``POST /positions``. A filled outcome requires an exact target-deal
      residual in the authoritative post-snapshot. A reverse leg is deleted
      only when the venue confirm explicitly attributes its ``dealId`` to
      this POST; timestamp proximity is never treated as ownership proof.

    Only one of :meth:`submit_full_close` / :meth:`submit_partial_close`
    is invoked per dispatch — the orchestrator decides between them
    based on whether the intent's quantity matches the live position
    total, and passes the matching ``kind`` to
    :meth:`pynecore.core.broker.journal.DispatchJournal.run_close`.

    A ``held_execution_close`` is a full close whose fills carry the close's
    own client order id: ``held_sizes`` names the venue size of each target's
    deal (by the target row's client order id), the own-close record of each
    DELETE keeps the close's ``coid`` with that size, the ``closing`` state
    stamps it (:data:`~pynecore_capitalcom.helpers.EXTRAS_KEY_CLOSE_LEG_DISPATCHED`),
    and the close reports the sum of the sizes as its quantity.
    """

    def __init__(
            self,
            *,
            plugin: CapitalComHookCollaborator,
            rules: '_InstrumentRules',
            target_deal_ids: frozenset[str],
            target_coid: str | None = None,
            held_sizes: dict[str, float] | None = None,
    ) -> None:
        self._plugin = plugin
        self._rules = rules
        self._target_deal_ids = target_deal_ids
        self._target_coid = target_coid
        self._held_sizes = held_sizes

    async def submit_full_close(
            self, *, coid: str, intent: CloseIntent,
            targets: list['OrderRow'],
    ) -> CloseOutcome:
        """DELETE every target position synchronously.

        No confirm step gates the dispatch: the broker's 200 means the
        position has been queued for closure. The hook mirrors each
        target row's state to ``closing`` and emits a per-target
        ``close_dispatched`` audit event so the activity stream's
        subsequent close activity can match the local row. The
        ``dealReference`` the DELETE returns is persisted on the target
        row (``extras['close_deal_reference']``): the close fill normally
        arrives through the activity stream, but the venue does not
        always publish that activity, and the snapshot reconcile then
        prices the vanished ``closing`` row's fill from
        ``GET /confirms/{dealReference}`` instead.

        Network errors raise :class:`OrderDispositionUnknownError`. The
        persist-first close command retains every target ``dealId`` and restart
        recovery resolves the ambiguity against the authoritative positions
        snapshot. Treating the same condition as manual intervention would
        quarantine the bot even when the DELETE landed and the venue is
        already flat.

        A not-found DELETE counts the target as swept only when the deal is
        gone (:meth:`~pynecore_capitalcom.identity._DealIdentityMixin._resolve_own_deal`).
        A target that moved onto another ``dealId`` is closed there; one the
        venue lists or that is still materialising, but cannot route a close
        to, raises :class:`OrderDispositionUnknownError`: nothing closed, and
        reporting the close as landed would let the engine book a close the
        venue never made (measured live: capitalcom cycle 442, the DELETE on
        the confirm's working-order ``dealId`` answered not-found, the
        position under its fresh ``dealId`` stayed open and unprotected).
        """
        store_ctx = self._plugin.store_ctx
        applied_targets: list[str] = []
        # The first landed DELETE whose ``closing`` state could not be
        # journaled: the remaining targets are still closed, then the command
        # parks, and the poll's resolver books each target the snapshot no
        # longer lists (``_resolve_full_close_dispositions``).
        unjournaled: str | None = None
        unjournaled_cause: sqlite3.Error | None = None
        # Targets whose DELETE did not land after such a target: the rest are
        # still sent, as every target is a close of its own; the snapshot
        # keeps listing these, so the parked command waits on them.
        not_landed: list[str] = []
        not_landed_cause: BrokerError | None = None
        held_sizes = self._held_sizes
        label_coid = coid if held_sizes is not None else None
        for row in targets:
            unjournaled_target = False
            leg_size = held_sizes.get(row.client_order_id) if held_sizes is not None else None
            try:
                close_ref: str | None = None
                already_gone = False
                deal_id = row.exchange_order_id or ''
                # A not-found is judged by the deal's identity before the target
                # counts as swept: the row may hold another deal by now (the
                # confirm named the executed working order, the position opened
                # under a fresh ``dealId``), or a deal the venue does not list
                # yet. One more DELETE goes to the deal the row holds.
                for attempt in range(2):
                    try:
                        with self._plugin.own_close([deal_id], full=True, size=None,
                                                    coid=label_coid, leg_size=leg_size):
                            resp = await self._plugin.call_api(
                                f'positions/{deal_id}', method='delete',
                            )
                        if isinstance(resp, dict):
                            close_ref = _wire_id(resp.get('dealReference'))
                        break
                    except (httpx.TimeoutException, httpx.RequestError,
                            ConnectionError, ExchangeConnectionError) as net:
                        raise OrderDispositionUnknownError(
                            f"Capital DELETE positions/{deal_id} "
                            f"ambiguous during full close: {net}",
                            client_order_id=coid,
                            cause=net if isinstance(net, Exception) else None,
                        ) from net
                    except CapitalComApiError as exc:
                        # The venue evaluated the DELETE and refused it: nothing
                        # landed, the target is untouched. A session-pause refusal
                        # (measured live: the 21:00 UTC maintenance break) is
                        # non-terminal — the engine retries once trading resumes;
                        # any other verdict is a definitive reject. Letting the raw
                        # provider error escape killed the run through the engine's
                        # generic dispatch net.
                        if _is_market_closed_reject(str(exc)):
                            raise MarketClosedError(
                                f"Capital DELETE positions/{deal_id} "
                                f"declined, market closed: {exc}",
                            ) from exc
                        raise ExchangeOrderRejectedError(
                            f"Capital DELETE positions/{deal_id} "
                            f"rejected: {exc}",
                        ) from exc
                    except OrderNotFoundError as missing:
                        try:
                            verdict, current = await self._plugin.resolve_own_deal(row, deal_id)
                        except (httpx.TimeoutException, httpx.RequestError,
                                ConnectionError, ExchangeConnectionError) as net:
                            raise OrderDispositionUnknownError(
                                f"Capital DELETE positions/{deal_id} not found and "
                                f"the deal could not be judged: {net}",
                                client_order_id=coid,
                                cause=net if isinstance(net, Exception) else None,
                            ) from net
                        if verdict is _DealVerdict.GONE:
                            # The target vanished between the local snapshot and
                            # the DELETE (broker-side natural close, manual
                            # intervention, or another stale dispatch already
                            # swept it). The user's close intent is satisfied
                            # either way — count the target as swept so the
                            # journal's ``mark_closing`` path records it. Letting
                            # ``OrderNotFoundError`` (a subclass of
                            # :class:`ExchangeOrderRejectedError`) escape would
                            # mark the entire close dispatch ``rejected`` —
                            # terminal, no recovery, stale position row left
                            # behind. Mirrors the cancel hook's ``already_gone``
                            # semantics. The ``close_already_gone`` audit is
                            # written with the target's ``closing`` state below.
                            already_gone = True
                            break
                        if verdict is _DealVerdict.MATERIALISING or attempt == 1:
                            # The deal is the run's and is not gone, but the
                            # venue cannot route a close to it yet. Nothing
                            # closed: the command parks, and the position keeps
                            # counting the deal until the venue shows it.
                            if store_ctx is not None:
                                try:
                                    store_ctx.log_event(
                                        'close_target_not_addressable',
                                        client_order_id=row.client_order_id,
                                        exchange_order_id=deal_id,
                                        intent_key=intent.intent_key,
                                        payload={'verdict': verdict.value, 'deal_id': current},
                                    )
                                except sqlite3.Error as failed:
                                    # The audit only explains the park below; a
                                    # failed write must not turn it into a raw
                                    # storage error.
                                    logger.error(
                                        "close of %s parked on %s; its audit could not "
                                        "be journaled (%s)", row.client_order_id, deal_id, failed,
                                    )
                            raise OrderDispositionUnknownError(
                                f"Capital DELETE positions/{deal_id} not found while "
                                f"the deal is {verdict.value} (the entry holds "
                                f"{current}): the close did not land",
                                client_order_id=coid,
                                cause=missing,
                            ) from missing
                        deal_id = current
                if store_ctx is not None:
                    try:
                        self._record_target_closing(
                            store_ctx, row=row, deal_id=deal_id, close_ref=close_ref,
                            intent=intent, already_gone=already_gone,
                            dispatched_coid=label_coid,
                        )
                    except sqlite3.Error as failed:
                        # The DELETE landed (or the deal was already gone): the
                        # target's ``closing`` state is the obligation the
                        # positions snapshot finishes, booking the close fill
                        # when the deal is gone, which the venue does not always
                        # announce with an activity (measured 2026-09-05, cycle
                        # 122). Left ``confirmed``, the deal's disappearance would
                        # read as no close at all, so the transition is written
                        # once more; a second failure parks the close, which the
                        # poll's resolver settles from the positions snapshot once
                        # the deal is gone (``_resolve_full_close_dispositions``).
                        logger.error(
                            "full close of %s landed on %s but its closing state "
                            "could not be journaled (%s); writing it again",
                            row.client_order_id, deal_id, failed,
                        )
                        try:
                            self._record_target_closing(
                                store_ctx, row=row, deal_id=deal_id, close_ref=close_ref,
                                intent=intent, already_gone=already_gone,
                                dispatched_coid=label_coid,
                            )
                        except sqlite3.Error as again:
                            logger.error(
                                "full close of %s landed on %s; its closing state "
                                "could not be journaled again (%s): the close parks",
                                row.client_order_id, deal_id, again,
                            )
                            unjournaled_target = True
                            if unjournaled is None:
                                unjournaled = (
                                    f"Capital DELETE positions/{deal_id} landed, but the "
                                    f"target's closing state could not be journaled: {again}"
                                )
                                unjournaled_cause = again
            except (ExchangeOrderRejectedError, OrderDispositionUnknownError) as failed_target:
                # A DELETE refused, or left ambiguous, after an earlier target's
                # landed DELETE could not be journaled: the command must stay
                # parked, or that target's close would be dropped with the
                # reject, and the targets after this one are still closed,
                # since nothing else would ever send their DELETE.
                if unjournaled is None:
                    raise
                logger.error(
                    "full close %s: the DELETE of %s did not land (%s); the remaining "
                    "targets are still closed and the close parks",
                    coid, row.client_order_id, failed_target,
                )
                not_landed.append(f"{row.client_order_id}: {failed_target}")
                if not_landed_cause is None:
                    not_landed_cause = failed_target
                continue
            if unjournaled_target:
                continue
            applied_targets.append(deal_id)

        if unjournaled is not None:
            message = unjournaled
            if not_landed:
                message += "; DELETEs that did not land: " + "; ".join(not_landed)
            cause: Exception | None = not_landed_cause or unjournaled_cause
            raise OrderDispositionUnknownError(
                message, client_order_id=coid, cause=cause,
            ) from cause
        filled_qty = intent.qty
        if held_sizes is not None:
            filled_qty = round(sum(held_sizes.values()), 12)
        return CloseOutcome(
            mode='full',
            applied_targets=applied_targets,
            deal_reference=None,
            exchange_id=applied_targets[0] if applied_targets else '',
            filled_qty=filled_qty,
        )

    @staticmethod
    def _record_target_closing(
            store_ctx: 'RunContext', *, row: 'OrderRow', deal_id: str,
            close_ref: str | None, intent: CloseIntent, already_gone: bool,
            dispatched_coid: str | None = None,
    ) -> None:
        """Move one full-close target to ``closing``, in one write.

        The state, the DELETE's ``close_deal_reference`` (what the snapshot
        prices the close fill from), the ``coid`` the close's fill reports
        (``dispatched_coid``, a ``held_execution_close``'s,
        :data:`~pynecore_capitalcom.helpers.EXTRAS_KEY_CLOSE_LEG_DISPATCHED`)
        and the ``close_dispatched`` audit commit together, so a failed write
        never leaves a ``closing`` row without its reference or audit. A
        target whose DELETE found the deal already gone gets its
        ``close_already_gone`` audit in the same write.
        """
        with store_ctx.transaction():
            if already_gone:
                store_ctx.log_event(
                    'close_already_gone',
                    client_order_id=row.client_order_id,
                    exchange_order_id=deal_id,
                    intent_key=intent.intent_key,
                )
            store_ctx.set_order_state(row.client_order_id, 'closing')
            if close_ref is not None or dispatched_coid is not None:
                refreshed = store_ctx.get_order(row.client_order_id)
                extras = dict((refreshed or row).extras or {})
                if close_ref is not None:
                    extras['close_deal_reference'] = close_ref
                if dispatched_coid is not None:
                    extras[EXTRAS_KEY_CLOSE_LEG_DISPATCHED] = dispatched_coid
                store_ctx.upsert_order(row.client_order_id, extras=extras)
            store_ctx.log_event(
                'close_dispatched',
                client_order_id=row.client_order_id,
                exchange_order_id=deal_id,
                intent_key=intent.intent_key,
                payload=(
                    {'close_deal_reference': close_ref}
                    if close_ref is not None else None
                ),
            )

    async def submit_partial_close(
            self, *, coid: str, intent: CloseIntent,
    ) -> CloseOutcome:
        """Emulated partial close via opposite-direction POST.

        The account-serialized pre-snapshot persists the exact target deal,
        direction, starting units, and requested reduction before sending the
        non-targetable opposite POST. A filled outcome is returned only when an
        authoritative post-snapshot proves that same deal in the same direction
        at the exact expected residual.

        An accepted confirm with an unchanged target is parked as
        :class:`OrderDispositionUnknownError` for restart recovery; acceptance
        alone is not proof that netting settled. A fresh reverse leg attributable
        to this POST — a new opposite deal the confirm names, or the one deal
        the confirm reports ``OPENED`` that ``/positions`` does not list yet —
        is deleted, then the close is likewise parked rather than reported as
        filled; a DELETE the venue cannot route yet is repeated by the poll. A
        target that something else moved meanwhile (a TP / SL fill, someone
        else's reduction) parks the close as well: the own-close record
        matches this POST's activity later
        (``_resolve_partial_close_dispositions``). Opposite exposure the confirm
        does not attribute to this POST is not deleted here: it is reported and
        the close parked (``report_unattributed_opposite``), so the process
        stays alive and the target's change is judged from its activities; the
        close settles once the fill-report grace passes without an activity of
        its own. A rejected confirm follows the normal exchange-reject path.
        """
        store_ctx = self._plugin.store_ctx
        rules = self._rules

        opposite_dir = 'SELL' if intent.side == 'sell' else 'BUY'
        expected_direction = 'BUY' if intent.side == 'sell' else 'SELL'
        quantized_qty = self._plugin.quantize_size(intent.qty, rules)
        body = {
            'epic': intent.symbol,
            'direction': opposite_dir,
            'size': quantized_qty,
        }

        # The REST collaborator holds the account-scoped process/file lock
        # across the final snapshot and POST. That closes the Pyne-controlled
        # TOCTOU window between plugin instances/processes using this account.
        # External manual/API writers remain outside our control; the
        # post-snapshot ownership validation below still detects mismatches.
        try:
            with self._plugin.own_close(
                    self._target_deal_ids, full=False, size=quantized_qty,
            ) as own_close:
                # The own-close record on the target is how a parked command
                # learns its outcome later: the venue's activity for this POST
                # is matched to the record, whatever else reduced the target
                # meanwhile. Named before the POST leaves, so a process that
                # dies with the request in flight still finds it.
                if store_ctx is not None:
                    target_row = store_ctx.find_by_ref(
                        'deal_id', next(iter(self._target_deal_ids)),
                    )
                    existing = store_ctx.get_order(coid)
                    merged_extras = dict((existing.extras or {}) if existing else {})
                    merged_extras['own_close_sent_at'] = own_close.sent_at
                    if target_row is not None:
                        merged_extras['target_coid'] = target_row.client_order_id
                    elif self._target_coid is not None:
                        merged_extras['target_coid'] = self._target_coid
                    store_ctx.upsert_order(coid, extras=merged_extras)
                post_resp, pre_rows = await self._plugin.submit_exclusive_partial_close(
                    coid=coid,
                    symbol=intent.symbol,
                    expected_direction=expected_direction,
                    target_deal_ids=self._target_deal_ids,
                    body=body,
                    intent_qty=intent.qty,
                    lot_step=rules.lot_step,
                )
        except (httpx.TimeoutException, httpx.RequestError,
                ConnectionError, ExchangeConnectionError) as net:
            raise OrderDispositionUnknownError(
                f"Capital POST positions ambiguous during partial close: {net}",
                client_order_id=coid,
                cause=net if isinstance(net, Exception) else None,
            ) from net

        pre_positions = [r.get('position') or {} for r in pre_rows]
        pre_deal_ids = {
            str(position['dealId'])
            for position in pre_positions
            if position.get('dealId')
        }
        target_deal_id = next(iter(self._target_deal_ids))
        pre_target = next(
            position for position in pre_positions
            if _wire_id(position.get('dealId')) == target_deal_id
        )
        pre_target_units = (
            round(float(pre_target.get('size', 0.0)) / rules.lot_step)
            if rules.lot_step > 0 else 0
        )
        intent_units = (
            round(intent.qty / rules.lot_step) if rules.lot_step > 0 else 0
        )
        if intent_units <= 0 or intent_units >= pre_target_units:
            raise ExchangeOrderRejectedError(
                "Capital partial close quantity must be positive and smaller "
                "than the target's current venue quantity immediately before "
                "dispatch"
            )

        deal_ref = _wire_id(post_resp.get('dealReference'))
        # Mid-flow add_ref so recovery has the durable reference even if
        # this method raises between POST and journal return. The journal
        # will idempotently re-record the ref via ``record_close_server_ref``
        # once :meth:`submit_partial_close` returns successfully.
        if deal_ref and store_ctx is not None:
            store_ctx.add_ref(coid, 'deal_reference', deal_ref)

        # ``dealId``s the confirm attributes to OUR POST. In a race the
        # fresh reverse leg shows up here (``affectedDeals`` entry with
        # the new position's ``dealId``), giving a deterministic
        # discriminator for the corrective DELETE — no clock involved.
        confirm_deal_ids: set[str] = set()
        # ``dealId``s the confirm reports this POST OPENED: a fresh reverse
        # leg, even before ``/positions`` lists it.
        confirm_opened_ids: set[str] = set()
        if deal_ref:
            try:
                confirm = await self._plugin.call_api(
    f'confirms/{deal_ref}', method='get',
                )
            except (httpx.TimeoutException, httpx.RequestError,
                    ConnectionError, ExchangeConnectionError) as net:
                raise OrderDispositionUnknownError(
                    f"Capital GET confirms/{deal_ref} ambiguous after "
                    f"partial close POST: {net}",
                    client_order_id=coid,
                    cause=net if isinstance(net, Exception) else None,
                ) from net
            except (BrokerError, CapitalComError):
                # Confirms TTL/lookup race: the POST landed and a
                # ``dealReference`` was returned, but the ``confirms``
                # endpoint cannot find it anymore (Capital.com's TTL
                # expired between POST and our GET), or the GET was
                # throttled, refused or answered unparseably. The
                # post-snapshot reconcile below still reconstructs the
                # verdict via the unit delta. Letting the GET's error
                # escape would read it as a verdict on the POST: an
                # ``OrderNotFoundError`` (a subclass of
                # :class:`ExchangeOrderRejectedError`) would mark this row
                # ``rejected`` — terminal, no recovery — even though the
                # close almost certainly netted. Fall through to the
                # post-snapshot path.
                pass
            else:
                # A REJECTED confirm means the reduce POST executed no
                # deal at all (market closed/suspended, below min deal
                # size, ...): the venue position is untouched, so
                # reporting a successful partial here would desync the
                # engine from the venue. Route it as a reject — the
                # journal marks the command row ``rejected`` and the
                # engine keeps running with its position unchanged —
                # exactly like every other POST+confirm path
                # (``confirm_submission``, working-order amend,
                # position amend, bracket SL PUT).
                deal_status = _confirm_verdict(confirm)
                if deal_status == 'REJECTED':
                    own_close.failed()
                    reason = _extract_reject_reason(confirm)
                    if _is_market_closed_reject(reason):
                        raise MarketClosedError(
                            f"Capital partial close declined, market closed: {reason}",
                        )
                    if _is_funds_reject(reason):
                        raise InsufficientMarginError(
                            f"Capital reject on partial close: {reason}",
                        )
                    raise ExchangeOrderRejectedError(
                        f"Capital confirm REJECTED on partial close: "
                        f"{reason}",
                    )
                # Only an accepted confirm attributes deals to this POST: a
                # deal it names may become the target of the corrective
                # DELETE.
                affected_deals = (confirm.get('affectedDeals')
                                  if deal_status == 'ACCEPTED' else None)
                for affected in (affected_deals if isinstance(affected_deals, list) else []):
                    if not isinstance(affected, dict):
                        continue
                    affected_id = _wire_id(affected.get('dealId'))
                    if affected_id is not None:
                        confirm_deal_ids.add(affected_id)
                        if str(affected.get('status') or '').upper() == 'OPENED':
                            confirm_opened_ids.add(affected_id)
                top_deal_id = (_wire_id(confirm.get('dealId'))
                               if deal_status == 'ACCEPTED' else None)
                if top_deal_id is not None:
                    confirm_deal_ids.add(top_deal_id)

        if store_ctx is not None:
            # Without a confirm naming the deals this POST touched, the poll
            # attributes its reverse leg by its fit once the activity feed
            # shows the POST reduced nothing (``_unconfirmed_reverse_leg``).
            # The deals the confirm says it opened let the poll find the
            # reverse leg should its id below never be journaled.
            with _parked_on_journal_failure(coid, "the partial close's confirmed deals"):
                existing = store_ctx.get_order(coid)
                merged_extras = dict((existing.extras or {}) if existing else {})
                merged_extras['confirm_deal_ids'] = sorted(confirm_deal_ids)
                merged_extras['confirm_opened_ids'] = sorted(confirm_opened_ids)
                store_ctx.upsert_order(coid, extras=merged_extras)

        target_deal_id = next(iter(self._target_deal_ids))
        expected_post_units = pre_target_units - intent_units

        async def position_snapshot() -> list[dict]:
            try:
                snapshot = await self._plugin.call_api('positions', method='get')
            except (httpx.TimeoutException, httpx.RequestError, ConnectionError,
                    BrokerError, CapitalComError) as exc:
                # The POST already went out: a failed read after it says
                # nothing about the POST. Park the close; the poll settles it
                # from the extras journaled before the POST and above.
                raise OrderDispositionUnknownError(
                    f"Capital GET positions failed after the partial close POST: {exc}",
                    client_order_id=coid,
                    cause=exc,
                ) from exc
            return [
                snapshot_row for snapshot_row in (snapshot.get('positions') or [])
                if (snapshot_row.get('market') or {}).get('epic') == intent.symbol
            ]

        post_rows = await position_snapshot()
        opposite_rows: list[dict] = []
        # A fresh opposite deal the confirm names is this POST's own reverse leg.
        reverse_id: str | None = None
        for raw in post_rows:
            position = raw.get('position') or {}
            if (position.get('direction') or '').upper() != opposite_dir:
                continue
            opposite_rows.append(position)
            deal_id = _wire_id(position.get('dealId'))
            if (deal_id is not None and deal_id not in pre_deal_ids
                    and deal_id in confirm_deal_ids):
                reverse_id = deal_id
                break
        if reverse_id is None:
            # ``/positions`` lists a fresh deal seconds late: the deal the
            # confirm says this POST opened is its reverse leg all the same.
            # Left alone it would stay on the venue unbooked, the bot's own
            # exposure taken for someone else's.
            listed = {_wire_id((raw.get('position') or {}).get('dealId')) for raw in post_rows}
            unlisted_opened = sorted(
                deal_id for deal_id in confirm_opened_ids
                if deal_id not in pre_deal_ids and deal_id != target_deal_id
                and deal_id not in listed
            )
            if len(unlisted_opened) == 1:
                reverse_id = unlisted_opened[0]

        corrected_reverse_id: str | None = None
        if reverse_id is not None:
            corrected_reverse_id = reverse_id
            if store_ctx is not None:
                # Unjournaled, the poll finds the leg from the deals the
                # confirm says the POST opened (``confirm_opened_ids``).
                with (_parked_on_journal_failure(coid, "the partial close's reverse leg"),
                      store_ctx.transaction()):
                    existing = store_ctx.get_order(coid)
                    merged_extras = dict((existing.extras or {}) if existing else {})
                    merged_extras['corrected_reverse_deal_id'] = reverse_id
                    merged_extras['corrective_delete_pending'] = True
                    store_ctx.upsert_order(coid, extras=merged_extras)
                    store_ctx.log_event(
                        'partial_close_corrective_delete_dispatched',
                        client_order_id=coid,
                        exchange_order_id=reverse_id,
                        intent_key=intent.intent_key,
                    )
            delete_landed = True
            try:
                await self._plugin.call_api(
                    f'positions/{reverse_id}', method='delete',
                )
            except OrderNotFoundError:
                # Already gone, or not yet routable: a deal fresh from a POST
                # was measured unknown to ``positions/{dealId}`` for seconds.
                # The poll repeats the DELETE while ``/positions`` lists it
                # (``_resolve_partial_close_dispositions``).
                delete_landed = False
            except (httpx.TimeoutException, httpx.RequestError,
                    ConnectionError, ExchangeConnectionError) as net:
                raise OrderDispositionUnknownError(
                    "Capital corrective reverse-leg DELETE disposition is "
                    f"unknown for deal {reverse_id}",
                    client_order_id=coid,
                    cause=net if isinstance(net, Exception) else None,
                ) from net
            except (BrokerError, CapitalComError) as exc:
                # Throttled, refused or answered unparseably: the DELETE
                # stays pending like a not-yet-routable deal, and the close
                # parks below, so the poll repeats it while the leg is listed.
                logger.warning(
                    "partial close %s: the corrective DELETE of its reverse leg %s "
                    "did not land (%s); repeated by the poll", coid, reverse_id, exc,
                )
                delete_landed = False
            if store_ctx is not None:
                # Unjournaled, the pending flag stays set: the poll repeats
                # the DELETE only while ``/positions`` lists the leg.
                with (_parked_on_journal_failure(coid, "the corrective DELETE"),
                      store_ctx.transaction()):
                    existing = store_ctx.get_order(coid)
                    merged_extras = dict((existing.extras or {}) if existing else {})
                    merged_extras['corrective_delete_pending'] = not delete_landed
                    store_ctx.upsert_order(coid, extras=merged_extras)
                    store_ctx.log_event(
                        'partial_close_corrective_delete',
                        client_order_id=coid,
                        exchange_order_id=reverse_id,
                        intent_key=intent.intent_key,
                        payload={'reason': 'race_reverse_leg_corrected',
                                 'delete_landed': delete_landed},
                    )
            post_rows = await position_snapshot()
            opposite_rows = [
                raw.get('position') or {} for raw in post_rows
                if ((raw.get('position') or {}).get('direction') or '').upper()
                == opposite_dir
            ]
        # The corrected reverse leg may still show while its DELETE settles;
        # any other opposite deal is one this POST cannot be shown to own.
        unattributed_opposite = [
            position for position in opposite_rows
            if corrected_reverse_id is None
            or _wire_id(position.get('dealId')) != corrected_reverse_id
        ]

        target_positions = [
            raw.get('position') or {} for raw in post_rows
            if _wire_id((raw.get('position') or {}).get('dealId'))
            == target_deal_id
        ]
        target_units = 0
        target_direction: str | None = None
        if len(target_positions) == 1:
            target = target_positions[0]
            target_direction = (target.get('direction') or '').upper()
            target_units = (
                round(float(target.get('size', 0.0)) / rules.lot_step)
                if rules.lot_step > 0 else 0
            )

        if (len(target_positions) == 1
                and target_direction == expected_direction
                and target_units == expected_post_units
                and not opposite_rows
                and corrected_reverse_id is None):
            pass
        elif (len(target_positions) == 1
              and target_direction == expected_direction
              and target_units == pre_target_units
              and not opposite_rows):
            if store_ctx is not None:
                store_ctx.log_event(
                    'partial_close_netting_pending',
                    client_order_id=coid,
                    intent_key=intent.intent_key,
                    payload={
                        'reason': 'target_reduction_unsettled',
                        'pre_target_units': pre_target_units,
                        'target_units': target_units,
                        'intent_units': intent_units,
                        'corrected_reverse_deal_id': corrected_reverse_id,
                        'symbol': intent.symbol,
                    },
                )
            raise OrderDispositionUnknownError(
                "Capital partial close was accepted but the exact target "
                "deal has not reached the expected residual yet",
                client_order_id=coid,
            )
        elif unattributed_opposite:
            # Opposite exposure this POST cannot be shown to own: its own
            # reverse leg the confirm did not name, or someone else's opposite
            # POST that consumed the target first. Never deleted; the close is
            # parked and the target's change is judged from its activities.
            self._plugin.report_unattributed_opposite(
                coid=coid,
                intent_key=intent.intent_key,
                symbol=intent.symbol,
                opposite_deal_ids=sorted(
                    str(_wire_id(position.get('dealId')))
                    for position in unattributed_opposite
                ),
                attributable=bool(confirm_deal_ids),
                context={
                    'target_deal_id': target_deal_id,
                    'target_present': len(target_positions) == 1,
                    'target_direction': target_direction,
                    'target_units': target_units,
                    'pre_target_units': pre_target_units,
                    'expected_units': expected_post_units,
                    'confirm_deal_ids': sorted(confirm_deal_ids),
                    'corrected_reverse_deal_id': corrected_reverse_id,
                },
            )
            raise OrderDispositionUnknownError(
                "Capital partial close: opposite exposure appeared that this "
                "POST cannot be shown to own; parked for activity attribution",
                client_order_id=coid,
            )
        elif corrected_reverse_id is not None:
            raise OrderDispositionUnknownError(
                "Capital partial close corrected its reverse leg but the exact "
                "target deal disposition remains unknown",
                client_order_id=coid,
            )
        else:
            # Something else moved the target between the snapshots: a TP /
            # SL fill, a dealing-desk or someone else's reduction. Each of
            # them publishes its own activity on the target, and the own-close
            # record tells this POST's activity apart; the command stays
            # parked until that evidence settles it.
            divergence = {
                'target_deal_id': target_deal_id,
                'target_present': len(target_positions) == 1,
                'target_direction': target_direction,
                'target_units': target_units,
                'pre_target_units': pre_target_units,
                'expected_units': expected_post_units,
                'symbol': intent.symbol,
            }
            logger.error(
                "partial close %s of %s: the target deal is not at the expected "
                "residual (%s); parked until the activity stream settles it",
                coid, intent.symbol, divergence,
            )
            if store_ctx is not None:
                store_ctx.log_event(
                    'partial_close_target_diverged',
                    client_order_id=coid,
                    exchange_order_id=target_deal_id,
                    intent_key=intent.intent_key,
                    payload=divergence,
                )
            raise OrderDispositionUnknownError(
                "Capital partial close: the exact target deal diverged from the "
                "expected residual; parked for activity attribution",
                client_order_id=coid,
            )

        if store_ctx is not None:
            # The journal's ``filled_qty`` doubles as the run-owned exposure
            # cursor (K3 cycle-end book, adoption clamp, and the fold-netting
            # ``retired_exposure`` all read it), so the target's cursor drops
            # by the proven reduction — measured live on cycle 32: an
            # inflated cursor made the next reversal fold over-net, close the
            # fold row at retained=0, orphan its own entry activity and end
            # the cycle at venue 0.01 vs journal 0. It is lowered here, while
            # the command is still pending, never after the journal made it
            # terminal: a command already ``confirmed`` is settled by no later
            # path, so a failed write would leave the cursor high for good.
            # The retirement is recorded per command, so a parked settlement
            # or startup recovery of this command never lowers it twice; a
            # failed write parks the close for the snapshot to settle.
            command = store_ctx.get_order(coid)
            if command is not None:
                try:
                    _retire_parked_partial_close_exposure(
                        store_ctx, command,
                        round(quantized_qty / rules.lot_step) if rules.lot_step > 0 else 0,
                        rules.lot_step, path='partial_close_dispatch',
                    )
                except sqlite3.Error as failed:
                    raise OrderDispositionUnknownError(
                        f"Capital partial close {coid} reached the expected residual, "
                        f"but its exposure retirement could not be journaled: {failed}",
                        client_order_id=coid,
                        cause=failed,
                    ) from failed

        return CloseOutcome(
            mode='partial',
            applied_targets=[deal_ref] if deal_ref else [],
            deal_reference=deal_ref,
            exchange_id=deal_ref or '',
            filled_qty=quantized_qty,
            raw=post_resp,
        )

    @staticmethod
    def exchange_order_from_state(
            *, row: 'OrderRow', intent: CloseIntent,
            outcome: CloseOutcome,
    ) -> ExchangeOrder:
        """Build the engine-facing :class:`ExchangeOrder` for the close.

        Full-close: the engine sees the first target's ``dealId`` as
        the synthetic order id. Partial-close: the ``dealReference``
        is used. Both branches report the close as fully filled — full
        close synchronously, partial close emulated via the opposite
        POST.
        """
        return ExchangeOrder(
            id=outcome.exchange_id or '',
            symbol=intent.symbol,
            side=intent.side,
            order_type=OrderType.MARKET,
            qty=outcome.filled_qty,
            filled_qty=outcome.filled_qty,
            remaining_qty=0.0,
            price=None,
            stop_price=None,
            average_fill_price=outcome.fill_price,
            status=OrderStatus.FILLED,
            timestamp=epoch_time(),
            fee=0.0,
            fee_currency='',
            reduce_only=True,
            client_order_id=row.client_order_id,
        )


class _CapitalComModifyExitHooks:
    """Hook set for the position bracket amend dispatch.

    Conforms structurally to
    :class:`pynecore.core.broker.journal.ModifyExitDispatchHooks`. The
    journal owns the entry-side command row's state machine
    (``submitted`` → ``server_ref_seen`` → ``confirmed`` /
    ``disposition_unknown`` / ``rejected``); this hook owns:

    * The PUT ``/positions/{dealId}`` body and the confirm GET wire
      format.
    * The disposition-unknown seeding for newly-added bracket leg rows
      on the ambiguous PUT/confirm path (the journal does not write leg
      rows — it does not know about them).
    * The post-success mirror that materialises the synthetic TP / SL
      leg rows under the parent dealId.

    The orchestrator (``execution.modify_exit``) performs the pre-flight
    (target row lookup, distance validation, PUT body construction,
    derivation of ``effective_*_coid`` / ``ambiguous_*_coid`` etc.) and
    passes the resulting derivations into this hook's constructor. That
    keeps the journal's contract pure (one ``submit_amend`` call, one
    ``mirror_bracket_legs`` call) while the plugin retains responsibility
    for every Capital.com-specific decision.

    When the PUT body is empty (a pure pending-trail seed amend), the
    orchestrator bypasses the journal entirely and calls
    :meth:`apply_mirror` directly — there is no broker round-trip to
    journal in that case.
    """

    def __init__(
            self,
            *,
            plugin: CapitalComHookCollaborator,
            target_row: 'OrderRow',
            body: dict,
            existing_tp: 'OrderRow | None',
            existing_sl: 'OrderRow | None',
            tp_coid: str,
            sl_coid: str,
            effective_tp_coid: str,
            effective_sl_coid: str,
            trail_pending: bool,
            ambiguous_tp_coid: str | None,
            ambiguous_sl_coid: str | None,
            sl_in_body: bool,
            sl_clears_broker_active: bool,
    ) -> None:
        self._plugin = plugin
        self._target_row = target_row
        self._body = body
        self._existing_tp = existing_tp
        self._existing_sl = existing_sl
        self._tp_coid = tp_coid
        self._sl_coid = sl_coid
        self._effective_tp_coid = effective_tp_coid
        self._effective_sl_coid = effective_sl_coid
        self._trail_pending = trail_pending
        self._ambiguous_tp_coid = ambiguous_tp_coid
        self._ambiguous_sl_coid = ambiguous_sl_coid
        self._sl_in_body = sl_in_body
        self._sl_clears_broker_active = sl_clears_broker_active
        #: The amend command row's COID, known once the journal submits it.
        self._command_coid: str | None = None
        #: The accepted amend's ``dealReference`` (empty when the PUT returned
        #: none), once the venue accepted it.
        self.accepted_ref: str | None = None
        #: Whether the leg mirror of the accepted amend committed.
        self.mirror_committed = False

    @property
    def effective_leg_coids(self) -> tuple[str, str]:
        """The COIDs the amend writes its take-profit and stop legs under."""
        return self._effective_tp_coid, self._effective_sl_coid

    async def submit_amend(
            self, *, coid: str, target_coid: str,
            old_intent: ExitIntent, new_intent: ExitIntent,
    ) -> ModifyExitOutcome:
        """PUT ``/positions/{dealId}`` with the new bracket and confirm.

        ``PUT /positions/{dealId}`` atomically rewrites ``profitLevel`` /
        ``stopLevel`` / ``trailingStop`` without a cancel window. Three
        outcome categories:

        * **Happy path:** PUT 200 → confirm GET 200 with
          ``dealStatus == 'ACCEPTED'``. Returns
          :class:`ModifyExitOutcome` carrying the broker-echoed levels in
          ``post_put_state``.
        * **Synchronous reject:** confirm GET returns
          ``dealStatus == 'REJECTED'``. The hook logs the rejection event
          and raises :class:`ExchangeOrderRejectedError`.
        * **Ambiguous (PUT timeout / confirm timeout / mapped broker
          error on confirm / confirm without an ACCEPTED or REJECTED
          verdict):** the broker may already have applied the
          amend while we cannot read back. The hook seeds any newly-added
          leg rows in ``disposition_unknown``, stamps
          ``force_disposition_rejected`` on the existing SL row for the
          pending-trail transition, refreshes existing leg rows to the
          attempted target levels, and finally raises
          :class:`OrderDispositionUnknownError`. The next reconcile
          snapshot promotes the legs against the broker's authoritative
          state.

        ``target_coid`` is identical to the constructor's
        ``target_row.client_order_id``; the argument is part of the
        Protocol contract.
        """
        if target_coid != self._target_row.client_order_id:
            raise ValueError(
                f"Modify-exit target mismatch: hook has "
                f"{self._target_row.client_order_id!r}, journal supplied "
                f"{target_coid!r}"
            )
        if old_intent.symbol != new_intent.symbol:
            raise ValueError(
                f"Modify-exit symbol changed from {old_intent.symbol!r} to "
                f"{new_intent.symbol!r}"
            )
        self._command_coid = coid

        deal_id = self._target_row.exchange_order_id
        if deal_id is None:
            raise RuntimeError(
                f"_CapitalComModifyExitHooks.submit_amend: target row has "
                f"no exchange_order_id (coid={coid!r})"
            )

        # Full replacement: the body is the whole protection the position
        # carries afterwards.
        with self._plugin.protection_write(deal_id, self._body) as protection:
            try:
                resp = await protection.send(self._plugin.call_api(
                    f'positions/{deal_id}', data=self._body, method='put',
                ))
            except (httpx.TimeoutException, httpx.RequestError,
                    ConnectionError, ExchangeConnectionError) as net:
                # PUT outcome ambiguous: the broker may already have applied
                # the amend while local state still reflects the pre-amend
                # bracket. Seed/refresh the leg rows so the next reconcile
                # snapshot resolves them against authoritative broker state.
                self._park_legs_for_snapshot(new_intent, reason=str(net), stage='put')
                raise OrderDispositionUnknownError(
                    f"Capital modify_exit PUT positions/{deal_id} "
                    f"ambiguous: {net}",
                    client_order_id=self._target_row.client_order_id,
                    cause=net if isinstance(net, Exception) else None,
                    predecessor_cancel_ids=(),
                ) from net

            new_ref = _wire_id(resp.get('dealReference'))
            post_put_state: dict = {}
            if new_ref:
                unread: Exception | None = None
                try:
                    modify_confirm = await self._plugin.call_api(
                        f'confirms/{new_ref}', method='get',
                    )
                except (httpx.TimeoutException, httpx.RequestError,
                        ConnectionError, ExchangeConnectionError,
                        CapitalComError, BrokerError) as net:
                    modify_confirm, unread = {}, net
                deal_status = _confirm_verdict(modify_confirm)
                if deal_status is None:
                    # PUT landed (got a dealReference) but its verdict is
                    # unknown: the confirm read failed, or the confirm
                    # carries no ACCEPTED / REJECTED verdict. Same ambiguity
                    # as PUT-timeout: the broker may already have applied the
                    # amend. Mapped broker errors (404 OrderNotFoundError,
                    # 429 ExchangeRateLimitError, etc.) on the confirm GET
                    # are treated identically to network failures here.
                    # Persist the server-allocated deal_reference on the
                    # modify command row before raising so restart recovery
                    # (_verdict_modify_exit) can resolve via confirms/{ref}
                    # without falling back to snapshot matching.
                    reason = (str(unread) if unread is not None
                              else f"confirm gave no verdict: {modify_confirm!r}")
                    if self._plugin.store_ctx is not None:
                        self._plugin.store_ctx.add_ref(
                            coid, 'deal_reference', new_ref,
                        )
                    self._park_legs_for_snapshot(
                        new_intent, reason=reason, stage='confirm',
                        deal_reference=new_ref,
                    )
                    raise OrderDispositionUnknownError(
                        f"Capital modify_exit confirm {new_ref} "
                        f"ambiguous: {reason}",
                        client_order_id=self._target_row.client_order_id,
                        cause=unread,
                        predecessor_cancel_ids=(),
                    ) from unread

                if deal_status == 'REJECTED':
                    protection.refused()
                    reason = _extract_reject_reason(modify_confirm)
                    if self._plugin.store_ctx is not None:
                        self._plugin.store_ctx.log_event(
                            'modify_exit_rejected',
                            client_order_id=self._target_row.client_order_id,
                            exchange_order_id=self._target_row.exchange_order_id,
                            intent_key=new_intent.intent_key,
                            payload={'reason': reason,
                                     'tp': new_intent.tp_price,
                                     'sl': new_intent.sl_price,
                                     'trail_offset': new_intent.trail_offset},
                        )
                    if _is_market_closed_reject(reason):
                        raise MarketClosedError(
                            f"Capital position amend declined, market closed: {reason}",
                        )
                    raise ExchangeOrderRejectedError(
                        f"Capital position amend REJECTED: {reason}",
                    )

                post_put_state = {
                    'profit_level': modify_confirm.get('profitLevel'),
                    'stop_level': modify_confirm.get('stopLevel'),
                    'trailing_stop': modify_confirm.get('trailingStop'),
                    'stop_distance': modify_confirm.get('stopDistance'),
                }
                raw_confirm = modify_confirm
            else:
                raw_confirm = None
            protection.accepted()

        self.accepted_ref = str(new_ref) if new_ref else ''
        return ModifyExitOutcome(
            server_ref=str(new_ref) if new_ref else '',
            deal_status='ACCEPTED',
            rejected_reason=None,
            post_put_state=post_put_state,
            raw=raw_confirm,
        )

    def mirror_bracket_legs(
            self, *, target_row: 'OrderRow', new_intent: ExitIntent,
            outcome: ModifyExitOutcome,
    ) -> None:
        """Mirror the new TP / SL onto the parent entry row + leg rows.

        Invoked by the journal only on the happy path, before it makes the
        command row terminal. Writes, in one transaction:

        * The parent entry row's risk snapshot
          (``set_risk`` + risk-clear ``upsert_order``).
        * Each TP / SL leg row: INSERT if absent, UPDATE if present,
          retire (close) if removed. Pending-trail extras are written /
          dropped symmetrically with the new intent's trail shape.
        * A ``modify_exit`` audit event tying the wire result back to
          the leg COIDs the engine sees.
        """
        if outcome.deal_status != 'ACCEPTED':
            raise RuntimeError(
                f"Cannot mirror bracket legs from outcome "
                f"{outcome.deal_status!r}"
            )
        store_ctx = self._plugin.store_ctx
        if store_ctx is None:
            self.apply_mirror(target_row=target_row, new_intent=new_intent)
            return
        # The mirror is all-or-nothing, and nothing re-runs it once it failed:
        # recovery settles the command from ``confirms/{ref}`` alone. So a
        # failed mirror hands the amend over the way an ambiguous one is: the
        # legs in ``disposition_unknown`` at the attempted target and the
        # command row parked, in one write, and the engine parks the amend on
        # the raised :class:`OrderDispositionUnknownError` until the next
        # snapshot resolves the legs against the venue's levels. A raw
        # storage error would end the live sync with the new bracket on the
        # venue. When that write fails too, it is retried at the start of
        # every poll until it commits (``park_after_venue_write``): the
        # engine's park under the entry is released only by the resolved
        # legs, so an uncommitted park would hold the amend until a restart.
        try:
            with store_ctx.transaction():
                self.apply_mirror(target_row=target_row, new_intent=new_intent)
        except sqlite3.Error as failed:
            raise self.park_after_journal_failure(
                new_intent, failed, stage='mirror',
                deal_reference=outcome.server_ref or None,
            ) from failed
        self.mirror_committed = True

    def park_after_journal_failure(
            self, new_intent: ExitIntent, failed: sqlite3.Error, *, stage: str,
            deal_reference: str | None, command_coid: str | None = None,
    ) -> OrderDispositionUnknownError:
        """Park an amend whose journal write failed after its PUT reached the venue.

        The amend is handed to the positions snapshot (:meth:`park_for_snapshot`).

        :param new_intent: The amend's target intent.
        :param failed: The storage failure.
        :param stage: The step whose write failed, for the audit event.
        :param deal_reference: The amend's ``dealReference`` when one came back.
        :param command_coid: The amend command row's COID, when these hooks did
            not submit it themselves.
        :return: The unknown disposition to raise, under the position's entry,
            where the engine parks it.
        """
        target_row = self._target_row
        self.park_for_snapshot(
            new_intent, command_coid=command_coid or self._command_coid, stage=stage,
            reason=f"{stage} failed: {failed}", deal_reference=deal_reference,
        )
        logger.error(
            "modify_exit of %s: the %s write failed (%s); the amend is parked until "
            "the next positions snapshot resolves its legs",
            target_row.client_order_id, stage, failed,
        )
        return OrderDispositionUnknownError(
            f"Capital modify_exit on {target_row.exchange_order_id} reached the venue, "
            f"but could not be journaled: {failed}",
            client_order_id=target_row.client_order_id,
            cause=failed,
            predecessor_cancel_ids=(),
        )

    def park_for_snapshot(
            self, new_intent: ExitIntent, *, command_coid: str | None, stage: str,
            reason: str, deal_reference: str | None,
    ) -> None:
        """Hand an amend the venue may hold to the positions snapshot, in one write.

        The legs go ``disposition_unknown`` at the attempted target
        (:meth:`_park_legs_for_snapshot`) and the command row
        ``disposition_unknown`` with its ``dealReference``. The write is
        retried at the start of every poll until it commits
        (``park_after_venue_write``). The snapshot then settles the legs
        against the venue's levels, which releases the engine's park on the
        position's entry, and the command completes once the venue holds the
        requested bracket.

        :param new_intent: The amend's target intent.
        :param command_coid: The amend command row's COID, once it exists.
        :param stage: The step that left the outcome unknown, for the audit event.
        :param reason: Why the outcome is not known locally, for the audit event.
        :param deal_reference: The amend's ``dealReference`` when one came back.
        """
        store_ctx = self._plugin.store_ctx
        if store_ctx is None:
            return
        if self._command_coid is None:
            # A restart's park: a pending trailing stop it seeds belongs to
            # this command (:data:`EXTRAS_KEY_TRAIL_COMMAND`).
            self._command_coid = command_coid

        def park() -> None:
            with store_ctx.transaction():
                self._park_legs_for_snapshot(
                    new_intent, reason=reason, stage=stage,
                    deal_reference=deal_reference,
                )
                if command_coid is None:
                    return
                if (deal_reference is not None
                        and store_ctx.find_by_ref('deal_reference', deal_reference) is None):
                    store_ctx.add_ref(command_coid, 'deal_reference', deal_reference)
                mark_disposition_unknown(store_ctx, coid=command_coid)
                store_ctx.log_event(
                    'disposition_unknown',
                    client_order_id=command_coid,
                    intent_key=new_intent.intent_key,
                    payload={'phase': f'modify_exit_{stage}', 'reason': reason},
                )

        self._plugin.park_after_venue_write(
            command_coid or self._target_row.client_order_id, park,
        )

    def _park_legs_for_snapshot(
            self, new_intent: ExitIntent, *, reason: str, stage: str,
            deal_reference: str | None = None,
    ) -> None:
        """Leave the leg rows for the snapshot to resolve against the venue, in one write.

        Seeds rows for added legs, stamps the pending-trail transition, writes
        the attempted target onto the existing legs and flips them to
        ``disposition_unknown`` (:meth:`_seed_added_legs_disposition_unknown`,
        :meth:`_mark_existing_sl_force_rejected_on_pending_trail`,
        :meth:`_persist_existing_legs_attempted_target`). The steps commit
        together: a flip without the attempted target would let the resolver
        compare the old level with the old level and call an amend that never
        landed ``attached``.

        :param new_intent: The amend's target intent.
        :param reason: Why the outcome is not known locally, for the audit event.
        :param stage: Where it became unknown (``put``, ``confirm``, ``mirror``).
        :param deal_reference: The amend's ``dealReference`` when one came back.
        """
        store_ctx = self._plugin.store_ctx
        if store_ctx is None:
            return
        with store_ctx.transaction():
            self._seed_added_legs_disposition_unknown(new_intent)
            self._mark_existing_sl_force_rejected_on_pending_trail()
            self._persist_existing_legs_attempted_target(new_intent)
            self._plugin.mark_bracket_legs_disposition_unknown(
                intent=new_intent,
                parent_coid=self._target_row.client_order_id,
                deal_id=self._target_row.exchange_order_id or '',
                tp_coid=self._ambiguous_tp_coid,
                sl_coid=self._ambiguous_sl_coid,
                reason=reason, stage=stage,
                deal_reference=deal_reference,
            )

    def apply_mirror(
            self, *, target_row: 'OrderRow', new_intent: ExitIntent,
    ) -> None:
        """Body of :meth:`mirror_bracket_legs` minus the outcome arg.

        Called directly by the orchestrator on the body-less path
        (pending-trail seed amend with no broker round-trip), and by
        :meth:`mirror_bracket_legs` on the journal-happy-path.
        """
        if target_row.client_order_id != self._target_row.client_order_id:
            raise ValueError(
                f"Modify-exit mirror target mismatch: hook has "
                f"{self._target_row.client_order_id!r}, journal supplied "
                f"{target_row.client_order_id!r}"
            )
        if self._plugin.store_ctx is None:
            return

        new_i = new_intent
        old_target_row = self._target_row
        existing_tp = self._existing_tp
        existing_sl = self._existing_sl
        effective_tp_coid = self._effective_tp_coid
        effective_sl_coid = self._effective_sl_coid
        trail_pending = self._trail_pending
        deal_id = old_target_row.exchange_order_id or ''
        store_ctx = self._plugin.store_ctx
        # We need ``old_i`` for the retire branches; the constructor
        # captured the existing rows but not the prior intent. The
        # journal hands ``new_intent`` only; ``old_intent`` was passed to
        # ``submit_amend`` but not stored. Reconstruct the "had a TP
        # before" / "had an SL before" predicates from ``existing_*``:
        # those rows are the authoritative record of what the broker
        # currently has live, which is exactly what the retire branches
        # need.
        had_tp_before = (
            existing_tp is not None and existing_tp.closed_ts_ms is None
        )
        had_sl_before = (
            existing_sl is not None and existing_sl.closed_ts_ms is None
        )

        # ``trailing_stop`` MUST be passed even when False — ``set_risk``
        # treats ``None`` as "no change", so a prior ``True`` survives
        # an amend back to a fixed SL and ``_activity_to_event`` would
        # misclassify the fill on the next stop hit.
        store_ctx.set_risk(
            old_target_row.client_order_id,
            sl=new_i.sl_price, tp=new_i.tp_price,
            trailing_distance=new_i.trail_offset,
            trailing_stop=(
                new_i.trail_offset is not None and not trail_pending
            ),
        )
        # Removal-amend clears: ``set_risk`` filters ``None`` as "leave
        # unchanged", so an amend that REMOVES a protective leg leaves
        # the parent entry row's stale risk fields in BrokerStore.
        risk_clears: dict[str, float | None] = {}
        if had_tp_before and new_i.tp_price is None:
            risk_clears['tp_level'] = None
        if (existing_sl is not None
                and existing_sl.closed_ts_ms is None
                and existing_sl.sl_level is not None
                and new_i.sl_price is None):
            risk_clears['sl_level'] = None
        if (existing_sl is not None
                and existing_sl.closed_ts_ms is None
                and existing_sl.trailing_distance is not None
                and new_i.trail_offset is None):
            risk_clears['trailing_distance'] = None
        if risk_clears:
            store_ctx.upsert_order(
                old_target_row.client_order_id, **risk_clears,
            )

        # === TP leg mirror =================================================
        if new_i.tp_price is None and had_tp_before:
            # TP removal: retire the previously confirmed TP leg row.
            tp_existing = store_ctx.get_order(effective_tp_coid)
            if (tp_existing is not None
                    and tp_existing.closed_ts_ms is None):
                store_ctx.set_order_state(
                    effective_tp_coid, 'rejected',
                )
                store_ctx.close_order(effective_tp_coid)
                store_ctx.log_event(
                    'bracket_leg_retired_on_modify',
                    client_order_id=effective_tp_coid,
                    exchange_order_id=deal_id,
                    intent_key=new_i.intent_key,
                    payload={
                        'leg_kind': 'tp',
                        'reason': 'tp_removed',
                        'old_tp_price': (existing_tp.tp_level
                                         if existing_tp is not None else None),
                    },
                )
        if new_i.tp_price is not None:
            tp_existing = store_ctx.get_order(effective_tp_coid)
            if tp_existing is None or tp_existing.closed_ts_ms is not None:
                if tp_existing is not None:
                    store_ctx.reopen_order(effective_tp_coid)
                store_ctx.upsert_order(
                    effective_tp_coid,
                    symbol=new_i.symbol,
                    side=new_i.side,
                    qty=old_target_row.qty,
                    state='confirmed',
                    intent_key=new_i.intent_key + '\0TP',
                    from_entry=new_i.from_entry,
                    pine_entry_id=new_i.from_entry,
                    tp_level=float(new_i.tp_price),
                    extras={
                        'leg_kind': 'tp',
                        'parent_deal_id': deal_id,
                        'parent_coid': old_target_row.client_order_id,
                    },
                )
                store_ctx.add_ref(
                    effective_tp_coid, 'bracket_deal_id', deal_id,
                )
            else:
                # Live row exists — UPDATE under its own COID. ``state``
                # is forced back to ``confirmed`` because an earlier
                # ambiguous PUT/confirm could have flipped the row to
                # ``disposition_unknown``; this amend just succeeded, so
                # the leg is unambiguously attached.
                store_ctx.upsert_order(
                    effective_tp_coid,
                    state='confirmed',
                    tp_level=float(new_i.tp_price),
                )

        # === SL leg mirror =================================================
        if new_i.sl_price is not None or new_i.trail_offset is not None:
            sl_existing = store_ctx.get_order(effective_sl_coid)
            if sl_existing is None or sl_existing.closed_ts_ms is not None:
                if sl_existing is not None:
                    store_ctx.reopen_order(effective_sl_coid)
                sl_extras: dict = {
                    'leg_kind': 'sl',
                    'parent_deal_id': deal_id,
                    'parent_coid': old_target_row.client_order_id,
                }
                # Pending-trail leg: stash the activation threshold and
                # offset under the same keys
                # :meth:`_trailing_activation_monitor` reads. Without
                # ``trail_state='pending'`` the monitor would skip this
                # row and the protective trailing stop would never
                # attach.
                if trail_pending:
                    sl_extras['trail_activation_price'] = new_i.trail_price
                    sl_extras['trail_offset'] = new_i.trail_offset
                    sl_extras['trail_state'] = 'pending'
                    sl_extras[EXTRAS_KEY_TRAIL_COMMAND] = self._command_coid
                store_ctx.upsert_order(
                    effective_sl_coid,
                    symbol=new_i.symbol,
                    side=new_i.side,
                    qty=old_target_row.qty,
                    state='confirmed',
                    intent_key=new_i.intent_key + '\0SL',
                    from_entry=new_i.from_entry,
                    pine_entry_id=new_i.from_entry,
                    sl_level=(float(new_i.sl_price)
                              if new_i.sl_price is not None else None),
                    trailing_distance=(float(new_i.trail_offset)
                                       if new_i.trail_offset is not None
                                       else None),
                    trailing_stop=(
                        new_i.trail_offset is not None and not trail_pending
                    ),
                    extras=sl_extras,
                )
                store_ctx.add_ref(
                    effective_sl_coid, 'bracket_deal_id', deal_id,
                )
            else:
                # ``trailing_stop`` MUST be re-stamped — amending a fixed
                # SL to native trailing (or vice versa) changes the leg's
                # classification, and :meth:`_activity_to_event` reads
                # ``row.trailing_stop`` off this stored row to decide
                # between ``LegType.STOP_LOSS`` and
                # ``LegType.TRAILING_STOP`` on the eventual fill.
                #
                # The pending-trail trio (``trail_state`` /
                # ``trail_activation_price`` / ``trail_offset`` extras)
                # must be kept in sync with ``trail_pending``.
                new_sl_extras = dict(sl_existing.extras or {})
                if trail_pending:
                    new_sl_extras['trail_activation_price'] = new_i.trail_price
                    new_sl_extras['trail_offset'] = new_i.trail_offset
                    new_sl_extras['trail_state'] = 'pending'
                    new_sl_extras[EXTRAS_KEY_TRAIL_COMMAND] = self._command_coid
                else:
                    # Leaving pending trailing: drop ALL three trail
                    # extras — ``trail_offset`` MUST go too, otherwise
                    # :meth:`_resolve_bracket_leg_disposition` keeps
                    # treating this row as a trailing leg and the next
                    # ambiguous amend recovery would resolve a fixed
                    # stop against the parent's ``trailingStop`` /
                    # ``stopDistance`` instead of ``stopLevel``.
                    new_sl_extras.pop('trail_state', None)
                    new_sl_extras.pop('trail_activation_price', None)
                    new_sl_extras.pop('trail_offset', None)
                    new_sl_extras.pop(EXTRAS_KEY_TRAIL_COMMAND, None)
                store_ctx.upsert_order(
                    effective_sl_coid,
                    state='confirmed',
                    sl_level=(float(new_i.sl_price)
                              if new_i.sl_price is not None else None),
                    trailing_distance=(float(new_i.trail_offset)
                                       if new_i.trail_offset is not None
                                       else None),
                    trailing_stop=(
                        new_i.trail_offset is not None and not trail_pending
                    ),
                    extras=new_sl_extras,
                )
        elif had_sl_before:
            # The amend removed the protective stop entirely (no fixed
            # SL, no trail in the new intent). All three prior shapes
            # need the SL leg row retired here — see the inline notes
            # in the original ``modify_exit`` for the rationale of each
            # reason code.
            if existing_sl is not None and existing_sl.sl_level is not None:
                reason = 'fixed_sl_removed_no_replacement'
            elif (existing_sl is not None
                    and existing_sl.extras is not None
                    and 'trail_activation_price' in (existing_sl.extras or {})):
                reason = 'pending_trail_removed_no_replacement'
            else:
                reason = 'native_trail_removed_no_replacement'
            sl_existing = store_ctx.get_order(effective_sl_coid)
            if (sl_existing is not None
                    and sl_existing.closed_ts_ms is None):
                store_ctx.set_order_state(
                    effective_sl_coid, 'rejected',
                )
                store_ctx.close_order(effective_sl_coid)
                store_ctx.log_event(
                    'bracket_leg_retired_on_modify',
                    client_order_id=effective_sl_coid,
                    exchange_order_id=deal_id,
                    intent_key=new_i.intent_key,
                    payload={
                        'leg_kind': 'sl',
                        'reason': reason,
                        'old_sl_price': (
                            existing_sl.sl_level
                            if existing_sl is not None else None
                        ),
                        'old_trail_offset': (
                            existing_sl.trailing_distance
                            if existing_sl is not None else None
                        ),
                        'old_trail_price': (
                            (existing_sl.extras or {}).get(
                                'trail_activation_price'
                            )
                            if existing_sl is not None else None
                        ),
                    },
                )

        store_ctx.log_event(
            'modify_exit',
            client_order_id=old_target_row.client_order_id,
            exchange_order_id=old_target_row.exchange_order_id,
            intent_key=new_i.intent_key,
            payload={'tp': new_i.tp_price, 'sl': new_i.sl_price,
                     'trail_offset': new_i.trail_offset,
                     'tp_coid': effective_tp_coid,
                     'sl_coid': effective_sl_coid,
                     'envelope_tp_coid': self._tp_coid,
                     'envelope_sl_coid': self._sl_coid},
        )

    def exchange_order_from_state(
            self, *, row: 'OrderRow', new_intent: ExitIntent,
            outcome: ModifyExitOutcome,
    ) -> list[ExchangeOrder]:
        """Build the synthetic TP / SL leg list the engine expects."""
        if row.symbol != new_intent.symbol:
            raise RuntimeError(
                f"Modify-exit command symbol {row.symbol!r} does not match "
                f"intent symbol {new_intent.symbol!r}"
            )
        if outcome.deal_status != 'ACCEPTED':
            raise RuntimeError(
                f"Cannot build bracket orders from outcome "
                f"{outcome.deal_status!r}"
            )
        new_i = new_intent
        target_row = self._target_row
        deal_id = target_row.exchange_order_id or ''
        legs: list[ExchangeOrder] = []
        now_ts = epoch_time()
        if new_i.tp_price is not None:
            legs.append(ExchangeOrder(
                id=_bracket_leg_id(deal_id, 'tp'),
                symbol=new_i.symbol, side=new_i.side,
                order_type=OrderType.LIMIT,
                qty=target_row.qty, filled_qty=0.0,
                remaining_qty=target_row.qty,
                price=new_i.tp_price, stop_price=None,
                average_fill_price=None, status=OrderStatus.OPEN,
                timestamp=now_ts, fee=0.0, fee_currency='',
                reduce_only=True, client_order_id=self._effective_tp_coid,
            ))
        if new_i.sl_price is not None or new_i.trail_offset is not None:
            legs.append(ExchangeOrder(
                id=_bracket_leg_id(deal_id, 'sl'),
                symbol=new_i.symbol, side=new_i.side,
                order_type=(
                    OrderType.TRAILING_STOP
                    if new_i.trail_offset is not None else OrderType.STOP
                ),
                qty=target_row.qty, filled_qty=0.0,
                remaining_qty=target_row.qty,
                price=None, stop_price=new_i.sl_price,
                average_fill_price=None, status=OrderStatus.OPEN,
                timestamp=now_ts, fee=0.0, fee_currency='',
                reduce_only=True, client_order_id=self._effective_sl_coid,
            ))
        return legs

    # === Disposition-unknown seeding helpers ==============================
    #
    # These three helpers run on the ambiguous PUT/confirm path inside
    # :meth:`submit_amend` *before* the journal raises. They mutate the
    # leg rows and the existing SL row so the next reconcile snapshot
    # resolves them correctly against the broker's authoritative state.
    # The journal does not orchestrate these — bracket leg rows live
    # outside the entry-row scope for M4.

    def _seed_added_legs_disposition_unknown(
            self, new_intent: ExitIntent,
    ) -> None:
        """Seed leg rows for newly-added (not pre-existing) legs.

        ``modify_exit`` mirrors leg state AFTER the PUT, unlike
        ``execute_exit`` which persist-firsts. When the amend ADDs a leg
        that had no prior row, the ambiguous-PUT/confirm path has
        nothing to flip — the next snapshot reconcile would have no row
        to compare against the parent ``profitLevel`` / ``stopLevel``
        and the broker-attached new leg would stay invisible to
        BrokerStore. Pre-seed those rows here in ``disposition_unknown``
        so the reconcile snapshot owns promotion or rejection.

        Closed-row case: a previous attach for the same envelope could
        have closed the row. Treat closed rows as absent: reopen first,
        then upsert. Mirrors the post-PUT mirror's closed-row guard.
        """
        store_ctx = self._plugin.store_ctx
        if store_ctx is None:
            return
        new_i = new_intent
        target_row = self._target_row
        existing_tp = self._existing_tp
        existing_sl = self._existing_sl
        tp_coid = self._tp_coid
        sl_coid = self._sl_coid
        deal_id = target_row.exchange_order_id or ''
        sl_in_body = self._sl_in_body
        trail_pending = self._trail_pending

        if new_i.tp_price is not None and existing_tp is None:
            tp_existing = store_ctx.get_order(tp_coid)
            if (tp_existing is not None
                    and tp_existing.closed_ts_ms is not None):
                store_ctx.reopen_order(tp_coid)
            store_ctx.upsert_order(
                tp_coid,
                symbol=new_i.symbol,
                side=new_i.side,
                qty=target_row.qty,
                state='disposition_unknown',
                intent_key=new_i.intent_key + '\0TP',
                from_entry=new_i.from_entry,
                pine_entry_id=new_i.from_entry,
                tp_level=float(new_i.tp_price),
                extras={
                    'leg_kind': 'tp',
                    'parent_deal_id': deal_id,
                    'parent_coid': target_row.client_order_id,
                },
            )
            store_ctx.add_ref(tp_coid, 'bracket_deal_id', deal_id)
        if sl_in_body and existing_sl is None:
            sl_existing = store_ctx.get_order(sl_coid)
            if (sl_existing is not None
                    and sl_existing.closed_ts_ms is not None):
                store_ctx.reopen_order(sl_coid)
            store_ctx.upsert_order(
                sl_coid,
                symbol=new_i.symbol,
                side=new_i.side,
                qty=target_row.qty,
                state='disposition_unknown',
                intent_key=new_i.intent_key + '\0SL',
                from_entry=new_i.from_entry,
                pine_entry_id=new_i.from_entry,
                sl_level=(float(new_i.sl_price)
                          if new_i.sl_price is not None else None),
                trailing_distance=(float(new_i.trail_offset)
                                   if new_i.trail_offset is not None else None),
                trailing_stop=(
                    new_i.trail_offset is not None and not trail_pending
                ),
                extras={
                    'leg_kind': 'sl',
                    'parent_deal_id': deal_id,
                    'parent_coid': target_row.client_order_id,
                },
            )
            store_ctx.add_ref(sl_coid, 'bracket_deal_id', deal_id)
        elif (
            trail_pending
            and existing_sl is None
            and new_i.trail_offset is not None
            and new_i.trail_price is not None
        ):
            # Pending-trail SL is purely local — the activation monitor
            # PUTs it later when the threshold is crossed — so it never
            # appears in the PUT body and ``sl_in_body`` is False. On
            # an ambiguous PUT/confirm path the exception unwinds before
            # the post-PUT mirror inserts this row; without persisting
            # it here :meth:`_trailing_activation_monitor` has nothing
            # to activate.
            #
            # Persist with ``state='confirmed'`` (NOT
            # ``disposition_unknown``): the broker has no leg to resolve
            # here — the pending-trail row is a local bookkeeping anchor
            # — and :meth:`_resolve_bracket_leg_disposition` would see
            # ``trailingStop=False`` on the parent and wrongly mark this
            # row rejected.
            pending_extras: dict = {
                'leg_kind': 'sl',
                'parent_deal_id': deal_id,
                'parent_coid': target_row.client_order_id,
                'trail_activation_price': new_i.trail_price,
                'trail_offset': new_i.trail_offset,
                'trail_state': 'pending',
                EXTRAS_KEY_TRAIL_COMMAND: self._command_coid,
            }
            pending_existing = store_ctx.get_order(sl_coid)
            if (pending_existing is not None
                    and pending_existing.closed_ts_ms is not None):
                store_ctx.reopen_order(sl_coid)
            store_ctx.upsert_order(
                sl_coid,
                symbol=new_i.symbol,
                side=new_i.side,
                qty=target_row.qty,
                state='confirmed',
                intent_key=new_i.intent_key + '\0SL',
                from_entry=new_i.from_entry,
                pine_entry_id=new_i.from_entry,
                sl_level=None,
                trailing_distance=float(new_i.trail_offset),
                trailing_stop=False,
                extras=pending_extras,
            )
            store_ctx.add_ref(sl_coid, 'bracket_deal_id', deal_id)

    def _mark_existing_sl_force_rejected_on_pending_trail(self) -> None:
        """Stamp ``force_disposition_rejected`` on the existing SL row.

        When the amend transitions an existing broker-active SL (fixed
        or immediate native trail) into a pending-trail, the PUT body
        actively clears the broker-side stop. Marking the existing SL
        row as ``disposition_unknown`` alone is NOT enough — the next
        :meth:`_resolve_bracket_leg_disposition` compares the row's OLD
        ``sl_level`` / ``trailing_distance`` against the parent's actual
        ``stopLevel`` / ``trailingStop``, which only tells us whether
        the broker applied the clear. It does NOT tell us whether the
        new pending-trail intent was satisfied (the pending-trail leg
        is purely local — the activation monitor PUTs it later).

        Setting ``force_disposition_rejected`` makes the resolver record
        ``'rejected'`` for this transition regardless of broker
        comparison. The engine then restores ``_active_intents`` from
        the pre-modify snapshot and re-dispatches.
        """
        store_ctx = self._plugin.store_ctx
        if (store_ctx is None
                or not self._sl_clears_broker_active
                or self._existing_sl is None):
            return
        existing_extras = dict(self._existing_sl.extras or {})
        existing_extras['force_disposition_rejected'] = True
        store_ctx.upsert_order(
            self._existing_sl.client_order_id,
            extras=existing_extras,
        )

    def _persist_existing_legs_attempted_target(
            self, new_intent: ExitIntent,
    ) -> None:
        """Refresh existing leg rows to the attempted new target.

        :meth:`_mark_bracket_legs_disposition_unknown` only flips
        ``state='disposition_unknown'``; it does NOT update
        ``tp_level`` / ``sl_level`` / ``trailing_distance`` /
        ``trailing_stop``. The next
        :meth:`_resolve_bracket_leg_disposition` then compares the row's
        stale OLD level against the broker's actual levels, so a PUT
        that never reached Capital.com (broker still has the old level)
        looks like ``attached`` because old == old.

        Fix: write the new intent's target onto the existing leg row
        BEFORE flipping it to ``disposition_unknown``. The resolver then
        compares the attempted target against broker — broker applied
        → ``'attached'``; broker NOT applied → mismatch → ``'rejected'``
        → engine retries.
        """
        store_ctx = self._plugin.store_ctx
        if store_ctx is None:
            return
        new_i = new_intent
        existing_tp = self._existing_tp
        existing_sl = self._existing_sl
        trail_pending = self._trail_pending

        if existing_tp is not None:
            store_ctx.upsert_order(
                existing_tp.client_order_id,
                tp_level=(float(new_i.tp_price)
                          if new_i.tp_price is not None else None),
            )
        if existing_sl is not None:
            # Read the row DB-fresh: an earlier helper
            # (:meth:`_mark_existing_sl_force_rejected_on_pending_trail`)
            # may have just stamped ``force_disposition_rejected`` into
            # extras; the in-memory ``existing_sl`` snapshot was captured
            # before that write and would clobber the marker if used as
            # the merge base.
            cur = store_ctx.get_order(existing_sl.client_order_id)
            cur_extras = dict((cur.extras if cur is not None else None) or {})
            new_is_pending_trail = (
                new_i.trail_offset is not None
                and new_i.trail_price is not None
            )
            if not new_is_pending_trail:
                for key in (
                        'trail_state',
                        'trail_activation_price',
                        'trail_offset',
                        EXTRAS_KEY_TRAIL_COMMAND,
                ):
                    cur_extras.pop(key, None)
            store_ctx.upsert_order(
                existing_sl.client_order_id,
                sl_level=(float(new_i.sl_price)
                          if new_i.sl_price is not None else None),
                trailing_distance=(float(new_i.trail_offset)
                                   if new_i.trail_offset is not None else None),
                trailing_stop=(
                    new_i.trail_offset is not None and not trail_pending
                ),
                extras=cur_extras,
            )
