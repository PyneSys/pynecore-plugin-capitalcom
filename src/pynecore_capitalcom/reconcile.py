"""Snapshot reconcile + disappearance tracking over the core tracker.

The plugin's poll cycle reads ``GET /positions`` + ``GET /workingorders``
and reconciles them against the BrokerStore — the runtime equivalent of
``_recover_in_flight_submissions`` (which only runs at restart). Splits
into:

* ``_reconcile_snapshot`` — the workhorse. Walks every live position +
  working order, resolves bracket leg dispositions, books entry fills no
  activity announced, retires confirmed siblings on mixed-bracket rejection,
  handles natural-close detection, and writes resolution markers for
  ambiguous cases. Ends by feeding the poll's presence sets into the
  core :class:`DisappearanceTracker` (stamp / clear).
* ``_missing_pending_tracker`` — drives the tracker's grace-expiry
  protocol: rows missing past the grace window are retired as
  unexpected cancels (dual signal) and the configured
  ``on_unexpected_cancel`` policy is applied — ``stop`` latches the
  engine's external-intervention quarantine through ``quarantine_sink``;
  an unwired sink raises the fail-safe
  :class:`~pynecore.core.broker.exceptions.UnexpectedCancelError`, which the
  engine latches the same quarantine on.

State touched: BrokerStore through ``self.store_ctx``,
``_current_poll_id`` (read), ``_disappearance`` (lazy build).
"""
import logging
import sqlite3
from abc import ABC
from time import time as epoch_time
from typing import TYPE_CHECKING, AsyncIterator, Callable

import httpx

from pynecore.core.broker.disappearance import (
    MISSING_PENDING_EXTRA,
    DisappearanceTracker,
    MissingConfirmation,
    MissingResolution,
)
from pynecore.core.broker.exceptions import BrokerError, ExchangeConnectionError
from pynecore.core.broker.journal import (
    DispatchJournal,
    ReconcileOutcome,
)
from pynecore.core.broker.models import (
    CANCEL_REASON_VENUE_REJECTED,
    ExchangeOrder,
    LegType,
    OrderEvent,
    OrderStatus,
    OrderType,
)
from pynecore.core.broker.parked_dispatch import (
    ParkedOutcome,
    ParkedVerdict,
    awaits_venue_answer,
)
from pynecore.core.broker.store_helpers import (
    ENTRY_KIND_POSITION,
    ENTRY_KIND_WORKING,
    KIND_FULL_CLOSE,
    KIND_MODIFY_ENTRY,
    KIND_MODIFY_EXIT,
    KIND_PARTIAL_CLOSE,
    STATE_CLOSING,
    STATE_DISPOSITION_UNKNOWN,
    STATE_REJECTED,
    mark_close_completed,
    mark_closing,
    mark_confirmed_with_fill,
    mark_modify_completed,
    mark_rejected,
)
from pynecore.lib.log import broker_warning

from ._base import _CapitalComBase
from .delivery import (
    book_entry,
    delivery_pending,
    entry_executed,
    entry_pending_since,
    queued_fills,
)
from .exceptions import CapitalComError, OrderNotFoundError
from .helpers import (
    EXTRAS_KEY_CANCEL_REQUESTED,
    EXTRAS_KEY_CLOSE_LEG_DISPATCHED,
    EXTRAS_KEY_EXECUTION_HELD,
    EXTRAS_KEY_HELD_CLOSE_SEEDED,
    EXTRAS_KEY_NETTED_RESIDUAL_PENDING,
    EXTRAS_KEY_OWN_CLOSES,
    EXTRAS_KEY_TAKE_OVER_UNPROVEN,
    EXTRAS_KEY_TAKEN_OVER_AT,
    EXTRAS_KEY_WORKING_ORDER_END,
    OWN_CLOSE_LEG_OUTLIVED,
    _ACTIVITY_LAG_S,
    _POLL_INTERVAL_S,
    _UNANNOUNCED_FILL_GRACE_S,
    _confirm_verdict,
    _extract_reject_reason,
    _held_close_label,
    _mirror_amended_level,
    _modify_entry_snapshot_verdict,
    _modify_exit_dispatch,
    _modify_exit_snapshot_verdict,
    _retire_parked_partial_close_exposure,
    _settle_vanished_full_close_targets,
    _size_from_units,
    _wire_float,
    _wire_id,
    _wire_int,
)

if TYPE_CHECKING:
    from pynecore.core.broker.storage import OrderRow

logger = logging.getLogger(__name__)

#: How long a ``natural_close_at``-stamped row stays exempt from the
#: disappearance tracker. Within the window the activity-poll close
#: ingestion owns the row's physical retirement; after it the row
#: re-enters tracking so a close activity that never arrives (e.g. a
#: netted deal, which Capital.com reports on the CONSUMING deal only)
#: cannot leave a permanent journal residual — the grace-expiry verdict
#: then retires it as a confirmed natural close.
_NATURAL_CLOSE_RETIRE_AFTER_S = 60.0


class _ReconcileMixin(_CapitalComBase, ABC):
    """Snapshot reconcile + missing-pending tracker mix-in."""

    def _park_after_venue_write(self, key: str, write: Callable[[], None]) -> None:
        """Commit the park of a venue write whose journal write failed, or keep it.

        The venue accepted a write, but the journal write that books it
        failed. ``write`` is the one transaction that parks the dispatch
        (``disposition_unknown`` with everything the poll's resolvers need to
        settle it from venue data). When it cannot commit either, it is kept
        under ``key`` and retried at the start of every poll
        (:meth:`_retry_deferred_parks`) until it commits, so the running
        process, not only a restart, settles the dispatch.

        :param key: The parked row's client order id.
        :param write: The park transaction.
        """
        try:
            write()
        except sqlite3.Error as failed:
            logger.error(
                "the park of %s could not be journaled (%s); retried on every poll",
                key, failed,
            )
            self._deferred_parks[key] = write
        else:
            self._deferred_parks.pop(key, None)

    def _retry_deferred_parks(self) -> None:
        """Retry every park write a storage failure left uncommitted, before the resolvers run."""
        for key, write in list(self._deferred_parks.items()):
            try:
                write()
            except sqlite3.Error as failed:
                logger.error("the park of %s is still not journaled (%s)", key, failed)
                continue
            del self._deferred_parks[key]

    async def _reconcile_snapshot(
            self,
            positions_by_deal: dict[str, dict],
            working_by_deal: dict[str, dict],
            *,
            read_started_at: float | None = None,
    ) -> AsyncIterator[OrderEvent]:
        """Authoritative snapshot reconcile.

        Walks every live order row in the BrokerStore and emits events
        for state transitions that ``_process_activity`` alone may miss
        (working → position flip on fill, an entry fill no activity
        announced). Rows whose exchange counterpart has disappeared
        get a ``missing_pending_since`` stamp so the grace tracker can
        close them out after the grace window. Last, every bot position's
        SL/TP and every resting bot entry order's level is judged against
        what the bot set (:meth:`_observe_protection`,
        :meth:`_observe_working_orders`).

        :param read_started_at: Wall-clock time the ``/positions`` read
            started; ``None`` judges the snapshot regardless of the last
            own protection write.
        """
        if self.store_ctx is None:
            return
        now_ts = epoch_time()
        # Per-poll bracket aggregator: parent_coid -> all_legs_attached.
        # Rationale: a bracket has TP + SL legs but only ONE parked
        # dispatch entry (under the parent entry COID). Writing
        # ``record_resolution`` separately per leg races with the engine's
        # next ``_consume_plugin_resolutions``: if leg #1 lands as
        # ``'attached'`` and the engine sync happens BEFORE leg #2 writes
        # its result, the engine deletes the row and leg #2's later
        # ``'rejected'`` UPDATE finds zero rows. The sticky-rejected SQL
        # in :meth:`record_resolution` cannot help once the row is gone.
        # Aggregating per parent_coid in a single pass within this poll —
        # then writing ONE ``record_resolution`` per parent — eliminates
        # the within-poll race entirely (both legs are visible in
        # ``iter_live_orders`` together because :meth:`execute_exit`
        # creates them atomically).
        bracket_resolutions: dict[str, bool] = {}
        self._retry_deferred_parks()
        self._note_outlived_leg_closes(positions_by_deal, read_started_at)
        await self._resolve_partial_close_dispositions(positions_by_deal)
        self._resolve_full_close_dispositions(positions_by_deal)
        self._complete_full_close_commands(positions_by_deal)
        self._resolve_modify_entry_dispositions(working_by_deal)
        self._resolve_modify_exit_dispositions(positions_by_deal)
        async for parked_event in self._resolve_parked_submission_dispositions(
                positions_by_deal):
            yield parked_event
        async for inherited_event in self._resolve_inherited_submissions(
                positions_by_deal):
            yield inherited_event
        # Mirror tracker for legs that ``_record_bracket_resolution`` flips
        # to ``confirmed`` in this batch — keyed on parent COID. Used by
        # the aggregate flush below to retire ``confirmed`` siblings when
        # a mixed bracket lands as ``rejected`` overall (the engine then
        # drops the parent dispatch's mapping and re-dispatches with
        # fresh COIDs; without this retirement the confirmed siblings
        # would survive alongside the new rows as duplicate bracket
        # legs under the same parent_deal_id).
        bracket_attached_coids: dict[str, list[str]] = {}
        live_rows = list(self.store_ctx.iter_live_orders())
        live_coids = {row.client_order_id for row in live_rows}
        for coid in [c for c in self._unannounced_fills_seen if c not in live_coids]:
            del self._unannounced_fills_seen[coid]
        # --- Bracket-leg disposition recovery -------------------------
        # Bracket TP/SL rows store ``parent_deal_id`` in extras and have
        # NO ``exchange_order_id`` of their own (Capital.com brackets are
        # position attributes — there is no separate order id to track).
        # When ``execute_exit``'s PUT or confirm GET times out we flip
        # them to ``disposition_unknown`` and raise
        # ``OrderDispositionUnknownError``; the engine then parks the
        # envelope. ``_verify_pending_dispatches`` only queries
        # ``get_open_orders`` which never returns brackets, and the
        # snapshot loop below skips rows without ``exchange_order_id``,
        # so without this branch the leg rows would be stuck in
        # ``disposition_unknown`` forever even when the bracket actually
        # attached. We resolve the disposition deterministically from
        # the parent position's ``profitLevel`` / ``stopLevel`` (or
        # ``trailingStop`` + ``stopDistance`` for trailing legs): if it
        # matches what we tried to set, the bracket is attached
        # (``confirmed``); otherwise it is definitively absent
        # (``rejected``). The aggregated resolution is written once every
        # leg is judged (see ``bracket_resolutions``) to the persisted
        # park row keyed on the *parent* entry COID — the engine's
        # :meth:`_verify_pending_dispatches` consumes it on the next
        # sync, clearing the parked envelope and (for ``rejected``) the
        # active ExitIntent so the next sync re-dispatches the
        # protective order.
        # The leg verdicts and the aggregated parent resolutions are one
        # transaction, taken before the per-row pass: a leg leaves
        # ``disposition_unknown`` (the only state this resolver reads) only
        # together with the resolution of its parent's park, so a failed
        # write can never leave terminal legs beside a parent the engine
        # waits on for good.
        with self.store_ctx.transaction():
            for row in live_rows:
                rextras = row.extras or {}
                leg_kind = rextras.get('leg_kind')
                if (leg_kind in ('tp', 'sl')
                        and row.state == 'disposition_unknown'):
                    self._resolve_bracket_leg_disposition(
                        row, leg_kind, positions_by_deal,
                        bracket_resolutions=bracket_resolutions,
                        bracket_attached_coids=bracket_attached_coids,
                    )
            # Flush aggregated bracket resolutions: one ``record_resolution``
            # per parent COID, written AFTER every leg of that bracket has
            # been inspected this poll. ``True`` (all legs attached) ->
            # ``'attached'``; any leg ``False`` -> ``'rejected'`` (the engine
            # then drops the active ExitIntent and re-dispatches on the next
            # sync). Single write per parent eliminates the per-leg race
            # against ``_consume_plugin_resolutions`` described above.
            if bracket_resolutions:
                # Index live pending-trail SL rows by ``parent_coid``. These
                # rows are seeded as ``confirmed`` synchronously by
                # :meth:`attach_bracket` / :meth:`modify_exit` whenever Pine
                # combines ``trail_offset`` + ``trail_price`` (the PUT body
                # carries the TP only — the pending-trail SL is purely
                # local, owned by :meth:`_trailing_activation_monitor`), so
                # they never flow through :meth:`_record_bracket_resolution`
                # and therefore never appear in ``bracket_attached_coids``.
                # If the parent later resolves ``rejected`` (e.g. TP attach
                # was ambiguous and the next snapshot shows the broker did
                # not attach it), the engine drops the parent dispatch's
                # mapping and re-dispatches with fresh COIDs — leaving the
                # old pending-trail SL row live with the same
                # ``parent_deal_id``. The activation monitor would then PUT
                # ``trailingStop=true`` against the stale row when the
                # threshold crosses, racing the freshly seeded row.
                pending_trail_by_parent: dict[str, list[str]] = {}
                for live_row in self.store_ctx.iter_live_orders():
                    lextras = live_row.extras or {}
                    if lextras.get('leg_kind') != 'sl':
                        continue
                    if lextras.get('trail_state') not in ('pending', 'activating'):
                        continue
                    pcoid = lextras.get('parent_coid')
                    if pcoid is None:
                        continue
                    pending_trail_by_parent.setdefault(str(pcoid), []).append(
                        live_row.client_order_id,
                    )
                for parent_coid, all_attached in bracket_resolutions.items():
                    if not all_attached:
                        journal = DispatchJournal(self.store_ctx)
                        # Mixed bracket: any leg row that an earlier
                        # _record_bracket_resolution call promoted to
                        # ``confirmed`` in this same batch must be retired
                        # before the engine sees the parent ``rejected``.
                        # The engine's modify-rejected branch (also driving
                        # the entry-rejected path) drops the parent
                        # dispatch's mapping and re-dispatches the exit
                        # with a fresh envelope (new TP/SL COIDs); leaving
                        # the confirmed sibling alive would seed duplicate
                        # bracket leg rows under the same parent_deal_id —
                        # later fill / cancel lookups by parent could pick
                        # stale rows over the new dispatch's entries.
                        for sibling_coid in bracket_attached_coids.get(parent_coid, ()):
                            sibling = self.store_ctx.get_order(sibling_coid)
                            if sibling is None or sibling.closed_ts_ms is not None:
                                continue
                            sibling_extras = sibling.extras or {}
                            journal.apply_reconcile_outcome(
                                sibling_coid,
                                ReconcileOutcome(
                                    kind='terminal_close',
                                    reason='bracket_sibling_retired_on_mixed_rejection',
                                    new_state='rejected',
                                    audit_event='bracket_sibling_retired_on_mixed_rejection',
                                    close_row=True,
                                    audit_payload={
                                        'sibling_coid': sibling_coid,
                                        'parent_coid': parent_coid,
                                        'leg_kind': sibling_extras.get('leg_kind'),
                                        'reason': 'mixed_bracket_rejected',
                                    },
                                    exchange_order_id=sibling_extras.get(
                                        'parent_deal_id'
                                    ),
                                ),
                            )
                        # Pending-trail SL siblings: same parent rejection
                        # consequences (engine re-dispatches with fresh
                        # COIDs), but the row was promoted to ``confirmed``
                        # outside _record_bracket_resolution, so it is not
                        # in ``bracket_attached_coids``. Walk the pre-built
                        # index and retire it through the same retirement
                        # path so the activation monitor cannot fire against
                        # the stale row.
                        for sibling_coid in pending_trail_by_parent.get(parent_coid, ()):
                            sibling = self.store_ctx.get_order(sibling_coid)
                            if sibling is None or sibling.closed_ts_ms is not None:
                                continue
                            sibling_extras = sibling.extras or {}
                            journal.apply_reconcile_outcome(
                                sibling_coid,
                                ReconcileOutcome(
                                    kind='terminal_close',
                                    reason='pending_trail_parent_rejected',
                                    new_state='rejected',
                                    audit_event='bracket_sibling_retired_on_mixed_rejection',
                                    close_row=True,
                                    audit_payload={
                                        'sibling_coid': sibling_coid,
                                        'parent_coid': parent_coid,
                                        'leg_kind': sibling_extras.get('leg_kind'),
                                        'reason': 'pending_trail_parent_rejected',
                                        'trail_state': sibling_extras.get(
                                            'trail_state'
                                        ),
                                    },
                                    exchange_order_id=sibling_extras.get(
                                        'parent_deal_id'
                                    ),
                                ),
                            )
                    self.store_ctx.record_resolution(
                        parent_coid,
                        'attached' if all_attached else 'rejected',
                    )

        for row in live_rows:
            if ((row.extras or {}).get('leg_kind') in ('tp', 'sl')
                    and row.state == 'disposition_unknown'):
                continue
            did = row.exchange_order_id
            if not did:
                continue
            # Rows flagged by ``_close_bracket_after_natural_close`` are
            # known-closed on the exchange (TP/SL fired and the position
            # vanished as expected). Skip the missing-pending accounting
            # — otherwise the grace window would still raise a false
            # ``UnexpectedCancelError``.
            if (row.extras or {}).get('natural_close_at') is not None:
                continue
            if (row.extras or {}).get(EXTRAS_KEY_EXECUTION_HELD) is not None:
                # Handed to the engine's held-execution recovery: its deal is
                # closed, and the own-trouble pass settles the row
                # (``order_history.py``, ``_settle_execution_holds``).
                continue
            pos = positions_by_deal.get(did)
            work = working_by_deal.get(did)

            # §2.6.7 native fail-safe recovery feed: push the broker-observed
            # bracket triple for this live position into the engine so a parent
            # stuck in ``DEGRADING`` flips back to ``HEALTHY`` once the broker
            # confirms the desired worst-SL (see ``BrokerPlugin``'s
            # ``native_failsafe_observed_sink`` + ``_feed_native_failsafe_observed``).
            # Only positions carry brackets — a working order (``pos is None``)
            # has none yet. The parent ref is this row's ``client_order_id``
            # (the entry dispatch COID, which the engine keys the state on);
            # bracket-leg rows never reach here (no ``exchange_order_id``).
            if pos is not None:
                self._feed_native_failsafe_observed(row.client_order_id, pos)

            if (pos is not None
                    and (row.extras or {}).get(EXTRAS_KEY_NETTED_RESIDUAL_PENDING) is not None):
                # An own execution held until the size of the deal it opened
                # is known: the listed deal, net of the reductions the read
                # reflects, tells it. Until it is booked, no
                # other fill path may read the unbooked deal as a fill of its
                # own (the snapshot fill fallback below would book it as one).
                settled = self._settle_netted_residual_from_snapshot(
                    row, pos, now_ts=now_ts,
                    read_started_at=0.0 if read_started_at is None else read_started_at,
                )
                if settled is not None:
                    yield settled
                continue

            if pos is None and work is None:
                row_kind = (row.extras or {}).get('kind')
                if (row_kind == ENTRY_KIND_WORKING
                        and (row.extras or {}).get('entry_filled_at') is None
                        and ((row.extras or {}).get(EXTRAS_KEY_TAKEN_OVER_AT) is not None
                             or not entry_executed(row.extras or {}))):
                    # A working order gone from ``/workingorders`` whose
                    # execution no activity booked: a taken-over order that
                    # executed before its id was known, or an own order whose
                    # execution's activity the poll has not read. The one live
                    # position that back-links it is the venue's exposure from
                    # it, unbooked and unprotected while it waits: it is booked
                    # now, from the snapshot's size and level, and a late
                    # activity of the same execution is a replay. Until that
                    # position surfaces the missing-pending grace keeps
                    # re-evaluating. A row whose position did not prove the
                    # fill stays held, and its fill is proven from the
                    # history's opening.
                    if (row.extras or {}).get(EXTRAS_KEY_TAKE_OVER_UNPROVEN) is not None:
                        continue
                    promoted = self._sole_backlinked_deal(row, positions_by_deal)
                    if promoted:
                        booked = self._book_backlinked_execution(
                            row, promoted, positions_by_deal, now_ts)
                        if booked is not None:
                            yield booked
                        continue
                if ((row_kind == 'working' and entry_executed(row.extras or {}))
                        or row_kind == ENTRY_KIND_POSITION):
                    # Deferred working→position ref migration: the fill was
                    # already booked from the EXECUTED activity, but the
                    # promotion found no clean position dealId in that poll
                    # (the batch candidate was another row's deal — venue
                    # noise, see ``_find_promoted_deal_id`` — and the
                    # position had not surfaced in ``/positions`` yet).
                    # The EXECUTED activity is fingerprint-deduped, so no
                    # later activity pass can finish the job; complete it
                    # here from the fresh snapshot's ``workingOrderId``
                    # back-link. Until the position surfaces the row keeps
                    # its old ref and the missing-pending grace below
                    # keeps re-evaluating (measured 2026-08-23, cycle 61).
                    # A filled POSITION-kind row takes the same route: the
                    # venue can run even a MARKET entry through its
                    # working-order machinery, executing the confirm's
                    # dealId as a working order and opening the position
                    # under a FRESH dealId whose payload back-links the
                    # old one in ``workingOrderId`` (measured 2026-08-28,
                    # cycle 84: confirm dealId ...5578 EXECUTED as
                    # WORKING_ORDER, position materialized as ...557b —
                    # the un-migrated row was retired by the grace-expiry
                    # verdict and the live long went unowned). A market entry
                    # the venue accepted without opening it at once (no fill
                    # booked) moves too, its fill left to the live deal's
                    # activity like the activity bridge's promotion, or to
                    # the snapshot fallback (``_unannounced_entry_fill``)
                    # when no activity announces it. So does an entry whose
                    # activity is deferred for its price: the engine has not
                    # received it, and its priced activity or the snapshot
                    # fallback books it before the fills held behind it.
                    promoted = self._find_promoted_deal_id(
                        row, [], positions_by_deal,
                    )
                    if promoted:
                        self._promote_working_row_to_position(
                            row, promoted,
                            stamp_entry_filled=(
                                (row_kind == 'working' or row.filled_qty > 0.0
                                 or (row.extras or {}).get('entry_filled_at') is not None)
                                and entry_pending_since(row.extras or {}) is None),
                        )
                        continue
                if (row.extras or {}).get('close_event_yielded_at') is not None:
                    # Race resolved: an earlier poll yielded a close
                    # fill on this row while ``/positions`` still
                    # carried the deal (so the eager teardown was
                    # deferred). The deal has now vanished — this is
                    # the same full-close path the immediate teardown
                    # covers, just one poll later. Promote to teardown
                    # here so the missing-pending grace tracker does
                    # not raise a false ``UnexpectedCancelError``.
                    # Retire the journal exposure too — the eager
                    # teardown does both, and this deferred twin must
                    # not differ: a stamped-but-unretired row keeps its
                    # ``filled_qty`` counting as run-owned exposure
                    # forever, and the cycle-end reconciliation reads a
                    # false "journal owns more than the venue" mismatch
                    # (measured on the Capital.com lane, 2026-08-16: a
                    # ``strategy.close`` fill 78s before the cycle-end
                    # stop landed on this branch and stopped the lane).
                    # A deal whose delivery queue still owes a readable fill
                    # waits for its activity
                    # (:func:`~pynecore_capitalcom.delivery.delivery_pending`):
                    # the teardown would settle the fill unbooked, and the
                    # close booking it tears down.
                    if not delivery_pending(row.extras or {}):
                        self._tear_down_natural_close(row)
                    continue
                # A row seeded for a held entry's deal books no journal
                # exposure; its close is the deal's venue size
                # (:meth:`_vanished_closing_row_fill`).
                if (row.state == 'closing'
                        and row_kind == ENTRY_KIND_POSITION
                        and (row.filled_qty > 0.0
                             or (row.extras or {}).get(EXTRAS_KEY_HELD_CLOSE_SEEDED) is not None)
                        and entry_pending_since(row.extras or {}) is None
                        and not delivery_pending(row.extras or {})):
                    # Our own DELETE was accepted (``close_dispatched``)
                    # and the deal is gone from the venue: the
                    # disappearance IS the close confirmation. The close
                    # fill normally reaches the engine through the
                    # activity stream, but the venue does not always
                    # publish that activity (measured 2026-09-05, cycle
                    # 122: the DELETE landed, the deal vanished, no
                    # POSITION activity ever followed) — without this
                    # branch the grace tracker retires the row silently,
                    # the engine keeps the position open until its own
                    # venue-flat detector clears it minutes later, and
                    # meanwhile every reversal close re-dispatch is
                    # rejected against the retired row. An entry whose
                    # activity is deferred for its price never reached the
                    # engine: a close booked here would reduce exposure it
                    # never booked, so the deal is left to the activity
                    # (entry first, then the closes held behind it) and to
                    # the disappearance verdict. So is a deal whose delivery
                    # queue still owes a readable fill: a close synthesized
                    # for the whole booked exposure would turn the queued
                    # fills into suppressed replays, and the activity booking
                    # the last of them tears the row down.
                    close_event = await self._vanished_closing_row_fill(
                        row, now_ts,
                    )
                    if close_event is not None:
                        self._tear_down_natural_close(row)
                        yield close_event
                    continue
                # No breadcrumb: the disappearance is the core tracker's
                # concern — ``observe_presence`` below stamps it.
                continue

            # Clear any stale ``close_event_yielded_at`` breadcrumb on a
            # row whose deal is still present.  The breadcrumb's purpose
            # is the partial → full race window: a close activity yielded
            # in the SAME poll where ``/positions`` had not yet reflected
            # it.  If the deal is still alive on the next poll, the
            # original close event was either a genuine partial (deal
            # legitimately retained the remaining exposure) or a race
            # that has now decisively NOT resolved as a full close.
            # Either way the breadcrumb has outlived its valid window —
            # leaving it in place causes a later disappearance of the
            # remaining exposure (e.g. manual close whose activity rolls
            # out of Capital.com's 60s history before the next poll) to
            # trip the ``pos is None and work is None`` branch above and
            # tear the bracket down silently, suppressing the
            # missing-pending grace tracker that would otherwise raise
            # ``UnexpectedCancelError`` and re-sync the strategy.
            #
            # **Same-poll guard**: when ``_process_activity`` deferred a
            # full close in *this* cycle (``/positions`` returned the
            # deal still open while ``/history/activity`` already showed
            # the close), the same stale snapshot is what now hands us
            # ``pos is not None``. Clearing here would turn next poll's
            # legitimate disappearance into a ``missing_pending_since``
            # stamp and eventually a false :class:`UnexpectedCancelError`.
            # Skip the clear when the breadcrumb's poll-id matches the
            # current cycle; a fresh snapshot in a later poll will pass
            # the gate and clear normally.
            if 'close_event_yielded_at' in (row.extras or {}):
                stamp_poll_id = (row.extras or {}).get(
                    'close_event_yielded_at_poll_id',
                )
                if stamp_poll_id != self._current_poll_id:
                    # Re-read: the row snapshot predates this poll's yields,
                    # and another writer may have extended the extras since.
                    current = self.store_ctx.get_order(row.client_order_id)
                    extras = {k: v for k, v in ((current or row).extras or {}).items()
                              if k not in (
                                  'close_event_yielded_at',
                                  'close_event_yielded_at_poll_id',
                              )}
                    self.store_ctx.upsert_order(
                        row.client_order_id, extras=extras,
                    )

            # Working → position transition (entry fill)
            if (row.state in ('server_ref_seen', 'confirmed') and pos is not None
                    and (row.extras or {}).get('kind') == 'working'):
                pos_data = pos.get('position') or {}
                filled = float(pos_data.get('size') or row.qty)
                fill_level = _wire_float(pos_data.get('level'), finite=True)
                if fill_level is None or fill_level <= 0.0:
                    # A snapshot without the deal's level cannot price the
                    # fill, and the book drops an unpriced one: promoting
                    # the row now would stamp a fill the engine never
                    # received and turn the priced activity into a
                    # suppressed replay. The row stays a working row for the
                    # next snapshot or the deal's activity.
                    continue
                if (entry_pending_since(row.extras or {}) is not None
                        and queued_fills(row.extras or {})):
                    # The deal's size is net of the fills held behind the
                    # entry's unpriced activity, which are owed after it: the
                    # size does not tell what the entry filled. The entry's
                    # priced activity books it, then the held fills.
                    continue
                if ((row.extras or {}).get(EXTRAS_KEY_TAKEN_OVER_AT) is not None
                        and (row.extras or {}).get('entry_filled_at') is None):
                    # A taken-over order may have executed before its id was
                    # known, and its position reduced since: the fill is
                    # booked only when the snapshot proves it, and a row held
                    # for an unproven fill stays held.
                    proven = self._take_over_fill_proven(row, did, pos_data, now_ts)
                    if proven is None:
                        continue
                    filled = proven
                # Promote the working row via the journal. The Core
                # helper owns state + filled_qty + extras merge + audit
                # event in a single transaction. The extras_patch flips
                # ``kind`` to ``position`` and stamps ``entry_filled_at``
                # so the rest of the plugin treats this row as a filled
                # position. Several code paths gate on these fields:
                #   * :meth:`_find_active_entry_rows` requires
                #     ``kind == 'position'`` — without it, subsequent
                #     ``modify_exit`` lookups would skip the row.
                #   * The snapshot fill fallback later in this same
                #     reconcile loop (:meth:`_unannounced_entry_fill`)
                #     also requires ``kind == 'position'``.
                #   * Manual ``USER`` / ``DEALER`` close detection in
                #     :meth:`_activity_to_event` requires
                #     ``entry_filled_at`` truthy AND ``kind == 'position'``.
                #     Without these, a manual close activity for a
                #     limit-fill entry would route as
                #     :class:`LegType.ENTRY` and add to the local
                #     position instead of closing it.
                # The activity-stream stamp at :meth:`_process_activity`
                # only stamps ``entry_filled_at`` for rows that are
                # ALREADY ``kind == 'position'`` — limit-fill entries
                # that surface via this snapshot path are otherwise
                # never stamped.
                self._forget_working_order_guard(did)
                DispatchJournal(self.store_ctx).apply_reconcile_outcome(
                    row.client_order_id,
                    ReconcileOutcome(
                        kind='filled',
                        reason='working_promoted_position',
                        new_state='confirmed',
                        audit_event='working_to_position',
                        filled_qty=filled,
                        extras_patch={
                            'kind': 'position',
                            'entry_filled_at': now_ts,
                        },
                        audit_payload={'filled': filled},
                        exchange_order_id=did,
                    ),
                )
                yield OrderEvent(
                    order=ExchangeOrder(
                        id=did, symbol=row.symbol, side=row.side,
                        order_type=OrderType.MARKET,
                        qty=row.qty, filled_qty=filled,
                        remaining_qty=max(0.0, row.qty - filled),
                        price=None, stop_price=None,
                        average_fill_price=fill_level,
                        status=OrderStatus.FILLED,
                        timestamp=now_ts, fee=0.0, fee_currency='',
                        reduce_only=False, client_order_id=row.client_order_id,
                    ),
                    event_type='filled',
                    fill_price=fill_level,
                    fill_qty=filled,
                    journal_fill_qty=filled,
                    timestamp=now_ts,
                    pine_id=row.pine_entry_id,
                    from_entry=row.from_entry,
                    leg_type=LegType.ENTRY,
                )

            if pos is not None:
                unannounced = self._unannounced_entry_fill(row, did, pos, now_ts)
                if unannounced is not None:
                    yield unannounced

        # Presence diff for the disappearance state machine: stamp rows
        # whose deal vanished from BOTH namespaces, clear rows that came
        # back. Runs AFTER the loop above so a natural-close teardown in
        # this same pass retires its rows before they could be stamped.
        # Both endpoints were fetched successfully when we got here (the
        # poll raises otherwise), so both namespaces are authoritative.
        self._disappearance_tracker().observe_presence(
            {
                'positions': set(positions_by_deal),
                'working': set(working_by_deal),
            },
            now_ts,
        )
        await self._observe_protection(positions_by_deal, read_started_at)
        await self._observe_working_orders(working_by_deal, read_started_at)
        self._resolve_held_edit_verdicts()
        self._resolve_netting_pending(working_by_deal, read_started_at)

    def _unannounced_entry_fill(
            self, row: 'OrderRow', deal_id: str, pos: dict, now_ts: float,
    ) -> OrderEvent | None:
        """Book an own entry fill no activity announced, from the snapshot.

        The confirm of a market entry records the fill on the row
        (``filled_qty``), but the engine learns of it only from the deal's
        ``POSITION`` activity. The venue can publish that row after the
        activity read stopped reaching back to it: the deal then sits on the
        venue outside the engine's book, the strategy trades as if flat, and
        every later close of the entry is refused as ambiguous (measured:
        capitalcom cycle 406, 2026-11-12 — deal ...8a81 opened 07:23:05, its
        ``POSITION`` row never reached a poll, the close of the next entry was
        quarantined). Once the deal has been in ``/positions`` for
        :data:`~pynecore_capitalcom.helpers._UNANNOUNCED_FILL_GRACE_S` with
        the row still unbooked, the fill is booked here: at the confirm's
        level, for the confirmed quantity. The ``entry_filled_at`` stamp
        written first makes the activity, should it still come, a suppressed
        replay.

        A market entry the venue accepted without opening it at once carries
        no confirmed fill (``filled_qty`` zero), and a row moved onto the
        live deal that back-links it keeps none either: the deal's activity
        is its only other fill source. Such a row is booked the same way once
        its deal is listed at the full requested size with a usable level,
        at that level and size, the exposure cursor written with the stamp.
        A deal of any other size is left alone: its size does not prove what
        the entry filled.

        :param row: A live row whose deal the snapshot lists.
        :param deal_id: The row's ``dealId``.
        :param pos: The deal's ``/positions`` row.
        :param now_ts: Wall-clock time of this reconcile pass.
        :return: The ENTRY fill to emit, or ``None`` while nothing is owed.
        """
        assert self.store_ctx is not None
        coid = row.client_order_id
        extras = row.extras or {}
        position = pos.get('position') or {}
        size = _wire_float(position.get('size'), finite=True) or 0.0
        deal_level = _wire_float(position.get('level'), finite=True)
        unbooked = row.filled_qty <= 0.0
        if (extras.get('kind') != ENTRY_KIND_POSITION
                or row.state != 'confirmed'
                or extras.get('entry_filled_at') is not None
                or extras.get('natural_close_at') is not None
                or extras.get('fold_rebased_filled_at') is not None
                or extras.get('partial_close_retired_at') is not None
                or str(position.get('direction') or '').upper()
                != ('BUY' if row.side == 'buy' else 'SELL')
                or size <= 0.0
                or (unbooked and (abs(size - row.qty) > 1e-9 * max(1.0, row.qty)
                                  or deal_level is None or deal_level <= 0.0))):
            self._unannounced_fills_seen.pop(coid, None)
            return None
        first_seen = self._unannounced_fills_seen.setdefault(coid, now_ts)
        if now_ts - first_seen < _UNANNOUNCED_FILL_GRACE_S:
            return None
        if unbooked:
            fill_qty = row.qty
            fill_price = deal_level or 0.0
        else:
            fill_qty = row.filled_qty
            fill_price = (_wire_float(extras.get('confirm_level'), finite=True)
                          or deal_level or 0.0)
        if fill_price <= 0.0:
            # The book drops an unpriced fill: stamping it booked would leave
            # the engine without the entry and suppress its priced activity.
            # The elapsed grace is kept, so a later priced snapshot books it.
            return None
        # The stamp, the exposure cursor and the audit event are one
        # transaction: a stamp committed without the fill reaching the engine
        # would turn the next reconcile and the late activity into suppressed
        # replays. The elapsed grace is dropped only once the booking is
        # committed.
        with self.store_ctx.transaction():
            current = self.store_ctx.get_order(coid)
            stamped = dict((current or row).extras or {})
            book_entry(stamped, now_ts)
            if unbooked:
                self.store_ctx.upsert_order(coid, filled_qty=fill_qty, extras=stamped)
            else:
                self.store_ctx.upsert_order(coid, extras=stamped)
            self.store_ctx.log_event(
                'entry_fill_booked_from_snapshot',
                client_order_id=coid,
                exchange_order_id=deal_id,
                intent_key=row.intent_key,
                payload={'filled_qty': fill_qty, 'fill_price': fill_price,
                         'unannounced_for_s': now_ts - first_seen,
                         'unbooked_confirm': unbooked},
            )
        del self._unannounced_fills_seen[coid]
        logger.info(
            "entry %s (deal %s): no activity announced its fill within %.0f s; "
            "booked from the positions snapshot (%s %s @ %s)",
            row.pine_entry_id, deal_id, now_ts - first_seen, row.side,
            fill_qty, fill_price,
        )
        return OrderEvent(
            order=ExchangeOrder(
                id=deal_id, symbol=row.symbol, side=row.side,
                order_type=OrderType.MARKET,
                qty=row.qty, filled_qty=fill_qty,
                remaining_qty=max(0.0, row.qty - fill_qty),
                price=None, stop_price=None,
                average_fill_price=fill_price,
                status=OrderStatus.FILLED,
                timestamp=now_ts, fee=0.0, fee_currency='',
                reduce_only=False, client_order_id=coid,
            ),
            event_type='filled',
            fill_price=fill_price,
            fill_qty=fill_qty,
            journal_fill_qty=fill_qty,
            timestamp=now_ts,
            pine_id=row.pine_entry_id,
            from_entry=row.from_entry,
            leg_type=LegType.ENTRY,
        )

    def _resolve_full_close_dispositions(self, positions_by_deal: dict[str, dict]) -> None:
        """Settle every parked full close whose targets the snapshot no longer lists.

        A full close parks (``disposition_unknown``) when its DELETE timed out,
        or landed while the target's ``closing`` state could not be journaled.
        Either way the target row may still read ``confirmed``, and a deal that
        vanished without its close activity (the venue does not always publish
        one, measured 2026-09-05, cycle 122) would then book no close fill.
        The startup recovery's judgement
        (:func:`~pynecore_capitalcom.helpers._settle_vanished_full_close_targets`)
        moves the row of every target the snapshot no longer lists to
        ``closing``: the per-row pass below books each vanished target's close
        once, as after a fully journaled dispatch, even while another target
        is still listed. Once every target is gone, the command goes
        ``closing`` and its park is resolved ``attached`` in the same
        transaction; until then it stays parked. A failed write leaves the
        command parked for the next poll.
        """
        assert self.store_ctx is not None
        for row in list(self.store_ctx.iter_live_orders()):
            extras = row.extras or {}
            if (extras.get('kind') != KIND_FULL_CLOSE
                    or row.state != STATE_DISPOSITION_UNKNOWN):
                continue
            targets = [str(deal) for deal in extras.get('targets') or ()]
            try:
                with self.store_ctx.transaction():
                    still_alive, swept, mirrored = _settle_vanished_full_close_targets(
                        self.store_ctx, row, positions_by_deal,
                        path='full_close_parked_targets_vanished',
                    )
                    if still_alive:
                        continue
                    mark_closing(
                        self.store_ctx, coid=row.client_order_id, kind=KIND_FULL_CLOSE,
                        targets=targets,
                    )
                    self.store_ctx.record_resolution(row.client_order_id, 'attached')
                    self.store_ctx.log_event(
                        'full_close_parked_targets_vanished',
                        client_order_id=row.client_order_id,
                        intent_key=row.intent_key,
                        payload={'applied_targets': swept,
                                 'mirrored_target_coids': mirrored},
                    )
            except sqlite3.Error as failed:
                logger.error(
                    "parked full close %s: its targets %s left the venue, but the "
                    "settlement could not be journaled (%s); retried on the next poll",
                    row.client_order_id, targets, failed,
                )

    def _resolve_modify_entry_dispositions(self, working_by_deal: dict[str, dict]) -> None:
        """Settle every parked entry amend the working-order snapshot proves.

        An amend parks (``disposition_unknown``) under its own command id when
        its PUT or confirm was ambiguous, or the venue took it but its level
        could not be mirrored onto the working order's row. The engine's
        verification cannot promote such a park: the venue lists the order
        under the working order's id. Once the target's working order holds
        the requested level (the startup recovery's judgement,
        :func:`~pynecore_capitalcom.helpers._modify_entry_snapshot_verdict`),
        the level is mirrored onto the row, the command completes and its
        park is resolved ``attached``, in one transaction. Any other verdict
        leaves the amend parked, as on restart. A failed write leaves it
        parked for the next poll.
        """
        assert self.store_ctx is not None
        for row in list(self.store_ctx.iter_live_orders()):
            extras = row.extras or {}
            if (extras.get('kind') != KIND_MODIFY_ENTRY
                    or row.state != STATE_DISPOSITION_UNKNOWN):
                continue
            path, target_deal_id, level = _modify_entry_snapshot_verdict(
                self.store_ctx, row, working_by_deal,
            )
            if path != 'modify_entry_snapshot_match' or level is None:
                continue
            try:
                with self.store_ctx.transaction():
                    _mirror_amended_level(self.store_ctx, extras.get('target_coid'), level)
                    mark_modify_completed(
                        self.store_ctx, coid=row.client_order_id,
                        extra_payload={'echoed_level': level, 'recovery_path': path},
                    )
                    self.store_ctx.log_event(
                        'confirmed',
                        client_order_id=row.client_order_id,
                        exchange_order_id=target_deal_id,
                        intent_key=row.intent_key,
                        payload={'new_level': level, 'recovery_path': path},
                    )
                    self.store_ctx.close_order(row.client_order_id)
                    self.store_ctx.record_resolution(row.client_order_id, 'attached')
            except sqlite3.Error as failed:
                logger.error(
                    "parked entry amend %s: the venue holds its level %s, but the "
                    "settlement could not be journaled (%s); retried on the next poll",
                    row.client_order_id, level, failed,
                )

    def _resolve_modify_exit_dispositions(self, positions_by_deal: dict[str, dict]) -> None:
        """Complete every parked bracket amend the positions snapshot proves.

        A bracket amend whose PUT the venue accepted but whose legs could not
        be mirrored parks its command row ``disposition_unknown``; its legs
        are parked as well and settled by the bracket-leg resolver below,
        which also releases the engine's park on the position's entry. Once
        the target position carries the requested bracket (the startup
        recovery's judgement,
        :func:`~pynecore_capitalcom.helpers._modify_exit_snapshot_verdict`),
        the command completes and leaves the live set, in one transaction;
        when no leg of the position waits for the snapshot, the same
        transaction resolves the engine's park on the entry as attached.
        Once no leg of the target waits for the snapshot any more and the
        snapshot refused a leg of the amend
        (:meth:`_modify_exit_legs_refused`), or the legs already carry the
        requested bracket (:meth:`_modify_exit_legs_hold_request`: the
        restart of an amend whose mirror committed hands no leg to the leg
        resolver), any other verdict ends the command as well: the venue does
        not hold the requested bracket (the refusal has the engine retry the
        amend under a new command, and with no leg at the leg resolver the
        same transaction resolves the engine's park on the entry as
        rejected). A position that is gone ends the command once no leg of it
        waits for the snapshot, whatever its legs hold, and resolves the
        engine's park on the entry as rejected, as the leg resolver does for
        the parked legs of a vanished position. Left live, the command would
        keep the protection guard off the position for good. A failed write
        leaves it parked for the next poll.
        """
        assert self.store_ctx is not None
        rows = list(self.store_ctx.iter_live_orders())
        waiting_parents = {
            (row.extras or {}).get('parent_coid') for row in rows
            if (row.extras or {}).get('leg_kind') in ('tp', 'sl')
            and row.state == STATE_DISPOSITION_UNKNOWN
        }
        for row in rows:
            extras = row.extras or {}
            if (extras.get('kind') != KIND_MODIFY_EXIT
                    or row.state != STATE_DISPOSITION_UNKNOWN):
                continue
            path, target_deal_id, levels = _modify_exit_snapshot_verdict(
                self.store_ctx, row, positions_by_deal,
                unjournaled_activations=self._deferred_parks.keys(),
            )
            target_coid = extras.get('target_coid')
            vanished = path == 'modify_exit_target_vanished'
            if path != 'modify_exit_snapshot_match' and (
                    target_coid in waiting_parents
                    or not (vanished
                            or self._modify_exit_legs_refused(row)
                            or self._modify_exit_legs_hold_request(row))):
                continue
            payload = {**levels, 'recovery_path': path}
            try:
                with self.store_ctx.transaction():
                    refused = path == 'modify_exit_snapshot_mismatch'
                    if refused:
                        mark_rejected(self.store_ctx, coid=row.client_order_id)
                        if isinstance(target_coid, str) and target_coid not in waiting_parents:
                            # The engine retries a refused amend under a new
                            # command; with no leg of it at the leg resolver
                            # (the legs hold the request already), nothing
                            # else releases its park on the entry.
                            self.store_ctx.record_resolution(target_coid, 'rejected')
                    else:
                        mark_modify_completed(
                            self.store_ctx, coid=row.client_order_id,
                            extra_payload=payload,
                        )
                        self.store_ctx.close_order(row.client_order_id)
                        if vanished and isinstance(target_coid, str):
                            # The position is gone and no leg of it waits for
                            # the snapshot (a restart retires the legs of a
                            # vanished position unsettled): the amend landed
                            # on nothing, as the leg resolver rules for parked
                            # legs, so the engine's park on the entry ends
                            # refused.
                            self.store_ctx.record_resolution(target_coid, 'rejected')
                        if (path == 'modify_exit_snapshot_match' and isinstance(target_coid, str)
                                and target_coid not in waiting_parents):
                            # No leg of the amend goes to the leg resolver (a
                            # local pending trail, a removed leg, legs the
                            # mirror already wrote): the venue holding the
                            # requested bracket releases the engine's park on
                            # the entry here.
                            self.store_ctx.record_resolution(target_coid, 'attached')
                    self.store_ctx.log_event(
                        'rejected' if refused else 'confirmed',
                        client_order_id=row.client_order_id,
                        exchange_order_id=target_deal_id,
                        intent_key=row.intent_key,
                        payload=payload,
                    )
            except sqlite3.Error as failed:
                logger.error(
                    "parked bracket amend %s (%s): the settlement could not be "
                    "journaled (%s); retried on the next poll",
                    row.client_order_id, path, failed,
                )

    def _modify_exit_legs_refused(self, command: 'OrderRow') -> bool:
        """Whether the snapshot refused a leg the modify-exit ``command`` writes.

        The legs are the ones its dispatch names
        (:func:`~pynecore_capitalcom.helpers._modify_exit_dispatch`); a leg
        the snapshot found not attached, or whose position is gone, is
        ``rejected``.
        """
        assert self.store_ctx is not None
        submitted = _modify_exit_dispatch(self.store_ctx, command.client_order_id) or {}
        for key in ('tp_coid', 'sl_coid'):
            coid = submitted.get(key)
            leg = self.store_ctx.get_order(coid) if isinstance(coid, str) else None
            if leg is not None and leg.state == STATE_REJECTED:
                return True
        return False

    def _modify_exit_legs_hold_request(self, command: 'OrderRow') -> bool:
        """Whether the live legs of the amend's position carry the bracket it requests.

        Only the mirror of an amend the venue accepted, or the leg resolver
        settling legs parked at the attempted target against a snapshot that
        held it, writes the requested bracket onto the legs: the venue took
        the amend, and the command's outcome is no longer open. The take-profit
        leg holds ``new_tp`` (none when the amend removes it); the stop leg
        holds ``new_sl`` as a fixed stop, ``new_trail`` as a native trailing
        distance, or, for a pending trailing stop, ``new_trail`` and
        ``new_trail_price`` while pending or activating, or the distance alone
        once the activation monitor sent it (none when the amend removes the
        stop). A command whose extras name no level at all requests nothing a
        leg could prove.

        :param command: The ``modify_exit`` command row.
        :return: ``True`` when every leg carries the requested bracket.
        """
        assert self.store_ctx is not None
        extras = command.extras or {}
        if not any(key in extras for key in ('new_tp', 'new_sl', 'new_trail', 'new_trail_price')):
            return False
        new_tp = _wire_float(extras.get('new_tp'), finite=True)
        new_sl = _wire_float(extras.get('new_sl'), finite=True)
        new_trail = _wire_float(extras.get('new_trail'), finite=True)
        new_trail_price = _wire_float(extras.get('new_trail_price'), finite=True)
        target_coid = extras.get('target_coid')
        legs: dict[str, list['OrderRow']] = {'tp': [], 'sl': []}
        for row in self.store_ctx.iter_live_orders():
            leg_kind = (row.extras or {}).get('leg_kind')
            if leg_kind in legs and (row.extras or {}).get('parent_coid') == target_coid:
                legs[leg_kind].append(row)
        if len(legs['tp']) > 1 or len(legs['sl']) > 1:
            return False

        def same(held: float | None, wanted: float | None) -> bool:
            return held is not None and wanted is not None and abs(held - wanted) < 1e-9

        tp_leg = legs['tp'][0] if legs['tp'] else None
        if new_tp is None:
            if tp_leg is not None:
                return False
        elif tp_leg is None or not same(tp_leg.tp_level, new_tp):
            return False
        sl_leg = legs['sl'][0] if legs['sl'] else None
        if new_sl is None and new_trail is None:
            return sl_leg is None
        if sl_leg is None:
            return False
        sl_extras = sl_leg.extras or {}
        if new_trail is None:
            return (same(sl_leg.sl_level, new_sl) and not sl_leg.trailing_stop
                    and sl_extras.get('trail_state') is None)
        if not same(sl_leg.trailing_distance, new_trail):
            return False
        if new_trail_price is None:
            return bool(sl_leg.trailing_stop)
        trail_state = sl_extras.get('trail_state')
        if trail_state in ('pending', 'activating'):
            return same(_wire_float(sl_extras.get('trail_activation_price'), finite=True),
                        new_trail_price)
        return trail_state is None and bool(sl_leg.trailing_stop)

    def _complete_full_close_commands(self, positions_by_deal: dict[str, dict]) -> None:
        """End every full-close command whose targets are let go of everywhere.

        The journal leaves a full close ``closing`` once its DELETEs landed;
        the activity stream books each target's close and ends the target's
        own row. The command is done once none of its targets is held on the
        venue or live in the journal any more.
        """
        assert self.store_ctx is not None
        rows = list(self.store_ctx.iter_live_orders())
        live_deals = {
            row.exchange_order_id for row in rows
            if row.exchange_order_id and (row.extras or {}).get('kind') != KIND_FULL_CLOSE
        }
        for row in rows:
            extras = row.extras or {}
            if extras.get('kind') != KIND_FULL_CLOSE or row.state != STATE_CLOSING:
                continue
            targets = [deal for deal in map(_wire_id, extras.get('targets') or [])
                       if deal is not None]
            if any(deal in positions_by_deal or deal in live_deals for deal in targets):
                continue
            # Left open, the command was carried into every later run instance
            # of the run and walked on every live-order scan (measured live:
            # 1433 such rows on the Capital.com lane, the oldest two months old).
            # One transaction: a ``confirmed`` command left live by a failed
            # close would never be picked up again (only ``closing`` is).
            with self.store_ctx.transaction():
                mark_close_completed(
                    self.store_ctx, coid=row.client_order_id, kind=KIND_FULL_CLOSE,
                    extra_payload={'completed_path': 'targets_released'},
                )
                self.store_ctx.close_order(row.client_order_id)
                self.store_ctx.log_event(
                    'full_close_completed', client_order_id=row.client_order_id,
                    intent_key=row.intent_key, payload={'targets': targets},
                )

    async def _vanished_closing_row_fill(
            self, row: 'OrderRow', now_ts: float,
    ) -> OrderEvent | None:
        """Build the close fill for a ``closing`` position row whose deal vanished.

        The fill is priced from ``GET /confirms/{close_deal_reference}``
        (the reference the DELETE returned) when the venue still serves
        it with an ``ACCEPTED`` verdict and a finite, positive level,
        otherwise from the live mid quote — the venue exposes no
        other post-hoc record of the close price, and the same proxy
        already prices a manual partial close whose activity carries no
        level. Returns ``None`` when neither source yields a price: the
        row is left to the disappearance tracker rather than booked at
        a price the engine would drop.

        The fill of a core leg close or a ``held_execution_close`` carries the
        ``coid`` of the close whose DELETE the venue accepted
        (:data:`~pynecore_capitalcom.helpers.EXTRAS_KEY_CLOSE_LEG_DISPATCHED`),
        as the activity path's does; any other close reports the row's own. A
        held-execution close's fill also carries its Pine id and the deal's
        venue size the close was sized against
        (:func:`~pynecore_capitalcom.helpers._held_close_label`).
        """
        assert self.store_ctx is not None
        extras = row.extras or {}
        deal_id = row.exchange_order_id or ''
        close_ref = _wire_id(extras.get('close_deal_reference'))
        price = 0.0
        price_source = ''
        if close_ref is not None:
            try:
                confirm = await self.call_api(
                    f'confirms/{close_ref}', method='get',
                )
            except (httpx.TimeoutException, httpx.RequestError,
                    ConnectionError, BrokerError, CapitalComError):
                # Unreadable (expired, throttled, unparseable): no price
                # evidence, the mid below prices the close.
                confirm = {}
            # Only an accepted close prices the fill; any other answer leaves
            # it to the mid below.
            level = (_wire_float(confirm.get('level'), finite=True)
                     if _confirm_verdict(confirm) == 'ACCEPTED' else None)
            if level is not None and level > 0.0:
                price = level
                price_source = 'close_confirm'
        if price <= 0.0:
            try:
                mid = await self._get_current_mid_price(row.symbol)
            except (httpx.TimeoutException, httpx.RequestError,
                    ConnectionError, ExchangeConnectionError,
                    CapitalComError, BrokerError):
                mid = None
            if mid is not None and mid > 0.0:
                price = mid
                price_source = 'mid_proxy'
        if price <= 0.0:
            self.store_ctx.log_event(
                'closing_row_vanished_unpriced',
                client_order_id=row.client_order_id,
                exchange_order_id=deal_id or None,
                payload={'close_deal_reference': close_ref},
            )
            return None
        # A core leg close or a ``held_execution_close`` reports the coid the
        # core gave it, stamped with the ``closing`` state of the accepted
        # DELETE. A held-execution close also carries its Pine id and closes
        # the deal's venue size it was sized against: the row's journal
        # quantity need not hold it. A row seeded for a held entry's deal
        # books none; its close is the venue size it was seeded with.
        fresh = self.store_ctx.get_order(row.client_order_id) or row
        fresh_extras = fresh.extras or {}
        client_order_id = str(
            fresh_extras.get(EXTRAS_KEY_CLOSE_LEG_DISPATCHED) or row.client_order_id
        )
        pine_id = row.pine_entry_id
        fill_qty = row.filled_qty
        if fresh_extras.get(EXTRAS_KEY_HELD_CLOSE_SEEDED) is not None:
            fill_qty = row.qty
        held_close = _held_close_label(fresh_extras, client_order_id)
        if held_close is not None:
            pine_id = held_close[0]
            fill_qty = held_close[1] if held_close[1] is not None else fill_qty
        self.store_ctx.log_event(
            'closing_row_vanished_close_yielded',
            client_order_id=row.client_order_id,
            exchange_order_id=deal_id or None,
            payload={'close_deal_reference': close_ref,
                     'price_source': price_source,
                     'fill_price': price, 'fill_qty': fill_qty},
        )
        close_side = 'sell' if row.side == 'buy' else 'buy'
        return OrderEvent(
            order=ExchangeOrder(
                id=deal_id, symbol=row.symbol, side=close_side,
                order_type=OrderType.MARKET,
                qty=fill_qty, filled_qty=fill_qty, remaining_qty=0.0,
                price=None, stop_price=None,
                average_fill_price=price,
                status=OrderStatus.FILLED,
                timestamp=now_ts, fee=0.0, fee_currency='',
                reduce_only=True, client_order_id=client_order_id,
            ),
            event_type='filled',
            fill_price=price,
            fill_qty=fill_qty,
            journal_fill_qty=fill_qty,
            timestamp=now_ts,
            pine_id=pine_id,
            from_entry=row.from_entry,
            leg_type=LegType.CLOSE,
            fill_id=close_ref or f'{deal_id}:close',
        )

    async def _resolve_parked_submission_dispositions(
            self, positions_by_deal: dict[str, dict],
    ) -> AsyncIterator[OrderEvent]:
        """Retry the confirms lookup for parked NEW entry submissions.

        ``confirm_submission`` parks a dispatch as
        ``disposition_unknown`` when ``GET confirms/{dealReference}``
        fails (transport error, or the venue's transient
        ``error.not-found.dealReference`` glitch on a reference its own
        POST just allocated). Such a row carries only the
        ``deal_reference`` alias — no ``dealId`` — so it is invisible to
        every other recovery path: ``get_open_orders`` maps venue rows
        back to COIDs through the ``deal_id`` alias, and the snapshot
        loop skips rows without ``exchange_order_id``. Without this
        resolver the park never clears; if the POST actually landed, the
        live venue order survives the run untracked (measured on the
        Capital.com lane, 2026-08-21: a limit entry POSTed during a
        confirms glitch stayed working on the venue after the cycle-end
        flat sweep, because the engine-side cancel had no order id to
        target).

        Each poll retries the confirms GET for every live entry row that has
        a ``deal_reference`` but no ``exchange_order_id`` and waits for a
        venue answer (:func:`~pynecore.core.broker.parked_dispatch.awaits_venue_answer`):
        a ``disposition_unknown`` row, or a row an earlier process left in
        any pending state:

        * confirm ``REJECTED`` → the POST executed nothing; mark the row
          rejected and write a ``'rejected'`` resolution so the engine
          re-dispatches the Pine intent.
        * confirm accepted with a ``dealId`` → the dispatch is live.
          Persist the id (``deal_id`` alias + ``exchange_order_id``) so
          the ordinary machinery takes over: a working order now maps in
          ``get_open_orders`` (the engine promotes the park and can
          cancel/amend it), and a market fill is emitted right here from
          the poll's own ``/positions`` snapshot — the fill activity is
          long past Capital.com's 60s history window by recovery time,
          so no other path would ever deliver it. A market confirm whose
          deal is not in the snapshot stays parked: fill-then-close
          within the glitch window is indistinguishable from a
          confirms/positions race, and a later poll (or the cycle-end
          verdict) resolves it honestly.
        * a failed confirm read (transport error, still not found,
          throttled, refused, unparseable) or a confirm without an
          ``ACCEPTED`` / ``REJECTED`` verdict → stay parked; the next
          poll retries. The glitch windows measured on this venue span
          minutes, the confirms ledger indexes the reference eventually.
        """
        if self.store_ctx is None:
            return
        now_ts = epoch_time()
        for row in list(self.store_ctx.iter_live_orders()):
            extras = row.extras or {}
            if (row.exchange_order_id
                    or not awaits_venue_answer(self.store_ctx, row)
                    or extras.get('kind') not in (ENTRY_KIND_POSITION,
                                                  ENTRY_KIND_WORKING)):
                continue
            deal_ref = _wire_id(extras.get('deal_reference'))
            if deal_ref is None:
                continue
            try:
                confirm = await self.call_api(
                    f'confirms/{deal_ref}', method='get',
                )
            except (httpx.TimeoutException, httpx.RequestError,
                    ConnectionError, BrokerError, CapitalComError):
                # Unreachable, expired, throttled, refused or unparseable:
                # stay parked, the next poll asks again.
                continue

            coid = row.client_order_id
            deal_status = _confirm_verdict(confirm)
            if deal_status is None:
                # No verdict: the deals the confirm names are not proven the
                # dispatch's. Stay parked, the next poll asks again.
                continue
            if deal_status == 'REJECTED':
                # One transaction: a row flipped ``rejected`` without its
                # close or park resolution is never retried (only parked rows
                # are) and the engine's park would never clear.
                with self.store_ctx.transaction():
                    mark_rejected(self.store_ctx, coid=coid)
                    self.store_ctx.record_resolution(coid, 'rejected')
                    self.store_ctx.log_event(
                        'parked_submission_rejected_on_retry',
                        client_order_id=coid,
                        intent_key=row.intent_key,
                        payload={
                            'deal_reference': deal_ref,
                            'reason': _extract_reject_reason(confirm),
                        },
                    )
                continue

            deal_id: str | None = None
            affected = confirm.get('affectedDeals')
            if isinstance(affected, list) and affected and isinstance(affected[0], dict):
                deal_id = _wire_id(affected[0].get('dealId'))
            if deal_id is None:
                deal_id = _wire_id(confirm.get('dealId'))
            if deal_id is None:
                continue

            async for event in self._take_over_parked_submission(
                    row, deal_id, positions_by_deal, now_ts, deal_ref=deal_ref):
                yield event

    async def _resolve_inherited_submissions(
            self, positions_by_deal: dict[str, dict],
    ) -> AsyncIterator[OrderEvent]:
        """Resolve the entry submissions an earlier process left pending.

        Capital.com carries no client order id, so the venue cannot refuse a
        second POST of the same intent: the engine holds an intent's entry
        while a dispatch inherited from an earlier process is unresolved
        (:func:`~pynecore.core.broker.parked_dispatch.inherited_dispatch_in_flight`).
        The startup pass resolved every such row it could; this pass feeds
        the rest to the core
        :class:`~pynecore.core.broker.parked_dispatch.ParkedDispatchResolver`,
        with the activity history as evidence
        (:meth:`~pynecore_capitalcom.recovery._RecoveryMixin._inherited_submission_verdict`):

        * landed: the row is handed to the same take-over as a parked
          submission whose confirm came back
          (:meth:`_take_over_parked_submission`), so a MARKET entry's fill
          reaches the engine and a working order is promoted;
        * absent: the resolver rejects the row once it is older than
          ``fill_report_grace_s`` and the answer held on three lookups, and
          the engine dispatches the intent again under a fresh client order
          id;
        * inconclusive: the row stays, and so does the hold.

        A trace another pending submission matches as well is settled with
        that submission: each deal goes to its own compatible submission in a
        fixed order (the venue shows nothing else that tells them apart), and
        more deals than the submissions explain are reported as someone
        else's trading on the epic, an external intervention
        (:meth:`~pynecore_capitalcom.recovery._RecoveryMixin._inherited_submission_verdict`).
        A deal that is already owned by another row when its take-over comes
        is skipped, so one deal is never taken over by two rows.

        :param positions_by_deal: The poll's ``/positions`` snapshot by deal id.
        """
        store_ctx = self.store_ctx
        if store_ctx is None or not store_ctx.inherited_dispatch_ids():
            return
        landed: dict[str, str] = {}

        async def lookup(pending: 'OrderRow') -> ParkedVerdict:
            verdict = await self._inherited_submission_verdict(pending)
            if verdict.outcome is ParkedOutcome.LANDED and verdict.order_id:
                landed[pending.client_order_id] = verdict.order_id
            return verdict

        await self._inherited_resolver.resolve(store_ctx, lookup)
        now_ts = epoch_time()
        for coid, deal_id in landed.items():
            row = store_ctx.get_order(coid)
            if (row is None or row.closed_ts_ms is not None or row.exchange_order_id
                    or not awaits_venue_answer(store_ctx, row)):
                continue
            owner = store_ctx.find_by_ref('deal_id', deal_id)
            if owner is not None and owner.client_order_id != coid:
                store_ctx.log_event(
                    'inherited_submission_deal_claimed',
                    client_order_id=coid,
                    exchange_order_id=deal_id,
                    intent_key=row.intent_key,
                    payload={'owner': owner.client_order_id},
                )
                continue
            deal_ref = _wire_id((row.extras or {}).get('deal_reference'))
            async for event in self._take_over_parked_submission(
                    row, deal_id, positions_by_deal, now_ts, deal_ref=deal_ref):
                yield event

    async def _take_over_parked_submission(
            self, row: 'OrderRow', deal_id: str, positions_by_deal: dict[str, dict],
            now_ts: float, *, deal_ref: str | None,
    ) -> AsyncIterator[OrderEvent]:
        """Hand an entry submission the venue took over to the ordinary machinery.

        The venue has the deal ``deal_id`` for the pending entry ``row``:

        * a MARKET entry whose deal is in the ``/positions`` snapshot is
          confirmed filled, gets an ``'attached'`` resolution, and its fill
          is emitted here, because no other path would deliver it; a deal
          not in the snapshot is handed to the engine's held-execution
          recovery once the history shows it closed
          (:meth:`~pynecore_capitalcom.order_history._OrderHistoryMixin._hand_over_if_closed`),
          and leaves the row pending until then (a snapshot may lag the
          deal's opening);
        * a working order cancelled by Pine while pending is DELETEd first;
        * any other working order is confirmed with its deal id, which
          ``get_open_orders`` maps back, so the engine promotes its park;
          it is stamped :data:`~pynecore_capitalcom.helpers.EXTRAS_KEY_TAKEN_OVER_AT`,
          and one that already executed into a position the snapshot
          back-links is booked onto that position here
          (:meth:`_book_backlinked_execution`), or by the snapshot loop of
          the poll whose snapshot first shows the position.

        Either fill is booked only when the snapshot proves it
        (:meth:`_take_over_fill_proven`); otherwise the row stays unbooked
        and the entry held.

        :param row: The pending entry row.
        :param deal_id: The venue's deal id for it.
        :param positions_by_deal: The poll's ``/positions`` snapshot by deal id.
        :param now_ts: The poll's wall-clock time.
        :param deal_ref: The submission's ``dealReference``, when it has one.
        """
        assert self.store_ctx is not None
        coid = row.client_order_id
        extras = row.extras or {}
        if extras.get('kind') == ENTRY_KIND_POSITION:
            if extras.get(EXTRAS_KEY_EXECUTION_HELD) is not None:
                # Handed to the engine's held-execution recovery already; a
                # refused request is asked again by the own-trouble pass
                # (``order_history.py``, ``_settle_execution_holds``).
                return
            pos_data = (positions_by_deal.get(deal_id) or {}) \
                .get('position') or {}
            if not pos_data:
                # The deal may be closed since: the history decides, and a
                # closed one goes to the engine's held-execution recovery.
                await self._hand_over_if_closed(row, deal_id, positions_by_deal)
                return
            fill_level = _wire_float(pos_data.get('level'), finite=True)
            if fill_level is None or fill_level <= 0.0:
                # An unpriced fill would be dropped by the book while the
                # row read as booked: the row stays pending for the next
                # snapshot.
                return
            filled = self._take_over_fill_proven(row, deal_id, pos_data, now_ts)
            if filled is None:
                return
            # One transaction: a process that dies part-way must find the
            # row still pending (and take it over again), never confirmed
            # with its fill stamped as accounted but unbooked.
            with self.store_ctx.transaction():
                # mark_confirmed_with_fill owns the deal_id alias +
                # exchange_order_id + state + fill; apply_reconcile_outcome
                # would only audit the id, not persist it. entry_filled_at
                # makes manual-close detection treat the row as a live
                # filled position.
                mark_confirmed_with_fill(
                    self.store_ctx,
                    coid=coid,
                    exchange_id=deal_id,
                    is_filled=True,
                    filled_qty=filled,
                    fill_price=fill_level,
                )
                refreshed = self.store_ctx.get_order(coid)
                merged = dict((refreshed.extras or {})
                              if refreshed is not None else extras)
                merged['entry_filled_at'] = now_ts
                self.store_ctx.upsert_order(coid, extras=merged)
                self.store_ctx.record_resolution(coid, 'attached')
                self.store_ctx.log_event(
                    'parked_submission_confirmed_on_retry',
                    client_order_id=coid,
                    exchange_order_id=deal_id,
                    intent_key=row.intent_key,
                    payload={'deal_reference': deal_ref, 'filled': filled},
                )
                if extras.get(EXTRAS_KEY_CANCEL_REQUESTED) is not None:
                    # The cancel reached the row while it was parked; the
                    # market entry had already executed, so — as after
                    # any fill — the cancel is a no-op and the fill below
                    # is the honest outcome.
                    self.store_ctx.log_event(
                        'cancel_noop',
                        client_order_id=coid,
                        exchange_order_id=deal_id,
                        intent_key=row.intent_key,
                        payload={'reason': 'already_filled',
                                 'pine_id': row.pine_entry_id,
                                 'from_entry': row.from_entry},
                    )
            yield OrderEvent(
                order=ExchangeOrder(
                    id=deal_id, symbol=row.symbol, side=row.side,
                    order_type=OrderType.MARKET,
                    qty=row.qty, filled_qty=filled,
                    remaining_qty=max(0.0, row.qty - filled),
                    price=None, stop_price=None,
                    average_fill_price=fill_level,
                    status=OrderStatus.FILLED,
                    timestamp=now_ts, fee=0.0, fee_currency='',
                    reduce_only=False, client_order_id=coid,
                ),
                event_type='filled',
                fill_price=fill_level,
                fill_qty=filled,
                journal_fill_qty=filled,
                timestamp=now_ts,
                pine_id=row.pine_entry_id,
                from_entry=row.from_entry,
                leg_type=LegType.ENTRY,
            )
            return

        if extras.get(EXTRAS_KEY_CANCEL_REQUESTED) is not None:
            # Pine cancelled this entry while it was parked (see
            # ``_CapitalComCancelHooks.submit_cancel``): the id is
            # the first thing the DELETE could target, so it goes
            # out now, before the row is promoted to a live working
            # order the engine would otherwise adopt.
            try:
                with self._own_cancel(coid) as cancel_sent_at:
                    await self.call_api(
                        f'workingorders/{deal_id}', method='delete',
                    )
            except (httpx.TimeoutException, httpx.RequestError,
                    ConnectionError, ExchangeConnectionError):
                # Stay parked: the next poll repeats the (idempotent)
                # confirm lookup and this DELETE.
                return
            except OrderNotFoundError:
                # Already gone — filled or cancelled venue-side. Fall
                # through to persist the id: a fill whose position the
                # snapshot back-links is booked below, a vanished order
                # retires through the snapshot loop's missing-pending path.
                self.store_ctx.log_event(
                    'cancel_already_gone',
                    client_order_id=coid,
                    exchange_order_id=deal_id,
                    intent_key=row.intent_key,
                )
            else:
                try:
                    with self.store_ctx.transaction():
                        mark_confirmed_with_fill(
                            self.store_ctx,
                            coid=coid,
                            exchange_id=deal_id,
                            is_filled=False,
                            filled_qty=0.0,
                            fill_price=None,
                        )
                        self._stamp_own_cancel_accepted(coid, cancel_sent_at)
                        self.store_ctx.close_order(coid)
                        # Pine no longer emits the cancelled entry, so the
                        # ``'rejected'`` resolution only clears the engine's
                        # park (a still-armed active intent would already
                        # have been dropped by the cancel itself).
                        self.store_ctx.record_resolution(coid, 'rejected')
                        self.store_ctx.log_event(
                            'cancelled',
                            client_order_id=coid,
                            exchange_order_id=deal_id,
                            intent_key=row.intent_key,
                            payload={'cleared_via': 'parked_confirm',
                                     'deal_reference': deal_ref},
                        )
                except sqlite3.Error as failed:
                    # The DELETE landed but nothing of it is journaled: the
                    # row stays parked, and the next poll repeats the confirm
                    # lookup and the DELETE, whose not-found persists the id
                    # for the ordinary settlement below.
                    logger.error(
                        "deferred cancel of parked entry %s landed on %s, but it "
                        "could not be journaled (%s); retried on the next poll",
                        coid, deal_id, failed,
                    )
                return

        # Working order (limit/stop): learning the deal id is
        # enough. ``get_open_orders`` resolves it back to the COID
        # on the engine's next ``_verify_pending_dispatches`` pass,
        # which promotes the parked envelope into ``_order_mapping``
        # — no plugin-side resolution write, so the engine also
        # learns the order id it needs for later cancel/amend.
        # The order may have executed before its id was known: its position
        # then lives under a fresh deal id that back-links the order in
        # ``workingOrderId``. Neither the engine's open-order verification
        # nor the activity stream would book that fill (the execution's
        # activity was read while no row owned the order). The take-over
        # stamp makes the snapshot loop follow the back-link on every later
        # poll that misses the order, so a position that surfaces late is
        # still booked. It is written with the id: a row confirmed without
        # it would never look for its position.
        with self.store_ctx.transaction():
            mark_confirmed_with_fill(
                self.store_ctx,
                coid=coid,
                exchange_id=deal_id,
                is_filled=False,
                filled_qty=0.0,
                fill_price=None,
            )
            confirmed = self.store_ctx.get_order(coid)
            if confirmed is None:
                return
            self.store_ctx.upsert_order(
                coid, extras={**(confirmed.extras or {}), EXTRAS_KEY_TAKEN_OVER_AT: now_ts})
            self.store_ctx.log_event(
                'parked_submission_confirmed_on_retry',
                client_order_id=coid,
                exchange_order_id=deal_id,
                intent_key=row.intent_key,
                payload={'deal_reference': deal_ref},
            )
        confirmed = self.store_ctx.get_order(coid)
        promoted = (self._find_promoted_deal_id(confirmed, [], positions_by_deal)
                    if confirmed is not None else None)
        if confirmed is None or promoted is None:
            return
        event = self._book_backlinked_execution(confirmed, promoted, positions_by_deal, now_ts)
        if event is not None:
            yield event

    def _sole_backlinked_deal(
            self, row: 'OrderRow', positions_by_deal: dict[str, dict],
    ) -> str | None:
        """The one live position that back-links ``row``'s working order, if exactly one does.

        The candidates are the snapshot's positions whose ``workingOrderId``
        names the order and that
        :meth:`~pynecore_capitalcom.activity._ActivityMixin._find_promoted_deal_id`
        accepts: no other row owns them, and the order can have opened them
        (:meth:`~pynecore_capitalcom.foreign._ForeignExposureMixin._promotion_conflict`).
        Two candidates prove nothing about which one is the order's.

        :param row: The working entry row, still on its order id.
        :param positions_by_deal: The poll's ``/positions`` snapshot by deal id.
        :return: The deal id, or ``None``.
        """
        old_id = row.exchange_order_id
        promoted = self._find_promoted_deal_id(row, [], positions_by_deal)
        if not old_id or promoted is None:
            return None
        others = {deal_id: raw for deal_id, raw in positions_by_deal.items()
                  if deal_id != promoted}
        if self._find_promoted_deal_id(row, [], others) is not None:
            return None
        return promoted

    def _book_backlinked_execution(
            self, row: 'OrderRow', promoted: str, positions_by_deal: dict[str, dict],
            now_ts: float,
    ) -> OrderEvent | None:
        """Book the execution of a working order no activity booked, once.

        The working order ``row`` (taken over, stamped
        :data:`EXTRAS_KEY_TAKEN_OVER_AT`, or own, with no execution read)
        executed into the position ``promoted``, which back-links it. When
        the snapshot proves the fill (:meth:`_take_over_fill_proven`), the
        row moves onto the position and its fill is journalled and returned:
        ``entry_filled_at`` makes a late activity of the same execution a
        suppressed replay, and the ``'attached'`` resolution settles the
        engine's park, which the order's absence from the open orders would
        never promote. Otherwise nothing is booked and the park stays.

        :param row: The confirmed working entry row, still on its order id.
        :param promoted: The position's deal id.
        :param positions_by_deal: The poll's ``/positions`` snapshot by deal id.
        :param now_ts: The poll's wall-clock time.
        :return: The ENTRY fill event, or ``None`` when the fill is unproven.
        """
        assert self.store_ctx is not None
        coid = row.client_order_id
        working_id = row.exchange_order_id
        pos_data = (positions_by_deal.get(promoted) or {}).get('position') or {}
        fill_level = _wire_float(pos_data.get('level'), finite=True)
        if fill_level is None or fill_level <= 0.0:
            # An unpriced fill would be dropped by the book while the row
            # read as booked: the snapshot loop books it once a snapshot
            # prices the deal.
            return None
        filled = self._take_over_fill_proven(row, promoted, pos_data, now_ts)
        if filled is None:
            return None
        # One transaction: the promotion stamps the fill as accounted, so a
        # promotion that outlives a failed fill write would never be booked —
        # the snapshot loop no longer sees a working row and the activity
        # replay guard suppresses the entry.
        with self.store_ctx.transaction():
            self._promote_working_row_to_position(row, promoted, stamp_entry_filled=True)
            DispatchJournal(self.store_ctx).apply_reconcile_outcome(
                coid,
                ReconcileOutcome(
                    kind='filled',
                    reason='working_promoted_position',
                    new_state='confirmed',
                    audit_event='working_to_position',
                    filled_qty=filled,
                    audit_payload={'filled': filled, 'working_order_id': working_id},
                    exchange_order_id=promoted,
                ),
            )
            self.store_ctx.record_resolution(coid, 'attached')
        return OrderEvent(
            order=ExchangeOrder(
                id=promoted, symbol=row.symbol, side=row.side,
                order_type=OrderType.MARKET,
                qty=row.qty, filled_qty=filled,
                remaining_qty=0.0,
                price=None, stop_price=None,
                average_fill_price=fill_level,
                status=OrderStatus.FILLED,
                timestamp=now_ts, fee=0.0, fee_currency='',
                reduce_only=False, client_order_id=coid,
            ),
            event_type='filled',
            fill_price=fill_level,
            fill_qty=filled,
            journal_fill_qty=filled,
            timestamp=now_ts,
            pine_id=row.pine_entry_id,
            from_entry=row.from_entry,
            leg_type=LegType.ENTRY,
        )

    def _take_over_fill_proven(
            self, row: 'OrderRow', deal_id: str, pos_data: dict, now_ts: float,
    ) -> float | None:
        """The fill a taken-over or unbooked entry's snapshot position proves, or ``None``.

        A taken-over entry is booked from the ``/positions`` snapshot alone:
        its execution's activity was read while no row owned the deal. So is
        an own working order whose execution's activity the poll has not read
        while the position it opened is live (:meth:`_book_backlinked_execution`). The
        snapshot proves the fill only when the position holds exactly the
        submitted quantity. A smaller position was reduced before the
        snapshot, and nothing on the venue tells which of the close
        activities that may still reach the row the snapshot already shows:
        booking it would deduct such a close twice or drop a later one. A
        larger or sizeless position is not evidence of this submission's
        fill either.

        An unproven fill is not booked here: the row stays as it is, so the
        engine keeps the entry held (a pending row by the inherited-dispatch
        hold, a taken-over working row by its park), and the row is stamped
        :data:`~pynecore_capitalcom.helpers.EXTRAS_KEY_TAKE_OVER_UNPROVEN`
        with one warning. A later snapshot at the submitted size does not
        prove the fill either (the position may have been reduced and topped
        up again in between): the bot proves it from the deal's opening
        activity in the venue's history instead, and books it with the deal's
        later closes in order
        (:meth:`~pynecore_capitalcom.order_history._OrderHistoryMixin._resolve_unproven_take_overs`).

        :param row: The taken-over entry row.
        :param deal_id: The position's deal id.
        :param pos_data: The position's ``position`` object from the snapshot.
        :param now_ts: The poll's wall-clock time.
        :return: The proven fill quantity, or ``None``.
        """
        assert self.store_ctx is not None
        coid = row.client_order_id
        current = self.store_ctx.get_order(coid)
        extras = dict((current or row).extras or {})
        if extras.get(EXTRAS_KEY_TAKE_OVER_UNPROVEN) is not None:
            return None
        size = _wire_float(pos_data.get('size'), finite=True)
        if size is not None and abs(size - row.qty) <= 1e-9 * max(1.0, abs(row.qty)):
            return size
        extras[EXTRAS_KEY_TAKE_OVER_UNPROVEN] = {'deal_id': deal_id, 'size': size, 'at': now_ts}
        with self.store_ctx.transaction():
            self.store_ctx.upsert_order(coid, extras=extras)
            self.store_ctx.log_event(
                'take_over_fill_unproven',
                client_order_id=coid,
                exchange_order_id=deal_id,
                intent_key=row.intent_key,
                payload={'submitted': row.qty, 'position_size': size},
            )
        broker_warning(
            "entry %s (intent %s) executed into deal %s, but the venue shows the "
            "position at size %s instead of the submitted %s: what was filled and "
            "what was closed since cannot be proven from the snapshot, so the entry "
            "stays held while the bot proves the fill from the venue's history and "
            "books it with the deal's later closes",
            coid, row.intent_key, deal_id, size, row.qty,
        )
        return None

    async def _resolve_partial_close_dispositions(
            self, positions_by_deal: dict[str, dict],
    ) -> None:
        """Resolve parked partial closes from the exact target snapshot.

        A target at the exact expected residual settles the close as filled.
        Otherwise the own-close record the POST left on the target decides:
        an activity matched to it is the POST's own reduction (filled, booked
        by the activity stream); no matching activity within
        :attr:`fill_report_grace_s` means the POST netted nothing (rejected),
        whether the target still holds its starting size, left the venue, or
        was reduced by someone else meanwhile (that reduction is booked from
        its own activity). Only the close's own reverse leg, still listed
        while its corrective DELETE settles, keeps it parked past the grace.
        When no confirm named the deals the POST touched and the grace passes
        without an activity of its own, the one deal of its whole size it may
        have opened beside a target already gone is its reverse leg
        (:meth:`_unconfirmed_reverse_leg`): deleted like one the dispatch
        found, the close parked until it is gone. Other opposite deals the
        close cannot be shown to own do not keep it parked: it settles all the
        same, with an ERROR and a
        ``partial_close_settled_beside_unattributed_opposite`` audit event
        naming them, and they stay on the venue untouched as deals this run
        did not open. A close settled as filled lowers the target's exposure
        cursor by its reduction, as the dispatch would have.
        """
        assert self.store_ctx is not None
        now = epoch_time()
        for row in list(self.store_ctx.iter_live_orders()):
            extras = row.extras or {}
            if (extras.get('kind') != KIND_PARTIAL_CLOSE
                    or row.state != 'disposition_unknown'):
                continue
            target_deal_id = _wire_id(extras.get('target_deal_id'))
            target_direction = str(extras.get('target_direction') or '').upper()
            pre_units = _wire_int(extras.get('pre_target_units'))
            close_units = _wire_int(extras.get('intent_units'))
            if (target_deal_id is None
                    or target_direction not in {'BUY', 'SELL'}
                    or pre_units is None or close_units is None):
                continue
            try:
                rules = await self._get_instrument_rules(row.symbol)
            except BrokerError:
                continue
            if rules.lot_step <= 0:
                continue

            target_raw = positions_by_deal.get(target_deal_id)
            target = (target_raw or {}).get('position') or {}
            current_direction = (target.get('direction') or '').upper()
            current_units = (
                round(float(target.get('size', 0.0)) / rules.lot_step)
                if target_raw is not None else None
            )
            opposite_direction = 'SELL' if target_direction == 'BUY' else 'BUY'
            opposite_ids = sorted(
                str(_wire_id((raw.get('position') or {}).get('dealId')))
                for raw in positions_by_deal.values()
                if (raw.get('market') or {}).get('epic') == row.symbol
                and ((raw.get('position') or {}).get('direction') or '').upper()
                == opposite_direction
            )
            opposite_exists = bool(opposite_ids)
            corrected_reverse = _wire_id(
                extras.get('corrected_reverse_deal_id')
            )
            expected_units = pre_units - close_units
            # Every settlement below is one transaction: the resolver picks up
            # only ``disposition_unknown`` commands, so a command flipped
            # terminal without its cursor retirement, close or park
            # resolution would never be settled again.
            if (current_direction == target_direction
                    and current_units == expected_units
                    and not opposite_exists):
                with self.store_ctx.transaction():
                    mark_close_completed(
                        self.store_ctx,
                        coid=row.client_order_id,
                        kind=KIND_PARTIAL_CLOSE,
                        extra_payload={'recovery_path': 'partial_close_target_reconciled'},
                    )
                    _retire_parked_partial_close_exposure(
                        self.store_ctx, row, close_units, rules.lot_step,
                        path='partial_close_target_reconciled',
                    )
                    self.store_ctx.close_order(row.client_order_id)
                    self.store_ctx.record_resolution(row.client_order_id, 'attached')
                    self.store_ctx.log_event(
                        'partial_close_target_reconciled',
                        client_order_id=row.client_order_id,
                        exchange_order_id=target_deal_id,
                        intent_key=row.intent_key,
                        payload={
                            'target_units': current_units,
                            'expected_units': expected_units,
                        },
                    )
                continue
            record = self._parked_partial_close_record(row)
            if record is not None and record.get('matched'):
                with self.store_ctx.transaction():
                    mark_close_completed(
                        self.store_ctx,
                        coid=row.client_order_id,
                        kind=KIND_PARTIAL_CLOSE,
                        extra_payload={'recovery_path': 'partial_close_own_activity_matched'},
                    )
                    _retire_parked_partial_close_exposure(
                        self.store_ctx, row, close_units, rules.lot_step,
                        path='partial_close_own_activity_matched',
                    )
                    self.store_ctx.close_order(row.client_order_id)
                    self.store_ctx.record_resolution(row.client_order_id, 'attached')
                    self.store_ctx.log_event(
                        'partial_close_own_activity_matched',
                        client_order_id=row.client_order_id,
                        exchange_order_id=target_deal_id,
                        intent_key=row.intent_key,
                        payload={'matched': list(record.get('matched') or ()),
                                 'target_units': current_units},
                    )
                continue
            sent_at = _wire_float(extras.get('own_close_sent_at'), finite=True)
            settled_at = _wire_float(
                (record or {}).get('done_at') or sent_at,
                finite=True,
            )
            if (settled_at is not None
                    and now - settled_at > self.fill_report_grace_s
                    and (corrected_reverse is None
                         or corrected_reverse not in positions_by_deal)):
                # No activity matched the POST's own-close record within the
                # grace: the POST reduced nothing, whatever the target shows.
                # A target someone else (or the venue) reduced meanwhile is
                # booked through that reduction's own activity; the command
                # must still settle, or the target stays busy and its
                # protection unjudged for good.
                if corrected_reverse is None and opposite_exists and sent_at is not None:
                    # The POST reduced nothing, yet no confirm says it was
                    # refused: a deal it opened beside a target that was
                    # already gone is its own reverse leg. Without a confirm
                    # naming its deals the leg is found by its fit; with one,
                    # it is the one listed opposite deal the confirm says the
                    # POST opened (its id was not journaled by the dispatch).
                    fitted: str | None = None
                    if not extras.get('confirm_deal_ids'):
                        fitted = self._unconfirmed_reverse_leg(
                            positions_by_deal.values(), coid=row.client_order_id,
                            intent_key=row.intent_key, symbol=row.symbol,
                            direction=opposite_direction, target_deal_id=target_deal_id,
                            size=_size_from_units(close_units, rules.lot_step),
                            lot_step=rules.lot_step, sent_at=sent_at,
                            done_at=_wire_float((record or {}).get('done_at'), finite=True),
                        )
                    else:
                        opened = {str(deal) for deal in extras.get('confirm_opened_ids') or ()}
                        named = [deal for deal in opposite_ids
                                 if deal in opened and deal != target_deal_id]
                        if len(named) == 1:
                            fitted = named[0]
                    if fitted is not None:
                        def corrected(e: dict, deal_id: str = fitted) -> None:
                            e['corrected_reverse_deal_id'] = deal_id
                            e['corrective_delete_pending'] = True

                        with self.store_ctx.transaction():
                            self._rewrite_extras(row.client_order_id, corrected)
                            self.store_ctx.log_event(
                                'partial_close_corrective_delete_dispatched',
                                client_order_id=row.client_order_id,
                                exchange_order_id=fitted,
                                intent_key=row.intent_key,
                            )
                        current = self.store_ctx.get_order(row.client_order_id) or row
                        await self._repeat_corrective_delete(current, fitted)
                        continue
                target_reduced = (target_raw is not None
                                  and current_units is not None
                                  and current_units < pre_units)
                unattributed = [deal_id for deal_id in opposite_ids
                                if deal_id != corrected_reverse]
                if unattributed:
                    # Nothing shows whose they are (the confirm did not name
                    # them): never deleted, never booked as the bot's.
                    logger.error(
                        "partial close %s of %s: no activity of its own after %.0f s; "
                        "settled as not executed beside opposite deal(s) %s it cannot "
                        "be shown to own, left on the venue as deals this run did not "
                        "open (the close's own reverse leg or someone else's)",
                        row.client_order_id, row.symbol, now - settled_at, unattributed,
                    )
                with self.store_ctx.transaction():
                    if unattributed:
                        self.store_ctx.log_event(
                            'partial_close_settled_beside_unattributed_opposite',
                            client_order_id=row.client_order_id,
                            exchange_order_id=','.join(unattributed),
                            intent_key=row.intent_key,
                            payload={'opposite_deal_ids': unattributed,
                                     'target_deal_id': target_deal_id,
                                     'target_present': target_raw is not None,
                                     'target_units': current_units,
                                     'pre_target_units': pre_units,
                                     'symbol': row.symbol},
                        )
                    mark_rejected(self.store_ctx, coid=row.client_order_id)
                    self.store_ctx.record_resolution(row.client_order_id, 'rejected')
                    self.store_ctx.log_event(
                        'partial_close_no_own_reduction',
                        client_order_id=row.client_order_id,
                        exchange_order_id=target_deal_id,
                        intent_key=row.intent_key,
                        payload={'target_units': current_units,
                                 'pre_target_units': pre_units,
                                 'target_present': target_raw is not None,
                                 'target_reduced': target_reduced},
                    )
                if target_reduced:
                    logger.error(
                        "partial close %s of %s: no activity of its own after %.0f s "
                        "while the target deal %s went from %s to %s units — settled "
                        "as not executed; the reduction is someone else's or the "
                        "venue's and is booked from its own activity",
                        row.client_order_id, row.symbol, now - settled_at,
                        target_deal_id, pre_units, current_units,
                    )
                continue
            if corrected_reverse is None:
                continue
            if corrected_reverse in positions_by_deal:
                if extras.get('corrective_delete_pending'):
                    await self._repeat_corrective_delete(row, corrected_reverse)
                continue
            if (current_direction == target_direction
                    and current_units == pre_units
                    and not opposite_exists):
                with self.store_ctx.transaction():
                    mark_rejected(self.store_ctx, coid=row.client_order_id)
                    self.store_ctx.record_resolution(row.client_order_id, 'rejected')
                    self.store_ctx.log_event(
                        'partial_close_target_unchanged_after_correction',
                        client_order_id=row.client_order_id,
                        exchange_order_id=target_deal_id,
                        intent_key=row.intent_key,
                        payload={
                            'corrected_reverse_deal_id': corrected_reverse,
                            'target_units': current_units,
                        },
                    )

    async def _repeat_corrective_delete(self, command: 'OrderRow', reverse_id: str) -> None:
        """DELETE a partial close's own reverse leg again while ``/positions`` lists it.

        The dispatch's DELETE did not land (the venue could not route the
        fresh deal yet, or its outcome is unknown). Until it lands, the leg is
        the bot's own unbooked exposure and the close stays parked.

        :param command: The parked partial-close command row.
        :param reverse_id: The reverse leg's ``dealId``.
        """
        assert self.store_ctx is not None
        try:
            await self._call(f'positions/{reverse_id}', method='delete')
        except (BrokerError, CapitalComError) as exc:
            logger.warning(
                "partial close %s: the corrective DELETE of its reverse leg %s did not "
                "land (%s); repeated on the next poll",
                command.client_order_id, reverse_id, exc,
            )
            return

        try:
            with self.store_ctx.transaction():
                self._rewrite_extras(
                    command.client_order_id,
                    lambda extras: extras.__setitem__('corrective_delete_pending', False),
                )
                self.store_ctx.log_event(
                    'partial_close_corrective_delete',
                    client_order_id=command.client_order_id,
                    exchange_order_id=reverse_id,
                    intent_key=command.intent_key,
                    payload={'reason': 'repeated_while_listed', 'delete_landed': True},
                )
        except sqlite3.Error as failed:
            # The pending flag is read only while ``/positions`` still lists
            # the leg: left set, it repeats a DELETE the venue answers
            # not-found, and the command settles once the leg is gone.
            logger.error(
                "partial close %s: the corrective DELETE of %s landed, but it could "
                "not be journaled (%s)", command.client_order_id, reverse_id, failed,
            )

    def _parked_partial_close_record(self, command: 'OrderRow') -> dict | None:
        """The own-close record a partial-close command left on its target, if still there."""
        assert self.store_ctx is not None
        extras = command.extras or {}
        sent_at = _wire_float(extras.get('own_close_sent_at'), finite=True)
        target_coid = extras.get('target_coid')
        if sent_at is None or not isinstance(target_coid, str):
            return None
        target = self.store_ctx.get_order(target_coid)
        if target is None:
            return None
        for record in (target.extras or {}).get(EXTRAS_KEY_OWN_CLOSES) or ():
            if (isinstance(record, dict)
                    and _wire_float(record.get('sent_at'), finite=True) == sent_at):
                return record
        return None

    def _disappearance_tracker(self) -> DisappearanceTracker:
        """The lazily-built core disappearance tracker for this instance.

        Built on first use because its inputs — ``store_ctx``,
        ``on_unexpected_cancel``, ``quarantine_sink`` — are injected by
        the runner / CLI after ``__init__``. Venue wiring:

        * A bot order lives under ONE Capital.com ``dealId`` that
          migrates between ``/workingorders`` and ``/positions`` on fill,
          so every row tracks the same ref in both namespaces and is
          visible when either carries it. Bracket-leg rows have no deal
          id of their own → empty ref set → never tracked.
        * Rows flagged ``natural_close_at`` are known-closed on the
          exchange — exempt for :data:`_NATURAL_CLOSE_RETIRE_AFTER_S`
          (the activity-poll close ingestion owns their retirement),
          then tracked again so a close activity that never arrives
          cannot strand the row as a permanent journal residual.
        * ``confirm_missing`` is the simple venue behavior: the poll
          snapshot is authoritative and phase 1 already cleared any row
          that came back, so a grace-expired stamp IS the confirmed
          disappearance — an external cancel for a working row, a
          natural close for a ``natural_close_at``-stamped one.
        """
        tracker = self._disappearance
        if tracker is None:
            assert self.store_ctx is not None
            tracker = DisappearanceTracker(
                self.store_ctx,
                grace_s=max(5.0, _POLL_INTERVAL_S * 5.0),
                policy=self.on_unexpected_cancel,
                tracked_refs=lambda row: (
                    {('positions', row.exchange_order_id),
                     ('working', row.exchange_order_id)}
                    if row.exchange_order_id else set()
                ),
                confirm_missing=self._confirm_missing_cancelled,
                is_exempt=self._is_disappearance_exempt,
                request_quarantine=self.quarantine_sink,
                cancelled_event_factory=self._missing_pending_cancelled_event,
            )
            self._disappearance = tracker
        return tracker

    @staticmethod
    def _is_disappearance_exempt(row: 'OrderRow') -> bool:
        """Whether a live row is exempt from the disappearance tracker.

        * A ``natural_close_at``-stamped row is known-closed on the
          exchange; the activity-poll close ingestion owns its physical
          retirement. The exemption is TIME-BOUNDED
          (:data:`_NATURAL_CLOSE_RETIRE_AFTER_S`): a close activity that
          never arrives — a deal netted into an opposite entry is
          reported on the consuming deal only — would otherwise leave the
          row live forever and the run's closing reconcile counting it as
          journal-owned exposure the venue no longer holds. After the
          window the row re-enters tracking and the grace-expiry verdict
          retires it as a confirmed natural close.
        * ``fold_rebased_filled_at`` is only ever present on a row
          persisted by a PRIOR process run's fold protocol (new runs
          never write it). A zero-retained fold row was closed in the
          same teardown that rebased it; the exemption covers the crash
          window between the two writes — that deal provably no longer
          exists, so its absence must never be read as an external
          cancel. A fold with a retained residual stays tracked (its
          deal is live on the venue).
        * A taken-over working row stamped
          :data:`~pynecore_capitalcom.helpers.EXTRAS_KEY_TAKE_OVER_UNPROVEN`
          executed into a position whose fill the snapshot could not prove:
          its absence from ``/workingorders`` is that execution, and a cancel
          verdict would release the held entry for a second send.
        * A row handed to the engine's held-execution recovery
          (:data:`~pynecore_capitalcom.helpers.EXTRAS_KEY_EXECUTION_HELD`): its
          deal is closed, and the engine books its execution; the bot tears
          the row down once the engine no longer holds the order.
        """
        extras = row.extras or {}
        if (extras.get(EXTRAS_KEY_TAKE_OVER_UNPROVEN) is not None
                or extras.get(EXTRAS_KEY_EXECUTION_HELD) is not None):
            return True
        natural_close_at = extras.get('natural_close_at')
        if isinstance(natural_close_at, (int, float)):
            return (epoch_time() - float(natural_close_at)
                    < _NATURAL_CLOSE_RETIRE_AFTER_S)
        return (extras.get('fold_rebased_filled_at') is not None
                and row.filled_qty <= 1e-9)

    async def _confirm_missing_cancelled(
            self, row: 'OrderRow',
    ) -> MissingConfirmation:
        """Grace-expiry verdict: a still-stamped row is a confirmed gone.

        Capital.com has no deal-history bridge to re-verify against — the
        per-poll snapshot is the authority, the tracker's phase 1 clears
        any row whose deal reappeared, and the stamp-version guard drops
        a verdict that raced a concurrent clear. What is left after the
        grace window is the genuine disappearance. A
        ``natural_close_at``-stamped row was already known-closed on the
        exchange when the stamp landed, so its disappearance confirms
        that natural close (benign terminal retire, no policy); a vanished
        working order is an external cancel, unless its activity showed the
        venue itself (or its dealing desk) ending it
        (``_note_working_order_end``): that is a venue-driven cancel, retired
        without the policy. Without such an activity the verdict on a working
        order waits until the venue has published every activity dated before
        it vanished (:data:`~pynecore_capitalcom.helpers._ACTIVITY_LAG_S` after
        it was first missed), so a late venue cancel is never taken for
        someone else's. A market entry the venue accepted without opening it
        at once (confirm status other than ``OPEN``, no fill booked) waits the
        same way: the venue can execute it through its working-order machinery
        under a fresh ``dealId`` (measured 2026-08-28, cycle 84), and the
        ``cancelled`` event's ``filled_qty`` of ``0`` proves nothing executed
        only once that execution's activity would have been read. Before
        either cancel the history is read: an order that executed into a deal
        no poll listed, with nothing of it booked by the stream, is never
        cancelled, and one whose deal is gone is handed to the engine's
        held-execution recovery
        (:meth:`~pynecore_capitalcom.order_history._OrderHistoryMixin._hand_over_if_executed`);
        a failed read keeps the row for a later verdict.

        A live POSITION row gets a direct authoritative probe before any
        terminal verdict. The bulk ``/positions`` snapshot can omit a
        freshly created position for well past the grace window (measured
        live: cycle 81 — a STOP entry executed into position deal
        ``…b486``, the snapshot lagged it, and the absence-only verdict
        retired the just-promoted row 9 seconds after the promotion; the
        engine then external-cleared the book and the live venue position
        ended the run unowned, K3 MISMATCH). Only a definitive
        ``error.not-found.dealId`` from ``GET /positions/{dealId}``
        confirms a position row's disappearance; a transport fault keeps
        the stamp and defers.

        A filled bot position that disappeared is never an external cancel:
        its close is someone's fill, and only the close's own activity can
        say whose. A TP / SL / stop-out / system close, or a manual close on
        the bot's ``dealId``, arrives as an activity and is booked (and, when
        it is someone else's, reported) through the activity stream, which
        also retires the row. The verdict therefore waits
        :attr:`fill_report_grace_s` for that activity. A deal still gone
        without one is judged from the consuming deal instead (a netting
        consumption is reported on the consuming deal only): someone else's
        opposite order that netted it away is reported, anything else is
        retired with an ERROR and a ``position_vanished_unattributed`` audit
        event, never a quarantine, unless a leg close of it was sent with an
        unknown outcome (:meth:`_unattributed_vanish`). The
        engine's own venue-flat / shrink detector books the change, since
        the plugin's position view counts own deals only.

        The verdict runs in two phases with the delivery gate between them.
        :meth:`_missing_live_verdict` answers whatever proves the deal still
        live or the evidence incomplete; only when it proves nothing does a
        terminal verdict (:meth:`_missing_terminal_verdict`) follow. While the
        deal's delivery queue still owes a readable fill
        (:func:`~pynecore_capitalcom.delivery.delivery_pending`, a queued entry
        included) no terminal verdict comes, whether the row holds a fill or
        not: the fill's activity books it, and the close booking the last
        queued fill retires the row.
        """
        extras = row.extras or {}
        # A row whose execution was read, booked or queued for its price
        # (:func:`~pynecore_capitalcom.delivery.entry_executed`), is a position
        # holding a fill, whatever its ``kind`` says.
        filled_position = (
            entry_executed(extras)
            or (extras.get('kind') == ENTRY_KIND_POSITION
                and (row.filled_qty > 0.0
                     or extras.get('partial_close_retired_at') is not None))
        )
        if extras.get('natural_close_at') is None:
            live = await self._missing_live_verdict(row, filled_position)
            if live is not None:
                return live
        current = (self.store_ctx.get_order(row.client_order_id)
                   if self.store_ctx is not None else None) or row
        if delivery_pending(current.extras or {}):
            # The deal's delivery queue still owes a readable fill: its
            # activity books it, and the close booking the last one tears the
            # row down. A terminal verdict now would retire the row with the
            # queued fills unbooked.
            return MissingConfirmation(MissingResolution.INCONCLUSIVE)
        verdict = self._missing_terminal_verdict(row, filled_position)
        if (verdict.resolution is MissingResolution.CANCELLED
                and not filled_position
                and (current.extras or {}).get('kind') in (ENTRY_KIND_WORKING,
                                                           ENTRY_KIND_POSITION)
                and (current.extras or {}).get(EXTRAS_KEY_WORKING_ORDER_END) is None
                and await self._hand_over_if_executed(current)):
            # The order (a resting one, or a market entry the venue accepted
            # without opening it at once) executed into a deal no poll listed,
            # and the stream booked none of it: the row was handed to the
            # engine, which reads and books the execution (the row is exempt
            # from this verdict until then), or the evidence is not complete
            # yet and the verdict asks again.
            return MissingConfirmation(MissingResolution.INCONCLUSIVE)
        return verdict

    async def _missing_live_verdict(
            self, row: 'OrderRow', filled_position: bool,
    ) -> MissingConfirmation | None:
        """The non-terminal phase of :meth:`_confirm_missing_cancelled`.

        :param row: The stamped row.
        :param filled_position: Whether the row is a position holding a fill.
        :return: ``STILL_PRESENT`` when the deal, or a deal it was re-keyed
            onto, is live; ``INCONCLUSIVE`` while the evidence is incomplete;
            ``None`` when nothing contradicts the deal's disappearance.
        """
        extras = row.extras or {}
        deal_id = row.exchange_order_id
        if self._materialising(row):
            # A fill this process booked whose deal no read has listed yet:
            # its absence is the venue's views lagging, not a close
            # (see ``identity.py``).
            return MissingConfirmation(MissingResolution.INCONCLUSIVE)
        if filled_position and deal_id:
            since = _wire_float(extras.get(MISSING_PENDING_EXTRA), finite=True)
            if since is not None and epoch_time() - since < self.fill_report_grace_s:
                return MissingConfirmation(MissingResolution.INCONCLUSIVE)
        if (extras.get('kind') == ENTRY_KIND_POSITION or entry_executed(extras)) and deal_id:
            # A working-order row whose execution was read
            # (:func:`~pynecore_capitalcom.delivery.entry_executed`) is probed
            # like a position: its order is gone because it executed, and the
            # deal it opened back-links the order's ``dealId``.
            try:
                await self.call_api(f'positions/{deal_id}', method='get')
            except OrderNotFoundError:
                # Definitive not-exists for THIS dealId — but the deal may
                # have been re-keyed rather than closed: the venue can run
                # even a MARKET entry through its working-order machinery,
                # executing the confirm's dealId as a working order and
                # opening the position under a FRESH dealId that back-links
                # the old one in ``workingOrderId`` (measured 2026-08-28,
                # cycle 84). Probe the account positions for that back-link
                # before conceding the cancel; a hit migrates the row onto
                # the live deal (the snapshot-pass twin of this migration
                # can miss entirely when the bulk ``/positions`` snapshot
                # lags past the whole grace window — cycle 81's shape). A
                # market entry the venue accepted without opening it at once
                # is probed too: a live deal back-linking it is its execution,
                # so the row moves onto it with the fill left to that deal's
                # activity (like the activity bridge's promotion) or, when
                # none announces it, to the snapshot fallback
                # (:meth:`_unannounced_entry_fill`), never cancelled as
                # unfilled.
                try:
                    snapshot = await self.call_api('positions', method='get')
                except (httpx.TimeoutException, httpx.RequestError,
                        ConnectionError, ExchangeConnectionError,
                        CapitalComError):
                    return MissingConfirmation(MissingResolution.INCONCLUSIVE)
                positions_by_deal = {
                    str((raw.get('position') or {}).get('dealId') or ''): raw
                    for raw in (snapshot.get('positions') or [])
                }
                promoted = self._find_promoted_deal_id(row, [], positions_by_deal)
                if promoted:
                    # An entry deferred for its price is not booked: its
                    # priced activity or the snapshot fallback books it.
                    self._promote_working_row_to_position(
                        row, promoted,
                        stamp_entry_filled=(filled_position
                                            and entry_pending_since(extras) is None),
                    )
                    return MissingConfirmation(MissingResolution.STILL_PRESENT)
                return None
            except (httpx.TimeoutException, httpx.RequestError,
                    ConnectionError, ExchangeConnectionError,
                    CapitalComError):
                return MissingConfirmation(MissingResolution.INCONCLUSIVE)
            else:
                return MissingConfirmation(MissingResolution.STILL_PRESENT)
        return None

    def _missing_terminal_verdict(
            self, row: 'OrderRow', filled_position: bool,
    ) -> MissingConfirmation:
        """The terminal phase of :meth:`_confirm_missing_cancelled`.

        Reached only once the deal is proven gone and its delivery queue owes
        no readable fill.

        :param row: The stamped row.
        :param filled_position: Whether the row is a position holding a fill.
        """
        extras = row.extras or {}
        if extras.get('natural_close_at') is not None:
            return MissingConfirmation(MissingResolution.CLOSED)
        if filled_position and row.exchange_order_id:
            return self._unattributed_vanish(row)
        end = extras.get(EXTRAS_KEY_WORKING_ORDER_END)
        if isinstance(end, dict) and end.get('by') in ('venue', 'dealer'):
            return MissingConfirmation(
                MissingResolution.CANCELLED, cancel_reason=CANCEL_REASON_VENUE_REJECTED,
            )
        if end is None and (extras.get('kind') == ENTRY_KIND_WORKING
                            or (extras.get('kind') == ENTRY_KIND_POSITION
                                and not filled_position)):
            # The cancelled event reports the row's booked fill as the venue's
            # executed quantity: a resting order, or a market entry the venue
            # accepted without opening it at once, whose execution activity
            # may still be unpublished, must not be reported as unfilled.
            since = _wire_float(extras.get(MISSING_PENDING_EXTRA), finite=True)
            if since is not None and epoch_time() - since < _ACTIVITY_LAG_S:
                return MissingConfirmation(MissingResolution.INCONCLUSIVE)
        return MissingConfirmation(MissingResolution.CANCELLED)

    def _unresolved_leg_close(self, row: 'OrderRow') -> bool:
        """Whether a core leg close of ``row``'s position was sent with an unknown outcome.

        :meth:`~pynecore_capitalcom.execution._ExecutionMixin.close_leg`
        keeps an own-close record carrying its ``coid`` from before the DELETE
        leaves; a refused DELETE withdraws it, an accepted one marks the row
        ``closing``. A record still on a row that is not ``closing`` is
        therefore a DELETE whose answer was lost, or whose acceptance could
        not be journaled. Its outcome stays unknown until a snapshot read
        after the DELETE could no longer land still lists the deal
        (:data:`~pynecore_capitalcom.helpers.OWN_CLOSE_LEG_OUTLIVED`,
        :meth:`~pynecore_capitalcom.intervention._InterventionMixin._note_outlived_leg_closes`):
        that DELETE did not close it.
        """
        assert self.store_ctx is not None
        fresh = self.store_ctx.get_order(row.client_order_id) or row
        if fresh.state == 'closing':
            return False
        return any(
            isinstance(record, dict) and isinstance(record.get('coid'), str) and record['coid']
            and record.get(OWN_CLOSE_LEG_OUTLIVED) is None
            for record in (fresh.extras or {}).get(EXTRAS_KEY_OWN_CLOSES) or ()
        )

    def _latch_intervention_durably(self, message: str, context: dict) -> bool:
        """Request the ``EXTERNAL_INTERVENTION`` quarantine; whether the store now holds it.

        A row whose retirement only that latch guards stays live until the
        store holds a latch that still blocks after a restart: the core's
        :meth:`~pynecore.core.plugin.broker.BrokerPlugin.request_durable_intervention_quarantine`
        requests it and answers from
        :meth:`~pynecore.core.broker.storage.RunContext.intervention_latch_stored`.
        Called outside every store transaction, so the latch write commits on
        its own.

        A run without a quarantine sink cannot latch at all. Retiring the row
        then would drop the unresolved close with nothing to stop the run
        writing, so the row stays live and its verdict stays inconclusive:
        no fill is booked and the disappearance verdict asks again on every
        pass, logged ERROR each time.

        :param message: The quarantine reason.
        :param context: The quarantine context.
        :return: ``True`` when the row may be retired.
        """
        if self.quarantine_sink is None:
            logger.error(
                "%s; no quarantine sink is wired, so nothing can latch: the position "
                "stays in the journal unresolved", message,
            )
            return False
        return self.request_durable_intervention_quarantine(message, context)

    def _unattributed_vanish(self, row: 'OrderRow') -> MissingConfirmation:
        """Retire a filled bot position whose deal vanished without a close activity.

        An own DELETE explains a ``closing`` row's disappearance. On a
        netting account someone else's opposite order that consumed the deal
        whole is logged on the consuming deal only: such an order, found in
        the run's audit of activities on deals it does not own
        (:meth:`_foreign_consumption_report`), is someone else's close of the
        bot's position — the row is retired like any close, then reported.
        A deal whose core leg close was sent with an unknown outcome
        (:meth:`_unresolved_leg_close`) may have been closed by that DELETE or
        by someone else: an ``EXTERNAL_INTERVENTION`` quarantine is requested,
        so the run writes nothing until the operator resolves it, and the row
        is retired without a fill once the store holds the latch
        (:meth:`_latch_intervention_durably`); until then the verdict is
        inconclusive and the row stays live.
        Anything else is logged ERROR and audited, the bracket legs are torn
        down and the row's exposure leaves the journal, never reported:
        nothing shows who closed the deal.
        """
        store_ctx = self.store_ctx
        assert store_ctx is not None
        own_delete = row.state == 'closing'
        missing_since = _wire_float((row.extras or {}).get(MISSING_PENDING_EXTRA), finite=True)
        payload = {
            'deal_id': row.exchange_order_id,
            'symbol': row.symbol,
            'side': row.side,
            'exposure': row.filled_qty,
            'missing_since': missing_since,
            'grace_s': self.fill_report_grace_s,
        }
        report: dict | None = None
        if not own_delete:
            seen = self._seen_position_deals.get(row.exchange_order_id or '')
            last_seen = seen[2] if seen is not None else row.created_ts_ms / 1000.0
            gone_at = missing_since if missing_since is not None else epoch_time()
            report = self._foreign_consumption_report(
                row,
                [audit.get('activity') or {} for _, _, _, audit
                 in store_ctx.iter_events_by_kind_for_run_id('external_activity_ignored')],
                earliest=self._venue_time_floor(last_seen),
                latest=self._venue_time_ceiling(gone_at),
            )
        if own_delete:
            store_ctx.log_event(
                'own_close_vanished_without_activity',
                client_order_id=row.client_order_id,
                exchange_order_id=row.exchange_order_id,
                payload=payload,
            )
        elif report is not None:
            with store_ctx.transaction():
                store_ctx.log_event(
                    'position_netted_away_by_foreign_order',
                    client_order_id=row.client_order_id,
                    exchange_order_id=row.exchange_order_id,
                    payload={**payload, 'report_id': report['report_id'],
                             'consumer': report['context']['consumer']},
                )
                store_ctx.log_event(
                    'manual_close_report_pending',
                    client_order_id=row.client_order_id,
                    exchange_order_id=row.exchange_order_id,
                    payload=report,
                )
        elif self._unresolved_leg_close(row):
            # A core leg close's DELETE went out with an unknown outcome: its
            # close may be the one the deal's disappearance shows, or an SL /
            # a manual close beat it. Nothing proves which, so no fill is
            # booked and the run stops writing until the operator resolves it.
            message = (
                f"bot position {row.exchange_order_id} ({row.symbol}, {row.side} "
                f"{row.filled_qty}) left the venue without a close activity while "
                f"a leg close of it had an unknown outcome: whether that close or "
                f"someone else closed it is unknown, the run writes nothing until "
                f"resumed"
            )
            logger.error("%s", message)
            if not self._latch_intervention_durably(message, payload):
                # Only the latch guards the row's retirement: it stays live,
                # and the verdict is asked again once the latch is stored.
                return MissingConfirmation(MissingResolution.INCONCLUSIVE)
            store_ctx.log_event(
                'leg_close_unresolved_vanish',
                client_order_id=row.client_order_id,
                exchange_order_id=row.exchange_order_id,
                payload=payload,
            )
        else:
            logger.error(
                "bot position %s (%s, %s %s) left the venue and no close activity "
                "arrived within %.0f s: retired, not reported — the venue history "
                "must show who closed it",
                row.exchange_order_id, row.symbol, row.side, row.filled_qty,
                self.fill_report_grace_s,
            )
            store_ctx.log_event(
                'position_vanished_unattributed',
                client_order_id=row.client_order_id,
                exchange_order_id=row.exchange_order_id,
                payload=payload,
            )
        self._tear_down_natural_close(row)
        if report is not None:
            self._send_manual_close_report(report)
        return MissingConfirmation(MissingResolution.CLOSED)

    def _feed_native_failsafe_observed(
            self, parent_ref: str, pos: dict,
    ) -> None:
        """Forward one live position's broker-observed bracket triple to the
        engine's §2.6.7 fail-safe recovery feed.

        Maps the Capital.com ``/positions`` payload to the engine's
        ``(stop_level, profit_level, trailing_stop)`` shape:

        * a static stop is reported as ``stopLevel`` (an absolute price);
        * a trailing stop is reported as ``trailingStop=true`` + ``stopDistance``
          (a distance), and the absolute ``stopLevel`` slot is then irrelevant.

        The two are mutually exclusive at the broker for the SL slot, so we
        surface ``stop_level`` only when trailing is inactive and
        ``trailing_stop`` only when it is — exactly the split the engine's
        desired snapshot uses (``desired_level`` vs ``desired_trailing_stop``).
        A no-op when the runner has not wired the sink (state-only paths).
        """
        sink = self.native_failsafe_observed_sink
        if sink is None:
            return
        pos_data = pos.get('position') or {}
        raw_stop = pos_data.get('stopLevel')
        raw_profit = pos_data.get('profitLevel')
        raw_distance = pos_data.get('stopDistance')
        trailing_active = bool(pos_data.get('trailingStop'))
        stop_level = _wire_float(raw_stop, finite=True)
        profit_level = _wire_float(raw_profit, finite=True)
        trailing_distance = _wire_float(raw_distance, finite=True)
        sink(
            parent_ref,
            stop_level=stop_level if not trailing_active else None,
            profit_level=profit_level,
            trailing_stop=trailing_distance if trailing_active else None,
        )

    async def _missing_pending_tracker(
            self,
            working_by_deal: dict[str, dict],
            positions_by_deal: dict[str, dict],
    ) -> AsyncIterator[OrderEvent]:
        """Drive the tracker's grace-expiry protocol for this poll.

        A row may temporarily disappear between polls (a fill in flight
        shows neither in working nor in positions for an instant). The
        grace window (``5 × cadence``, min 5 s) absorbs that noise. Rows
        missing past the window are retired with the tracker's dual
        signal: the synthetic ``cancelled`` event keeps the sync engine's
        order bookkeeping consistent (essential under the
        ``ignore`` / ``re_place`` policies, where the event is the ONLY
        signal), while the policy separately decides the operational
        reaction — ``stop`` latches the engine's external-intervention
        quarantine, and an unwired sink raises the fail-safe
        :class:`~pynecore.core.broker.exceptions.UnexpectedCancelError` through
        the poll loop, which the engine latches the same quarantine on.
        """
        if self.store_ctx is None:
            return
        async for event in self._disappearance_tracker().observe(
                {
                    'positions': set(positions_by_deal),
                    'working': set(working_by_deal),
                },
                epoch_time(),
        ):
            yield event

    @staticmethod
    def _missing_pending_cancelled_event(
            row: 'OrderRow', now_ts: float,
    ) -> OrderEvent:
        """Synthesised cancelled event for a vanished bot-owned row.

        Keyed on the row's ``dealId`` (``exchange_order_id``); carries no
        ``leg_type`` — the pre-tracker event shape this plugin's suite
        pins.
        """
        did = row.exchange_order_id
        return OrderEvent(
            order=ExchangeOrder(
                id=did or '', symbol=row.symbol, side=row.side,
                order_type=OrderType.MARKET,
                qty=row.qty, filled_qty=row.filled_qty,
                remaining_qty=max(0.0, row.qty - row.filled_qty),
                price=None, stop_price=None,
                average_fill_price=None,
                status=OrderStatus.CANCELLED,
                timestamp=now_ts, fee=0.0, fee_currency='',
                reduce_only=False, client_order_id=row.client_order_id,
            ),
            event_type='cancelled',
            fill_price=None, fill_qty=None, timestamp=now_ts,
            pine_id=row.pine_entry_id,
            from_entry=row.from_entry,
        )

    # --- Trailing activation monitor --------------------------------------
