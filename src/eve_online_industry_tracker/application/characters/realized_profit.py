from __future__ import annotations

import bisect
import json
import logging
import statistics
import threading
from contextlib import ExitStack
from collections import defaultdict
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping

from sqlalchemy import func, or_

from eve_online_industry_tracker.application import market_fees
from eve_online_industry_tracker.application.market_pricing.price_policy import ccp_value_map
from eve_online_industry_tracker.application.characters.asset_provenance import (
    ASSET_SOURCE_INDUSTRY_BUILD,
    ASSET_SOURCE_MARKET_BUY,
    COMPLETED_JOB_STATUSES,
    FifoLot,
    _safe_float,
    _safe_int,
    LEDGER_FIFO_SOURCE,
    LEDGER_MARKET_ESTIMATE,
    completed_job_output_lot,
    industry_job_input_quantities,
    is_manufacturing_job,
    job_cost_reason,
    ledger_job_cost,
    stored_market_price_on_date,
)
from eve_online_industry_tracker.db_models import (
    Blueprints,
    IndustryProfilesModel,
    MapSolarSystems,
    CharacterAssetHistoryModel,
    CharacterAssetsModel,
    CharacterIndustryJobsModel,
    CharacterModel,
    CharacterRealizedSalesLedgerModel,
    CharacterWalletJournalModel,
    CharacterWalletTransactionsModel,
    CorporationAssetHistoryModel,
    CorporationIndustryJobsModel,
    CorporationModel,
    CorporationRealizedSalesLedgerModel,
    CorporationWalletJournalModel,
    CorporationWalletTransactionsModel,
)
from eve_online_industry_tracker.infrastructure.models import (
    CharacterMarketOrdersModel,
    CorporationMarketOrdersModel,
    MarketOrderIssueModel,
    MarketOrderSnapshotModel,
)


from eve_online_industry_tracker.infrastructure.sde.industry import SdeIndustryDataMissing
from eve_online_industry_tracker.infrastructure.sde.rig_effects import get_rig_effects_for_type_ids
from eve_online_industry_tracker.infrastructure.sde.types import get_type_data
from eve_online_industry_tracker.domain.eve_constants import MARKET_ORDER_MAX_DURATION_DAYS

logger = logging.getLogger(__name__)

ASSET_SOURCE_UNTRACKED = "untracked_inventory"

# One lock per ledger owner for a rebuild: two requests that rebuild the same
# owner at once race on UNIQUE(owner, transaction_id). The locks are per
# process only: two app processes on one database are not serialized.
_LEDGER_REBUILD_LOCKS: dict[tuple[str, int], threading.Lock] = {}
_LEDGER_REBUILD_LOCKS_GUARD = threading.Lock()


def ledger_rebuild_lock(owner_field: str, owner_id: int) -> threading.Lock:
    """The one lock (per process) for rebuilding `owner_id`'s ledger;
    `owner_field` is "character_id" or "corporation_id"."""
    with _LEDGER_REBUILD_LOCKS_GUARD:
        return _LEDGER_REBUILD_LOCKS.setdefault((str(owner_field), int(owner_id)), threading.Lock())


def cost_lower_bound_reason(allocation_details: Any) -> str | None:
    """Why a sale's allocated cost is a lower bound: the distinct
    `cost_unknown_reason`s of its allocations, in order, or None."""
    reasons: list[str] = []
    for entry in allocation_details or []:
        reason = entry.get("cost_unknown_reason") if isinstance(entry, dict) else None
        if reason and str(reason) not in reasons:
            reasons.append(str(reason))
    return "; ".join(reasons) or None
ASSET_SOURCE_OPENING_INVENTORY = "opening_inventory"


def _parse_date(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    raw_value = str(value or "").strip()
    if not raw_value:
        return None
    if raw_value.endswith("Z"):
        raw_value = raw_value[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(raw_value)
    except ValueError:
        return None


def _append_lot(lots_by_type: dict[int, list[FifoLot]], *, type_id: int, lot: FifoLot) -> None:
    lots_by_type.setdefault(int(type_id), []).append(lot)


def _consume_lots(
    lots: list[FifoLot], *, quantity: int, cost_unknown_reason_by_job_id: dict[int, str] | None = None,
) -> dict[str, Any]:
    """FIFO-take `quantity` from `lots`. An allocation whose lot has a
    partly unknown build cost carries `cost_unknown_reason`: the lot's own,
    or its industry job's (`cost_unknown_reason_by_job_id`, which also covers
    the asset-history and transferred lots that point at the job)."""
    remaining = max(0, int(quantity or 0))
    total_cost = 0.0
    priced_quantity = 0
    by_source: dict[str, dict[str, Any]] = {}
    allocations: list[dict[str, Any]] = []

    while remaining > 0 and lots:
        head = lots[0]
        lot_quantity = max(0, int(head.quantity or 0))
        if lot_quantity <= 0:
            lots.pop(0)
            continue
        take = min(remaining, lot_quantity)
        chunk_cost = float(take) * float(head.unit_price)
        source = str(head.source or "unknown")
        cost_unknown_reason = head.cost_unknown_reason
        if cost_unknown_reason is None and cost_unknown_reason_by_job_id and head.reference_type == "industry_job":
            cost_unknown_reason = cost_unknown_reason_by_job_id.get(int(head.reference_id or 0))
        slot = by_source.setdefault(source, {"quantity": 0, "cost": 0.0})
        slot["quantity"] = int(slot.get("quantity") or 0) + int(take)
        slot["cost"] = float(slot.get("cost") or 0.0) + float(chunk_cost)
        allocations.append(
            {
                "source": source,
                "quantity": int(take),
                "unit_cost": float(head.unit_price),
                "total_cost": float(chunk_cost),
                "acquisition_date": head.acquisition_date,
                "reference_id": head.reference_id,
                "reference_type": head.reference_type,
                **({"cost_unknown_reason": cost_unknown_reason} if cost_unknown_reason else {}),
                **({"asset_history_id": int(head.asset_history_id)} if head.asset_history_id is not None else {}),
            }
        )
        remaining -= int(take)
        priced_quantity += int(take)
        total_cost += float(chunk_cost)

        new_quantity = lot_quantity - int(take)
        if new_quantity > 0:
            lots[0] = replace(head, quantity=int(new_quantity))
        else:
            lots.pop(0)

    return {
        "total_cost": float(total_cost),
        "priced_quantity": int(priced_quantity),
        "unpriced_quantity": int(remaining),
        "by_source": by_source,
        "allocations": allocations,
    }


#: Transfer lots whose cost is a character job's build cost
#: (scripts/backfill_corp_transfer_costs.py).
_TRANSFERRED_BUILD_SOURCES = frozenset({"industry_build_transferred", "industry_build_transferred_avg"})


#: Relative tolerance of the cost-basis comparison (float round trips through JSON).
_COST_BASIS_TOLERANCE = 1e-9
_SQL_IN_CHUNK = 500


def _same_cost(a: Any, b: Any) -> bool:
    a, b = _safe_float(a), _safe_float(b)
    if a is None or b is None:
        return a is None and b is None
    return abs(a - b) <= _COST_BASIS_TOLERANCE * max(1.0, abs(a), abs(b))


def _with_cost_basis(allocations: list[dict[str, Any]], unit_cost_by_job_id: dict[int, float]) -> None:
    """Record on each allocation the cost its lot was priced from
    (`cost_basis`): the job's current positive unit_build_cost (None: none)
    for a lot naming an industry job, the stamped cost for a blended transfer
    lot (`asset_history_id`). stale_resolved_cost_owner_ids compares it."""
    for entry in allocations:
        job_id = _safe_int(entry.get("reference_id"))
        if entry.get("reference_type") == "industry_job" and job_id:
            entry["cost_basis"] = unit_cost_by_job_id.get(int(job_id))
        elif entry.get("asset_history_id") is not None:
            entry["cost_basis"] = _safe_float(entry.get("unit_cost"))


def _has_material_rigs(profile: dict[str, Any]) -> bool:
    """Whether any of the profile's rigs has a manufacturing material effect (facility_bonus's filter)."""
    from eve_online_industry_tracker.application.daily_planner import facility_bonus

    return bool(facility_bonus._material_rig_effects(profile))


def _event_ts(dt: datetime | None) -> float:
    """A sortable timestamp for an event date (naive dates read as UTC; none first)."""
    if dt is None:
        return float("-inf")
    return (dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt).timestamp()


def _existed_by(lot: FifoLot, observed_at: Any) -> bool:
    """Whether `lot` was acquired no later than `observed_at` (unknown: yes)."""
    acquired, observed = _parse_date(lot.acquisition_date), _parse_date(observed_at)
    if acquired is None or observed is None:
        return True
    if (acquired.tzinfo is None) != (observed.tzinfo is None):
        acquired, observed = acquired.replace(tzinfo=None), observed.replace(tzinfo=None)
    return acquired <= observed


def _is_blended_transfer_lot(source: Any, reference_type: Any) -> bool:
    """A transferred build lot that names no single job: the average
    fallback, or a FIFO match spanning several jobs."""
    return str(source or "") in _TRANSFERRED_BUILD_SOURCES and reference_type != "industry_job"


def _reprice_job_lot(lot: FifoLot, unit_cost_by_job_id: dict[int, float]) -> FifoLot:
    """`lot` at its industry job's current unit build cost when it points at
    a job that has one; otherwise unchanged (the job's reason, if any, is
    attached at allocation)."""
    if lot.reference_type != "industry_job" or lot.reference_id is None:
        return lot
    current = unit_cost_by_job_id.get(int(lot.reference_id))
    if current is None or current == lot.unit_price:
        return lot
    return replace(lot, unit_price=float(current))


def _opening_inventory_lot(
    events: list[dict[str, Any]], job_costs: dict[int, float] | None = None, used: dict[int, float] | None = None,
) -> FifoLot | None:
    """The estimated stock from before tracking, at the first known unit cost. A job's
    cost is taken from `job_costs` when given (its ledger cost); the job that priced the
    lot is recorded in `used`."""
    running_balance = 0
    min_balance = 0
    first_known_unit_cost: float | None = None
    first_known_date: Any = None

    for event in events:
        kind = str(event.get("kind") or "")
        quantity = _safe_int(event.get("quantity")) or 0

        if kind == "buy":
            tx = event.get("tx")
            quantity = _safe_int(getattr(tx, "quantity", None)) or 0
            unit_price = _safe_float(getattr(tx, "unit_price", None))
            if first_known_unit_cost is None and unit_price is not None and unit_price > 0 and quantity > 0:
                first_known_unit_cost = float(unit_price)
                first_known_date = getattr(tx, "date", None)
            running_balance += int(quantity)
        elif kind == "job":
            job = event.get("job")
            job_id = int(_safe_int(getattr(job, "job_id", None)) or 0)
            unit_cost = _safe_float((job_costs or {}).get(job_id, event.get("unit_cost")))
            if first_known_unit_cost is None and unit_cost is not None and unit_cost > 0 and quantity > 0:
                first_known_unit_cost = float(unit_cost)
                first_known_date = getattr(job, "completed_date", None) or getattr(job, "end_date", None)
                if used is not None:
                    used[job_id] = float(unit_cost)
            running_balance += int(quantity)
        elif kind == "asset_history":
            lot = event.get("lot")
            if lot is not None:
                lot_qty = _safe_int(getattr(lot, "quantity", None)) or 0
                lot_price = _safe_float(getattr(lot, "unit_price", None))
                if first_known_unit_cost is None and lot_price is not None and lot_price > 0 and lot_qty > 0:
                    first_known_unit_cost = float(lot_price)
                    first_known_date = getattr(lot, "acquisition_date", None)
                running_balance += int(lot_qty)
        elif kind == "sell":
            tx = event.get("tx")
            quantity = _safe_int(getattr(tx, "quantity", None)) or 0
            running_balance -= int(quantity)
        elif kind == "consume":
            # Consumes drain the opening lot first, so it is sized for them too.
            running_balance -= int(quantity)

        min_balance = min(min_balance, int(running_balance))

    opening_quantity = max(0, -int(min_balance))
    if opening_quantity <= 0 or first_known_unit_cost is None or first_known_unit_cost <= 0:
        return None

    return FifoLot(
        quantity=int(opening_quantity),
        unit_price=float(first_known_unit_cost),
        acquisition_date=first_known_date,
        reference_id=None,
        reference_type=ASSET_SOURCE_OPENING_INVENTORY,
        source=ASSET_SOURCE_OPENING_INVENTORY,
    )


def _journal_fee_breakdown(*, gross_revenue: float, journal: CharacterWalletJournalModel | None) -> tuple[float, float, float, str, list[str]]:
    notes: list[str] = []
    if journal is None:
        notes.append("No linked wallet journal entry was found for this sale.")
        return 0.0, 0.0, float(gross_revenue), "gross_only", notes

    sales_tax_amount = max(0.0, float(_safe_float(getattr(journal, "tax", None)) or 0.0))
    journal_amount = _safe_float(getattr(journal, "amount", None))

    if journal_amount is not None and journal_amount > 0:
        total_fees = max(0.0, float(gross_revenue) - float(journal_amount))
        if sales_tax_amount > total_fees:
            sales_tax_amount = total_fees
        other_fees_amount = max(0.0, total_fees - sales_tax_amount)
        return other_fees_amount, sales_tax_amount, float(journal_amount), "journal_amount", notes

    if sales_tax_amount > 0:
        notes.append("Linked wallet journal entry has no positive amount; net revenue is estimated from gross revenue minus tax.")
        return 0.0, sales_tax_amount, max(0.0, float(gross_revenue) - sales_tax_amount), "gross_less_tax", notes

    notes.append("Linked wallet journal entry has no usable amount or tax; fees are not captured for this sale.")
    return 0.0, 0.0, float(gross_revenue), "gross_only", notes


def _gross_only_fee_breakdown(*, gross_revenue: float) -> tuple[float, float, float, str, list[str]]:
    return 0.0, 0.0, float(gross_revenue), "gross_only", [
        "Corporation realized profit currently does not have wallet journal-backed fee capture.",
    ]


_CORP_FEE_MATCH_WINDOW_SECONDS = 3600
# Tight window for transaction_tax date-proximity fallback (fires when context_id is NULL):
# tax entries appear at nearly the same second as their sell transaction.
_CORP_TAX_DATE_FALLBACK_WINDOW_SECONDS = 120
# How far after a broker_fee entry to search for its sell transactions:
_CORP_BROKER_ATTRIBUTION_WINDOW_SECONDS = 4 * 3600
# Max time gap between consecutive fills of the SAME order (larger gap → new order):
_CORP_BROKER_CLUSTER_GAP_SECONDS = 90 * 60
# A matched tax may differ this much (relative) from the corp's observed sales tax rate.
_CORP_TAX_RATE_TOLERANCE = 0.25
# A placement pays the full broker rate on the order's value, a modification at most about half
# of it (the relist discount): a fee at an order's first issue of at least this share of
# value x rate is its placement.
_PLACEMENT_SHARE = 0.75
# An order runs at most 90 days: its fills before its first known issue are no older.
_MAX_ORDER_DURATION = timedelta(days=MARKET_ORDER_MAX_DURATION_DAYS)


def _journal_entries(app_session: Any, owner_kind: str, owner_id: int, ref_type: str) -> list[Any]:
    model, owner_column = ((CorporationWalletJournalModel, CorporationWalletJournalModel.corporation_id)
                           if owner_kind == "corporation"
                           else (CharacterWalletJournalModel, CharacterWalletJournalModel.character_id))
    return (
        app_session.query(model)
        .filter(owner_column == int(owner_id), model.ref_type == ref_type)
        .order_by(model.date)
        .all()
    )


def _order_records(app_session: Any, owner_kind: str, owner_id: int) -> list[Any]:
    """Every known (issued, price, volume) record of this owner's orders: a fee's date equals its order's issued."""
    current = (app_session.query(CorporationMarketOrdersModel)
               .filter(CorporationMarketOrdersModel.corporation_id == int(owner_id))
               if owner_kind == "corporation"
               else app_session.query(CharacterMarketOrdersModel)
               .filter(CharacterMarketOrdersModel.character_id == int(owner_id),
                       CharacterMarketOrdersModel.is_corporation.isnot(True)))
    return [
        *app_session.query(MarketOrderSnapshotModel).filter(
            MarketOrderSnapshotModel.owner_kind == owner_kind, MarketOrderSnapshotModel.owner_id == int(owner_id)),
        *current,
        *app_session.query(MarketOrderIssueModel).filter(
            MarketOrderIssueModel.owner_kind == owner_kind, MarketOrderIssueModel.owner_id == int(owner_id)),
    ]


def _fallback_fee_rates(admin_settings: Any) -> tuple[float, float]:
    """(sales tax, broker fee) when neither the journal nor the corp director's stored market fees give a rate.
    Accounting V: this rate only matches tax journal entries, and a corp director normally trains it."""
    settings = market_fees.MarketFeeSettings.from_admin(admin_settings)
    return market_fees.sales_tax_fraction(settings, accounting_level=5), settings.broker_fee_base


def _character_fee_rates(app_session: Any, admin_settings: Any) -> dict[int, tuple[float, float]]:
    """{character_id: (sales tax, broker fee)} of the characters whose stored market fees are known."""
    # shortcut: the stored skills and standings are today's, so a fee or tax paid before a skill or
    # standing change is judged at today's rate; keep dated fee snapshots if that matters.
    rates_by_character: dict[int, tuple[float, float]] = {}
    for character in app_session.query(CharacterModel).filter(CharacterModel.market_fees.isnot(None)).all():
        sales_tax, broker_fee, reason = _character_market_fees(character.market_fees, admin_settings)
        if reason is None:  # assumed fees are a guess, not this character's rate
            rates_by_character[int(character.character_id)] = (sales_tax, broker_fee)
    return rates_by_character


def _order_records_since(records: list[Any], *date_attrs: str) -> datetime | None:
    """The earliest of the records' first set date_attrs (naive): before it a sale's order may be one we never saw."""
    dates = [d for rec in records
             if (d := _parse_date(next((v for a in date_attrs if (v := getattr(rec, a, None))), None)))]
    return min(d.replace(tzinfo=None) for d in dates) if dates else None


def _director_fee_rates(app_session: Any, corporation_id: int,
                        rates_by_character: dict[int, tuple[float, float]],
                        admin_settings: Any) -> tuple[float, float]:
    """(sales tax, broker fee) of the corporation's director from rates_by_character; the fallback rates without them."""
    director = (app_session.query(CharacterModel)
                .filter(CharacterModel.corporation_id == int(corporation_id), CharacterModel.is_corp_director.is_(True))
                .first())
    rates = rates_by_character.get(int(director.character_id)) if director is not None else None
    return rates or _fallback_fee_rates(admin_settings)


def _fallback_broker_rate(app_session: Any, owner_kind: str, owner_id: int,
                         rates_by_character: dict[int, tuple[float, float]], admin_settings: Any) -> float:
    """The broker rate of a fee whose payer's rate is unknown: the corp director's, or the character's own."""
    if owner_kind == "corporation":
        return _director_fee_rates(app_session, owner_id, rates_by_character, admin_settings)[1]
    return (rates_by_character.get(int(owner_id)) or (None, _fallback_fee_rates(admin_settings)[1]))[1]


def _broker_rate_cap(fee_entry: Any, broker_rate_by_character: dict[int, float] | None,
                     fallback_broker_rate: float) -> float:
    """Highest plausible fee / gross of a broker fee not linked to an order: its paying
    character's (first_party_id) broker rate, else fallback_broker_rate, x 1.05."""
    payer_rate = (broker_rate_by_character or {}).get(_safe_int(getattr(fee_entry, "first_party_id", None)))
    return (payer_rate or fallback_broker_rate) * 1.05


def order_broker_fees(app_session: Any, *, owner_kind: str, owner_id: int, admin_settings: Any) -> dict[int, float]:
    """{order_id: broker fees linked to that sell order of the corporation or character}, linked and
    capped as in Realised Profit."""
    rates = _character_fee_rates(app_session, admin_settings)
    return _link_order_broker_fees(
        _journal_entries(app_session, owner_kind, owner_id, "brokers_fee"),
        _order_records(app_session, owner_kind, owner_id),
        {cid: rate[1] for cid, rate in rates.items()},
        fallback_broker_rate=_fallback_broker_rate(app_session, owner_kind, owner_id, rates, admin_settings),
    )[1]


def _link_order_broker_fees(
    brokers_fee_entries: list[Any],
    order_records: list[Any] | None,
    broker_rate_by_character: dict[int, float] | None = None,
    fallback_broker_rate: float | None = None,
) -> tuple[dict[int, dict[str, Any]], dict[int, float], set[int]]:
    """(orders, {order_id: linked broker fee}, consumed journal ids): each
    brokers_fee entry whose date equals a sell order's `issued` (placement or
    modification) belongs to that order, split by price x volume_remain when
    several orders share the second, capped per order at the paying
    character's broker rate x 1.05 (else the observed single-order rate,
    else fallback_broker_rate). An order keeps its first (issued, price), its
    fees' payer, and placed: its placement fee is among them."""
    fallback_broker_rate = _fallback_fee_rates(None)[1] if fallback_broker_rate is None else fallback_broker_rate
    consumed_journal_ids: set[int] = set()
    # order_id -> type, location, volume_total, prices, {issued: weight}
    orders: dict[int, dict[str, Any]] = {}
    for rec in order_records or []:
        order_id = _safe_int(getattr(rec, "order_id", None))
        issued = _parse_date(getattr(rec, "issued", None))
        price = _safe_float(getattr(rec, "price", None))
        if order_id is None or issued is None or not price or getattr(rec, "is_buy_order", None):
            continue
        order = orders.setdefault(int(order_id), {
            "type_id": _safe_int(getattr(rec, "type_id", None)), "location_id": None,
            "volume_total": 0, "prices": set(), "issues": {}, "first": None, "payer": None, "placed": False,
        })
        order["location_id"] = order["location_id"] or _safe_int(getattr(rec, "location_id", None))
        order["volume_total"] = max(order["volume_total"], _safe_int(getattr(rec, "volume_total", None)) or 0)
        order["prices"].add(round(float(price), 2))
        # Highest remain seen for an issue is the nearest to the fee (later daily snapshots have sold units).
        # A filled order from the order history has volume_remain 0: weigh it by volume_total.
        weight = float(price) * (_safe_int(getattr(rec, "volume_remain", None))
                                 or _safe_int(getattr(rec, "volume_total", None)) or 0)
        key = issued.replace(tzinfo=None)
        order["issues"][key] = max(order["issues"].get(key, 0.0), weight)
        if order["first"] is None or key < order["first"][0]:
            order["first"] = (key, float(price))

    orders_by_issued: dict[datetime, list[int]] = defaultdict(list)
    for order_id, order in orders.items():
        for issued in order["issues"]:
            orders_by_issued[issued].append(order_id)

    linked_fees: list[tuple[float, dict[int, float], int | None]] = []
    for fee_entry in brokers_fee_entries:
        fee_date = _parse_date(getattr(fee_entry, "date", None))
        sharing = orders_by_issued.get(fee_date.replace(tzinfo=None)) if fee_date else None
        if not sharing:
            continue
        fee_amount = abs(float(_safe_float(getattr(fee_entry, "amount", None)) or 0.0))
        linked_fees.append((fee_amount, {oid: orders[oid]["issues"][fee_date.replace(tzinfo=None)] for oid in sharing},
                            _safe_int(getattr(fee_entry, "first_party_id", None)), fee_date.replace(tzinfo=None)))
        journal_id = _safe_int(getattr(fee_entry, "wallet_journal_id", None))
        if journal_id is not None:
            consumed_journal_ids.add(int(journal_id))

    # One fee often pays a whole batch placed in the same second. When only part of the
    # batch is still known, cap each order at the paying character's broker rate (else the
    # corp's observed placement rate); the rest belongs to orders we no longer know.
    single_rates = [
        rate for fee_amount, weights, _payer, _issued in linked_fees
        if len(weights) == 1 and (weight := next(iter(weights.values()))) > 0
        and 0.006 <= (rate := fee_amount / weight) <= 0.05
    ]
    observed_rate = statistics.median(single_rates) if single_rates else fallback_broker_rate
    order_fee: dict[int, float] = defaultdict(float)
    for fee_amount, weights, payer, issued in linked_fees:
        rate = (broker_rate_by_character or {}).get(payer) or observed_rate
        total_weight = sum(weights.values())
        for oid, weight in weights.items():
            share = (min(fee_amount * weight / total_weight, weight * rate * 1.05) if total_weight > 0
                     else fee_amount / len(weights))
            order_fee[oid] += share
            order = orders[oid]
            order["payer"] = payer or order["payer"]
            if weight > 0 and issued == order["first"][0] and share >= _PLACEMENT_SHARE * weight * rate:
                order["placed"] = True

    return orders, dict(order_fee), consumed_journal_ids


def _matching_sell_orders(orders: dict[int, dict[str, Any]], order_ids: list[int], *, unit_price: float,
                          location_id: int | None, date: datetime) -> list[int]:
    """The linked sell orders (of the sale's type) a sale can have filled: same location, a known price of
    the order, after its first issue."""
    return [
        oid for oid in order_ids
        if (order := orders[oid])
        and (location_id is None or order["location_id"] is None or order["location_id"] == location_id)
        and round(unit_price, 2) in order["prices"]
        and date.replace(tzinfo=None) >= min(order["issues"])
    ]


def _parse_eve_date(date_str: Any) -> datetime | None:
    if date_str is None:
        return None
    if isinstance(date_str, datetime):
        return date_str
    try:
        return datetime.fromisoformat(str(date_str).replace("Z", "+00:00"))
    except ValueError:
        return None


def _observed_tax_rate(sell_transactions: list[Any], transaction_tax_entries: list[Any],
                       default_rate: float | None = None) -> float:
    """Corp sales tax rate: median |tax| / gross over context_id matches, else over each sell's
    nearest NULL-context tax within the fallback window when plausible (0.5%-8%), else default_rate."""
    default_rate = _fallback_fee_rates(None)[0] if default_rate is None else default_rate
    exact_by_ctx = {e.context_id: e for e in transaction_tax_entries if getattr(e, "context_id", None) is not None}
    null_ctx = sorted(
        ((d.replace(tzinfo=None), e) for e in transaction_tax_entries
         if getattr(e, "context_id", None) is None and (d := _parse_eve_date(e.date))),
        key=lambda item: item[0],
    )
    null_ctx_dates = [d for d, _ in null_ctx]
    exact: list[float] = []
    nearest: list[float] = []
    for tx in sell_transactions:
        gross = (_safe_float(getattr(tx, "unit_price", None)) or 0.0) * (_safe_int(getattr(tx, "quantity", None)) or 0)
        sell_date = _parse_eve_date(getattr(tx, "date", None))
        if gross <= 0 or sell_date is None:
            continue
        entry = exact_by_ctx.get(_safe_int(getattr(tx, "transaction_id", None)))
        if entry is not None:
            exact.append(abs(float(entry.amount)) / gross)
            continue
        sd = sell_date.replace(tzinfo=None)
        i = bisect.bisect_left(null_ctx_dates, sd)
        best = min(null_ctx[max(0, i - 1):i + 1], key=lambda item: abs((item[0] - sd).total_seconds()), default=None)
        if best is not None and abs((best[0] - sd).total_seconds()) <= _CORP_TAX_DATE_FALLBACK_WINDOW_SECONDS:
            rate = abs(float(best[1].amount)) / gross
            if 0.005 <= rate <= 0.08:
                nearest.append(rate)
    return statistics.median(exact or nearest) if (exact or nearest) else default_rate


def _corp_journal_fee_breakdown(
    *,
    gross_revenue: float,
    sell_date: datetime | None,
    sell_transaction_id: int | None = None,
    sell_division: int | None = None,
    brokers_fee_entries: list[Any],
    transaction_tax_entries: list[Any],
    used_journal_ids: set[int],
    pre_computed_broker_fee: float | None = None,
    expected_tax_rate: float | None = None,
    tax_rate_by_character: dict[int, float] | None = None,
    broker_rate_by_character: dict[int, float] | None = None,
    fallback_broker_rate: float | None = None,
    estimate_broker_fee: bool = False,
    entry_index: dict[Any, Any] | None = None,
) -> tuple[float, float, float, str, list[str]]:
    """Match corp sell transaction to its brokers_fee and transaction_tax journal entries.

    pre_computed_broker_fee: when set, this per-unit broker fee was already determined by
    proportionally splitting a multi-unit order's lump-sum broker_fee journal entry across
    all units in that order. It is used directly instead of date-proximity matching.

    For brokers_fee without pre_computed_broker_fee: date-proximity within
    ±_CORP_FEE_MATCH_WINDOW_SECONDS, only when fee / gross is at most the paying character's
    broker rate (else fallback_broker_rate) x 1.05.
    For transaction_tax: context_id exact match first; falls back to date proximity within
    ±_CORP_TAX_DATE_FALLBACK_WINDOW_SECONDS when context_id is NULL. With expected_tax_rate
    the fallback takes the entry whose amount is closest to gross x rate, and only within
    ±_CORP_TAX_RATE_TOLERANCE of that rate (sells in the same seconds must not swap taxes).
    The rate is the sales tax of the entry's paying character (first_party_id) when known.
    Each journal entry is consumed once (via used_journal_ids) to prevent double-matching.
    With estimate_broker_fee (a sale before the corp's order records) a sale without a broker fee
    pays gross x the seller's (the tax entry's payer) broker rate, else fallback_broker_rate.
    entry_index: a dict the caller keeps for one ledger run. The entries' dates are then parsed and
    sorted once, not once per sale (the matching was quadratic); the result is the same.
    """
    fallback_broker_rate = _fallback_fee_rates(None)[1] if fallback_broker_rate is None else fallback_broker_rate
    notes: list[str] = []
    gross = float(gross_revenue)
    cache = {} if entry_index is None else entry_index

    def _cached(kind: str, entries: list[Any], build: Any) -> Any:
        # Keyed by the list's id; the list is kept in the entry so its id is never reused.
        hit = cache.get((kind, id(entries)))
        if hit is None or hit[0] is not entries:
            hit = (entries, build(entries))
            cache[(kind, id(entries))] = hit
        return hit[1]

    def _dated(entries: list[Any]) -> tuple[list[datetime], list[tuple[datetime, int, Any]]]:
        rows = []
        for position, entry in enumerate(entries):
            entry_date = _parse_eve_date(entry.date)
            if entry_date:
                rows.append((entry_date.replace(tzinfo=None), position, entry))
        rows.sort(key=lambda row: (row[0], row[1]))
        return [row[0] for row in rows], rows

    def _in_window(entries: list[Any], window: int, division: int | None) -> list[tuple[float, Any]]:
        if not sell_date:
            return []
        sd = sell_date.replace(tzinfo=None)
        dates, rows = _cached("dated", entries, _dated)
        span = timedelta(seconds=window)
        candidates = rows[bisect.bisect_left(dates, sd - span):bisect.bisect_right(dates, sd + span)]
        found: list[tuple[float, Any]] = []
        for entry_date, _position, entry in sorted(candidates, key=lambda row: row[1]):  # the entries' own order
            if getattr(entry, "wallet_journal_id", None) in used_journal_ids:
                continue
            if division is not None and getattr(entry, "division", None) is not None:
                if entry.division != division:
                    continue
            delta = abs((entry_date - sd).total_seconds())
            if delta <= window:
                found.append((delta, entry))
        return found

    def _by_context(entries: list[Any]) -> dict[Any, list[Any]]:
        out: dict[Any, list[Any]] = {}
        for entry in entries:
            ctx = getattr(entry, "context_id", None)
            if ctx is not None:
                out.setdefault(ctx, []).append(entry)
        return out

    def by_context_null(entries: list[Any]) -> list[Any]:
        return _cached("null_context", entries,
                       lambda es: [e for e in es if getattr(e, "context_id", None) is None])

    def _find_by_date(entries: list[Any], window: int, division: int | None) -> Any | None:
        return min(_in_window(entries, window, division), key=lambda item: item[0], default=(None, None))[1]

    def _find_tax_entry(division: int | None) -> Any | None:
        # Try exact context_id match first
        if sell_transaction_id is not None:
            by_context = _cached("by_context", transaction_tax_entries, _by_context)
            for entry in by_context.get(sell_transaction_id, ()):
                if getattr(entry, "wallet_journal_id", None) in used_journal_ids:
                    continue
                if division is not None and getattr(entry, "division", None) is not None:
                    if entry.division != division:
                        continue
                ctx = getattr(entry, "context_id", None)
                if ctx == sell_transaction_id:
                    return entry
                # Entry has a non-null context_id that doesn't match — skip for date fallback
                if ctx is not None:
                    continue
                # context_id is NULL — eligible for date-proximity fallback (handled below)
        # Date-proximity fallback: only entries where context_id IS NULL are eligible —
        # entries with a non-null context_id that didn't match the exact-match pass above
        # belong to a different transaction and must not be attributed here.
        null_ctx_entries = by_context_null(transaction_tax_entries)
        if expected_tax_rate is None and tax_rate_by_character is None:
            return _find_by_date(null_ctx_entries, _CORP_TAX_DATE_FALLBACK_WINDOW_SECONDS, division)
        if gross <= 0:
            return None

        def _deviation(e: Any) -> float:
            rate = ((tax_rate_by_character or {}).get(_safe_int(getattr(e, "first_party_id", None)))
                    or expected_tax_rate or _fallback_fee_rates(None)[0])
            return abs(abs(float(_safe_float(getattr(e, "amount", None)) or 0.0)) / (gross * rate) - 1)

        entries = [e for _, e in _in_window(null_ctx_entries, _CORP_TAX_DATE_FALLBACK_WINDOW_SECONDS, division)]
        best = min(entries, key=_deviation, default=None)
        if best is None or _deviation(best) > _CORP_TAX_RATE_TOLERANCE:
            return None
        return best

    broker_fee = 0.0
    has_broker = False

    if pre_computed_broker_fee is not None:
        broker_fee = float(pre_computed_broker_fee)
        has_broker = True
    else:
        broker_entry = _find_by_date(brokers_fee_entries, _CORP_FEE_MATCH_WINDOW_SECONDS, sell_division)
        if broker_entry is not None:
            candidate_fee = abs(float(_safe_float(getattr(broker_entry, "amount", None)) or 0.0))
            # Reject the match when the implied broker rate is implausible — this prevents a large
            # broker fee (placed for an expensive item simultaneously) from being attributed to a
            # cheap-item sell that happens to be the nearest timestamp in the window.
            _min_r, _max_r = 0.003, _broker_rate_cap(broker_entry, broker_rate_by_character, fallback_broker_rate)
            rate_ok = gross <= 0 or (_min_r <= candidate_fee / gross <= _max_r)
            if rate_ok:
                eid = _safe_int(getattr(broker_entry, "wallet_journal_id", None))
                if eid is not None:
                    used_journal_ids.add(int(eid))
                broker_fee = candidate_fee
                has_broker = True
            else:
                notes.append(
                    f"Broker fee match rejected by rate check "
                    f"(fee={candidate_fee:.2f}, gross={gross:.2f}, "
                    f"rate={candidate_fee / gross:.4f} outside [{_min_r},{_max_r:.4f}])."
                )

    tax_entry = _find_tax_entry(sell_division)
    tax_fee = 0.0
    has_tax = False
    if tax_entry is not None:
        eid = _safe_int(getattr(tax_entry, "wallet_journal_id", None))
        if eid is not None:
            used_journal_ids.add(int(eid))
        tax_fee = abs(float(_safe_float(getattr(tax_entry, "amount", None)) or 0.0))
        has_tax = True

    if not has_broker and estimate_broker_fee and gross > 0:
        seller = _safe_int(getattr(tax_entry, "first_party_id", None)) if tax_entry is not None else None
        broker_fee = gross * ((broker_rate_by_character or {}).get(seller) or fallback_broker_rate)
        notes.append("No order records of the corporation this far back; the broker fee is estimated "
                     "from the seller's broker rate.")
        mode = "journal_plus_estimated_broker_fee" if has_tax else "estimated_market_fees"
    elif has_broker and has_tax:
        mode = "journal_matched"
    elif has_broker or has_tax:
        mode = "journal_partial"
        notes.append("Only one of broker fee or transaction tax was matched from the wallet journal.")
    else:
        notes.append("No matching wallet journal fee entries found for this corp sale; fees are not captured.")
        return 0.0, 0.0, gross, "gross_only", notes

    net_revenue = max(0.0, gross - broker_fee - tax_fee)
    return broker_fee, tax_fee, net_revenue, mode, notes


#: The fee capture modes of a sale whose fees were assumed (the character's skills unknown).
ASSUMED_FEE_CAPTURE_MODES = ("assumed_market_fees", "journal_plus_assumed_broker_fee")


def fee_inputs_fingerprint(raw_market_fees: Any, settings: market_fees.MarketFeeSettings) -> str:
    """The inputs of a character's fee estimate, as a string a ledger row
    keeps (fee_inputs): the seven industry/* fee settings, and the stored
    skills and standings (Jita 4-4) or, without them, why the fees are
    assumed. Equal fingerprints give equal fees."""
    payload = raw_market_fees
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except ValueError:
            payload = None
    jita = payload.get("jita_4_4") if isinstance(payload, dict) else None
    jita = jita if isinstance(jita, dict) else {}
    reason = market_fees.fees_from_stored_market_fees(raw_market_fees, settings)[2]
    return json.dumps({"settings": asdict(settings), "skills": jita.get("skills"), "standings": jita.get("standings"),
                       "assumed": reason}, sort_keys=True, default=str)


def _character_market_fees(raw_market_fees: Any, admin_settings: Any) -> tuple[float, float, str | None]:
    """(sales tax, broker fee, reason) for a character: from its stored
    skills and standings (Character.refresh_market_fees) with the current
    admin settings industry/*, through application.market_fees like the
    price suggestion (not the stored rates, which lag a settings change).
    Without known skills: the fees of an untrained character without
    standings (the highest) and the reason, starting "Fees assumed". A
    stored invalid fee setting raises AdminSettingInvalid naming it."""
    settings = market_fees.MarketFeeSettings.from_admin(admin_settings)
    sales_tax, broker_fee, reason = market_fees.fees_from_stored_market_fees(raw_market_fees, settings)
    return sales_tax, broker_fee, (reason[:1].upper() + reason[1:]) if reason else None


def _apply_estimated_market_fees(
    *,
    gross_revenue: float,
    sales_tax_amount: float,
    other_fees_amount: float,
    fee_capture_mode: str,
    notes: list[str],
    sales_tax_fraction: float | None,
    broker_fee_fraction: float | None,
    journal: CharacterWalletJournalModel | None,
    fee_reason: str | None = None,
) -> tuple[float, float, float, str, list[str]]:
    """The sale's fees with the estimates added: sales tax when no journal
    entry gives it, and the broker / order update fees. With `fee_reason`
    (the character's skills unknown, so the fractions are the assumed
    highest ones) the reason is noted once and the mode is an assumed one
    (ASSUMED_FEE_CAPTURE_MODES)."""
    normalized_notes = list(notes)
    normalized_sales_tax = float(max(0.0, sales_tax_amount))
    normalized_other_fees = float(max(0.0, other_fees_amount))
    normalized_mode = str(fee_capture_mode or "gross_only")
    estimated = "estimated_market_fees" if fee_reason is None else "assumed_market_fees"
    source = "the character market fee profile" if fee_reason is None else "assumed fees (see below)"
    applied = False

    if journal is None and sales_tax_fraction is not None and normalized_sales_tax <= 0.0:
        normalized_sales_tax = max(0.0, float(gross_revenue) * float(sales_tax_fraction))
        normalized_notes.append(f"Sales tax was estimated from {source}.")
        normalized_mode = estimated
        applied = True

    if broker_fee_fraction is not None and broker_fee_fraction > 0.0:
        estimated_broker_fee = max(0.0, float(gross_revenue) * float(broker_fee_fraction))
        if estimated_broker_fee > 0.0:
            normalized_other_fees += estimated_broker_fee
            normalized_notes.append(
                f"Broker / order update fees were estimated from {source}; exact relist history is not stored."
            )
            applied = True
            if normalized_mode == "journal_amount":
                normalized_mode = ("journal_plus_estimated_broker_fee" if fee_reason is None
                                   else "journal_plus_assumed_broker_fee")
            elif normalized_mode != estimated:
                normalized_mode = estimated

    if applied and fee_reason:
        normalized_notes.append(fee_reason)

    normalized_net_revenue = max(0.0, float(gross_revenue) - normalized_sales_tax - normalized_other_fees)
    return normalized_other_fees, normalized_sales_tax, normalized_net_revenue, normalized_mode, normalized_notes


def _confidence(*, priced_quantity: int, unpriced_quantity: int, fee_capture_mode: str) -> str:
    if unpriced_quantity > 0:
        return "Low"
    if fee_capture_mode in ASSUMED_FEE_CAPTURE_MODES:
        return "Low"   # the fees are the assumed highest ones (the character's skills unknown)
    if fee_capture_mode in ("journal_amount", "journal_matched", "journal_partial"):
        return "High"
    return "Medium"


def _normalize_untracked_payload(payload: dict[str, Any]) -> dict[str, Any]:
    normalized = dict(payload)
    source_mix = normalized.get("source_mix") or {}
    priced_quantity = int(normalized.get("priced_quantity") or 0)
    unpriced_quantity = int(normalized.get("unpriced_quantity") or 0)
    allocated_cost = float(normalized.get("allocated_cost") or 0.0)
    net_revenue = _safe_float(normalized.get("net_revenue"))

    if unpriced_quantity > 0 and normalized.get("realized_profit") is None and net_revenue is not None:
        # A row built while untracked sales got no profit: read it with the cost-0 rule, no rebuild needed.
        normalized["realized_profit"] = float(net_revenue) - allocated_cost
        normalized["realized_margin_fraction"] = market_fees.margin(float(net_revenue), allocated_cost)
    if source_mix or priced_quantity > 0 or unpriced_quantity <= 0:
        return normalized

    normalized["source_mix"] = {
        ASSET_SOURCE_UNTRACKED: {
            "quantity": int(unpriced_quantity),
            "cost": float(allocated_cost),
        }
    }

    allocation_details = normalized.get("allocation_details") or []
    if not allocation_details:
        normalized["allocation_details"] = [
            {
                "source": ASSET_SOURCE_UNTRACKED,
                "quantity": int(unpriced_quantity),
                "unit_cost": None,
                "total_cost": float(allocated_cost),
                "acquisition_date": None,
                "reference_id": None,
                "reference_type": "untracked_inventory",
            }
        ]

    return normalized


class _BaseRealizedProfitLedgerService:
    owner_id_field: str
    ledger_model: Any
    transaction_model: Any
    industry_job_model: Any
    owner_model: Any

    def __init__(self, *, app_session: Any, sde_session: Any, market_prices: list[dict[str, Any]] | None = None,
                 admin_settings: Any = None):
        self._app_session = app_session
        self._sde_session = sde_session
        self._market_prices = market_prices or []
        # The admin settings industry/* of the fee estimates, read at each rebuild (None: the schema defaults).
        self._admin_settings = admin_settings

    def rebuild(self, *, owner_id: int | None = None) -> list[dict[str, Any]]:
        owner_ids = [int(owner_id)] if owner_id is not None else self.owner_ids()

        persisted_rows: list[Any] = []
        for current_owner_id in owner_ids:
            # One transaction per owner: a failure rolls back its deleted ledger rows and
            # re-priced jobs and asset history, so no later commit saves half a rebuild.
            try:
                owner_rows = self._rebuild_owner(owner_id=int(current_owner_id))
                self._app_session.commit()
            except BaseException:
                self._app_session.rollback()
                raise
            persisted_rows.extend(owner_rows)
        return [self._serialize_row(row) for row in persisted_rows]

    def owner_ids(self) -> list[int]:
        """Every owner a rebuild of all owners covers."""
        return [int(getattr(row, self.owner_id_field)) for row in self._app_session.query(self.owner_model).all()]

    def stale_resolved_cost_owner_ids(self, rows: list[dict[str, Any]]) -> set[int]:
        """The owners with a row whose lower-bound reason no longer matches
        its industry job's (the job was re-snapshotted, e.g. once the
        overview published its decryptor choices): rebuilt on read."""
        current: dict[int, str] | None = None
        stale: set[int] = set()
        for row in rows:
            owner_id = _safe_int(row.get(self.owner_id_field))
            if owner_id is None or owner_id in stale:
                continue
            for entry in row.get("allocation_details") or []:
                if not isinstance(entry, dict) or not entry.get("cost_unknown_reason"):
                    continue
                if entry.get("reference_type") != "industry_job":
                    continue
                if current is None:
                    current = self._load_cost_unknown_reason_by_job_id()
                if current.get(int(_safe_int(entry.get("reference_id")) or 0)) != entry.get("cost_unknown_reason"):
                    stale.add(int(owner_id))
                    break
        return stale | self._stale_cost_basis_owner_ids(rows, skip=stale)

    def _stale_cost_basis_owner_ids(self, rows: list[dict[str, Any]], *, skip: set[int]) -> set[int]:
        """The owners with a row whose lot cost changed since it was built:
        an allocation's `cost_basis` against its job's current unit_build_cost
        or its blended lot's current stamped cost. Only the jobs and asset
        history rows the rows name are read. A job-referenced or blended
        allocation without a basis (a ledger built before it was recorded)
        is stale once."""
        stale: set[int] = set()
        job_bases: list[tuple[int, int, Any]] = []
        history_bases: list[tuple[int, int, Any]] = []
        for row in rows:
            owner_id = _safe_int(row.get(self.owner_id_field))
            if owner_id is None or owner_id in skip or owner_id in stale:
                continue
            for entry in row.get("allocation_details") or []:
                if not isinstance(entry, dict):
                    continue
                job_id = _safe_int(entry.get("reference_id"))
                is_job = entry.get("reference_type") == "industry_job" and bool(job_id)
                history_id = _safe_int(entry.get("asset_history_id"))
                if (is_job or history_id is not None or self._needs_cost_basis(entry)) and "cost_basis" not in entry:
                    stale.add(int(owner_id))
                    break
                if is_job:
                    job_bases.append((int(owner_id), int(job_id), entry.get("cost_basis")))
                elif history_id is not None:
                    history_bases.append((int(owner_id), int(history_id), entry.get("cost_basis")))
        if job_bases:
            current = self._load_job_unit_cost_by_job_id(job_ids={job_id for _, job_id, _ in job_bases})
            stale |= {o for o, job_id, basis in job_bases if not _same_cost(current.get(job_id), basis)}
        if history_bases:
            current_history = self._current_asset_history_unit_costs({h for _, h, _ in history_bases})
            stale |= {o for o, h, basis in history_bases if not _same_cost(current_history.get(h), basis)}
        return stale

    def _needs_cost_basis(self, entry: dict[str, Any]) -> bool:
        """An allocation that should carry a cost basis beyond the job
        references (the corp's blended transfer lots)."""
        return False

    def _current_asset_history_unit_costs(self, history_ids: set[int]) -> dict[int, float | None]:
        """{asset history row id: its current acquisition_unit_cost}; the
        owner kinds with blended lots override it."""
        return {}

    def list_rows(self, *, owner_id: int | None = None) -> list[dict[str, Any]]:
        query = self._app_session.query(self.ledger_model)
        if owner_id is not None:
            query = query.filter(getattr(self.ledger_model, self.owner_id_field) == int(owner_id))
        rows = query.order_by(self.ledger_model.date.desc(), self.ledger_model.transaction_id.desc()).all()
        return [_normalize_untracked_payload(self._serialize_row(row)) for row in rows]

    def _walkable_lots(self, lots_by_type: Mapping[int, list[FifoLot]]) -> dict[int, list[FifoLot]]:
        """The owner's open lots minus the pilot residuals (held_by_character_id) that pilot
        still holds: per pilot and type, its oldest residual units up to its current on-hand
        quantity are its own, as its own replay's FIFO prices them. Residual units beyond what the pilot
        holds left it by a route no stamp recorded and stay in the walk. A pilot also holds the
        units left on its own (non-corp) open sell orders. One asset and one order query."""
        pilots = {int(lot.held_by_character_id) for lots in lots_by_type.values() for lot in lots
                  if lot.held_by_character_id is not None}
        if not pilots:
            return {int(type_id): list(lots) for type_id, lots in lots_by_type.items()}
        held: dict[tuple[int, int], int] = {
            (int(character_id), int(type_id)): int(quantity or 0)
            for character_id, type_id, quantity in self._app_session.query(
                CharacterAssetsModel.character_id, CharacterAssetsModel.type_id,
                func.sum(CharacterAssetsModel.quantity),
            ).filter(CharacterAssetsModel.character_id.in_(pilots), CharacterAssetsModel.quantity > 0)
            .group_by(CharacterAssetsModel.character_id, CharacterAssetsModel.type_id)
        }
        for character_id, type_id, quantity in self._app_session.query(
                CharacterMarketOrdersModel.character_id, CharacterMarketOrdersModel.type_id,
                func.sum(CharacterMarketOrdersModel.volume_remain),
        ).filter(CharacterMarketOrdersModel.character_id.in_(pilots),
                 CharacterMarketOrdersModel.is_corporation.isnot(True),
                 CharacterMarketOrdersModel.is_buy_order.isnot(True),
                 CharacterMarketOrdersModel.volume_remain > 0,
                 ).group_by(CharacterMarketOrdersModel.character_id, CharacterMarketOrdersModel.type_id):
            key = (int(character_id), int(type_id))
            held[key] = held.get(key, 0) + int(quantity or 0)
        out: dict[int, list[FifoLot]] = {}
        for type_id, lots in lots_by_type.items():
            kept: list[FifoLot] = []
            # shortcut: the pilot's own walk can start on non-residual lots of its queue (units still in its
            # ledger the corp never saw), so it may price fewer residual units than it holds; skipping the
            # oldest residuals up to the held count matches it only when its queue is residuals first.
            # Upgrade by skipping exactly the residual units the pilot's fifo_unit_costs walk takes.
            for lot in lots:  # oldest first: the pilot's own FIFO prices its oldest units
                if lot.held_by_character_id is not None:
                    key = (int(lot.held_by_character_id), int(type_id))
                    skipped = min(int(lot.quantity or 0), held.get(key, 0))
                    if skipped:
                        held[key] -= skipped
                        lot = replace(lot, quantity=int(lot.quantity or 0) - skipped)
                kept.append(lot)
            out[int(type_id)] = kept
        return out

    def next_fifo_unit_costs(self, *, owner_id: int) -> dict[int, tuple[float | None, str]]:
        """{type_id: (unit cost of its oldest lot still open after replaying
        every buy, build, sale and job input, short source label)} from one
        replay of the owner; (None, reason) when that lot has no cost. Types
        with an empty queue are left out. A pilot residual the pilot still
        holds is no lot of the owner (_walkable_lots). Read-only: no ledger rows."""
        out: dict[int, tuple[float | None, str]] = {}
        for type_id, lots in self._walkable_lots(self._replay_owner(owner_id=int(owner_id))["lots_by_type"]).items():
            head = next((lot for lot in lots if int(lot.quantity or 0) > 0), None)
            if head is None:
                continue
            if _safe_float(head.unit_price) is None or float(head.unit_price) <= 0:
                out[int(type_id)] = (None, f"fifo: oldest lot of type {int(type_id)} has no cost")
            elif head.reference_id is not None:
                out[int(type_id)] = (float(head.unit_price), "fifo: {} {}".format(
                    str(head.reference_type or head.source).replace("_", " "), int(head.reference_id)))
            else:
                out[int(type_id)] = (float(head.unit_price), f"fifo: {head.source or 'unknown'}")
        return out

    def fifo_unit_costs(
        self, *, owner_id: int, quantities: Mapping[int, int],
    ) -> dict[int, tuple[float | None, str, int]]:
        """{type_id: (quantity-weighted unit cost of the oldest quantities[type_id] open
        units, over the priced ones, short label, priced units)} from one replay of the
        owner; (None, reason, 0) when none of them is priced. A pilot residual the pilot
        still holds is skipped (_walkable_lots). Read-only: no ledger rows."""
        lots_by_type = self._walkable_lots(self._replay_owner(owner_id=int(owner_id))["lots_by_type"])
        out: dict[int, tuple[float | None, str, int]] = {}
        for type_id, quantity in quantities.items():
            remaining, total_cost, priced = int(quantity), 0.0, 0
            for lot in lots_by_type.get(int(type_id)) or []:
                if remaining <= 0:
                    break
                take = min(remaining, int(lot.quantity or 0))
                if take <= 0:
                    continue
                remaining -= take
                unit_price = _safe_float(lot.unit_price)
                if unit_price is not None and unit_price > 0:
                    total_cost += take * unit_price
                    priced += take
            out[int(type_id)] = ((total_cost / priced, f"fifo: {priced} of {int(quantity)} units priced", priced)
                                 if priced else (None, f"fifo: no priced open lot of type {int(type_id)}", 0))
        return out

    def _facility_reductions(self, job: Any) -> tuple[float, ...] | None:
        """(structure, rig) material reductions of the industry profile for the job's
        facility, as the daily planner applies them (facility_bonus.sub_job_facility_reductions
        for the job's product); None when no profile names the facility (ME only then)."""
        from eve_online_industry_tracker.application.daily_planner import facility_bonus

        facility_id = _safe_int(getattr(job, "facility_id", None))
        owner = _safe_int(getattr(job, "character_id", None)) or _safe_int(getattr(job, "installer_id", None))
        product_type_id = int(_safe_int(getattr(job, "product_type_id", None)) or 0)
        cache: dict[tuple, Any] = self.__dict__.setdefault("_facility_reduction_cache", {})
        key = (facility_id, owner, product_type_id)
        if key not in cache:
            profile = self._facility_profile(facility_id, owner) if facility_id else None
            if profile is None:
                cache[key] = None
            else:
                # The product's rig groups matter only for a manufacturing material rig.
                entry = self._product_entry(product_type_id) if _has_material_rigs(profile) else None
                bonuses = facility_bonus.sub_job_facility_reductions(profile, entry)
                cache[key] = (bonuses["structure_material_reduction"], bonuses["rig_material_reduction"])
        return cache[key]

    def _facility_profile(self, facility_id: int, owner: int | None) -> dict[str, Any] | None:
        """The industry profile payload for a facility (the owner's own first): its
        columns, its rigs' SDE effects and its system's security, the parts the
        producer's material reduction reads. Built once per (facility, owner) per service."""
        payloads: dict[tuple[int, int | None], Any] = self.__dict__.setdefault("_facility_profile_payloads", {})
        if (int(facility_id), owner) not in payloads:
            payloads[(int(facility_id), owner)] = self._build_facility_profile(facility_id, owner)
        return payloads[(int(facility_id), owner)]

    def _build_facility_profile(self, facility_id: int, owner: int | None) -> dict[str, Any] | None:
        profiles: dict[int, list[Any]] = self.__dict__.get("_profiles_by_facility")
        if profiles is None:
            profiles = defaultdict(list)
            for row in self._app_session.query(IndustryProfilesModel).order_by(IndustryProfilesModel.id).all():
                for place in {_safe_int(row.facility_id), _safe_int(row.location_id)} - {None}:
                    profiles[int(place)].append(row)
            self._profiles_by_facility = profiles
        rows = sorted(profiles.get(int(facility_id), []), key=lambda row: row.character_id != owner)
        if not rows:
            return None
        row = rows[0]
        payload: dict[str, Any] = {c.name: getattr(row, c.name) for c in IndustryProfilesModel.__table__.columns}
        rig_ids = [t for t in (row.rig_slot0_type_id, row.rig_slot1_type_id, row.rig_slot2_type_id) if t]
        if rig_ids and self._sde_session is not None:
            try:
                payload["structure_rigs"] = [
                    {"type_id": rig.get("type_id"), "effects": rig.get("effects") or [],
                     "security_multipliers": rig.get("security_multipliers")}
                    for rig in get_rig_effects_for_type_ids(self._sde_session, rig_ids)
                ]
            except SdeIndustryDataMissing as exc:
                logger.warning("Ledger job inputs: no rig effects for profile %s (%s); no rig bonus", row.id, exc)
            if row.system_id:
                system = self._sde_session.query(MapSolarSystems).filter_by(id=int(row.system_id)).first()
                if system is not None:
                    payload["system_security_status"] = system.securityStatus
                    payload["system_region_id"] = system.regionID
        return payload

    def _product_entry(self, type_id: int) -> dict[str, Any] | None:
        """The product's SDE type entry (its group and category: the rig groups that cover
        it), from the batch _prefetch_product_entries read (one lookup when it did not)."""
        entries: dict[int, Any] = self.__dict__.setdefault("_product_entries", {})
        if type_id and int(type_id) not in entries:
            self._prefetch_product_entries({int(type_id)})
        return entries.get(int(type_id)) if type_id else None

    def _prefetch_product_entries(self, type_ids: set[int]) -> None:
        """Read the SDE type entries of `type_ids` not read yet, in one lookup."""
        entries: dict[int, Any] = self.__dict__.setdefault("_product_entries", {})
        missing = sorted(int(t) for t in type_ids if t and int(t) not in entries)
        if missing:
            found = get_type_data(self._sde_session, "en", missing)
            entries.update({t: found.get(t) for t in missing})

    def _input_market_price(
        self, type_id: int, job: Any, market_price_map: dict[int, float],
        memo: dict[tuple[int, str], float | None],
    ) -> float | None:
        """The market fallback for job input units the queue did not hold, as the job
        sync prices uncovered inputs: the stored daily close on or before the job's start
        (backfill_historical_market_costs), else the current market price, else the unit
        cost the job already recorded for that input (its own market estimate once the
        ledger priced it); None when there is none."""
        day = str(getattr(job, "start_date", None) or "")[:10]
        key = (int(type_id), day)
        if key not in memo:
            price = stored_market_price_on_date(
                app_session=self._app_session, type_id=int(type_id), target_date=day) if day else None
            memo[key] = price if price is not None else market_price_map.get(int(type_id))
        if memo[key] is not None:
            return memo[key]
        recorded = (getattr(job, "historical_input_costs", None) or {}).get(str(int(type_id)))
        if not isinstance(recorded, dict):
            return None
        if recorded.get("source") == LEDGER_FIFO_SOURCE:
            estimates = [lot for lot in recorded.get("lots") or [] if lot.get("source") == LEDGER_MARKET_ESTIMATE]
            return _safe_float(estimates[0].get("unit_cost")) if estimates else None
        price = _safe_float(recorded.get("unit_cost"))
        return price if price is not None and price > 0 else None

    def _load_blueprints(self, blueprint_type_ids: set[int | None]) -> dict[int, Any]:
        """{blueprintTypeID: SDE row} in one query per chunk, kept per service (static SDE data)."""
        cache: dict[int, Any] = self.__dict__.setdefault("_blueprint_cache", {})
        ids = sorted(i for i in blueprint_type_ids if i and i not in cache) if self._sde_session is not None else []
        out = cache
        for start in range(0, len(ids), _SQL_IN_CHUNK):
            for bp in self._sde_session.query(Blueprints).filter(
                    Blueprints.blueprintTypeID.in_(ids[start:start + _SQL_IN_CHUNK])).all():
                out[int(bp.blueprintTypeID)] = bp
        return out

    def _replay_owner(
        self, *, owner_id: int, _opening_job_costs: dict[int, float] | None = None, _pass: int = 1,
    ) -> dict[str, Any]:
        """Replay the owner's events per item in (date, id) order through one
        FIFO queue: buys, finished jobs and asset-history lots fill it; sales
        and industry job inputs (taken when the job starts) drain it, oldest
        first. Returns the queues left (`lots_by_type`), each sale with its
        allocation (`sales`, in order) and the job-input counts (`inputs`).
        Writes nothing."""
        wallet_transactions = self._load_wallet_transactions(owner_id=int(owner_id))
        industry_jobs = self._load_industry_jobs(owner_id=int(owner_id))
        asset_history_lots = self._load_asset_history_lots(owner_id=int(owner_id))

        # A lot that points at an industry job is priced from the job's
        # current unit_build_cost, not the cost stamped when the lot was
        # written: a job re-snapshotted since (the decryptor re-snapshot, a
        # later job refresh) would otherwise leave the lot at a stale lower
        # bound with its reason gone. Jobs priced in this replay (or, for the
        # corp, in the character replays of the merge) overlay these maps.
        job_unit_cost_by_job_id = self._load_job_unit_cost_by_job_id()
        cost_unknown_reason_by_job_id = self._load_cost_unknown_reason_by_job_id()
        uncancelled_excess = self._merge_character_lots(
            asset_history_lots, job_unit_cost_by_job_id, cost_unknown_reason_by_job_id)
        asset_history_lots = {
            type_id: [_reprice_job_lot(lot, job_unit_cost_by_job_id) for lot in lots]
            for type_id, lots in asset_history_lots.items()
        }

        lots_by_type: dict[int, list[FifoLot]] = {}
        events_by_type: dict[int, list[dict[str, Any]]] = {}
        for tx in wallet_transactions:
            type_id = _safe_int(getattr(tx, "type_id", None))
            quantity = _safe_int(getattr(tx, "quantity", None))
            if not type_id or type_id <= 0 or not quantity or quantity <= 0:
                continue
            is_buy = getattr(tx, "is_buy", None)
            if is_buy is None:
                continue
            events_by_type.setdefault(int(type_id), []).append(
                {
                    "kind": "buy" if bool(is_buy) else "sell",
                    "dt": _parse_date(getattr(tx, "date", None)),
                    "sort_id": int(_safe_int(getattr(tx, "transaction_id", None)) or 0),
                    "tx": tx,
                }
            )

        market_price_map = ccp_value_map(self._market_prices, "valuation")
        for job in industry_jobs:
            lot = completed_job_output_lot(job, sde_session=self._sde_session, market_price_map=market_price_map)
            if lot is None:
                continue
            quantity, unit_cost = lot
            product_type_id = int(getattr(job, "product_type_id"))
            completed_date = getattr(job, "completed_date", None) or getattr(job, "end_date", None)
            events_by_type.setdefault(int(product_type_id), []).append(
                {
                    "kind": "job",
                    "dt": _parse_date(completed_date),
                    "sort_id": int(_safe_int(getattr(job, "job_id", None)) or 0),
                    "job": job,
                    "quantity": int(quantity),
                    "unit_cost": float(unit_cost),
                }
            )

        # Inputs leave when the job starts, from the same queue a sale takes from.
        manufacturing_jobs = [job for job in industry_jobs if is_manufacturing_job(job)]
        blueprints = self._load_blueprints({_safe_int(getattr(job, "blueprint_type_id", None)) for job in manufacturing_jobs})
        # The products whose rig coverage a facility's material rig needs, in one SDE lookup.
        self._prefetch_product_entries({
            int(_safe_int(job.product_type_id) or 0) for job in manufacturing_jobs
            if (profile := self._facility_profile(
                _safe_int(job.facility_id) or 0,
                _safe_int(getattr(job, "character_id", None)) or _safe_int(getattr(job, "installer_id", None))))
            and _has_material_rigs(profile)
        })
        me_only_jobs = 0
        for job in manufacturing_jobs:
            start_date = _parse_date(getattr(job, "start_date", None))
            if start_date is None:
                continue
            facility_reductions = self._facility_reductions(job)
            job_inputs = industry_job_input_quantities(
                job, sde_session=self._sde_session, blueprints=blueprints, facility_reductions=facility_reductions or ())
            if job_inputs and facility_reductions is None:
                me_only_jobs += 1
            for input_type_id, input_quantity in job_inputs.items():
                events_by_type.setdefault(int(input_type_id), []).append(
                    {
                        "kind": "consume",
                        "dt": start_date,
                        "sort_id": int(_safe_int(getattr(job, "job_id", None)) or 0),
                        "job": job,
                        "quantity": int(input_quantity),
                    }
                )

        for ah_type_id, ah_lots in asset_history_lots.items():
            for lot in ah_lots:
                events_by_type.setdefault(int(ah_type_id), []).append(
                    {
                        "kind": "asset_history",
                        "dt": _parse_date(lot.acquisition_date),
                        "sort_id": 0,
                        "lot": lot,
                    }
                )

        # draws: {(type_id, reference_type, reference_id): units} the job inputs took per lot.
        inputs: dict[str, Any] = {"jobs": set(), "drained": 0, "untracked": 0, "draws": defaultdict(int),
                                  "me_only_jobs": me_only_jobs}
        # One timeline over every item: a job's inputs (drawn at its start) are priced before
        # its product lot enters (at its completion), so a later job that consumes that
        # product sees the recomputed cost.
        timeline: list[tuple[float, int, int, int, dict[str, Any]]] = []
        opening_job_costs_used: dict[int, float] = {}
        for type_order, (type_id, events) in enumerate(events_by_type.items()):
            events.sort(key=lambda item: (_event_ts(item.get("dt")), int(item.get("sort_id") or 0)))
            opening_lot = _opening_inventory_lot(events, _opening_job_costs, opening_job_costs_used)
            lots_by_type.setdefault(int(type_id), [])
            if opening_lot is not None:
                lots_by_type[int(type_id)].append(opening_lot)
            timeline.extend((_event_ts(event.get("dt")), int(event.get("sort_id") or 0), type_order, position, event)
                            for position, event in enumerate(events))
        timeline.sort(key=lambda item: item[:4])
        type_ids = list(events_by_type)
        # job_id -> {"job": job, "types": {type_id: {"quantity", "lots"}}}: what each job's inputs drew.
        job_inputs: dict[int, dict[str, Any]] = {}
        repriced: dict[int, tuple[Any, dict[str, Any]]] = {}
        sales_by_type: dict[int, list[tuple[Any, dict[str, Any]]]] = defaultdict(list)
        fallback_prices: dict[tuple[int, str], float | None] = {}
        unpriced_jobs: set[int] = set()

        def _reprice(job: Any, output_quantity: int) -> float | None:
            job_id = int(_safe_int(getattr(job, "job_id", None)) or 0)
            drawn = job_inputs.get(job_id)
            if drawn is None or output_quantity <= 0:
                return None
            if any(lot["source"] == "unpriced" for detail in drawn["types"].values() for lot in detail["lots"]):
                # Never price an input at 0: a job with an input no lot or market prices keeps its cost.
                unpriced_jobs.add(job_id)
                return None
            fields = ledger_job_cost(job, drawn["types"], output_quantity)
            repriced[job_id] = (job, fields)
            job_unit_cost_by_job_id[job_id] = fields["unit_build_cost"]
            reason = job_cost_reason(job, fields["materials_cost_lower_bound_reason"])
            if reason:
                cost_unknown_reason_by_job_id[job_id] = reason
            else:
                cost_unknown_reason_by_job_id.pop(job_id, None)
            return fields["unit_build_cost"]

        for _ts, _sort_id, type_order, _position, event in timeline:
                type_id = type_ids[type_order]
                lots = lots_by_type[int(type_id)]
                kind = str(event.get("kind") or "")
                if kind == "buy":
                    tx = event.get("tx")
                    unit_price = _safe_float(getattr(tx, "unit_price", None))
                    quantity = _safe_int(getattr(tx, "quantity", None)) or 0
                    if unit_price is None or unit_price <= 0 or quantity <= 0:
                        continue
                    _append_lot(
                        lots_by_type,
                        type_id=int(type_id),
                        lot=FifoLot(
                            quantity=int(quantity),
                            unit_price=float(unit_price),
                            acquisition_date=getattr(tx, "date", None),
                            reference_id=_safe_int(getattr(tx, "transaction_id", None)),
                            reference_type="wallet_transaction",
                            source=ASSET_SOURCE_MARKET_BUY,
                        ),
                    )
                    continue

                if kind == "job":
                    job = event.get("job")
                    quantity = _safe_int(event.get("quantity")) or 0
                    recomputed = _reprice(job, quantity)
                    unit_cost = recomputed if recomputed is not None else _safe_float(event.get("unit_cost"))
                    if unit_cost is None or unit_cost <= 0 or quantity <= 0:
                        continue
                    _append_lot(
                        lots_by_type,
                        type_id=int(type_id),
                        lot=FifoLot(
                            quantity=int(quantity),
                            unit_price=float(unit_cost),
                            acquisition_date=getattr(job, "completed_date", None) or getattr(job, "end_date", None),
                            reference_id=_safe_int(getattr(job, "job_id", None)),
                            reference_type="industry_job",
                            source=ASSET_SOURCE_INDUSTRY_BUILD,
                        ),
                    )
                    continue

                if kind == "asset_history":
                    lot = event.get("lot")
                    if lot is not None:
                        _append_lot(lots_by_type, type_id=int(type_id), lot=lot)
                    continue

                if kind == "consume":
                    # Like a sale, without a row; units beyond the queue came from untracked stock.
                    taken = _consume_lots(lots, quantity=int(event["quantity"]))
                    inputs["jobs"].add(int(event["sort_id"]))
                    inputs["drained"] += int(taken["priced_quantity"])
                    inputs["untracked"] += int(taken["unpriced_quantity"])
                    for entry in taken["allocations"]:
                        if entry["reference_id"] is not None:
                            inputs["draws"][(int(type_id), entry["reference_type"], int(entry["reference_id"]))] += int(entry["quantity"])
                    job = event["job"]
                    drawn_lots = [
                        {key: entry.get(key) for key in (
                            "quantity", "unit_cost", "total_cost", "source", "reference_type", "reference_id",
                            "acquisition_date")}
                        for entry in taken["allocations"]
                    ]
                    # Opening-lot units a job takes are priced like untracked units (the market
                    # on its start date), not at the lot's first known cost; sales keep that cost.
                    for drawn_lot in drawn_lots:
                        if drawn_lot["source"] == ASSET_SOURCE_OPENING_INVENTORY:
                            price = self._input_market_price(int(type_id), job, market_price_map, fallback_prices)
                            drawn_lot.update({
                                "unit_cost": price,
                                "total_cost": float(price) * int(drawn_lot["quantity"]) if price else 0.0,
                                "source": LEDGER_MARKET_ESTIMATE if price else "unpriced",
                            })
                    if taken["unpriced_quantity"]:
                        untracked = int(taken["unpriced_quantity"])
                        price = self._input_market_price(int(type_id), job, market_price_map, fallback_prices)
                        drawn_lots.append({
                            "quantity": untracked, "unit_cost": price,
                            "total_cost": float(price) * untracked if price else 0.0,
                            "source": LEDGER_MARKET_ESTIMATE if price else "unpriced",
                            "reference_type": None, "reference_id": None, "acquisition_date": None,
                        })
                    job_inputs.setdefault(int(event["sort_id"]), {"job": job, "types": {}})["types"][int(type_id)] = {
                        "quantity": int(event["quantity"]), "lots": drawn_lots}
                    continue

                if kind != "sell":
                    continue

                tx = event.get("tx")
                quantity = _safe_int(getattr(tx, "quantity", None)) or 0
                if quantity <= 0:
                    continue
                allocation = _consume_lots(
                    lots, quantity=int(quantity), cost_unknown_reason_by_job_id=cost_unknown_reason_by_job_id,
                )
                _with_cost_basis(allocation["allocations"], job_unit_cost_by_job_id)
                if int(allocation["unpriced_quantity"]) > 0:
                    slot = allocation["by_source"].setdefault(ASSET_SOURCE_UNTRACKED, {"quantity": 0, "cost": 0.0})
                    slot["quantity"] = int(slot.get("quantity") or 0) + int(allocation["unpriced_quantity"])
                    slot["cost"] = float(slot.get("cost") or 0.0)
                    allocation["allocations"].append(
                        {
                            "source": ASSET_SOURCE_UNTRACKED,
                            "quantity": int(allocation["unpriced_quantity"]),
                            "unit_cost": None,
                            "total_cost": 0.0,
                            "acquisition_date": None,
                            "reference_id": None,
                            "reference_type": "untracked_inventory",
                        }
                    )
                sales_by_type[int(type_id)].append((tx, allocation))

        # A job without a product lot here (still running, or no cost to queue) is priced too.
        for job_id, drawn in job_inputs.items():
            if job_id not in repriced and job_id not in unpriced_jobs:
                _reprice(drawn["job"], int(_safe_int(getattr(drawn["job"], "output_quantity", None)) or 0))
        # An opening lot priced from a job this replay re-priced is replayed at the job's new
        # cost (a fixed point: the next rebuild then prices it the same). Only sales carry
        # that cost: job inputs from an opening lot are priced at the market.
        moved = {job_id: repriced[job_id][1]["unit_build_cost"] for job_id, cost in opening_job_costs_used.items()
                 if job_id in repriced and not _same_cost(cost, repriced[job_id][1]["unit_build_cost"])}
        if moved and _pass < 4:
            return self._replay_owner(
                owner_id=int(owner_id), _opening_job_costs={**(_opening_job_costs or {}), **moved}, _pass=_pass + 1)
        if moved:
            logger.warning(
                "%s %s ledger: opening lots priced from %d re-priced job(s) did not settle after %d passes; "
                "their sales keep the last pass's cost", self.owner_id_field, int(owner_id), len(moved), _pass)
        # The sales in the per-item order the ledger rows always had.
        sales = [sale for type_id in type_ids for sale in sales_by_type.get(int(type_id), [])]

        return {"lots_by_type": lots_by_type, "sales": sales, "inputs": inputs,
                "uncancelled_excess": uncancelled_excess, "repriced": repriced, "unpriced_jobs": unpriced_jobs}

    def _persist_job_costs(self, replay: dict[str, Any]) -> None:
        """Write the replay's job costs to the job rows (the Industry pages, the
        planner feedback and Market Orders read them); a re-costed character job
        re-stamps the blended corp transfer lots of its type."""
        restamp_types: set[int] = set()
        for job, fields in replay["repriced"].values():
            if not _same_cost(getattr(job, "unit_build_cost", None), fields["unit_build_cost"]) and isinstance(
                    job, CharacterIndustryJobsModel):
                restamp_types.add(int(job.product_type_id))
            for field_name, value in fields.items():
                setattr(job, field_name, value)
        self._app_session.flush()
        self._restamp_keyed_history({job_id: fields["unit_build_cost"] for job_id, (_, fields) in replay["repriced"].items()})
        if restamp_types:
            from eve_online_industry_tracker.application.characters.corp_transfer_costs import (
                restamp_blended_corp_transfer_lots,
            )
            restamp_blended_corp_transfer_lots(self._app_session, sorted(restamp_types))
        if replay["repriced"] or replay["unpriced_jobs"]:
            logger.info("%s ledger: priced %d industry job(s) from the FIFO replay; %d kept their cost "
                        "(an input with no lot and no market price)",
                        self.owner_id_field, len(replay["repriced"]), len(replay["unpriced_jobs"]))

    def _restamp_keyed_history(self, unit_cost_by_job_id: dict[int, float | None]) -> None:
        """The corp and character asset history rows that name a re-priced job carry its
        new cost (readers of acquisition_unit_cost, e.g. the job sync's input lookup, then
        see the ledger's costs). Rows already at that cost are left alone."""
        wanted = {int(job_id): float(unit) for job_id, unit in unit_cost_by_job_id.items() if unit}
        if not wanted:
            return
        job_ids = sorted(wanted)
        for model in (CorporationAssetHistoryModel, CharacterAssetHistoryModel):
            rows = [
                row
                for start in range(0, len(job_ids), _SQL_IN_CHUNK)
                for row in self._app_session.query(model.id, model.acquisition_reference_id, model.quantity,
                                                   model.acquisition_unit_cost)
                .filter(model.acquisition_reference_type == "industry_job",
                        model.acquisition_reference_id.in_(job_ids[start:start + _SQL_IN_CHUNK]))
                .all()
            ]
            updates = [
                {"id": row_id, "acquisition_unit_cost": wanted[int(job_id)],
                 "acquisition_total_cost": wanted[int(job_id)] * float(quantity or 0)}
                for row_id, job_id, quantity, unit_cost in rows
                if int(job_id) in wanted and not _same_cost(unit_cost, wanted[int(job_id)])
            ]
            if updates:
                self._app_session.bulk_update_mappings(model, updates)
        self._app_session.flush()

    def _rebuild_owner(self, *, owner_id: int) -> list[Any]:
        self._app_session.query(self.ledger_model).filter(getattr(self.ledger_model, self.owner_id_field) == int(owner_id)).delete()

        replay = self._replay_owner(owner_id=int(owner_id))
        self._persist_job_costs(replay)
        inputs = replay["inputs"]
        if inputs["jobs"]:
            logger.info(
                "%s %s ledger: %d industry job(s) took %d tracked input unit(s) from the FIFO queues, %d untracked; "
                "%d at a facility without an industry profile (blueprint ME only)",
                self.owner_id_field, int(owner_id), len(inputs["jobs"]), inputs["drained"], inputs["untracked"],
                inputs["me_only_jobs"],
            )
        if replay["uncancelled_excess"]:
            excess = sorted(replay["uncancelled_excess"].items(), key=lambda item: -item[1])
            logger.info(
                "%s %s ledger: stamped transfer units with no character residual left, kept as stamped "
                "(%d type(s), largest type:units %s)",
                self.owner_id_field, int(owner_id), len(excess), ", ".join(f"{t}:{q}" for t, q in excess[:10]),
            )
        journal_by_id = self._load_journal_map(owner_id=int(owner_id))
        owner_context = self._load_owner_context(owner_id=int(owner_id))

        persisted_rows: list[Any] = []
        for tx, allocation in replay["sales"]:
            quantity = _safe_int(getattr(tx, "quantity", None)) or 0
            gross_revenue = _safe_float(getattr(tx, "total_price", None))
            if gross_revenue is None:
                unit_price = _safe_float(getattr(tx, "unit_price", None)) or 0.0
                gross_revenue = float(unit_price) * float(quantity)
            journal_ref_id = _safe_int(getattr(tx, "journal_ref_id", None))
            journal = journal_by_id.get(int(journal_ref_id)) if journal_ref_id is not None else None
            owner_context["current_tx"] = tx
            other_fees_amount, sales_tax_amount, net_revenue, fee_capture_mode, notes = self._fee_breakdown(
                gross_revenue=float(gross_revenue),
                journal=journal,
                owner_context=owner_context,
            )
            if ASSET_SOURCE_OPENING_INVENTORY in allocation["by_source"]:
                opening_slot = allocation["by_source"][ASSET_SOURCE_OPENING_INVENTORY]
                notes.append(
                    "{quantity} unit(s) were matched to estimated opening inventory using the earliest known tracked unit cost for this item.".format(
                        quantity=int(opening_slot.get("quantity") or 0)
                    )
                )
            if allocation["unpriced_quantity"] > 0:
                notes.append(f"{allocation['unpriced_quantity']} unit(s) have no recorded purchase "
                             "(stock from before tracking, trades, loot, gifts) and are counted at cost 0.")
            # Units without a cost basis count at cost 0; the note and Low confidence say so.
            realized_profit = float(net_revenue) - float(allocation["total_cost"])
            realized_margin_fraction = float(realized_profit) / float(net_revenue) if net_revenue > 0 else None

            row = self.ledger_model(
                **self._owner_fields(owner_id=int(owner_id)),
                transaction_id=int(_safe_int(getattr(tx, "transaction_id", None)) or 0),
                journal_ref_id=journal_ref_id,
                date=getattr(tx, "date", None),
                type_id=_safe_int(getattr(tx, "type_id", None)),
                type_name=getattr(tx, "type_name", None),
                type_group_name=getattr(tx, "type_group_name", None),
                type_category_name=getattr(tx, "type_category_name", None),
                quantity=int(quantity),
                unit_price=_safe_float(getattr(tx, "unit_price", None)),
                gross_revenue=float(gross_revenue),
                sales_tax_amount=float(sales_tax_amount),
                other_fees_amount=float(other_fees_amount),
                total_fees_amount=float(sales_tax_amount) + float(other_fees_amount),
                net_revenue=float(net_revenue),
                allocated_cost=float(allocation["total_cost"]),
                realized_profit=realized_profit,
                realized_margin_fraction=realized_margin_fraction,
                priced_quantity=int(allocation["priced_quantity"]),
                unpriced_quantity=int(allocation["unpriced_quantity"]),
                source_mix=allocation["by_source"],
                allocation_details=allocation["allocations"],
                fee_capture_mode=fee_capture_mode,
                confidence=_confidence(
                    priced_quantity=int(allocation["priced_quantity"]),
                    unpriced_quantity=int(allocation["unpriced_quantity"]),
                    fee_capture_mode=fee_capture_mode,
                ),
                notes=notes,
                **self._extra_row_fields(owner_context),
            )
            self._app_session.add(row)
            persisted_rows.append(row)

        self._app_session.flush()
        return persisted_rows

    def _load_wallet_transactions(self, *, owner_id: int) -> list[Any]:
        return self._app_session.query(self.transaction_model).filter(getattr(self.transaction_model, self.owner_id_field) == int(owner_id)).all()

    def _load_industry_jobs(self, *, owner_id: int) -> list[Any]:
        return self._app_session.query(self.industry_job_model).filter(getattr(self.industry_job_model, self.owner_id_field) == int(owner_id)).all()

    def _load_journal_map(self, *, owner_id: int) -> dict[int, Any]:
        return {}

    def _load_cost_unknown_reason_by_job_id(self) -> dict[int, str]:
        """{job_id: why its build cost is partly unknown} over character and
        corporation jobs (EVE job ids are unique across both): a corp sale
        can consume a lot a character built. The invention cost reason and
        the materials cost lower-bound reason, both when both are set."""
        out: dict[int, str] = {}
        for model in (CharacterIndustryJobsModel, CorporationIndustryJobsModel):
            rows = (
                self._app_session.query(
                    model.job_id, model.invention_cost_unknown_reason, model.materials_cost_lower_bound_reason)
                .filter(or_(model.invention_cost_unknown_reason.isnot(None),
                            model.materials_cost_lower_bound_reason.isnot(None)))
                .all()
            )
            for job_id, invention_reason, materials_reason in rows:
                reason = "; ".join(str(r) for r in (invention_reason, materials_reason) if r)
                if job_id is not None and reason:
                    out[int(job_id)] = reason
        return out

    def _load_job_unit_cost_by_job_id(self, *, job_ids: set[int] | None = None) -> dict[int, float]:
        """{job_id: current positive unit_build_cost} over character and
        corporation jobs (EVE job ids are unique across both); only `job_ids`
        when given."""
        out: dict[int, float] = {}
        chunks: list[list[int] | None] = [None]
        if job_ids is not None:
            ids = sorted(job_ids)
            chunks = [ids[i:i + _SQL_IN_CHUNK] for i in range(0, len(ids), _SQL_IN_CHUNK)]
        for model in (CharacterIndustryJobsModel, CorporationIndustryJobsModel):
            for chunk in chunks:
                query = self._app_session.query(model.job_id, model.unit_build_cost).filter(
                    model.unit_build_cost.isnot(None)
                )
                if chunk is not None:
                    query = query.filter(model.job_id.in_(chunk))
                for job_id, unit_build_cost in query.all():
                    unit_cost = _safe_float(unit_build_cost)
                    if job_id is not None and unit_cost is not None and unit_cost > 0:
                        out[int(job_id)] = unit_cost
        return out

    def _load_asset_history_lots(self, *, owner_id: int) -> dict[int, list[FifoLot]]:
        """Return FifoLots sourced from asset history, keyed by type_id. Subclasses may override."""
        return {}

    def _merge_character_lots(
        self, asset_history_lots: dict[int, list[FifoLot]], job_unit_costs: dict[int, float],
        job_cost_reasons: dict[int, str],
    ) -> dict[int, int]:
        """Merge character-held lots into `asset_history_lots` (the corp
        does), overlaying the character jobs' ledger costs on the two maps;
        returns {type_id: stamped units left uncancelled}."""
        return {}

    def _load_owner_context(self, *, owner_id: int) -> dict[str, Any]:
        return {}

    def _extra_row_fields(self, owner_context: dict[str, Any]) -> dict[str, Any]:
        return {}

    def _owner_fields(self, *, owner_id: int) -> dict[str, Any]:
        return {self.owner_id_field: int(owner_id)}

    def _fee_breakdown(self, *, gross_revenue: float, journal: Any, owner_context: dict[str, Any]) -> tuple[float, float, float, str, list[str]]:
        return _gross_only_fee_breakdown(gross_revenue=float(gross_revenue))

    @staticmethod
    def _serialize_row(row: Any) -> dict[str, Any]:
        payload = {
            "transaction_id": int(row.transaction_id),
            "journal_ref_id": int(row.journal_ref_id) if row.journal_ref_id is not None else None,
            "date": row.date,
            "type_id": row.type_id,
            "type_name": row.type_name,
            "type_group_name": row.type_group_name,
            "type_category_name": row.type_category_name,
            "quantity": int(row.quantity),
            "unit_price": row.unit_price,
            "gross_revenue": row.gross_revenue,
            "sales_tax_amount": row.sales_tax_amount,
            "other_fees_amount": row.other_fees_amount,
            "total_fees_amount": row.total_fees_amount,
            "net_revenue": row.net_revenue,
            "allocated_cost": row.allocated_cost,
            "realized_profit": row.realized_profit,
            "realized_margin_fraction": row.realized_margin_fraction,
            "priced_quantity": int(row.priced_quantity or 0),
            "unpriced_quantity": int(row.unpriced_quantity or 0),
            "source_mix": row.source_mix or {},
            "allocation_details": row.allocation_details or [],
            "fee_capture_mode": row.fee_capture_mode,
            "confidence": row.confidence,
            "notes": row.notes or [],
            "updated_at": row.updated_at.isoformat() if row.updated_at is not None else None,
            # Contract: why allocated_cost is a lower bound (part of a build
            # cost is unknown), None when it is not.
            "cost_lower_bound_reason": cost_lower_bound_reason(row.allocation_details),
        }
        if hasattr(row, "fee_inputs"):
            payload["fee_inputs"] = row.fee_inputs
        if hasattr(row, "character_id"):
            payload["character_id"] = int(row.character_id)
        if hasattr(row, "corporation_id"):
            payload["corporation_id"] = int(row.corporation_id)
        return payload


class CharacterRealizedProfitLedgerService(_BaseRealizedProfitLedgerService):
    owner_id_field = "character_id"
    ledger_model = CharacterRealizedSalesLedgerModel
    transaction_model = CharacterWalletTransactionsModel
    industry_job_model = CharacterIndustryJobsModel
    owner_model = CharacterModel

    def rebuild(self, *, character_id: int | None = None) -> list[dict[str, Any]]:
        return super().rebuild(owner_id=character_id)

    def list_rows(self, *, character_id: int | None = None) -> list[dict[str, Any]]:
        return super().list_rows(owner_id=character_id)

    def stale_character_ids(self, rows: list[dict[str, Any]]) -> set[int]:
        """The characters with a row whose fee inputs (fee_inputs) differ
        from the current ones: an industry/* fee setting, or the character's
        stored skills or standings, changed since the row was built. A row
        without them (built before they were kept) is stale."""
        settings = market_fees.MarketFeeSettings.from_admin(self._admin_settings)
        current: dict[int, str] = {}
        stale: set[int] = set()
        for row in rows:
            character_id = _safe_int(row.get("character_id"))
            if character_id is None or character_id in stale:
                continue
            if character_id not in current:
                character = self._app_session.query(CharacterModel).filter_by(character_id=character_id).first()
                current[character_id] = fee_inputs_fingerprint(
                    getattr(character, "market_fees", None) if character is not None else None, settings)
            if row.get("fee_inputs") != current[character_id]:
                stale.add(character_id)
        return stale

    def _extra_row_fields(self, owner_context: dict[str, Any]) -> dict[str, Any]:
        return {"fee_inputs": owner_context.get("fee_inputs")}

    def _load_wallet_transactions(self, *, owner_id: int) -> list[Any]:
        return (
            self._app_session.query(self.transaction_model)
            .filter(
                self.transaction_model.character_id == int(owner_id),
                self.transaction_model.is_personal.is_not(False),
            )
            .all()
        )

    def _load_journal_map(self, *, owner_id: int) -> dict[int, Any]:
        wallet_journals = self._app_session.query(CharacterWalletJournalModel).filter_by(character_id=int(owner_id)).all()
        return {
            int(row.wallet_journal_id): row
            for row in wallet_journals
            if _safe_int(getattr(row, "wallet_journal_id", None)) is not None
        }

    def _load_owner_context(self, *, owner_id: int) -> dict[str, Any]:
        character = self._app_session.query(CharacterModel).filter_by(character_id=int(owner_id)).first()
        raw_market_fees = getattr(character, "market_fees", None) if character is not None else None
        sales_tax_fraction, broker_fee_fraction, fee_reason = _character_market_fees(
            raw_market_fees, self._admin_settings)
        records = _order_records(self._app_session, "character", owner_id)
        rates = _character_fee_rates(self._app_session, self._admin_settings)
        orders, order_fee, _consumed = _link_order_broker_fees(
            _journal_entries(self._app_session, "character", owner_id, "brokers_fee"), records,
            {cid: rate[1] for cid, rate in rates.items()},
            fallback_broker_rate=_fallback_broker_rate(self._app_session, "character", owner_id, rates, self._admin_settings))
        orders_by_type: dict[int | None, list[int]] = defaultdict(list)
        for order_id, order in orders.items():
            orders_by_type[order["type_id"]].append(order_id)
        return {
            "orders": orders,
            "order_fee": order_fee,
            "orders_by_type": orders_by_type,
            # The first time we saw this character's orders.
            "order_records_since": _order_records_since(records, "snapshot_date", "captured_at"),
            "sales_tax_fraction": sales_tax_fraction,
            "broker_fee_fraction": broker_fee_fraction,
            "fee_reason": fee_reason,
            "fee_inputs": fee_inputs_fingerprint(
                raw_market_fees, market_fees.MarketFeeSettings.from_admin(self._admin_settings)),
        }

    def _fee_breakdown(self, *, gross_revenue: float, journal: Any, owner_context: dict[str, Any]) -> tuple[float, float, float, str, list[str]]:
        other_fees_amount, sales_tax_amount, net_revenue, fee_capture_mode, notes = _journal_fee_breakdown(
            gross_revenue=float(gross_revenue),
            journal=journal,
        )
        linked_broker_fee, broker_note = self._linked_broker_fee(owner_context)
        if broker_note:
            notes.append(broker_note)
        other_fees, sales_tax, net, mode, notes = _apply_estimated_market_fees(
            gross_revenue=float(gross_revenue),
            sales_tax_amount=float(sales_tax_amount),
            other_fees_amount=float(other_fees_amount),
            fee_capture_mode=fee_capture_mode,
            notes=notes,
            sales_tax_fraction=_safe_float(owner_context.get("sales_tax_fraction")),
            broker_fee_fraction=(_safe_float(owner_context.get("broker_fee_fraction"))
                                 if linked_broker_fee is None else None),
            journal=journal,
            fee_reason=owner_context.get("fee_reason"),
        )
        if not linked_broker_fee:
            return other_fees, sales_tax, net, mode, notes
        return (other_fees + linked_broker_fee, sales_tax, max(0.0, net - linked_broker_fee), mode, notes)

    @staticmethod
    def _linked_broker_fee(owner_context: dict[str, Any]) -> tuple[float | None, str | None]:
        """(the sale's broker fee from its sell order's paid fees, a note); None: estimate it from the rate."""
        tx = owner_context.get("current_tx")
        date = _parse_date(getattr(tx, "date", None))
        since = owner_context.get("order_records_since")
        if date is None or since is None or date.replace(tzinfo=None) < since:
            return None, "No order records of this character this far back; the broker fee is estimated."
        orders, order_fee = owner_context["orders"], owner_context["order_fee"]
        candidates = _matching_sell_orders(
            orders, owner_context["orders_by_type"].get(_safe_int(getattr(tx, "type_id", None)), []),
            unit_price=float(_safe_float(getattr(tx, "unit_price", None)) or 0.0),
            location_id=_safe_int(getattr(tx, "location_id", None)), date=date)
        if not candidates:
            return 0.0, "Matches none of the character's known sell orders: a sale into a buy order, no broker fee."
        # Several open orders at that price: the most recently placed one.
        order_id = max(candidates, key=lambda oid: min(orders[oid]["issues"]))
        if not order_fee.get(order_id) or not orders[order_id]["volume_total"]:
            return None, "The sell order's broker fees are not in the wallet journal; the broker fee is estimated."
        quantity = _safe_int(getattr(tx, "quantity", None)) or 0
        return order_fee[order_id] / orders[order_id]["volume_total"] * quantity, (
            "Broker fees are the sell order's paid placement and modification fees per unit.")


class CorporationRealizedProfitLedgerService(_BaseRealizedProfitLedgerService):
    owner_id_field = "corporation_id"
    ledger_model = CorporationRealizedSalesLedgerModel
    transaction_model = CorporationWalletTransactionsModel
    industry_job_model = CorporationIndustryJobsModel
    owner_model = CorporationModel

    def rebuild(self, *, corporation_id: int | None = None) -> list[dict[str, Any]]:
        """Every character's ledger lock is held, in id order, from before the first
        write until the corp commit: the corp rebuild writes the characters' job costs,
        and SQLite's write lock is held until that commit, so a character rebuild must
        not get between (the caller holds the corp's lock; a character rebuild takes
        only its own, so the order corp, then characters by id, never deadlocks)."""
        with ExitStack() as locks:
            for character_id in self._source_character_ids():
                locks.enter_context(ledger_rebuild_lock("character_id", character_id))
            return super().rebuild(owner_id=corporation_id)

    def _source_character_ids(self) -> list[int]:
        """The characters whose jobs and buys feed the corp queue (_load_character_source_lots), in id order."""
        ids = {int(cid) for (cid,) in self._app_session.query(CharacterIndustryJobsModel.character_id).distinct()}
        ids |= {int(cid) for (cid,) in self._app_session.query(CharacterWalletTransactionsModel.character_id)
                .filter(CharacterWalletTransactionsModel.is_buy.is_(True)).distinct()}
        return sorted(ids)

    def _rebuild_owner(self, *, owner_id: int) -> list[Any]:
        """Character job costs first (the corp's merged character lots and blended
        transfer stamps are priced from them), then the corp ledger and its jobs.
        The character replays are reused by the corp's merge."""
        character_service = CharacterRealizedProfitLedgerService(
            app_session=self._app_session, sde_session=self._sde_session,
            market_prices=self._market_prices, admin_settings=self._admin_settings)
        self._character_replays = {}
        try:
            for character_id in sorted(self._load_character_source_lots()):
                replay = character_service._replay_owner(owner_id=int(character_id))
                character_service._persist_job_costs(replay)
                self._character_replays[int(character_id)] = replay
            return super()._rebuild_owner(owner_id=int(owner_id))
        finally:
            self._character_replays = {}

    def list_rows(self, *, corporation_id: int | None = None) -> list[dict[str, Any]]:
        return super().list_rows(owner_id=corporation_id)

    def _load_character_source_lots(self) -> dict[int, dict[int, list[FifoLot]]]:
        """Return {character_id: {type_id: FifoLots}} from character industry jobs and
        character market buys, oldest first.

        These represent items manufactured or purchased by characters, then transferred to the
        corporation. Buys paid from the corp wallet are left out: the corp's own transactions
        already hold them. _merge_character_lots nets them against the character's own replay.
        """
        lots_by_character: dict[int, dict[int, list[FifoLot]]] = {}
        completed_statuses = COMPLETED_JOB_STATUSES

        char_jobs = (
            self._app_session.query(CharacterIndustryJobsModel)
            .filter(
                CharacterIndustryJobsModel.unit_build_cost.isnot(None),
                CharacterIndustryJobsModel.output_quantity.isnot(None),
            )
            .all()
        )
        for job in char_jobs:
            product_type_id = _safe_int(getattr(job, "product_type_id", None))
            if product_type_id is None:
                continue
            status = str(getattr(job, "status", "") or "").strip().lower()
            if status and status not in completed_statuses:
                continue
            unit_build_cost = _safe_float(getattr(job, "unit_build_cost", None))
            output_quantity = _safe_int(getattr(job, "output_quantity", None))
            if unit_build_cost is None or unit_build_cost <= 0 or not output_quantity or output_quantity <= 0:
                continue
            completed_date = getattr(job, "completed_date", None) or getattr(job, "end_date", None)
            lots_by_character.setdefault(int(job.character_id), {}).setdefault(int(product_type_id), []).append(
                FifoLot(
                    quantity=int(output_quantity),
                    unit_price=float(unit_build_cost),
                    acquisition_date=completed_date,
                    reference_id=_safe_int(getattr(job, "job_id", None)),
                    reference_type="industry_job",
                    source="industry_build_transferred",
                )
            )

        char_buys = (
            self._app_session.query(CharacterWalletTransactionsModel)
            .filter(
                CharacterWalletTransactionsModel.is_buy.is_(True),
                CharacterWalletTransactionsModel.is_personal.is_not(False),
                CharacterWalletTransactionsModel.unit_price.isnot(None),
            )
            .all()
        )
        for tx in char_buys:
            type_id = _safe_int(getattr(tx, "type_id", None))
            if type_id is None:
                continue
            unit_price = _safe_float(getattr(tx, "unit_price", None))
            quantity = _safe_int(getattr(tx, "quantity", None))
            if unit_price is None or unit_price <= 0 or not quantity or quantity <= 0:
                continue
            lots_by_character.setdefault(int(tx.character_id), {}).setdefault(int(type_id), []).append(
                FifoLot(
                    quantity=int(quantity),
                    unit_price=float(unit_price),
                    acquisition_date=getattr(tx, "date", None),
                    reference_id=_safe_int(getattr(tx, "transaction_id", None)),
                    reference_type="wallet_transaction",
                    source="character_market_buy_transferred",
                )
            )

        for lots_by_type in lots_by_character.values():
            for lots in lots_by_type.values():
                lots.sort(key=lambda lot: (_parse_date(lot.acquisition_date) or datetime.min))
        return lots_by_character

    def _load_asset_history_lots(self, *, owner_id: int) -> dict[int, list[FifoLot]]:
        """Load FifoLots from CorporationAssetHistoryModel rows that have a stamped acquisition_unit_cost.

        These represent finished goods transferred from characters who built them, backfilled
        by scripts/backfill_corp_transfer_costs.py with acquisition_source values such as
        'industry_build_transferred', 'industry_build_transferred_avg', and
        'character_market_buy_transferred'.

        Only transfer rows: the corp's own jobs and buys are already events. Every asset
        refresh copies a stack again, so one item is one lot, from its earliest costed row.
        """
        rows = (
            self._app_session.query(CorporationAssetHistoryModel)
            .filter(
                CorporationAssetHistoryModel.corporation_id == int(owner_id),
                CorporationAssetHistoryModel.acquisition_unit_cost.isnot(None),
                CorporationAssetHistoryModel.acquisition_source.like("%transferred%"),
            )
            .order_by(CorporationAssetHistoryModel.observed_at, CorporationAssetHistoryModel.id)
            .all()
        )
        lots_by_type: dict[int, list[FifoLot]] = {}
        blended_reason_by_type_id: dict[int, str] | None = None
        seen_item_ids: set[int] = set()
        for row in rows:
            item_id = _safe_int(getattr(row, "item_id", None))
            if item_id is not None:
                if item_id in seen_item_ids:
                    continue
                seen_item_ids.add(item_id)
            type_id = _safe_int(getattr(row, "type_id", None))
            unit_cost = _safe_float(getattr(row, "acquisition_unit_cost", None))
            quantity = _safe_int(getattr(row, "quantity", None))
            if type_id is None or type_id <= 0 or unit_cost is None or unit_cost <= 0 or not quantity or quantity <= 0:
                continue
            acquisition_date = getattr(row, "acquisition_date", None) or getattr(row, "observed_at", None)
            source = str(getattr(row, "acquisition_source", None) or "asset_history")
            reference_id = _safe_int(getattr(row, "acquisition_reference_id", None))
            reference_type = str(getattr(row, "acquisition_reference_type", None) or "asset_history")
            cost_unknown_reason: str | None = None
            if _is_blended_transfer_lot(source, reference_type):
                if blended_reason_by_type_id is None:
                    blended_reason_by_type_id = self._blended_cost_unknown_reason_by_type_id()
                cost_unknown_reason = blended_reason_by_type_id.get(int(type_id))
            lots_by_type.setdefault(int(type_id), []).append(
                FifoLot(
                    quantity=int(quantity),
                    unit_price=float(unit_cost),
                    acquisition_date=acquisition_date,
                    reference_id=reference_id,
                    reference_type=reference_type,
                    source=source,
                    cost_unknown_reason=cost_unknown_reason,
                    asset_history_id=(
                        _safe_int(getattr(row, "id", None)) if _is_blended_transfer_lot(source, reference_type) else None
                    ),
                    observed_at=getattr(row, "observed_at", None),
                )
            )
        return lots_by_type

    def _needs_cost_basis(self, entry: dict[str, Any]) -> bool:
        return _is_blended_transfer_lot(entry.get("source"), entry.get("reference_type"))

    def _current_asset_history_unit_costs(self, history_ids: set[int]) -> dict[int, float | None]:
        ids = sorted(history_ids)
        out: dict[int, float | None] = {}
        for start in range(0, len(ids), _SQL_IN_CHUNK):
            for row_id, unit_cost in (
                self._app_session.query(CorporationAssetHistoryModel.id, CorporationAssetHistoryModel.acquisition_unit_cost)
                .filter(CorporationAssetHistoryModel.id.in_(ids[start:start + _SQL_IN_CHUNK]))
                .all()
            ):
                out[int(row_id)] = _safe_float(unit_cost)
        return out

    def _blended_cost_unknown_reason_by_type_id(self) -> dict[int, str]:
        """{product type: why a blended transfer lot of it is a lower bound}.
        A blended lot (scripts/backfill_corp_transfer_costs.py: the
        quantity-weighted average, or a FIFO match over several jobs) names no
        job, so it is flagged whenever any character job of its type, the jobs
        the blend is taken from, has a partly unknown build cost. A re-costed
        job re-stamps the blended lots of its type
        (corp_transfer_costs.restamp_blended_corp_transfer_lots); a resolved
        reason then makes the ledger stale (stale_resolved_cost_owner_ids)."""
        rows = (
            self._app_session.query(
                CharacterIndustryJobsModel.product_type_id,
                CharacterIndustryJobsModel.job_id,
                CharacterIndustryJobsModel.invention_cost_unknown_reason,
                CharacterIndustryJobsModel.materials_cost_lower_bound_reason,
            )
            .filter(or_(CharacterIndustryJobsModel.invention_cost_unknown_reason.isnot(None),
                        CharacterIndustryJobsModel.materials_cost_lower_bound_reason.isnot(None)))
            .order_by(CharacterIndustryJobsModel.job_id)
            .all()
        )
        by_type: dict[int, list[tuple[int, str]]] = defaultdict(list)
        for product_type_id, job_id, invention_reason, materials_reason in rows:
            reason = "; ".join(str(r) for r in (invention_reason, materials_reason) if r)
            if product_type_id is not None and job_id is not None and reason:
                by_type[int(product_type_id)].append((int(job_id), reason))
        return {
            type_id: (
                f"blended transfer cost: {len(jobs)} character job(s) of this type have a partly unknown "
                f"build cost (job {jobs[0][0]}: {jobs[0][1]})"
            )
            for type_id, jobs in by_type.items()
        }

    def stale_resolved_cost_owner_ids(self, rows: list[dict[str, Any]]) -> set[int]:
        """Also stale: a row with a blended transfer lot whose lower-bound
        reason no longer matches the current one for its type."""
        stale = super().stale_resolved_cost_owner_ids(rows)
        current: dict[int, str] | None = None
        for row in rows:
            owner_id = _safe_int(row.get(self.owner_id_field))
            type_id = _safe_int(row.get("type_id"))
            if owner_id is None or owner_id in stale or type_id is None:
                continue
            for entry in row.get("allocation_details") or []:
                if not isinstance(entry, dict) or not entry.get("cost_unknown_reason"):
                    continue
                if not _is_blended_transfer_lot(entry.get("source"), entry.get("reference_type")):
                    continue
                if current is None:
                    current = self._blended_cost_unknown_reason_by_type_id()
                if current.get(int(type_id)) != entry.get("cost_unknown_reason"):
                    stale.add(int(owner_id))
                    break
        return stale

    def _merge_character_lots(
        self, asset_history_lots: dict[int, list[FifoLot]], job_unit_costs: dict[int, float],
        job_cost_reasons: dict[int, str],
    ) -> dict[int, int]:
        """Char-job and char-buy lots cover char-built items sold before the transfer was
        captured in asset history (Manufacturing instead of opening_inventory).

        Per character, each lot enters only what that character's own ledger replay left of
        it: its jobs' inputs and its personal sales never reached the corp. A stamped
        transfer lot from the character's job or buy is the character's units arriving in
        the corp hangar: the stamp gives the quantity, the character's FIFO residual (oldest
        first) the identity and cost, since the backfill's job is only a guess at which
        build the stack came from. The rest of a stamped lot's residual stayed with the
        character; other residuals stay in the queue. A blended lot (an average naming no
        job or buy) does the same with the oldest unstamped residuals of its type of any
        character; what no residual covers stays blended. Stamps are placed in stamp-date
        order, keyed first on a tie, each residual at the later of the stamp's date (its
        place in the corp queue) and its own acquisition date. Keyed stamp units beyond the character's residuals are kept as
        stamped and returned per type."""
        character_service = CharacterRealizedProfitLedgerService(
            app_session=self._app_session, sde_session=self._sde_session,
            market_prices=self._market_prices, admin_settings=self._admin_settings)
        uncancelled: dict[int, int] = defaultdict(int)
        # Per type: [character_id, residual lot] oldest first, the keyed stamps with their
        # character, and the keys those stamps name.
        residuals_by_type: dict[int, list[list[Any]]] = defaultdict(list)
        keyed_by_type: dict[int, list[tuple[FifoLot, int]]] = defaultdict(list)
        stamped_keys_by_type: dict[int, set[tuple[Any, Any]]] = defaultdict(set)
        for character_id, lots_by_type in self._load_character_source_lots().items():
            replay = (self.__dict__.get("_character_replays") or {}).get(int(character_id)) or (
                character_service._replay_owner(owner_id=int(character_id)))
            # The character's jobs as its own replay priced them (the source lots are repriced from this map).
            for job_id, (job, fields) in replay["repriced"].items():
                job_unit_costs[int(job_id)] = fields["unit_build_cost"]
                reason = job_cost_reason(job, fields["materials_cost_lower_bound_reason"])
                if reason:
                    job_cost_reasons[int(job_id)] = reason
                else:
                    job_cost_reasons.pop(int(job_id), None)
            taken: dict[tuple[int, Any, int], int] = defaultdict(int, replay["inputs"]["draws"])
            for tx, allocation in replay["sales"]:
                for entry in allocation["allocations"]:
                    if entry["reference_id"] is not None:
                        taken[(int(tx.type_id), entry["reference_type"], int(entry["reference_id"]))] += int(entry["quantity"])
            for type_id, lots in lots_by_type.items():
                type_lots = asset_history_lots.setdefault(int(type_id), [])
                keys = {(lot.reference_type, lot.reference_id) for lot in lots}
                stamps = [lot for lot in type_lots if (lot.reference_type, lot.reference_id) in keys]
                stamp_ids = {id(lot) for lot in stamps}
                type_lots[:] = [lot for lot in type_lots if id(lot) not in stamp_ids]
                keyed_by_type[int(type_id)].extend((stamp, int(character_id)) for stamp in stamps)
                stamped_keys_by_type[int(type_id)] |= {(lot.reference_type, lot.reference_id) for lot in stamps}
                for lot in lots:
                    left = int(lot.quantity) - taken.get((int(type_id), lot.reference_type, int(lot.reference_id or 0)), 0)
                    if left > 0:
                        residuals_by_type[int(type_id)].append([int(character_id), replace(lot, quantity=left)])

        for type_id, residuals in residuals_by_type.items():
            residuals.sort(key=lambda entry: str(entry[1].acquisition_date or ""))
            type_lots = asset_history_lots.setdefault(int(type_id), [])
            stamped_keys = stamped_keys_by_type[int(type_id)]
            # A blended lot (an average naming no job or buy) stands for unstamped character
            # residuals of its type, any character's: the owner is not stored.
            blended = [lot for lot in type_lots if lot.reference_id is None]
            blended_ids = {id(lot) for lot in blended}
            type_lots[:] = [lot for lot in type_lots if id(lot) not in blended_ids]
            stamps = [(stamp, character_id) for stamp, character_id in keyed_by_type[int(type_id)]]
            stamps += [(stamp, None) for stamp in blended]
            # Stamp-date order, keyed stamps first on a tie.
            stamps.sort(key=lambda item: (str(item[0].acquisition_date or ""), item[1] is None))
            for stamp, character_id in stamps:
                # The stamp's units are the oldest eligible residual units, at the stamp's place in the queue.
                to_place = int(stamp.quantity)
                for entry in residuals:
                    if not to_place:
                        break
                    owner, lot = entry
                    if not lot.quantity:
                        continue
                    if character_id is None:
                        # Only units built or bought by the time the corp saw the blended stack.
                        if (lot.reference_type, lot.reference_id) in stamped_keys or not _existed_by(lot, stamp.observed_at):
                            continue
                    elif owner != character_id:
                        continue
                    arrived = min(to_place, int(lot.quantity))
                    # At the stamp's date, never before the residual was built or bought.
                    placed_at = lot.acquisition_date if not _existed_by(lot, stamp.acquisition_date) else stamp.acquisition_date
                    type_lots.append(replace(lot, quantity=arrived, acquisition_date=placed_at))
                    entry[1] = replace(lot, quantity=int(lot.quantity) - arrived)
                    to_place -= arrived
                if to_place:
                    if character_id is not None:
                        uncancelled[int(type_id)] += to_place
                    type_lots.append(replace(stamp, quantity=to_place))
            type_lots.extend(
                replace(lot, held_by_character_id=owner) for owner, lot in residuals
                if lot.quantity and (lot.reference_type, lot.reference_id) not in stamped_keys)
        return dict(uncancelled)

    def _load_owner_context(self, *, owner_id: int) -> dict[str, Any]:
        """Pre-load journal entries and pre-compute per-unit broker fees for corp sells.

        CorporationWalletTransactionsModel has no journal_ref_id, so broker fees and
        transaction taxes cannot be matched by reference ID.

        Broker fees: a corp market order's broker_fee journal entry covers ALL units in
        that order as a single lump sum paid at order creation time. We pre-compute a
        per-unit allocation by grouping sell transactions of the same type_id and price
        that cluster chronologically after the fee entry, then splitting the fee equally
        across the cluster. This prevents the lump sum from being attributed entirely to
        the first unit that sells.

        Transaction tax: matched by context_id when available, with a narrow date-proximity
        fallback for entries where context_id is NULL (common for corp journal entries).
        """
        brokers_fee_entries = _journal_entries(self._app_session, "corporation", owner_id, "brokers_fee")
        transaction_tax_entries = _journal_entries(self._app_session, "corporation", owner_id, "transaction_tax")

        sell_transactions = (
            self._app_session.query(CorporationWalletTransactionsModel)
            .filter(
                CorporationWalletTransactionsModel.corporation_id == int(owner_id),
                CorporationWalletTransactionsModel.is_buy.is_(False),
            )
            .all()
        )

        order_records = _order_records(self._app_session, "corporation", owner_id)
        rates_by_character = _character_fee_rates(self._app_session, self._admin_settings)
        director_tax, director_broker = _director_fee_rates(self._app_session, owner_id, rates_by_character, self._admin_settings)

        estimated_placement_tx_ids: set[int] = set()
        per_unit_broker_fees, pre_consumed_journal_ids = self._precompute_per_unit_broker_fees(
            sell_transactions=sell_transactions,
            brokers_fee_entries=brokers_fee_entries,
            order_records=order_records,
            broker_rate_by_character={cid: rates[1] for cid, rates in rates_by_character.items()},
            fallback_broker_rate=director_broker,
            estimated_tx_ids=estimated_placement_tx_ids,
        )

        return {
            "brokers_fee_entries": brokers_fee_entries,
            "transaction_tax_entries": transaction_tax_entries,
            "expected_tax_rate": _observed_tax_rate(sell_transactions, transaction_tax_entries, director_tax),
            "tax_rate_by_character": {cid: rates[0] for cid, rates in rates_by_character.items()},
            "broker_rate_by_character": {cid: rates[1] for cid, rates in rates_by_character.items()},
            "fallback_broker_rate": director_broker,
            "per_unit_broker_fees": per_unit_broker_fees,
            "estimated_placement_tx_ids": estimated_placement_tx_ids,
            # The corp's earliest known order issue: the order history reaches back to it.
            "order_records_since": _order_records_since(order_records, "issued"),
            # Initialise used_journal_ids with entries already consumed by pre-computation
            # so the date-proximity fallback cannot re-match them for other sells.
            "used_journal_ids": set(pre_consumed_journal_ids),
        }

    @staticmethod
    def _precompute_per_unit_broker_fees(
        sell_transactions: list[Any],
        brokers_fee_entries: list[Any],
        order_records: list[Any] | None = None,
        broker_rate_by_character: dict[int, float] | None = None,
        fallback_broker_rate: float | None = None,
        estimated_tx_ids: set[int] | None = None,
    ) -> tuple[dict[int, float], set[int]]:
        """Proportionally split corp market order broker fees across individual sell transactions.

        Returns (per_unit_broker_fee_by_tx_id, consumed_journal_ids).

        Order-linked first (order_records: snapshot, current and issue rows of the corp's orders):
        a fee whose date equals a sell order's `issued` (placement or modification) belongs
        to that order, split by price x volume_remain when several orders share the second.
        A sell linked to exactly one order (type, location, a known price, after its first
        issue) pays that order's fees / volume_total per unit. Those fees and sells are
        left out of the cluster fallback below.

        A known order without a linked placement (placed or modified before we recorded every
        issued) pays an estimated placement, volume_total x its first price x its payer's broker
        rate (else fallback_broker_rate), per unit over all its fills, on top of its linked fees,
        unless the cluster fallback linked a placement to its fills. Its fills are the sells
        linked to it and, before its first issue, those of its type and place at another price
        when no other unplaced order could have made them and they fit its volume_total. Their
        transaction ids are added to estimated_tx_ids.

        Cluster fallback, for each remaining broker_fee journal entry (oldest-first):
        1. Find unmatched sell transactions that occurred AFTER the fee within
           _CORP_BROKER_ATTRIBUTION_WINDOW_SECONDS.
        2. Group those sells by (type_id, unit_price).
        3. Within each group, take the first cluster of consecutive sells separated by
           at most _CORP_BROKER_CLUSTER_GAP_SECONDS (longer gaps indicate a new order).
        4. If fee_amount / (cluster units × unit_price) falls in a plausible broker-rate
           range (0.3% up to the paying character's broker rate, else fallback_broker_rate, x 1.05),
           split fee_amount over the cluster by each sell's share of its value.
        5. Try groups in order of earliest first sell (the order that started filling
           soonest after the fee was paid is the most likely match).
        """
        if not brokers_fee_entries or not sell_transactions:
            return {}, set()
        fallback_broker_rate = _fallback_fee_rates(None)[1] if fallback_broker_rate is None else fallback_broker_rate

        _MIN_RATE = 0.003

        # Index sell transactions
        sell_data: list[tuple[datetime, int, int, float, int]] = []
        for tx in sell_transactions:
            if getattr(tx, "is_buy", None):
                continue
            tx_id = _safe_int(getattr(tx, "transaction_id", None))
            type_id = _safe_int(getattr(tx, "type_id", None))
            unit_price = _safe_float(getattr(tx, "unit_price", None))
            quantity = _safe_int(getattr(tx, "quantity", None))
            date = _parse_date(getattr(tx, "date", None))
            if tx_id is None or type_id is None or not unit_price or unit_price <= 0 or date is None:
                continue
            if not quantity or quantity <= 0:
                continue
            sell_data.append((date, int(tx_id), int(type_id), float(unit_price), int(quantity)))
        sell_data.sort(key=lambda s: s[0])

        matched_tx_ids: set[int] = set()
        per_unit_broker_fee: dict[int, float] = {}

        orders, order_fee, consumed_journal_ids = _link_order_broker_fees(
            brokers_fee_entries, order_records, broker_rate_by_character, fallback_broker_rate)
        orders_by_type: dict[int | None, list[int]] = defaultdict(list)
        for order_id, order in orders.items():
            orders_by_type[order["type_id"]].append(order_id)

        tx_location = {
            _safe_int(getattr(tx, "transaction_id", None)): _safe_int(getattr(tx, "location_id", None))
            for tx in sell_transactions
        }
        fills: dict[int, list[tuple[datetime, int, int, float, int]]] = defaultdict(list)
        for sell in sell_data:
            date, tx_id, type_id, unit_price, quantity = sell
            candidates = _matching_sell_orders(orders, orders_by_type.get(type_id, []), unit_price=unit_price,
                                               location_id=tx_location.get(tx_id), date=date)
            if len(candidates) == 1:
                fills[candidates[0]].append(sell)
            # An order with no matched fee (placed before our snapshots) is left to the fallback.
            if len(candidates) == 1 and order_fee.get(candidates[0]) and orders[candidates[0]]["volume_total"] > 0:
                order = orders[candidates[0]]
                per_unit_broker_fee[tx_id] = order_fee[candidates[0]] / order["volume_total"] * quantity
                matched_tx_ids.add(tx_id)
        order_linked_tx_ids = set(matched_tx_ids)

        # A sell at another price before an unplaced order's first issue filled it at a price it
        # had before a modification we never saw, if no other unplaced order could have been open.
        # shortcut: an order we never knew of could also have made it; volume_total is the only check.
        filled = {sell[1] for order_fills in fills.values() for sell in order_fills}
        earlier_fills: dict[int, list[tuple[datetime, int, int, float, int]]] = defaultdict(list)
        for sell in sell_data:
            location_id = tx_location.get(sell[1])
            open_then = [
                oid for oid in orders_by_type.get(sell[2], [])
                if not orders[oid]["placed"]
                and (location_id is None or orders[oid]["location_id"] in (None, location_id))
                and timedelta(0) < orders[oid]["first"][0] - sell[0].replace(tzinfo=None) <= _MAX_ORDER_DURATION
            ]
            if sell[1] not in filled and len(open_then) == 1:
                earlier_fills[open_then[0]].append(sell)
        for oid, order_fills in earlier_fills.items():
            if sum(sell[4] for sell in (*fills.get(oid, ()), *order_fills)) <= orders[oid]["volume_total"]:
                fills[oid].extend(order_fills)

        placement_per_unit: dict[int, float] = {}
        for oid, order_fills in fills.items():
            order = orders[oid]
            if order["placed"] or not order["volume_total"]:
                continue
            earliest = min(order_fills)
            first_price = earliest[3] if earliest[0].replace(tzinfo=None) < order["first"][0] else order["first"][1]
            placement_per_unit[oid] = first_price * (
                (broker_rate_by_character or {}).get(order["payer"]) or fallback_broker_rate)

        fee_entries_sorted = sorted(
            brokers_fee_entries,
            key=lambda e: (_parse_date(getattr(e, "date", None)) or datetime.min),
        )

        for fee_entry in fee_entries_sorted:
            fee_amount = abs(float(_safe_float(getattr(fee_entry, "amount", None)) or 0.0))
            journal_id = _safe_int(getattr(fee_entry, "wallet_journal_id", None))
            if fee_amount <= 0 or (journal_id is not None and int(journal_id) in consumed_journal_ids):
                continue
            fee_date = _parse_date(getattr(fee_entry, "date", None))
            if fee_date is None:
                continue
            fee_date_naive = fee_date.replace(tzinfo=None)
            # Above the cap the fee is another order's placement: not charged here, not clipped.
            max_rate = _broker_rate_cap(fee_entry, broker_rate_by_character, fallback_broker_rate)

            # Unmatched sells that occurred after this fee within the attribution window
            candidates: list[tuple[datetime, int, int, float, int]] = [
                s for s in sell_data
                if s[1] not in matched_tx_ids
                and 0 < (s[0].replace(tzinfo=None) - fee_date_naive).total_seconds()
                <= _CORP_BROKER_ATTRIBUTION_WINDOW_SECONDS
            ]
            if not candidates:
                continue

            # Group by (type_id, rounded unit_price) — round to nearest 10 ISK for float safety
            groups: dict[tuple[int, int], list[tuple[datetime, int, int, float, int]]] = defaultdict(list)
            for s in candidates:
                key = (s[2], int(round(s[3] / 10) * 10))
                groups[key].append(s)

            # Iterate groups ordered by earliest first sell (most temporally proximate to fee)
            group_items = sorted(
                groups.items(),
                key=lambda kv: min(s[0] for s in kv[1]),
            )

            best_fee_by_tx_id: dict[int, float] | None = None

            for (_type_id, _rounded_price), group in group_items:
                sorted_group = sorted(group, key=lambda s: s[0])
                # Build first cluster of consecutive fills separated by ≤ cluster gap
                cluster: list[tuple] = [sorted_group[0]]
                for i in range(1, len(sorted_group)):
                    gap = (
                        sorted_group[i][0].replace(tzinfo=None)
                        - sorted_group[i - 1][0].replace(tzinfo=None)
                    ).total_seconds()
                    if gap <= _CORP_BROKER_CLUSTER_GAP_SECONDS:
                        cluster.append(sorted_group[i])
                    else:
                        break

                cluster_value = sum(s[3] * s[4] for s in cluster)
                if cluster_value <= 0:
                    continue
                implied_rate = fee_amount / cluster_value
                if _MIN_RATE <= implied_rate <= max_rate:
                    best_fee_by_tx_id = {s[1]: fee_amount * s[3] * s[4] / cluster_value for s in cluster}
                    break  # Take first valid group (earliest sells after the fee)

            if best_fee_by_tx_id is not None:
                per_unit_broker_fee.update(best_fee_by_tx_id)
                matched_tx_ids.update(best_fee_by_tx_id)
                if journal_id is not None:
                    consumed_journal_ids.add(int(journal_id))

        for oid, per_unit in placement_per_unit.items():
            order_fills = fills[oid]
            cluster_fee = sum(per_unit_broker_fee.get(sell[1], 0.0) for sell in order_fills
                              if sell[1] not in order_linked_tx_ids)
            if cluster_fee >= _PLACEMENT_SHARE * per_unit * orders[oid]["volume_total"]:
                continue  # the fallback found its placement
            for sell in order_fills:
                per_unit_broker_fee[sell[1]] = per_unit_broker_fee.get(sell[1], 0.0) + per_unit * sell[4]
                if estimated_tx_ids is not None:
                    estimated_tx_ids.add(sell[1])

        return per_unit_broker_fee, consumed_journal_ids

    def _fee_breakdown(self, *, gross_revenue: float, journal: Any, owner_context: dict[str, Any]) -> tuple[float, float, float, str, list[str]]:
        tx = owner_context.get("current_tx")
        sell_date = _parse_eve_date(getattr(tx, "date", None)) if tx is not None else None
        sell_transaction_id = _safe_int(getattr(tx, "transaction_id", None)) if tx is not None else None
        sell_division = getattr(tx, "division", None) if tx is not None else None

        # Retrieve the shared used_journal_ids set — must NOT use `or set()` since an
        # empty set is falsy, which would create a new local set and break cross-call dedup.
        used_journal_ids = owner_context.get("used_journal_ids")
        if not isinstance(used_journal_ids, set):
            used_journal_ids = set()
            owner_context["used_journal_ids"] = used_journal_ids

        per_unit_broker_fees: dict[int, float] = owner_context.get("per_unit_broker_fees") or {}
        pre_computed_broker_fee = per_unit_broker_fees.get(int(sell_transaction_id)) if sell_transaction_id is not None else None
        since = owner_context.get("order_records_since")

        broker, tax, net, mode, notes = _corp_journal_fee_breakdown(
            gross_revenue=float(gross_revenue),
            sell_date=sell_date,
            sell_transaction_id=sell_transaction_id,
            sell_division=sell_division,
            brokers_fee_entries=owner_context.get("brokers_fee_entries") or [],
            transaction_tax_entries=owner_context.get("transaction_tax_entries") or [],
            used_journal_ids=used_journal_ids,
            pre_computed_broker_fee=pre_computed_broker_fee,
            expected_tax_rate=_safe_float(owner_context.get("expected_tax_rate")),
            tax_rate_by_character=owner_context.get("tax_rate_by_character"),
            broker_rate_by_character=owner_context.get("broker_rate_by_character"),
            fallback_broker_rate=owner_context.get("fallback_broker_rate"),
            # Without any order records the corp keeps its journal-only fees.
            estimate_broker_fee=sell_date is not None and since is not None and sell_date.replace(tzinfo=None) < since,
            entry_index=owner_context.setdefault("fee_entry_index", {}),
        )
        if sell_transaction_id is not None and sell_transaction_id in (owner_context.get("estimated_placement_tx_ids") or ()):
            notes.append("The sell order's placement fee was not linked from the wallet journal; it is estimated "
                         "from its first price and the seller's broker rate.")
            mode = "journal_plus_estimated_broker_fee" if mode == "journal_matched" else "estimated_market_fees"
        return broker, tax, net, mode, notes




def summarize_realized_profit_rows(rows: list[dict[str, Any]]) -> dict[str, Any]:
    realized_rows = [row for row in rows if row.get("realized_profit") is not None]
    total_realized_profit = sum(float(row.get("realized_profit") or 0.0) for row in realized_rows)
    total_net_revenue = sum(float(row.get("net_revenue") or 0.0) for row in rows)
    total_allocated_cost = sum(float(row.get("allocated_cost") or 0.0) for row in rows)
    total_fees = sum(float(row.get("total_fees_amount") or 0.0) for row in rows)
    fully_priced_count = sum(1 for row in rows if int(row.get("unpriced_quantity") or 0) == 0)
    return {
        "row_count": len(rows),
        "realized_row_count": len(realized_rows),
        "fully_priced_count": fully_priced_count,
        "coverage_fraction": (float(fully_priced_count) / float(len(rows))) if rows else 0.0,
        "total_net_revenue": float(total_net_revenue),
        "total_allocated_cost": float(total_allocated_cost),
        "total_fees": float(total_fees),
        "total_realized_profit": float(total_realized_profit),
    }