"""Ready to sell: per type of stock in the sale containers (and jobs still to deliver), the units the Jita buy
orders take at a profit now and the advised sell order for the rest. Read-only: it places nothing."""
from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from sqlalchemy.exc import SQLAlchemyError

from eve_online_industry_tracker.application.daily_planner.buy_exit import (
    BuyBookLedger, advice_margin_ok,
)
from eve_online_industry_tracker.application.daily_planner.sale_stock import (
    IN_MARKET, StockLine, container_names, sale_stock,
)
from eve_online_industry_tracker.application.market_analysis.pricing_suggestion_service import min_target_margin
from eve_online_industry_tracker.config.admin_settings import AdminSettingInvalid
from eve_online_industry_tracker.infrastructure.esi_client import ESI_REQUEST_ERRORS

logger = logging.getLogger(__name__)


def _group(lines: list[StockLine]) -> list[dict[str, Any]]:
    """One group per (owner, type, status), newest delivery first. A group's cost is the units-weighted cost of
    its lines, unknown when any line's is."""
    groups: dict[tuple, dict[str, Any]] = {}
    for line in lines:
        g = groups.setdefault((line.owner_kind, line.owner_id, line.type_id, line.status), {
            "line": line, "units": 0, "cost_sum": 0.0, "unknown": None, "latest": line.delivered_at})
        g["units"] += line.units
        if line.unit_cost is None:
            g["unknown"] = g["unknown"] or line.cost_source
        else:
            g["cost_sum"] += line.unit_cost * line.units
        if line.delivered_at and (g["latest"] is None or line.delivered_at > g["latest"]):
            g["latest"] = line.delivered_at
    return sorted(groups.values(), key=lambda g: (g["latest"] is not None, g["latest"]), reverse=True)


def _sell_part(pricing: Any, *, character_id: int | None, corporation_id: int | None, type_id: int,
               units: int) -> dict[str, Any]:
    out: dict[str, Any] = {"units": units, "advised_price": None, "est_days": None, "isk_per_day": None,
                           "net_margin_pct": None, "unknown_reason": None}
    if units <= 0:
        return out
    if character_id is None:
        out["unknown_reason"] = "no character to price with"
        return out
    # The hub sell price over the competitors' book (our own sell orders left out); never 0.
    hub = pricing._get_hub_price(type_id=type_id, competitor_levels=pricing._get_orderbook_levels(type_id=type_id))
    if not hub:
        out["unknown_reason"] = "hub sell price unknown"
        return out
    try:
        s = pricing.suggest_price(character_id=character_id, type_id=type_id, current_price=float(hub),
                                  quantity=units, corporation_id=corporation_id)
    except (SQLAlchemyError, ValueError, ArithmeticError) as exc:  # as the market-order enrichment; a bug propagates
        logger.warning("Ready to sell: pricing suggestion of type %s failed: %s", type_id, exc)
        out["unknown_reason"] = f"pricing suggestion unavailable: {exc}"
        return out
    out.update(advised_price=s.get("advised_price"), est_days=s.get("estimated_sell_days_advised"),
               isk_per_day=s.get("isk_per_day_advised"), net_margin_pct=s.get("net_margin_pct_advised"))
    return out


def ready_to_sell(
    app_session: Any, pricing: Any, raw_containers: str, *, now: Any, state: Any,
    fallback_character_id: int | None, resolve_names: Callable[[list[int]], dict[int, str]],
) -> dict[str, Any]:
    """{"rows": [...], "notes": [...]}: see the Task 6 brief for the row shape."""
    names = container_names(raw_containers)
    if not names:
        return {"rows": [], "notes": ["no sale-stock containers set (admin setting sale_stock_containers)"]}
    lines = sale_stock(app_session, names, now=now)
    groups = _group(lines)
    type_ids = sorted({g["line"].type_id for g in groups})
    books: dict[int, list[tuple]] = {}
    unknown: dict[int, str] = {}
    try:  # the route reads the 1 h buy-view cache only: fill it once for all types (a failure leaves "not cached")
        pricing._market_pricing.get_type_price_map(type_ids=type_ids, hub="jita", side="buy")
    except AdminSettingInvalid:
        raise  # a stored invalid setting fails loudly, naming it
    except (SQLAlchemyError, *ESI_REQUEST_ERRORS) as exc:   # a bug propagates
        logger.warning("Ready to sell: buy-book warm-up failed: %s", exc)
    for type_id in type_ids:
        levels, reason = pricing._get_buy_levels_with_reason(type_id=type_id)
        if reason:
            unknown[type_id] = reason
        else:
            books[type_id] = [(float(p), int(v), 1) for p, v in levels]
    ledger = BuyBookLedger(books, unknown)
    missing = [t for t in type_ids if not next(g["line"].type_name for g in groups if g["line"].type_id == t)]
    resolved = resolve_names(missing) if missing else {}
    fraction = min_target_margin(state)
    rows, notes = [], []
    for g in groups:
        line: StockLine = g["line"]
        corp_id = line.owner_id if line.owner_kind == "corporation" else None
        character_id = fallback_character_id if corp_id is not None else line.owner_id
        cost, cost_reason = None, None
        if line.status == IN_MARKET:  # always the FIFO next lot, as Market Orders; the asset's own cost is no gate
            if character_id is None:
                cost_reason = "no character to look the cost basis up with"
            else:
                cost, _src, _kind, detail = pricing._get_cost_basis(
                    character_id=character_id, type_id=line.type_id, corporation_id=corp_id)
                cost_reason = None if cost else f"no cost basis ({detail})"
        elif g["unknown"]:
            cost_reason = g["unknown"].removeprefix("unknown: ")
        else:
            cost = g["cost_sum"] / g["units"]
        sales_tax, fees_note = None, None
        if character_id is not None:
            sales_tax, _broker, fees_note = pricing._get_fees(character_id=character_id)
        split = ledger.take(line.type_id, g["units"], cost, sales_tax=sales_tax,
                            keep=advice_margin_ok(fraction, sales_tax or 0.0, 0.0))  # no broker fee on a sale to a buy order
        buy_reason = split.unknown_reason
        if cost_reason:
            buy_reason = f"cost unknown: {cost_reason}"
            notes.append(f"{line.type_name or resolved.get(line.type_id) or line.type_id}: {buy_reason}")
        name_unknown = not (line.type_name or resolved.get(line.type_id))
        if name_unknown:
            notes.append(f"type {line.type_id}: type name unknown (not in the assets or the SDE)")
        profit = split.buy_net - split.buy_units * cost if cost and split.buy_units else None
        rows.append({
            "type_id": line.type_id,
            "type_name": line.type_name or resolved.get(line.type_id) or f"type {line.type_id}",
            "name_unknown": name_unknown, "fees_note": fees_note,
            "status": line.status, "units": g["units"], "unit_cost": cost, "cost_unknown_reason": cost_reason,
            "buy": {"units": split.buy_units, "floor_price": split.floor_price, "profit": profit,
                    "unknown_reason": buy_reason},
            "sell": _sell_part(pricing, character_id=character_id, corporation_id=corp_id, type_id=line.type_id,
                               units=split.sell_units),
        })
    return {"rows": rows, "notes": notes}
