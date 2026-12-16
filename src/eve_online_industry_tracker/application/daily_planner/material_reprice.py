"""Re-price the overview rows at the planner's own material prices, so a build
is decided on what its buy actions will pay (plan 69: the overview priced
Heavy Entropic Disintegrator I at ~28M, the buy action at 37.8M)."""
from __future__ import annotations

import logging
from typing import Any

from eve_online_industry_tracker.application.daily_planner.shopping_list_builder import price_map_unit_price
from eve_online_industry_tracker.application.industry import overview_row as orow
from eve_online_industry_tracker.application.industry.market_enrichment import apply_profit_metrics

logger = logging.getLogger(__name__)


def _reprice_lines(lines: dict, price_map: dict[int, Any], *, bought_key: str | None,
                   unpriced: list[str]) -> tuple[float, dict[int, float]]:
    """(cost change, {type_id: planner price}) of one line set, lines updated in place.
    Only the bought part moves, from its buy_unit_price; a split line without one is left as it is."""
    delta = 0.0
    prices: dict[int, float] = {}
    for line in lines.values():
        if not isinstance(line, dict):
            continue
        type_id = int(line.get("type_id") or 0)
        quantity = orow._as_optional_float(line.get("quantity")) or 0.0
        bought = orow._as_optional_float(line.get(bought_key)) if bought_key else None
        bought = quantity if bought is None else bought
        old = orow._as_optional_float(line.get("unit_price"))
        if type_id <= 0 or bought <= 0 or old is None:
            continue
        # A split line's unit price blends in the owned cost: only its own buy price says what the bought part cost.
        old_buy = orow._as_optional_float(line.get("buy_unit_price"))
        if old_buy is None and bought < quantity:
            continue
        old_buy = old if old_buy is None else old_buy
        price, _ = price_map_unit_price(price_map.get(type_id))
        if price is None:
            unpriced.append(str(line.get("type_name") or type_id))
            continue
        prices[type_id] = price
        if "buy_unit_price" in line:
            line["buy_unit_price"] = price
        change = bought * (price - old_buy)
        if not change:
            continue
        delta += change
        total = (orow._as_optional_float(line.get("line_total")) or old * quantity) + change
        line["line_total"] = total
        line["unit_price"] = total / quantity
        line["price_source"] = "planner_price_map" if bought == quantity else "split_owned_and_planner_price"
    return delta, prices


def _reprice_later_batch_plan(mj: dict[str, Any], price_map: dict[int, Any]) -> None:
    """The later-batch invention plan's per-attempt inputs (all bought) at the planner price, on a copy:
    assigned_invention prices later batches from their line_total. Not part of this batch's cost."""
    plan = mj.get("invention_bpc_plan")
    lines = plan.get("per_attempt_materials") if isinstance(plan, dict) else None
    if not isinstance(lines, dict):
        return
    copied = {key: dict(line) if isinstance(line, dict) else line for key, line in lines.items()}
    for line in copied.values():
        if not isinstance(line, dict):
            continue
        price, _ = price_map_unit_price(price_map.get(int(line.get("type_id") or 0)))
        quantity = orow._as_optional_float(line.get("quantity"))
        if price is not None and quantity is not None:
            line["unit_price"], line["line_total"] = price, price * quantity
    mj["invention_bpc_plan"] = {**plan, "per_attempt_materials": copied}


def reprice_at_planner_prices(rows: list[dict[str, Any]], price_map: dict[int, Any]) -> None:
    """Every row's bought materials and expected invention inputs at
    price_map_unit_price (the shopping list's price), in place, with cost,
    profit, margin and ISK/h recomputed. A bought input without a planner
    price keeps the overview price and is named in
    manufacturing_job["overview_priced_inputs"]. A row without a material
    or total cost is left as it is."""
    missing: set[str] = set()
    for row in rows:
        mj = orow.get_manufacturing_job(row) if isinstance(row, dict) else {}
        material_cost = orow._as_optional_float(mj.get("material_cost"))
        total_cost = orow._as_optional_float(mj.get("total_cost"))
        if material_cost is None or total_cost is None:
            continue
        # The cache hands out shallow row copies: copy the nested job and its lines before changing them.
        mj = row["manufacturing_job"] = {
            **mj, **{key: {k: dict(v) if isinstance(v, dict) else v for k, v in mj[key].items()}
                     for key in ("procurement_materials", "materials", "expected_invention_materials")
                     if isinstance(mj.get(key), dict)},
        }
        unpriced: list[str] = []
        materials = mj.get("materials") if isinstance(mj.get("materials"), dict) else {}
        procurement = mj.get("procurement_materials")
        if isinstance(procurement, dict) and procurement:
            delta, prices = _reprice_lines(procurement, price_map, bought_key="buy_quantity", unpriced=unpriced)
            # chain_planner._material_unit_prices lets a `materials` price win: keep it the planner's too.
            if materials is not procurement:
                for line in materials.values():
                    if isinstance(line, dict) and int(line.get("type_id") or 0) in prices:
                        line["unit_price"] = prices[int(line["type_id"])]
        else:
            delta, _ = _reprice_lines(materials, price_map, bought_key="buy_quantity", unpriced=unpriced)
        invention = mj.get("expected_invention_materials")
        if isinstance(invention, dict) and invention:
            inv_delta, _ = _reprice_lines(invention, price_map, bought_key="buy_quantity", unpriced=unpriced)
            if inv_delta and orow._as_optional_float(mj.get("invention_material_cost")) is not None:
                mj["invention_material_cost"] = float(mj["invention_material_cost"]) + inv_delta
            delta += inv_delta
        _reprice_later_batch_plan(mj, price_map)
        if unpriced:
            mj["overview_priced_inputs"] = list(dict.fromkeys(unpriced))
            missing.update(unpriced)
        if delta:
            mj["material_cost"] = material_cost + delta
            mj["total_cost"] = total_cost + delta
            apply_profit_metrics(row)
    if missing:
        logger.warning("Daily planner: no hub price for %s; those inputs keep the overview price",
                       ", ".join(sorted(missing)))
