"""Re-price the overview rows on phase 1's Jita 4-4 sell books, so a build is
decided on what its buy actions will pay. The overview walks the same book
per row, so this is a check: the change is logged per plan and is near 0
(the books here are fresher than the cached overview)."""
from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any, Mapping

from eve_online_industry_tracker.application.daily_planner.shopping_list_builder import book_cost
from eve_online_industry_tracker.application.industry import overview_row as orow
from eve_online_industry_tracker.application.industry.market_enrichment import apply_profit_metrics
from eve_online_industry_tracker.application.market_pricing.price_policy import SellBook, material_buy_price

logger = logging.getLogger(__name__)

#: A row whose material cost the check moved by more than this share is a WARNING.
REPRICE_WARN_SHARE = 0.02


def _unit_price(books: Mapping[int, SellBook], type_id: int, quantity: float) -> float | None:
    return material_buy_price(quantity, books.get(type_id)).unit_price


def _reprice_lines(lines: dict, books: Mapping[int, SellBook], *, bought_key: str | None,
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
        price = _unit_price(books, type_id, bought)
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


def _reprice_later_batch_plan(mj: dict[str, Any], books: Mapping[int, SellBook]) -> None:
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
        quantity = orow._as_optional_float(line.get("quantity"))
        price = _unit_price(books, int(line.get("type_id") or 0), quantity) if quantity is not None else None
        if price is not None:
            line["unit_price"], line["line_total"] = price, price * quantity
    mj["invention_bpc_plan"] = {**plan, "per_attempt_materials": copied}


def _split(entry: dict) -> tuple[float, float, float]:
    """(quantity, taken, bought) of a line or leg; a leg without the keys is bought whole."""
    quantity = orow._as_optional_float(entry.get("quantity")) or 0.0
    taken = orow._as_optional_float(entry.get("take_quantity")) or 0.0
    bought = orow._as_optional_float(entry.get("buy_quantity"))
    return quantity, taken, quantity - taken if bought is None else bought


def _take_out(lines: dict, part: dict, *, match: Callable[[dict], bool]) -> float:
    """Take a sub-build's share (quantity, take/buy split, cost) out of the merged line it went into;
    the line goes when nothing is left. Returns the cost taken out."""
    for key, line in list(lines.items()):
        if not isinstance(line, dict) or not match(line):
            continue
        quantity, taken, bought = _split(line)
        part_quantity, part_taken, part_bought = _split(part)
        cost = orow._as_optional_float(part.get("line_total"))
        if cost is None:  # priced after the build choice: at the line's own prices
            unit = orow._as_optional_float(line.get("unit_price")) or 0.0
            cost = part_bought * (orow._as_optional_float(line.get("buy_unit_price")) or unit) + part_taken * unit
        line["quantity"] = quantity - part_quantity
        line["take_quantity"], line["buy_quantity"] = taken - part_taken, bought - part_bought
        if line.get("line_total") is not None:
            line["line_total"] = float(line["line_total"]) - cost
        if line["quantity"] <= 1e-9:
            del lines[key]
        elif line.get("line_total") is not None:
            line["unit_price"] = line["line_total"] / line["quantity"]
        return cost
    return 0.0


def _buy_sub_builds(mj: dict[str, Any], books: Mapping[int, SellBook], can_sub_build: Callable[[int, int, int], bool],
                    unpriced: list[str]) -> bool:
    """Whether any sub-build was swapped. The overview builds an input on any owned blueprint or by invention; the planner only from a free
    corp BPO, or free corp BPCs whose runs cover the input's quantity. Every other direct sub-build is swapped for a purchase at the planner price: its leaf
    materials, job fees and invention inputs come out of the row, the input goes in as a bought line."""
    procurement = mj.get("procurement_materials")
    if not isinstance(procurement, dict):
        return False
    swapped = False
    invention = mj.get("expected_invention_materials") if isinstance(mj.get("expected_invention_materials"), dict) else {}
    for key, child in (mj.get("recursive_activity_breakdown") or {}).items():
        if not (str(key).startswith("manufacturing:") and isinstance(child, dict)
                and child.get("recommended_action") == "build" and "leaf_materials" in child):
            continue
        type_id, quantity = int(child.get("type_id") or 0), int(child.get("quantity") or 0)
        if can_sub_build(int(child.get("blueprint_type_id") or 0), type_id, quantity):
            continue
        cost = book_cost(books, type_id, quantity) if quantity > 0 else None
        price = None if cost is None else cost / quantity
        if price is None:
            unpriced.append(str(child.get("type_name") or type_id))
            continue
        removed = sum(
            _take_out(procurement, leaf, match=lambda line, t=int(leaf.get("type_id") or 0): int(line.get("type_id") or 0) == t)
            for leaf in child["leaf_materials"])
        inv_removed = sum(
            _take_out(invention, part, match=lambda line, t=int(part.get("type_id") or 0),
                      bp=part.get("invented_blueprint_type_id"): (
                          int(line.get("type_id") or 0) == t and line.get("invented_blueprint_type_id") == bp))
            for part in child.get("invention_materials") or [])
        if inv_removed and orow._as_optional_float(mj.get("invention_material_cost")) is not None:
            mj["invention_material_cost"] = float(mj["invention_material_cost"]) - inv_removed
        line = procurement.get(str(type_id))
        added = quantity * price
        if isinstance(line, dict):
            # Joined at the line's own buy price: the re-pricing below moves the whole bought part.
            old_buy = orow._as_optional_float(line.get("buy_unit_price")) or orow._as_optional_float(line.get("unit_price"))
            added = quantity * (price if old_buy is None else old_buy)
            line_quantity, taken, bought = _split(line)
            line["quantity"], line["take_quantity"], line["buy_quantity"] = line_quantity + quantity, taken, bought + quantity
            line["line_total"] = float(line.get("line_total") or 0.0) + added
            line["unit_price"] = line["line_total"] / line["quantity"]
            line["buy_unit_price"] = price if old_buy is None else old_buy
        else:
            procurement[str(type_id)] = {
                "type_id": type_id, "type_name": child.get("type_name"), "quantity": quantity, "take_quantity": 0,
                "buy_quantity": quantity, "unit_price": price, "buy_unit_price": price, "line_total": quantity * price,
                "price_source": "planner_price_map", "sourcing_strategy": "buy"}
        for entry in (mj.get("materials") or {}).values():
            if isinstance(entry, dict) and int(entry.get("type_id") or 0) == type_id:
                entry["unit_price"] = price
        job_cost = orow._as_optional_float(child.get("job_cost")) or 0.0
        if orow._as_optional_float(mj.get("total_job_cost")) is not None:
            mj["total_job_cost"] = float(mj["total_job_cost"]) - job_cost
        # Its slot and wall-clock time leave the row too (ISK/h, days to build); never below the batch itself.
        child_time = orow._as_optional_float(child.get("time_seconds")) or 0.0
        floor = orow._as_optional_float(mj.get("manufacturing_time_seconds")) or 0.0
        for field in ("time_seconds", "elapsed_time_seconds"):
            if orow._as_optional_float(mj.get(field)) is not None:
                mj[field] = max(floor, float(mj[field]) - child_time)
        if orow._as_optional_float(mj.get("preparation_time_seconds")) is not None:
            mj["preparation_time_seconds"] = max(0.0, float(mj["preparation_time_seconds"]) - child_time)
        material_change = added - removed - inv_removed
        mj["material_cost"] = float(mj["material_cost"]) + material_change
        mj["total_cost"] = float(mj["total_cost"]) + material_change - job_cost
        swapped = True
    return swapped


def reprice_at_planner_prices(rows: list[dict[str, Any]], books: Mapping[int, SellBook], *,
                              can_sub_build: Callable[[int, int, int], bool] | None = None) -> None:
    """Every row's bought materials and expected invention inputs walked on
    `books` for the row's own bought quantities (material_buy_price, as the
    overview walks them), in place, with cost, profit, margin and ISK/h
    recomputed. The change is manufacturing_job["material_reprice_delta"],
    logged once per plan (INFO) and per row over REPRICE_WARN_SHARE of its
    material cost (WARNING). A bought input without a book price keeps the
    overview price and is named in manufacturing_job["overview_priced_inputs"].
    A row without a material or total cost is left as it is."""
    missing: set[str] = set()
    moved: list[tuple[float, str]] = []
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
        if can_sub_build is not None:
            changed_by_swap = _buy_sub_builds(mj, books, can_sub_build, unpriced)
            material_cost, total_cost = float(mj["material_cost"]), float(mj["total_cost"])
        else:
            changed_by_swap = False
        materials = mj.get("materials") if isinstance(mj.get("materials"), dict) else {}
        procurement = mj.get("procurement_materials")
        if isinstance(procurement, dict) and procurement:
            delta, prices = _reprice_lines(procurement, books, bought_key="buy_quantity", unpriced=unpriced)
            # chain_planner._material_unit_prices lets a `materials` price win: keep it the planner's too.
            if materials is not procurement:
                for line in materials.values():
                    if isinstance(line, dict) and int(line.get("type_id") or 0) in prices:
                        line["unit_price"] = prices[int(line["type_id"])]
        else:
            delta, _ = _reprice_lines(materials, books, bought_key="buy_quantity", unpriced=unpriced)
        invention = mj.get("expected_invention_materials")
        if isinstance(invention, dict) and invention:
            inv_delta, _ = _reprice_lines(invention, books, bought_key="buy_quantity", unpriced=unpriced)
            if inv_delta and orow._as_optional_float(mj.get("invention_material_cost")) is not None:
                mj["invention_material_cost"] = float(mj["invention_material_cost"]) + inv_delta
            delta += inv_delta
        _reprice_later_batch_plan(mj, books)
        if unpriced:
            mj["overview_priced_inputs"] = list(dict.fromkeys(unpriced))
            missing.update(unpriced)
        mj["material_reprice_delta"] = delta
        if delta:
            mj["material_cost"] = material_cost + delta
            mj["total_cost"] = total_cost + delta
            name = str(row.get("type_name") or row.get("type_id"))
            share = abs(delta) / material_cost if material_cost else float("inf")
            moved.append((share, name))
            if share > REPRICE_WARN_SHARE:
                logger.warning("Daily planner: material re-price moved %s by %.1f%% (%s ISK) of its material cost: "
                               "the Jita 4-4 book changed since the overview was cached", name, 100 * share, f"{delta:+,.0f}")
        if delta or changed_by_swap:
            apply_profit_metrics(row)
    largest = max(moved, default=(0.0, "-"))
    logger.info("material re-price check: %d row(s) moved, largest %.1f%% (%s)", len(moved), 100 * largest[0], largest[1])
    if missing:
        logger.warning("Daily planner: no Jita 4-4 sell book price for %s; those inputs keep the overview price",
                       ", ".join(sorted(missing)))
