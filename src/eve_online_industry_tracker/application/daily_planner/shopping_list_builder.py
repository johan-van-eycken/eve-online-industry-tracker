"""ShoppingListBuilder — Phase 7: build material shopping list net of corp stock.

A line costs what the daily plan's shared Jita 4-4 sell book ledger spent on
its material (CharacterAssigner charged the wallet with it); without a
ledger record, the walk of the untouched book for the line's quantity.

already_allocated tracking prevents double-buying when two jobs share a material.
"""
from __future__ import annotations

import logging
import math
from typing import Any, Mapping

from eve_online_industry_tracker.application.daily_planner.chain_planner import (
    build_invention_source_index,
    build_product_to_blueprint_index,
)
from eve_online_industry_tracker.application.daily_planner.models import AssignedAction, ShoppingItem
from eve_online_industry_tracker.application.industry import overview_row as orow
from eve_online_industry_tracker.application.market_pricing.price_policy import (
    MaterialBookLedger, SellBook, material_buy_price,
)

logger = logging.getLogger(__name__)


class ShoppingListBuilder:
    """Phase 7: compute net material requirements."""

    def build(
        self,
        assigned_actions: list[AssignedAction],
        corp_assets: list[Any],
        material_books: Mapping[int, SellBook],
        admin_settings: Any,
        blueprint_data: dict[int, dict[str, Any]],
        meta_resolver: Any,
        ledger: MaterialBookLedger | None = None,
    ) -> list[ShoppingItem]:
        """Return shopping list of net required materials.

        assigned_actions: from Phase 6 (includes manufacture, sub_manufacture, invent, copy, me_research, te_research)
        corp_assets: all corp asset objects
        material_books: phase 1's Jita 4-4 sell books, {type_id: SellBook}
        admin_settings: intentionally unused today. Kept as a required parameter
            (not dropped) because DailyPlannerService's Phase 7 call site already
            passes it, and a future "future_stock" shopping category -- buying
            ahead of need rather than net of the current job -- would read admin
            settings (e.g. a stock-target admin knob) from here. Do not delete
            this parameter as dead; it is deliberately future-facing.
        blueprint_data: type_id → blueprint manufacturing data (for material lookups)
        meta_resolver: TypeMetadataResolver, used to tell blueprints apart from
            material stock in corp_assets
        ledger: the assign run's shared book (CharacterAssigner.material_ledger),
            whose spend the lines cost; None prices each line on its own.
        """
        # The materials each job is short of; reset, so a rebuild does not add twice.
        for action in assigned_actions:
            action.short_type_ids = ()

        # Build corp stock map: type_id → available quantity
        corp_stock: dict[int, int] = build_corp_stock_map(corp_assets, meta_resolver)

        # Track allocated quantities to prevent double-buying
        already_allocated: dict[int, int] = {}

        shopping: list[ShoppingItem] = []

        # blueprint_data is keyed by blueprint type_id; actions carry product
        # type_ids. Cross over once here instead of scanning per action.
        product_to_blueprint = build_product_to_blueprint_index(blueprint_data)
        invention_source = build_invention_source_index(blueprint_data)

        # Process actions in priority order (current_job first, then invention inputs)
        # Split by category
        current_job_actions = [a for a in assigned_actions if a.action_type in ("manufacture", "sub_manufacture")]
        invention_actions = [a for a in assigned_actions if a.action_type == "invent"]
        # buy_materials and buy_bpo are generated here, not from Phase 6

        # Units of each component that sub_manufacture actions will build. A
        # parent's batch needs these too, but must not ALSO buy them (a double-buy).
        # Consumed parent by parent,
        # in action order, so one merged sub-manufacture request covering
        # several parents is subtracted once in total.
        sub_built: dict[int, int] = {}
        for action in current_job_actions:
            # A build for the parent's next batch covers nothing today.
            if action.action_type == "sub_manufacture" and not getattr(action, "for_next_batch", False):
                qty = _positive_int(action.quantity)
                if qty is not None:
                    sub_built[int(action.type_id)] = sub_built.get(int(action.type_id), 0) + qty

        # The inputs of stock jobs and of the other jobs: an unlisted wallet charge's category.
        stock_inputs: set[int] = set()
        job_inputs: set[int] = set()
        for action in current_job_actions:
            for mat_type_id, mat_name, qty_needed in self._material_needs(
                action, blueprint_data, product_to_blueprint
            ):
                (stock_inputs if getattr(action, "for_stock", False) else job_inputs).add(mat_type_id)
                if action.action_type == "manufacture" and sub_built.get(mat_type_id):
                    covered = min(qty_needed, sub_built[mat_type_id])
                    sub_built[mat_type_id] -= covered
                    qty_needed -= covered
                    if qty_needed <= 0:
                        continue

                net_required = self._compute_net_required(
                    mat_type_id=mat_type_id,
                    qty_needed=qty_needed,
                    corp_stock=corp_stock,
                    already_allocated=already_allocated,
                )

                # Claim the stock this job consumes before any early exit, or the
                # next job is told the same units are still free.
                already_allocated[mat_type_id] = (
                    already_allocated.get(mat_type_id, 0) + qty_needed
                )

                if net_required <= 0:
                    continue
                action.short_type_ids = (*action.short_type_ids, mat_type_id)

                shopping.append(_line(
                    mat_type_id, mat_name, net_required,
                    "component_stock" if getattr(action, "for_stock", False) else "current_job",
                ))

        # Invention inputs: the datacores, plus the decryptor the producer chose
        # (one per attempt, AssignedAction.decryptor_type_id).
        invention_inputs: set[int] = set()
        for action in invention_actions:
            for mat_type_id, mat_name, qty_needed in invention_input_needs(
                action, blueprint_data, product_to_blueprint, invention_source,
            ):
                invention_inputs.add(mat_type_id)
                net_required = self._compute_net_required(
                    mat_type_id=mat_type_id,
                    qty_needed=qty_needed,
                    corp_stock=corp_stock,
                    already_allocated=already_allocated,
                )
                already_allocated[mat_type_id] = (
                    already_allocated.get(mat_type_id, 0) + qty_needed
                )
                if net_required <= 0:
                    continue
                action.short_type_ids = (*action.short_type_ids, mat_type_id)
                shopping.append(_line(mat_type_id, mat_name, net_required, "invention_input"))

        return _price_lines(_merge_lines(shopping), material_books, ledger, meta_resolver, invention_inputs,
                            stock_inputs - job_inputs)

    @staticmethod
    def _get_materials_and_output_for_action(
        action: AssignedAction,
        blueprint_data: dict[int, dict[str, Any]],
        product_to_blueprint: dict[int, int],
    ) -> tuple[list[dict[str, Any]], int]:
        """Materials and per-run product output for a manufacture/sub_manufacture action.

        Looks up blueprint_data by the action's type_id (product type_id) and
        returns (materials, per_run_output) from the same matched blueprint, so
        callers needing both (e.g. to convert a target quantity into a run
        count) do not look the blueprint up twice.

        per_run_output is the quantity of action.type_id produced by one run of
        the matched blueprint, or 0 when no matching product entry is found
        (materials may still be non-empty via the bp_type_id path even then).
        """
        # blueprint_data is keyed by blueprint_type_id; we need product_type_id → blueprint_type_id mapping.
        # Read the nested overview-row path (with top-level fallback) through the
        # shared accessor, since no producer writes blueprint_type_id at the row's
        # top level.
        overview = getattr(action, "overview_row", {}) or {}
        bp_type_id = orow.get_blueprint_type_id(overview) or 0

        mfg: dict[str, Any] | None = None
        if bp_type_id and bp_type_id in blueprint_data:
            mfg = blueprint_data[bp_type_id].get("manufacturing", {})
        else:
            # Fallback: the blueprint whose manufacturing products include action.type_id.
            fallback_bp = product_to_blueprint.get(int(action.type_id))
            if fallback_bp is not None:
                mfg = blueprint_data[fallback_bp].get("manufacturing", {})

        if mfg is None:
            return [], 0

        materials = mfg.get("materials", []) or []
        per_run_output = 0
        for prod in mfg.get("products", []) or []:
            if int(prod.get("type_id") or 0) == action.type_id:
                per_run_output = int(prod.get("quantity") or 0)
                break

        return materials, per_run_output

    @staticmethod
    def _get_invention_materials(
        action: AssignedAction,
        blueprint_data: dict[int, dict[str, Any]],
        product_to_blueprint: dict[int, int],
        invention_source: dict[int, int],
    ) -> list[dict[str, Any]]:
        """Invention materials for an invent action, or [] with a WARNING.

        The invent action carries the T2 *product*. In the SDE the invention
        activity lives on the T1 source blueprint, so the chain is:
        T2 product -> T2 blueprint (manufactures it) -> T1 source blueprint
        (invents into it) -> that source's invention materials. Each broken
        link is logged by name so a missing datacore is never silent.
        """
        product_type_id = int(action.type_id)
        t2_blueprint = product_to_blueprint.get(product_type_id)
        if t2_blueprint is None:
            logger.warning(
                "ShoppingListBuilder: skipping invention inputs for type_id=%s: "
                "no blueprint manufactures this product in blueprint_data",
                product_type_id,
            )
            return []
        t1_source = invention_source.get(t2_blueprint)
        if t1_source is None:
            logger.warning(
                "ShoppingListBuilder: skipping invention inputs for type_id=%s: "
                "no T1 source blueprint invents into blueprint %s in blueprint_data",
                product_type_id, t2_blueprint,
            )
            return []
        invention = (blueprint_data.get(t1_source) or {}).get("invention")
        materials = invention.get("materials") if isinstance(invention, dict) else None
        if not isinstance(materials, list) or not materials:
            logger.warning(
                "ShoppingListBuilder: skipping invention inputs for type_id=%s: "
                "T1 source blueprint %s has no invention materials",
                product_type_id, t1_source,
            )
            return []
        return materials

    def _material_needs(
        self,
        action: AssignedAction,
        blueprint_data: dict[int, dict[str, Any]],
        product_to_blueprint: dict[int, int],
    ) -> list[tuple[int, str, int]]:
        """(material type_id, name, units needed) for one job, from
        action_material_needs (the wallet charge's source too)."""
        mats, _per_run_output = self._get_materials_and_output_for_action(
            action, blueprint_data, product_to_blueprint
        )
        names = {
            int(m.get("type_id") or 0): m.get("type_name") for m in mats if isinstance(m, dict)
        }
        needs = action_material_needs(action, blueprint_data, product_to_blueprint) or {}
        return [(t, str(names.get(t) or f"type_{t}"), q) for t, q in needs.items()]

    @staticmethod
    def _effective_runs(action: AssignedAction, per_run_output: int) -> int:
        """Runs to buy materials for.

        `manufacture` actions carry a real run count in `action.runs`; use it
        directly when positive. A `sub_manufacture` action normally carries
        ChainPlanner's runs and batch materials (used as-is upstream); one
        without them carries only the target component quantity in
        `action.quantity`, so derive runs as ceil(quantity / per_run_output).
        Guards the division: a missing, zero, or non-numeric per_run_output
        falls back to 1 run (never divides by zero), logged at debug since it
        means the blueprint data is incomplete rather than that only 1 unit
        was actually needed.
        """
        runs = _positive_int(action.runs)
        if runs is not None:
            return runs

        quantity = _positive_int(action.quantity)
        if quantity is not None:
            if per_run_output > 0:
                return math.ceil(quantity / per_run_output)
            logger.debug(
                "ShoppingListBuilder: type_id=%s has quantity=%s but no usable "
                "per-run output (blueprint data incomplete) — falling back to 1 run",
                action.type_id, quantity,
            )
            return 1

        return 1

    def _compute_net_required(
        self,
        mat_type_id: int,
        qty_needed: int,
        corp_stock: dict[int, int],
        already_allocated: dict[int, int],
    ) -> int:
        """Net required = needed - stock - already allocated to other planned jobs."""
        available = corp_stock.get(mat_type_id, 0)
        allocated = already_allocated.get(mat_type_id, 0)
        net = qty_needed - max(0, available - allocated)
        return max(0, net)


def action_material_needs(
    action: AssignedAction,
    blueprint_data: dict[int, dict[str, Any]],
    product_to_blueprint: dict[int, int],
) -> dict[int, int] | None:
    """{material type_id: units} one manufacture / sub_manufacture job buys
    for, shared by the shopping list and the wallet charge (CharacterAssigner).

    An action carrying a batch-materials mapping uses it as-is. For
    manufacture that is the producer's batch (per-run x runs after
    ME/structure reduction). For sub_manufacture it is ChainPlanner's
    batch at the owned BPO's ME plus the parent structure's material
    bonus (and the rig bonus where the rig covers the component's own
    group). Otherwise (no mapping) the SDE per-run quantities x runs are
    used, which carry no ME/structure reduction. None when neither is known
    (no blueprint in blueprint_data makes the product).
    """
    if action.materials is not None:
        return {int(t): int(q) for t, q in action.materials.items() if int(t) > 0 and int(q) > 0}
    mats, per_run_output = ShoppingListBuilder._get_materials_and_output_for_action(
        action, blueprint_data, product_to_blueprint
    )
    if action.action_type == "manufacture":
        logger.info(
            "ShoppingListBuilder: type_id=%s has no producer batch materials; "
            "buying SDE per-run quantities x runs (no ME/structure reduction)",
            action.type_id,
        )
    if not mats:
        return None
    runs = ShoppingListBuilder._effective_runs(action, per_run_output)
    needs: dict[int, int] = {}
    for mat in mats:
        mat_type_id = int(mat.get("type_id") or 0)
        per_run_qty = int(mat.get("quantity") or 0)
        if mat_type_id <= 0 or per_run_qty <= 0:
            continue
        # Blueprint material quantities are per run.
        needs[mat_type_id] = needs.get(mat_type_id, 0) + per_run_qty * runs
    return needs


def invention_input_needs(
    action: AssignedAction,
    blueprint_data: dict[int, dict[str, Any]],
    product_to_blueprint: dict[int, int],
    invention_source: dict[int, int],
) -> list[tuple[int, str, int]]:
    """(type_id, name, units) one invent action buys: the SDE datacores x its
    whole attempts, plus the producer's decryptor, one per attempt. [] with a
    WARNING when unknown. Shared by the shopping list and the wallet charge."""
    # runs = the assigned pilot's whole attempts (CharacterAssigner). None:
    # the datacore need is unknown (unknown odds). Nothing is bought for it,
    # never a guessed attempt count; the reason is on the action.
    attempts = _positive_int(action.runs)
    if attempts is None:
        logger.warning(
            "ShoppingListBuilder: skipping invention inputs for invent type_id=%s: %s",
            action.type_id, action.invention_chance_reason or "datacore need unknown",
        )
        return []
    mats = ShoppingListBuilder._get_invention_materials(action, blueprint_data, product_to_blueprint, invention_source)
    if action.decryptor_type_id:
        mats = [*mats, {
            "type_id": int(action.decryptor_type_id),
            "type_name": action.decryptor_type_name or f"type_{action.decryptor_type_id}",
            "quantity": 1,
        }]
    out: list[tuple[int, str, int]] = []
    # Invention inputs are consumed per attempt.
    for mat in mats:
        type_id = int(mat.get("type_id") or 0)
        quantity = int(mat.get("quantity") or 0) * attempts
        if type_id > 0 and quantity > 0:
            out.append((type_id, str(mat.get("type_name") or f"type_{type_id}"), quantity))
    return out


def book_cost(books: Mapping[int, SellBook], type_id: int, quantity: float) -> float | None:
    """ISK for `quantity` of `type_id` walked on the untouched book (no other
    purchase shares it), None when unknown. Pricing without buying."""
    quote = material_buy_price(quantity, books.get(int(type_id)))
    return None if quote.unit_price is None else quote.unit_price * quantity


#: The note on a line bought without a price.
UNPRICED_LINE_NOTE = "no price: buy at market, cost unknown"


def _line(type_id: int, type_name: str, quantity: int, category: str) -> ShoppingItem:
    """A shopping line, priced later (_price_lines)."""
    return ShoppingItem(
        type_id=type_id, type_name=type_name, quantity=quantity, shopping_category=category,
        estimated_unit_price=None, estimated_total=None, notes=None,
    )


def _price_lines(
    lines: list[ShoppingItem], books: Mapping[int, SellBook], ledger: MaterialBookLedger | None,
    meta_resolver: Any = None, invention_inputs: set[int] | frozenset[int] = frozenset(),
    stock_only_inputs: set[int] | frozenset[int] = frozenset(),
) -> list[ShoppingItem]:
    """Cost each line, in place. A material the ledger bought costs its spend,
    split over its lines by quantity, so the lines sum to what the wallet was
    charged (a buffer the charge bought, such as the sub rounding units, is
    in it). Lines that buy more than the charge did WARN; their extra units
    cost the ledger's next levels. Otherwise each line walks the untouched
    book. Without a price the line keeps its quantity and an unknown (None)
    cost: dropping it under-bought the material and made Capital Reserved look exact.
    A type the ledger bought that no line lists gets its own line at its spend."""
    quantity: dict[int, int] = {}
    for line in lines:
        quantity[line.type_id] = quantity.get(line.type_id, 0) + line.quantity
    # {type_id: ISK of all its lines} for the types the ledger bought; None: unknown.
    charged: dict[int, float | None] = {}
    for type_id, total in quantity.items():
        bought = ledger.bought.get(type_id, 0.0) if ledger is not None else 0.0
        if not bought:
            continue
        charged[type_id] = ledger.spent[type_id]
        if total > bought + 1e-6:
            logger.warning(
                "ShoppingListBuilder: material type_id=%s: the lines buy %s, the wallet charge bought %s; "
                "the rest is costed at the book's next levels", type_id, total, f"{bought:g}",
            )
            extra = ledger.peek(type_id, total - bought).unit_price
            charged[type_id] = None if extra is None else charged[type_id] + extra * (total - bought)
        elif total < bought - 1e-6:
            logger.info("ShoppingListBuilder: material type_id=%s: the wallet charge bought %s for lines of %s "
                        "(a rounding buffer); the lines carry its whole cost", type_id, f"{bought:g}", total)
    for type_id, bought in (ledger.bought.items() if ledger is not None else ()):
        if bought > 1e-6 and type_id not in quantity:
            logger.warning("ShoppingListBuilder: material type_id=%s: the wallet charge bought %s that no line "
                           "lists; it gets its own line", type_id, f"{bought:g}")
            name = (meta_resolver.type_name(type_id) if meta_resolver is not None else "") or str(type_id)
            category = ("invention_input" if type_id in invention_inputs
                        else "component_stock" if type_id in stock_only_inputs else "current_job")
            lines.append(_line(type_id, name, math.ceil(bought - 1e-6), category))
            quantity[type_id] = lines[-1].quantity
            charged[type_id] = ledger.spent[type_id]
    for line in lines:
        if line.type_id in charged:
            total = charged[line.type_id]
            cost = None if total is None else total * line.quantity / quantity[line.type_id]
        else:
            cost = book_cost(books, line.type_id, line.quantity)
        if cost is None:
            logger.warning(
                "ShoppingListBuilder: material type_id=%s has no price (no Jita 4-4 sell order or trade); "
                "bought at an unknown cost", line.type_id,
            )
            line.notes = UNPRICED_LINE_NOTE
            continue
        line.estimated_total = cost
        line.estimated_unit_price = cost / line.quantity
    return lines


def _merge_lines(shopping: list[ShoppingItem]) -> list[ShoppingItem]:
    """One line per (category, material): quantities and totals summed.

    A sub-build split over several jobs (or several jobs sharing a material)
    otherwise lists the material once per job (x13, x13, x11 instead of
    x37). The unit price per material is one lookup, so it is the same on
    every line; distinct notes are kept, joined with "; ". First-seen order.
    """
    merged: dict[tuple[str, int], ShoppingItem] = {}
    for item in shopping:
        key = (item.shopping_category, item.type_id)
        line = merged.get(key)
        if line is None:
            merged[key] = ShoppingItem(**vars(item))
            continue
        line.quantity += item.quantity
        # One unpriced part makes the merged total unknown, never a partial sum.
        line.estimated_total = (
            None if line.estimated_total is None or item.estimated_total is None
            else line.estimated_total + item.estimated_total
        )
        if item.notes and item.notes not in (line.notes or "").split("; "):
            line.notes = f"{line.notes}; {item.notes}" if line.notes else item.notes
    return list(merged.values())


def build_corp_stock_map(corp_assets: list[Any], meta_resolver: Any) -> dict[int, int]:
    """{type_id: quantity} of material stock, excluding blueprints.

    Shared by ChainPlanner (sub-manufacture nets corp stock before deciding
    to build) and ShoppingListBuilder, so both read the same stock.
    Pre-warms meta_resolver's cache with every distinct asset type_id in one
    batched SDE query (prefetch() is idempotent); without it is_blueprint()
    below would open one SDE session per distinct type_id.
    """
    type_ids = {int(_asset_attr(a, "type_id") or 0) for a in corp_assets}
    meta_resolver.prefetch({t for t in type_ids if t > 0})

    stock: dict[int, int] = {}
    for asset in corp_assets:
        type_id = int(_asset_attr(asset, "type_id") or 0)
        if type_id <= 0:
            continue
        if meta_resolver.is_blueprint(type_id):
            continue  # blueprints are not material stock
        qty = int(_asset_attr(asset, "quantity") or 0)
        if qty <= 0:
            continue
        stock[type_id] = stock.get(type_id, 0) + qty
    return stock


def _positive_int(value: Any) -> int | None:
    """int(value) if it converts to a positive integer, else None."""
    if value is None:
        return None
    try:
        n = int(value)
    except (TypeError, ValueError):
        return None
    return n if n > 0 else None


def _asset_attr(asset: Any, attr: str) -> Any:
    if isinstance(asset, dict):
        return asset.get(attr)
    return getattr(asset, attr, None)
