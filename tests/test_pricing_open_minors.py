"""Open pricing minors: certain vs estimated material cost, kept notes, labels and edge cases."""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from eve_online_industry_tracker.application.daily_planner import character_assigner as ca
from eve_online_industry_tracker.application.industry import market_enrichment
from eve_online_industry_tracker.application.industry.service import IndustryService
from eve_online_industry_tracker.application.market_pricing.price_policy import (
    MaterialBookLedger, SellBook, material_buy_price,
)
from eve_online_industry_tracker.application.market_pricing.service import MarketPricingService


class _Prices:
    def __init__(self, **_kw):
        pass

    def get_type_price_map(self, *, type_ids, hub="jita", side="sell", progress_callback=None):
        return {34: {"unit_price": 5.0, "price_source": "jita_4_4_book"},
                35: {"unit_price": 7.0, "price_source": "jita_4_4_book+vwap"},
                36: {"unit_price": 9.0, "price_source": "jita_4_4_book+last_ask"},
                204: {"unit_price": 100.0, "price_source": "jita_4_4_book+vwap"}}


def test_only_a_fully_walked_book_counts_as_certain_material_cost(monkeypatch):
    monkeypatch.setattr(market_enrichment, "MarketPricingService", _Prices)
    service = object.__new__(IndustryService)
    service._state = service._sessions = None
    row = {"type_id": 1, "manufacturing_job": {
        "materials": {str(t): {"type_id": t, "quantity": 1} for t in (34, 35, 36)},
        "expected_invention_materials": {"204": {"type_id": 204, "quantity": 0.5}}}}
    service._enrich_product_rows_with_material_prices([row])
    mj = row["manufacturing_job"]
    assert mj["certain_material_cost"] == pytest.approx(5.0)
    assert mj["estimated_material_cost"] == pytest.approx(7.0 + 9.0 + 50.0)


def test_an_unknown_book_quote_keeps_its_note():
    notes: list[str] = []
    book = SellBook((), None, None, "esi down")
    price, _source = IndustryService._resolve_preferred_unit_value(
        type_id=34, type_payload={}, sell_price_map={34: {"book": book, "unit_price": 6.0}},
        adjusted_price_map={}, quantity=10, notes=notes)
    assert price == 6.0
    assert notes == ["order book unavailable: esi down"]


# A partly built sub-material: 10 needed, the child plan builds 5. Book: 5 @ 10, then 20.
_BOOK = SellBook(((10.0, 5), (20.0, 100)), None, None, None)


def _prerequisite_plan(monkeypatch, *, build_cost, leaf_materials=()):
    service = object.__new__(IndustryService)
    child_plan = {"planned_quantity": 5, "estimated_total_cost": build_cost, "tree_node": {"label": "child"},
                  "leaf_materials": list(leaf_materials), "blueprint_type_id": 999, "runs": 5}
    monkeypatch.setattr(IndustryService, "_plan_blueprint_chain_for_quantity", lambda self, **kw: child_plan)
    monkeypatch.setattr(IndustryService, "_reactions_allowed_for_profile", lambda self, profile: False)
    return service._build_recursive_prerequisite_plan(
        adjusted_material_entries=[{"type_id": 34, "quantity": 10, "type_name": "Part"}],
        blueprint_type_id=1, build_from_bpc=False, include_reactions=False,
        selected_industry_profile=None, selected_character_modifiers=None, character_skill_levels_by_name={},
        adjusted_market_price_map={}, sell_price_map={34: {"book": _BOOK, "unit_price": 10.0}},
        blueprint_copy_assets_by_type_id={}, available_blueprint_copy_runs_by_type_id={},
        available_owned_item_quantity_by_type_id={}, invention_valuation_stock={},
        owned_item_unit_cost_by_type_id={}, blueprint_original_assets_by_type_id={},
        manufacturing_row_by_product_type_id={34: {"type_id": 34}}, reaction_row_by_product_type_id={},
        invention_row_by_blueprint_type_id={}, invention_context=None)


def _bought(plan):
    return [m for m in plan["procurement_materials"] if m.get("type_id") == 34 and m.get("unit_price") is not None]


def test_the_bought_rest_of_a_part_build_is_walked_on_its_own(monkeypatch):
    # Buying all 10 walks 5 @ 10 + 5 @ 20 = 150; the 5 bought beside the build are the cheapest 50.
    (line,) = _bought(_prerequisite_plan(monkeypatch, build_cost=90.0))
    assert line["quantity"] == 5
    assert line["line_total"] == pytest.approx(50.0)


def test_a_rejected_part_build_buys_the_whole_remainder_at_its_walk(monkeypatch):
    # Building 5 for 110 beats their marginal 100 ISK of asks? No: buy all 10 for 150.
    (line,) = _bought(_prerequisite_plan(monkeypatch, build_cost=110.0))
    assert line["quantity"] == 10
    assert line["line_total"] == pytest.approx(150.0)


def test_a_sub_builds_leaf_list_keeps_the_unknown_owned_cost_flag(monkeypatch):
    leaf = {"type_id": 36, "quantity": 2, "take_quantity": 2, "buy_quantity": 0, "line_total": 8.0,
            "uses_unknown_owned_cost_basis": True}
    plan = _prerequisite_plan(monkeypatch, build_cost=90.0, leaf_materials=[leaf])
    (kept,) = plan["activity_breakdown"]["manufacturing:34"]["leaf_materials"]
    assert kept["uses_unknown_owned_cost_basis"] is True


def test_a_nested_part_build_walks_its_bought_rest_too(monkeypatch):
    service = object.__new__(IndustryService)
    child_plan = {"planned_quantity": 5, "estimated_total_cost": 90.0, "tree_node": {"label": "child"},
                  "leaf_materials": [], "blueprint_type_id": 999, "runs": 5}
    monkeypatch.setattr(IndustryService, "_plan_blueprint_chain_for_quantity", lambda self, **kw: child_plan)
    out = service._source_chain_material(
        material={"type_id": 34, "quantity": 10, "type_name": "Part"}, desired_product_type_id=1,
        available_copy_runs={}, available_owned_item_quantities={}, owned_item_unit_costs={},
        invention_valuation_stock={}, next_visited=set(), depth=1,
        chain={"include_reactions": False, "sell_price_map": {34: {"book": _BOOK, "unit_price": 10.0}},
               "adjusted_market_price_map": {}, "reaction_row_by_product_type_id": {},
               "manufacturing_row_by_product_type_id": {34: {"type_id": 34}},
               "blueprint_copy_assets_by_type_id": {}, "character_name_by_id": None, "corporation_name_by_id": None})
    assert out["built_quantity"] == 5
    (line,) = out["leaf_materials"]
    assert (line["quantity"], line["line_total"]) == (5, pytest.approx(50.0))


def test_the_science_pot_holds_an_inventions_net_cost(monkeypatch):
    # Gross: fee 1 + inputs 100 before the corp stock; the charger's net (after stock, on the book) is 31.

    assigner = ca.CharacterAssigner()
    action = SimpleNamespace(action_type="invent", estimated_job_fee_isk=1.0, estimated_cost_isk=100.0)
    monkeypatch.setattr(assigner, "_planned_invents", lambda *a, **k: [(action, None)])
    monkeypatch.setattr(ca, "_row_bpcs", lambda *a, **k: [("bpc", None, 10)])
    monkeypatch.setattr(ca, "_owner_by_item", lambda decision: {})
    assigner._charger = SimpleNamespace(science_cost=lambda a: 31.0)
    decision = SimpleNamespace(decision="build", type_id=1,
                               overview_row={"needs_invention": True, "t1_blueprint_type_id": 5})
    gate = SimpleNamespace(check=lambda bp, activity: (frozenset(), None))
    out = assigner._science_candidates([decision], {}, [], gate, {}, probability_floor=0.0, material_books={})
    assert out == [(decision, "invent", 31.0)]


@pytest.mark.parametrize("pricing, expected", [
    ({"average_price": 12.0, "adjusted_price": 10.0}, (12.0, "esi_average_price")),
    ({"average_price": 0.0, "adjusted_price": 10.0}, (10.0, "esi_adjusted_price")),
    ({"adjusted_price": 10.0}, (10.0, "esi_adjusted_price")),
    ({}, (3.0, "sde_base_price")),
])
def test_the_reference_price_is_the_average_first_with_its_label(pricing, expected):
    assert IndustryService._reference_unit_price(
        type_id=34, type_payload={"base_price": 3.0}, adjusted_price_map={34: pricing}) == expected


# --- Price policy and pricing service edge cases ---------------------------------


def test_a_zero_quantity_is_quoted_at_the_first_unit_walking_nothing():
    q = material_buy_price(0, SellBook(((10.0, 5), (12.0, 5)), 11.0, None, None))
    assert (q.unit_price, q.source, q.covered) == (10.0, "jita_4_4_book", 0.0)


def test_a_take_skips_a_troll_level_and_leaves_it_in_the_book():
    ledger = MaterialBookLedger({1: SellBook(((10.0, 5), (500.0, 5)), 11.0, None, None)})
    quote = ledger.take(1, 8)                    # 5 walked at 10, 3 at vwap 11; the 500 ask is never walked
    assert (quote.unit_price, quote.source) == (pytest.approx((5 * 10 + 3 * 11) / 8), "jita_4_4_book+vwap")
    assert ledger._books[1].levels == ((500.0, 5),)
    assert (ledger.bought[1], ledger.spent[1]) == (8.0, pytest.approx(83.0))


def test_own_orders_are_left_out_per_type(app_session):
    from eve_online_industry_tracker.domain.eve_constants import JITA_4_4_STATION_ID
    from eve_online_industry_tracker.infrastructure.models import (
        CharacterMarketOrdersModel, CorporationMarketOrdersModel,
    )
    app_session.add_all([
        CorporationMarketOrdersModel(corporation_id=9, order_id=1, type_id=34, price=10.0, volume_remain=4,
                                     is_buy_order=False, location_id=JITA_4_4_STATION_ID),
        CharacterMarketOrdersModel(character_id=7, order_id=2, type_id=35, price=10.0, volume_remain=6,
                                   is_buy_order=False, location_id=JITA_4_4_STATION_ID),
        CharacterMarketOrdersModel(character_id=7, order_id=3, type_id=35, price=20.0, volume_remain=2,
                                   is_buy_order=False, location_id=JITA_4_4_STATION_ID),
    ])
    app_session.commit()
    out = MarketPricingService.without_own_orders(
        app_session, {34: [[10.0, 10], [20.0, 2]], 35: [[10.0, 10], [20.0, 2]]})
    assert out == {34: [[10.0, 6], [20.0, 2]], 35: [[10.0, 4]]}


def test_without_a_cache_row_or_trades_the_product_sells_at_its_cheapest_ask(monkeypatch):
    from test_overview_recent_trade_price import _service
    service = _service([])
    monkeypatch.setattr(service, "sell_books", lambda ids: {6: SellBook(((150.0, 3), (180.0, 9)), None, None, None)})
    monkeypatch.setattr(service, "_admin_value", lambda section, key: 5)
    out = service.product_prices({6: {"unit_price": 200.0}}, "jita")
    assert (out[6]["unit_price"], out[6]["price_source"], out[6]["order_book_unit_price"]) == (
        150.0, "order_book", 200.0)
