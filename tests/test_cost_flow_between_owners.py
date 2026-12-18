"""Stock cost flows between related owners (the corp and its tracked pilots), a pilot's residual
lot it still holds never costs the corp, and partly known stock prices only its unknown part at
the buy price. Fake ids and values throughout."""
from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from eve_online_industry_tracker.application.characters.cost_basis import asset_cost, cost_basis
from eve_online_industry_tracker.application.daily_planner.sale_stock import sale_stock
from eve_online_industry_tracker.application.industry.service import IndustryService
from eve_online_industry_tracker.application.market_analysis.pricing_suggestion_service import PricingSuggestionService
from eve_online_industry_tracker.db_models import (
    CharacterAssetHistoryModel,
    CharacterAssetsModel,
    CharacterModel,
    CharacterWalletTransactionsModel,
    CorporationAssetHistoryModel,
    CorporationAssetsModel,
    CorporationIndustryJobsModel,
    CorporationModel,
)
from test_industry_service_history_fallback import _build_service

PILOT, CORP, RIG, MODULE, OTHER = 1, 10, 31_000, 12_200, 12_201
CHARS = [{"character_id": PILOT, "character_name": "Knight", "corporation_id": CORP}]


def _asset(model, owner: dict, item_id: int, type_id: int, quantity: int, **extra):
    return model(**owner, item_id=item_id, type_id=type_id, type_name="Fake Item", type_category_name="Module",
                 location_id=6001, location_flag="Hangar", is_singleton=False, is_blueprint_copy=False,
                 quantity=quantity, is_container=False, is_asset_safety_wrap=False, is_ship=False,
                 is_office_folder=False, **extra)


def _corp_job(job_id: int, type_id: int, quantity: int, unit_cost: float, completed: str):
    return CorporationIndustryJobsModel(
        corporation_id=CORP, job_id=job_id, status="delivered", activity_id=1, start_date=completed,
        end_date=completed, completed_date=completed, blueprint_type_id=type_id + 1000, product_type_id=type_id,
        runs=quantity, successful_runs=quantity, output_quantity=quantity, unit_build_cost=unit_cost)


def _pilot_buy(transaction_id: int, date: str, type_id: int, quantity: int, unit_price: float):
    return CharacterWalletTransactionsModel(
        character_id=PILOT, transaction_id=transaction_id, client_name="Seller", date=date, is_buy=True,
        is_personal=True, quantity=quantity, type_id=type_id, type_name="Fake Item",
        unit_price=unit_price, total_price=unit_price * quantity)


def _seed(session_provider, *rows) -> None:
    app_session = session_provider.app_session()
    app_session.add(CharacterModel(character_id=PILOT, character_name="Knight", corporation_id=CORP))
    app_session.add(CorporationModel(corporation_id=CORP, corporation_name="Corp X"))
    app_session.add_all(rows)
    app_session.commit()
    app_session.close()


def test_rigs_built_by_the_corp_and_fitted_on_a_pilot_take_the_corp_cost(session_provider) -> None:
    _seed(session_provider,
          _asset(CharacterAssetsModel, {"character_id": PILOT}, 1001, RIG, 3),
          _corp_job(7, RIG, 10, 4_000_000.0, "2026-11-01T00:00:00Z"))

    service = _build_service(sessions=session_provider, characters=CHARS, corporations=[])
    _, costs = service._get_owned_item_inventory(owned_blueprints_scope=f"character:{PILOT}")

    assert costs[RIG] == pytest.approx(4_000_000.0)
    assert RIG not in costs.known_share  # fully costed: not flagged unknown
    app_session = session_provider.app_session()
    assert cost_basis(app_session=app_session, owner_kind="character", owner_id=PILOT, type_id=RIG, fifo={})[:4] == (
        4_000_000.0, "manufactured", "related_owner", "from Corp X build")


def test_a_pilot_residual_still_held_does_not_cost_a_corp_sell_order(session_provider) -> None:
    _seed(session_provider,
          _pilot_buy(1, "2026-11-01T00:00:00Z", MODULE, 10, 1_000_000.0),
          _asset(CharacterAssetsModel, {"character_id": PILOT}, 1001, MODULE, 10),
          _corp_job(675169231, MODULE, 40, 13_540_000.0, "2026-11-14T00:00:00Z"))

    pricing = PricingSuggestionService(state=SimpleNamespace(), sessions=session_provider)

    assert pricing._get_cost_basis(character_id=PILOT, type_id=MODULE, corporation_id=CORP) == (
        13_540_000.0, "manufactured", "ledger_fifo", "fifo: industry job 675169231")


def test_a_pilot_residual_no_longer_held_stays_in_the_corp_walk(session_provider) -> None:
    """The pilot moved its units to the corp by a route no stamp recorded: they stay the corp's oldest."""
    _seed(session_provider,
          _pilot_buy(1, "2026-11-01T00:00:00Z", MODULE, 10, 1_000_000.0),
          _corp_job(2, MODULE, 30, 2_000_000.0, "2026-11-05T00:00:00Z"),
          _asset(CorporationAssetsModel, {"corporation_id": CORP}, 1002, MODULE, 30))

    service = _build_service(sessions=session_provider, characters=CHARS, corporations=[])
    _, costs = service._get_owned_item_inventory(owned_blueprints_scope="all")

    assert costs[MODULE] == pytest.approx((10 * 1_000_000.0 + 20 * 2_000_000.0) / 30)
    pricing = PricingSuggestionService(state=SimpleNamespace(), sessions=session_provider)
    assert pricing._get_cost_basis(character_id=PILOT, type_id=MODULE, corporation_id=CORP)[0] == 1_000_000.0


def test_partly_known_stock_prices_only_the_unknown_part_at_buy_price(session_provider) -> None:
    # The pilot holds 15, the ledger prices 10 of them; no asset, history or related-owner cost for the rest.
    _seed(session_provider,
          _pilot_buy(1, "2026-11-01T00:00:00Z", MODULE, 10, 100.0),
          _asset(CharacterAssetsModel, {"character_id": PILOT}, 1001, MODULE, 15))
    service = _build_service(sessions=session_provider, characters=CHARS, corporations=[])
    quantities, costs = service._get_owned_item_inventory(owned_blueprints_scope=f"character:{PILOT}")

    assert quantities[MODULE] == 15
    assert costs[MODULE] == pytest.approx(100.0)
    assert costs.known_share[MODULE] == pytest.approx(10 / 15)

    lines, _ = IndustryService._plan_take_or_buy_material_nodes(
        [{"type_id": MODULE, "type_name": "Fake Item", "quantity": 15}],
        available_owned_item_quantity_by_type_id={MODULE: 15},
        owned_item_unit_cost_by_type_id=costs,
        sell_price_map={MODULE: {"unit_price": 160.0}},
        adjusted_price_map={},
    )
    (line,) = lines
    assert line["sourcing_strategy"] == "take"
    assert line["unit_price"] == pytest.approx((10 * 100.0 + 5 * 160.0) / 15)
    assert line["uses_unknown_owned_cost_basis"] is True


def test_bundled_asset_costs_equal_the_per_type_lookup(session_provider) -> None:
    from eve_online_industry_tracker.application.characters.cost_basis import asset_costs

    types = [MODULE, OTHER, RIG, RIG + 1]
    _seed(session_provider,
          _asset(CorporationAssetsModel, {"corporation_id": CORP}, 1, MODULE, 10,
                 acquisition_unit_cost=100.0, acquisition_source="bought"),
          _asset(CorporationAssetsModel, {"corporation_id": CORP}, 2, MODULE, 30,
                 acquisition_unit_cost=200.0, acquisition_source="manufactured"),
          _asset(CorporationAssetsModel, {"corporation_id": CORP}, 3, OTHER, 5),
          CorporationAssetHistoryModel(corporation_id=CORP, item_id=3, observed_at="2026-11-01", type_id=OTHER,
                                       acquisition_unit_cost=80.0, acquisition_source="bought"),
          CorporationAssetHistoryModel(corporation_id=CORP, item_id=3, observed_at="2026-11-09", type_id=OTHER,
                                       acquisition_unit_cost=90.0, acquisition_source="manufactured"),
          CorporationAssetHistoryModel(corporation_id=CORP, item_id=4, observed_at="2026-11-02", type_id=RIG,
                                       acquisition_unit_cost=70.0, acquisition_source=None),
          CorporationAssetHistoryModel(corporation_id=CORP + 1, item_id=5, observed_at="2026-11-03",
                                       type_id=RIG + 1, acquisition_unit_cost=60.0))
    app_session = session_provider.app_session()

    bundled = asset_costs(app_session=app_session, owner_kind="corporation", owner_id=CORP, type_ids=types)
    per_type = {t: asset_cost(app_session=app_session, owner_kind="corporation", owner_id=CORP, type_id=t)
                for t in types}

    assert {t: bundled.get(t, (None, None, None)) for t in types} == per_type
    assert per_type == {MODULE: (175.0, "manufactured", "asset"), OTHER: (90.0, "manufactured", "asset_history"),
                        RIG: (70.0, "unknown", "asset_history"), RIG + 1: (None, None, None)}


def test_sale_stock_uses_the_cost_basis_chain(app_engine) -> None:
    from sqlalchemy.orm import sessionmaker
    session = sessionmaker(bind=app_engine, future=True)()
    session.add_all([
        CharacterModel(character_id=PILOT, character_name="Knight", corporation_id=CORP),
        CorporationModel(corporation_id=CORP, corporation_name="Corp X"),
        CorporationAssetsModel(corporation_id=CORP, item_id=5000, type_id=17366, location_id=1, quantity=1,
                               is_container=True, container_name="Market", is_singleton=True,
                               is_blueprint_copy=False),
        *[CorporationAssetsModel(corporation_id=CORP, item_id=item_id, type_id=type_id, type_name=f"type{type_id}",
                                 type_category_id=7, location_id=5000, quantity=4, is_singleton=False,
                                 is_blueprint_copy=False, is_container=False)
          for item_id, type_id in ((1, MODULE), (2, RIG), (3, OTHER))],
        CharacterAssetHistoryModel(character_id=PILOT, item_id=9, observed_at="2026-11-01", type_id=RIG,
                                   acquisition_unit_cost=55.0, acquisition_source="bought"),
    ])
    session.commit()
    fifo = {("corporation", CORP): {MODULE: (120.0, "fifo: industry job 1")}}

    lines = sale_stock(session, ["Market"], now=datetime(2026, 12, 10, tzinfo=timezone.utc),
                       fifo=lambda kind, owner_id: fifo.get((kind, owner_id), {}))

    by_type = {line.type_id: (line.unit_cost, line.cost_source) for line in lines}
    assert by_type[MODULE] == (120.0, "ledger_fifo")
    assert by_type[RIG] == (55.0, "related_owner: from Knight history")
    assert by_type[OTHER][0] is None and by_type[OTHER][1].startswith("unknown: no cost basis")
