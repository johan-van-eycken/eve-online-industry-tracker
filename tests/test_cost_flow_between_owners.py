"""Stock cost flows between related owners (the corp and its tracked pilots), a pilot's residual
lot it still holds never costs the corp, and partly known stock prices only its unknown part at
the buy price. Fake ids and values throughout."""
from __future__ import annotations

from datetime import datetime, timezone

from eve_online_industry_tracker.application.characters import cost_basis as cost_basis_module
from types import SimpleNamespace

import pytest

from eve_online_industry_tracker.application.characters.cost_basis import asset_cost, cost_basis
from eve_online_industry_tracker.application.daily_planner.sale_stock import sale_stock
from eve_online_industry_tracker.application.industry.service import IndustryService
from eve_online_industry_tracker.application.market_analysis.pricing_suggestion_service import PricingSuggestionService
from eve_online_industry_tracker.db_models import (
    CharacterAssetHistoryModel,
    CharacterAssetsModel,
    CharacterIndustryJobsModel,
    CharacterModel,
    CharacterWalletTransactionsModel,
    CorporationAssetHistoryModel,
    CorporationAssetsModel,
    CorporationIndustryJobsModel,
    CorporationModel,
)
from eve_online_industry_tracker.infrastructure.models import CharacterMarketOrdersModel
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
    # Partly costed is an estimate: not a known owned cost, nor the certain owned_asset_item_value.
    assert line["owned_cost_basis_known"] is False and line["price_source"] == "owned_partial_cost"


def test_bundled_asset_costs_match_the_recorded_fixture_costs(session_provider) -> None:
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

    # Hand-computed: MODULE (10 x 100 + 30 x 200) / 40, OTHER its latest history row, RIG its only
    # history row (no source), RIG + 1 only another corp's history.
    assert bundled == {MODULE: (175.0, "manufactured", "asset", 40), OTHER: (90.0, "manufactured", "asset_history", None),
                       RIG: (70.0, "recorded", "asset_history", None)}
    assert per_type == {**{t: cost[:3] for t, cost in bundled.items()}, RIG + 1: (None, None, None)}


def test_current_assets_of_two_corps_with_the_same_type_never_mix(session_provider) -> None:
    from eve_online_industry_tracker.application.characters.cost_basis import asset_costs

    _seed(session_provider,
          _asset(CorporationAssetsModel, {"corporation_id": CORP}, 1, MODULE, 10,
                 acquisition_unit_cost=100.0, acquisition_source="bought"),
          _asset(CorporationAssetsModel, {"corporation_id": CORP + 1}, 2, MODULE, 30,
                 acquisition_unit_cost=200.0, acquisition_source="manufactured"))
    app_session = session_provider.app_session()
    kwargs = dict(app_session=app_session, owner_kind="corporation", type_ids=[MODULE])

    assert asset_costs(owner_id=CORP, **kwargs) == {MODULE: (100.0, "bought", "asset", 10)}
    assert asset_costs(owner_id=CORP + 1, **kwargs) == {MODULE: (200.0, "manufactured", "asset", 30)}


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


def test_a_pilot_in_an_untracked_corp_takes_the_cost_of_any_tracked_owner(session_provider) -> None:
    """Baron's corp is not tracked: the corp-built rigs fitted on him and Knight's builds in his cargo
    still take their recorded cost."""
    baron = 2
    app_session = session_provider.app_session()
    app_session.add(CharacterModel(character_id=baron, character_name="Baron", corporation_id=CORP + 50))
    app_session.commit()
    app_session.close()
    _seed(session_provider,
          _asset(CharacterAssetsModel, {"character_id": baron}, 1001, RIG, 3),
          _asset(CharacterAssetsModel, {"character_id": baron}, 1002, MODULE, 5),
          _corp_job(7, RIG, 10, 4_000_000.0, "2026-11-01T00:00:00Z"),
          CharacterIndustryJobsModel(character_id=PILOT, job_id=8, status="delivered", activity_id=1,
                                     product_type_id=MODULE, output_quantity=5, unit_build_cost=900.0,
                                     completed_date="2026-11-02T00:00:00Z"))
    chars = [{"character_id": baron, "character_name": "Baron", "corporation_id": CORP + 50}]
    service = _build_service(sessions=session_provider, characters=chars, corporations=[])
    _, costs = service._get_owned_item_inventory(owned_blueprints_scope=f"character:{baron}")

    assert (costs[RIG], costs[MODULE]) == (pytest.approx(4_000_000.0), pytest.approx(900.0))
    app_session = session_provider.app_session()
    assert cost_basis(app_session=app_session, owner_kind="character", owner_id=baron, type_id=MODULE,
                      fifo={})[2:] == ("related_owner", "from Knight build")


def test_units_on_a_pilots_own_sell_order_are_still_its_own(session_provider) -> None:
    """The pilot's residual sits on its personal sell order, not in its assets: no corp lot."""
    _seed(session_provider,
          _pilot_buy(1, "2026-11-01T00:00:00Z", MODULE, 10, 1_000_000.0),
          CharacterMarketOrdersModel(character_id=PILOT, order_id=1, type_id=MODULE, is_corporation=False,
                                     is_buy_order=False, price=2_000_000.0, volume_total=10, volume_remain=10),
          _corp_job(675169231, MODULE, 40, 13_540_000.0, "2026-11-14T00:00:00Z"))

    pricing = PricingSuggestionService(state=SimpleNamespace(), sessions=session_provider)

    assert pricing._get_cost_basis(character_id=PILOT, type_id=MODULE, corporation_id=CORP)[0] == 13_540_000.0


def test_sale_stock_looks_each_owner_type_up_once(app_engine, monkeypatch) -> None:
    from sqlalchemy.orm import sessionmaker
    session = sessionmaker(bind=app_engine, future=True)()
    session.add_all([
        CorporationAssetsModel(corporation_id=CORP, item_id=5000, type_id=17366, location_id=1, quantity=1,
                               is_container=True, container_name="Market", is_singleton=True,
                               is_blueprint_copy=False),
        *[CorporationAssetsModel(corporation_id=CORP, item_id=item_id, type_id=MODULE, type_category_id=7,
                                 location_id=5000, quantity=2, is_singleton=False, is_blueprint_copy=False,
                                 is_container=False) for item_id in (1, 2, 3)],
    ])
    session.commit()
    calls: list[tuple] = []
    real = cost_basis_module.cost_basis

    def counted(**kwargs):
        calls.append((kwargs["owner_kind"], kwargs["owner_id"], kwargs["type_id"]))
        return real(**kwargs)

    import eve_online_industry_tracker.application.daily_planner.sale_stock as sale_stock_module
    monkeypatch.setattr(sale_stock_module, "cost_basis", counted)

    lines = sale_stock(session, ["Market"], now=datetime(2026, 12, 10, tzinfo=timezone.utc))

    assert len(lines) == 3 and calls == [("corporation", CORP, MODULE)]
    assert "fifo" not in lines[0].cost_source.lower()  # no ledger was consulted


def _two_residuals_one_moved(session_provider) -> None:
    """Pilot residuals L1 10 @ 1M (Nov 1) and L2 10 @ 2M (Nov 10); the pilot holds 10 and moved 10 to
    the corp unstamped. The pilot's own FIFO prices its 10 at L1, so the corp's 10 are L2."""
    _seed(session_provider,
          _pilot_buy(1, "2026-11-01T00:00:00Z", MODULE, 10, 1_000_000.0),
          _pilot_buy(2, "2026-11-10T00:00:00Z", MODULE, 10, 2_000_000.0),
          _asset(CharacterAssetsModel, {"character_id": PILOT}, 1001, MODULE, 10),
          _asset(CorporationAssetsModel, {"corporation_id": CORP}, 1002, MODULE, 10))


def test_the_builder_never_costs_one_residual_lot_twice(session_provider) -> None:
    _two_residuals_one_moved(session_provider)
    service = _build_service(sessions=session_provider, characters=CHARS, corporations=[])
    _, costs = service._get_owned_item_inventory(owned_blueprints_scope="all")

    assert costs[MODULE] == pytest.approx((10 * 1_000_000.0 + 10 * 2_000_000.0) / 20)


def test_a_corp_sell_order_takes_the_residual_the_pilot_no_longer_prices(session_provider) -> None:
    _two_residuals_one_moved(session_provider)
    pricing = PricingSuggestionService(state=SimpleNamespace(), sessions=session_provider)

    assert pricing._get_cost_basis(character_id=PILOT, type_id=MODULE, corporation_id=CORP)[0] == 2_000_000.0


def test_a_related_owner_cost_is_labelled_and_counted_as_an_estimate(session_provider) -> None:
    from eve_online_industry_tracker.application.industry.market_enrichment import _is_certain_price_source
    _seed(session_provider,
          _asset(CharacterAssetsModel, {"character_id": PILOT}, 1001, RIG, 3),
          _corp_job(7, RIG, 10, 4_000_000.0, "2026-11-01T00:00:00Z"))
    service = _build_service(sessions=session_provider, characters=CHARS, corporations=[])
    _, costs = service._get_owned_item_inventory(owned_blueprints_scope=f"character:{PILOT}")

    lines, _ = IndustryService._plan_take_or_buy_material_nodes(
        [{"type_id": RIG, "type_name": "Fake Item", "quantity": 3}],
        available_owned_item_quantity_by_type_id={RIG: 3}, owned_item_unit_cost_by_type_id=costs,
        sell_price_map={RIG: {"unit_price": 5_000_000.0}}, adjusted_price_map={})
    (line,) = lines
    assert (line["unit_price"], line["price_source"]) == (pytest.approx(4_000_000.0), "owned_related_cost")
    assert line["uses_unknown_owned_cost_basis"] is False  # a related cost is a cost, not unknown
    assert not _is_certain_price_source(line["price_source"])  # but a proxy: estimated


def test_stock_without_an_asset_cost_of_its_own_stays_unknown(session_provider) -> None:
    # The pilot holds 100: 10 carry an acquisition cost, 90 do not, and the ledger has no lot.
    _seed(session_provider,
          _asset(CharacterAssetsModel, {"character_id": PILOT}, 1001, MODULE, 10, acquisition_unit_cost=50.0),
          _asset(CharacterAssetsModel, {"character_id": PILOT}, 1002, MODULE, 90))
    service = _build_service(sessions=session_provider, characters=CHARS, corporations=[])
    _, costs = service._get_owned_item_inventory(owned_blueprints_scope=f"character:{PILOT}")

    assert costs[MODULE] == pytest.approx(50.0)
    assert costs.known_share[MODULE] == pytest.approx(0.1)
