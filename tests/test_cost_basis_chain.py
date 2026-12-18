"""One cost-basis chain: ledger lot, owner's asset cost, owner's asset history, else unknown
(never the order's own price). Fake ids."""
from __future__ import annotations

from eve_online_industry_tracker.application.characters.cost_basis import cost_basis
from eve_online_industry_tracker.infrastructure.models import (
    CharacterAssetHistoryModel, CharacterAssetsModel, CharacterIndustryJobsModel,
    CorporationAssetHistoryModel,
)
from tests.test_pricing_paid_order_broker_fees import _service, _suggest

CHAR, CORP, TYPE = 1, 50, 12200


def _char_asset(item_id, qty, cost, source="bought"):
    return CharacterAssetsModel(
        character_id=CHAR, item_id=item_id, type_id=TYPE, location_id=1, location_type="station",
        location_flag="Hangar", is_singleton=False, is_blueprint_copy=False, is_container=False, is_asset_safety_wrap=False,
        is_ship=False, is_office_folder=False, quantity=qty,
        acquisition_unit_cost=cost, acquisition_source=source)


def test_the_ledger_lot_wins(session_provider):
    s = session_provider.app_session()
    s.add(_char_asset(1, 10, 99.0)); s.commit()
    fifo = {TYPE: (120.0, "fifo: industry job 7")}
    assert cost_basis(app_session=s, owner_kind="character", owner_id=CHAR, type_id=TYPE, fifo=fifo) == (
        120.0, "manufactured", "ledger_fifo", "fifo: industry job 7")


def test_asset_cost_when_the_ledger_has_no_lot(session_provider):
    s = session_provider.app_session()
    s.add_all([_char_asset(1, 10, 100.0), _char_asset(2, 30, 200.0)]); s.commit()
    cost, source, kind, detail = cost_basis(
        app_session=s, owner_kind="character", owner_id=CHAR, type_id=TYPE, fifo={TYPE: (None, "fifo: no open lot")})
    assert (cost, source, kind, detail) == (175.0, "bought", "asset", "fifo: no open lot")


def test_asset_history_is_the_last_resort_before_unknown(session_provider):
    s = session_provider.app_session()
    s.add(CharacterAssetHistoryModel(character_id=CHAR, item_id=1, observed_at="2026-11-01", type_id=TYPE,
                                     acquisition_unit_cost=80.0, acquisition_source="manufactured")); s.commit()
    assert cost_basis(app_session=s, owner_kind="character", owner_id=CHAR, type_id=TYPE, fifo={})[:3] == (
        80.0, "manufactured", "asset_history")
    assert cost_basis(app_session=s, owner_kind="character", owner_id=CHAR, type_id=TYPE + 1, fifo={}) == (
        None, None, None, f"fifo: no open lot of type {TYPE + 1}")


def test_a_corp_order_uses_corp_assets_not_character_jobs(session_provider):
    s = session_provider.app_session()
    s.add(CharacterIndustryJobsModel(
        character_id=CHAR, job_id=9, status="delivered", activity_id=1, product_type_id=TYPE,
        output_quantity=10, unit_build_cost=1.0))
    s.add(CorporationAssetHistoryModel(corporation_id=CORP, item_id=1, observed_at="2026-11-01", type_id=TYPE,
                                       acquisition_unit_cost=500.0, acquisition_source="industry_build"))
    s.commit()
    assert cost_basis(app_session=s, owner_kind="corporation", owner_id=CORP, type_id=TYPE, fifo={})[:3] == (
        500.0, "industry_build", "asset_history")
    assert cost_basis(app_session=s, owner_kind="corporation", owner_id=CORP + 1, type_id=TYPE, fifo={})[0] is None


def test_an_order_without_cost_basis_is_unknown_not_its_own_price():
    svc = _service(levels=[[3_500_000.0, 10]])
    svc._get_cost_basis = lambda **k: (None, None, None, "no lot")
    result = _suggest(svc, 3_807_000.0)
    assert result["cost_basis"] is None and result["break_even_price"] is None
    assert result["net_margin_pct_current"] is None and result["advised_price"] > 0
