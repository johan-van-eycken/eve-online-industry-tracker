"""The Industry Builder's owned stock costs the realised-profit ledger's FIFO of the
owner's on-hand units, the same source as Market Orders. Fake values throughout."""
from __future__ import annotations

import pytest

from eve_online_industry_tracker.application.characters import realized_profit as rp
from eve_online_industry_tracker.db_models import (
    CharacterAssetsModel,
    CharacterModel,
    CharacterWalletTransactionsModel,
    CorporationAssetsModel,
    CorporationWalletTransactionsModel,
)
from test_industry_service_history_fallback import _build_service

MATERIAL, OTHER = 16_000, 16_001
CHARS = [{"character_id": 1, "character_name": "Builder", "corporation_id": 10}]


def _asset(model, owner: dict, item_id: int, type_id: int, quantity: int, **extra):
    return model(**owner, item_id=item_id, type_id=type_id, type_name="Fake Material", type_category_name="Material",
                 location_id=6001, location_flag="Hangar", is_singleton=False, is_blueprint_copy=False,
                 quantity=quantity, is_container=False, is_asset_safety_wrap=False, is_ship=False,
                 is_office_folder=False, **extra)


def _char_buy(transaction_id: int, date: str, type_id: int, quantity: int, unit_price: float):
    return CharacterWalletTransactionsModel(
        character_id=1, transaction_id=transaction_id, client_name="Seller", date=date, is_buy=True,
        is_personal=True, quantity=quantity, type_id=type_id, type_name="Fake Material",
        unit_price=unit_price, total_price=unit_price * quantity)


def _corp_buy(transaction_id: int, date: str, type_id: int, quantity: int, unit_price: float):
    return CorporationWalletTransactionsModel(
        corporation_id=10, division=1, transaction_id=transaction_id, client_name="Seller", date=date, is_buy=True,
        quantity=quantity, type_id=type_id, type_name="Fake Material", unit_price=unit_price,
        total_price=unit_price * quantity)


def _inventory(session_provider, rows, scope: str = "all", **kwargs):
    app_session = session_provider.app_session()
    app_session.add(CharacterModel(character_id=1, character_name="Builder"))
    app_session.add_all(rows)
    app_session.commit()
    app_session.close()
    service = _build_service(sessions=session_provider, characters=CHARS, corporations=[])
    return service, service._get_owned_item_inventory(owned_blueprints_scope=scope, **kwargs)


def test_take_cost_is_the_ledger_fifo_of_the_on_hand_units(session_provider) -> None:
    _, (quantities, costs) = _inventory(session_provider, [
        _asset(CharacterAssetsModel, {"character_id": 1}, 1001, MATERIAL, 15, type_average_price=9.0),
        _char_buy(1, "2026-11-01T00:00:00Z", MATERIAL, 10, 1_000_000.0),
        _char_buy(2, "2026-11-05T00:00:00Z", MATERIAL, 10, 1_200_000.0),
    ])

    assert quantities[MATERIAL] == 15
    assert costs[MATERIAL] == pytest.approx((10 * 1_000_000.0 + 5 * 1_200_000.0) / 15)


def test_one_replay_per_owner_per_compute(session_provider, monkeypatch) -> None:
    replays: list[int] = []
    real = rp._BaseRealizedProfitLedgerService.fifo_unit_costs

    def counted(self, *, owner_id, **kwargs):
        replays.append(int(owner_id))
        return real(self, owner_id=owner_id, **kwargs)

    # Counted at the ledger read: the corp's own replay also replays its pilots inside it.
    monkeypatch.setattr(rp._BaseRealizedProfitLedgerService, "fifo_unit_costs", counted)
    fifo_cache: dict = {}
    service, _ = _inventory(session_provider, [
        _asset(CharacterAssetsModel, {"character_id": 1}, 1001, MATERIAL, 5),
        _asset(CharacterAssetsModel, {"character_id": 1}, 1002, OTHER, 5),
        _asset(CorporationAssetsModel, {"corporation_id": 10}, 1003, MATERIAL, 5),
        _asset(CorporationAssetsModel, {"corporation_id": 10}, 1004, OTHER, 5),
        _char_buy(1, "2026-11-01T00:00:00Z", MATERIAL, 5, 100.0),
        _char_buy(2, "2026-11-01T00:00:00Z", OTHER, 5, 200.0),
    ], fifo_cache=fifo_cache)
    service._get_owned_item_inventory(owned_blueprints_scope="all", fifo_cache=fifo_cache)

    assert sorted(replays) == [1, 10]  # two types, two owners, two calls sharing the cache
    assert {key[:2] for key in fifo_cache} == {("character", 1), ("corporation", 10)}


def test_no_recorded_cost_is_unknown_not_a_market_estimate(session_provider) -> None:
    _, (quantities, costs) = _inventory(session_provider, [
        _asset(CharacterAssetsModel, {"character_id": 1}, 1001, MATERIAL, 5,
               type_average_price=12.0, type_adjusted_price=11.0),
    ])

    assert quantities[MATERIAL] == 5
    assert MATERIAL not in costs  # priced at the buy price, flagged uses_unknown_owned_cost_basis


def test_two_owners_are_weighted_by_their_own_stock(session_provider) -> None:
    _, (quantities, costs) = _inventory(session_provider, [
        _asset(CharacterAssetsModel, {"character_id": 1}, 1001, MATERIAL, 10),
        _asset(CorporationAssetsModel, {"corporation_id": 10}, 1002, MATERIAL, 30),
        _char_buy(1, "2026-11-01T00:00:00Z", MATERIAL, 10, 1_000_000.0),
        _corp_buy(2, "2026-11-05T00:00:00Z", MATERIAL, 30, 2_000_000.0),
    ])

    assert quantities[MATERIAL] == 40
    assert costs[MATERIAL] == pytest.approx((10 * 1_000_000.0 + 30 * 2_000_000.0) / 40)


def test_a_pilot_out_of_scope_still_feeds_the_corp_queue(session_provider) -> None:
    """The corp ledger merges its pilots' residual lots; only a pilot in scope prices them itself."""
    _, (_, costs) = _inventory(session_provider, [
        _asset(CharacterAssetsModel, {"character_id": 1}, 1001, MATERIAL, 10),
        _asset(CorporationAssetsModel, {"corporation_id": 10}, 1002, MATERIAL, 30),
        _char_buy(1, "2026-11-01T00:00:00Z", MATERIAL, 10, 1_000_000.0),
        _corp_buy(2, "2026-11-05T00:00:00Z", MATERIAL, 30, 2_000_000.0),
    ], scope="corporation:10")

    assert costs[MATERIAL] == pytest.approx((10 * 1_000_000.0 + 20 * 2_000_000.0) / 30)
