"""The overview's market fee context: the character's stored market fees where they apply."""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from eve_online_industry_tracker.domain.eve_constants import MARKET_HUBS

from eve_online_industry_tracker.application import market_fees
from eve_online_industry_tracker.application.industry.service import IndustryService

_STORED = {"jita_4_4": {"station_id": 60003760, "owner_corp_id": 1000035, "owner_faction_id": 500001,
                        "skills": {"accounting_level": 5, "broker_relations_level": 5},
                        "standings": {"faction_standing": 0.75, "corp_standing": 0.0}}}


class _NoRows:
    def query(self, *a):
        return self

    def filter(self, *a):
        return self

    def first(self):
        return None

    def close(self):
        pass


def _service(characters):
    manager = SimpleNamespace(get_character_by_id=lambda cid: characters.get(int(cid)))
    return IndustryService(state=SimpleNamespace(char_manager=manager, admin_settings=None, esi_service=None),
                           sessions=SimpleNamespace(sde_session=_NoRows, app_session=_NoRows))


def _untrained(market_fees_payload=None):
    return SimpleNamespace(skills={"skills": []}, standings=[], market_fees=market_fees_payload)


def test_the_fee_context_reads_the_characters_stored_jita_fees():
    # Its live skills are not loaded (all 0), the stored ones are trained: the stored ones count.
    ctx = _service({7: _untrained(_STORED)})._resolve_npc_market_fee_context(
        character_id=7, market_hub="jita", product_price_side="sell")
    settings = market_fees.MarketFeeSettings.from_admin(None)
    tax, broker, _ = market_fees.fees_from_stored_market_fees(_STORED, settings)
    assert ctx["rates"] == {"sales_tax_fraction": pytest.approx(tax), "broker_fee_fraction": pytest.approx(broker)}
    assert ctx["skills"] == {"accounting_level": 5, "broker_relations_level": 5}
    assert ctx["standings"]["faction_standing"] == 0.75
    assert (ctx["owner_corp_id"], ctx["owner_faction_id"]) == (1000035, 500001)


def test_without_stored_fees_the_fee_context_is_computed_live():
    ctx = _service({7: _untrained(None)})._resolve_npc_market_fee_context(
        character_id=7, market_hub="jita", product_price_side="sell")
    settings = market_fees.MarketFeeSettings.from_admin(None)
    assert ctx["rates"]["sales_tax_fraction"] == pytest.approx(market_fees.sales_tax_fraction(settings,
                                                                                              accounting_level=0))
    assert ctx["skills"] == {"accounting_level": 0, "broker_relations_level": 0}


def test_another_hub_than_jita_is_computed_live(monkeypatch):
    # The stored fees are Jita 4-4's: another hub's station has its own owner standings.
    monkeypatch.setitem(MARKET_HUBS, "amarr", {"label": "Amarr", "region_id": 1, "station_id": 2})
    ctx = _service({7: _untrained(_STORED)})._resolve_npc_market_fee_context(
        character_id=7, market_hub="amarr", product_price_side="sell")
    assert ctx["skills"] == {"accounting_level": 0, "broker_relations_level": 0}


# --- Whose fees: the corp director sells corp work -----------------------------------------------

_ROSTER = [{"character_id": 1, "corporation_id": 99, "is_corp_director": False},
           {"character_id": 2, "corporation_id": 99, "is_corp_director": True},
           {"character_id": 3, "corporation_id": 77, "is_corp_director": False}]


def _fee_context_character(scope, character_id=1, roster=_ROSTER):
    from types import MethodType

    from industry_service_fakes import _blueprint_row, _build_service

    service = _build_service(
        blueprint_rows=[_blueprint_row()], profile=None, character_modifiers=None, trained_skill_levels={},
        owned_assets=([], [], {}, {}, {}), adjusted_price_map={34: {"adjusted_price": 5.0}},
    )
    service._state.char_manager = SimpleNamespace(get_characters=lambda: roster)
    calls = []
    service._resolve_npc_market_fee_context = MethodType(
        lambda self, **kw: (calls.append(kw["character_id"]),
                            {"rates": {"sales_tax_fraction": 0.0, "broker_fee_fraction": 0.0},
                             "broker_fee_applies": True})[1], service)
    service.industry_manufacturing_product_overview(
        build_from_bpc=False, have_blueprint_source_only=False, maximize_bp_runs=False,
        owned_blueprints_scope=scope, character_id=character_id)
    return calls


def test_a_corp_overview_sells_at_the_directors_fees():
    assert _fee_context_character("corporation:99") == [2]
    assert _fee_context_character("all") == [2]


def test_a_personal_overview_sells_at_the_characters_own_fees():
    assert _fee_context_character("all_characters") == [1]
    assert _fee_context_character("character:1") == [1]


def test_a_corp_without_a_known_director_keeps_the_characters_fees():
    assert _fee_context_character("corporation:77", character_id=3) == [3]
