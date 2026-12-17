"""The overview's market fee context: the character's stored market fees where they apply."""
from __future__ import annotations

from types import SimpleNamespace

import pytest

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


def test_another_hub_than_jita_is_computed_live():
    # The stored fees are Jita 4-4's: another hub's station has its own owner standings.
    ctx = _service({7: _untrained(_STORED)})._resolve_npc_market_fee_context(
        character_id=7, market_hub="amarr", product_price_side="sell")
    assert ctx["skills"] == {"accounting_level": 0, "broker_relations_level": 0}
