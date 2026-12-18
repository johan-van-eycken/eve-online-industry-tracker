"""Fallback rates and TTLs come from the admin schema, not from a second literal."""
from __future__ import annotations

import time
from types import SimpleNamespace

import pytest

from eve_online_industry_tracker.application.characters.realized_profit import _fallback_fee_rates
from eve_online_industry_tracker.application.industry.job_cost import JobSurchargeRates
from eve_online_industry_tracker.application.industry.service import IndustryService
from eve_online_industry_tracker.config.admin_settings import schema_default


def _admin(**values):
    return SimpleNamespace(get=lambda section, key: values.get(key, schema_default(section, key)))


def test_realized_profit_fallback_rates_follow_the_fee_settings():
    assert _fallback_fee_rates(None) == pytest.approx((0.075 * (1 - 0.11 * 5), 0.03))
    assert _fallback_fee_rates(_admin(broker_fee_base=0.04))[1] == 0.04


def test_job_cost_scc_defaults_are_the_schema_defaults():
    rates = JobSurchargeRates()
    assert rates.scc == schema_default("industry", "scc_surcharge")
    assert rates.research_scc == schema_default("industry", "research_scc_surcharge")


@pytest.mark.parametrize("age,refetched", [(4000, True), (100, False)])
def test_adjusted_price_cache_uses_the_admin_ttl(age, refetched):
    cached = {1: {"adjusted_price": 1.0}}
    esi = SimpleNamespace(get_market_prices=lambda: [{"type_id": 2, "adjusted_price": 5.0}])
    state = SimpleNamespace(admin_settings=_admin(market_prices_cache_ttl_seconds=3600), esi_service=esi,
                            _industry_adjusted_market_price_cache=(time.time() - age, cached))
    result = IndustryService(state=state)._get_adjusted_market_price_map()
    assert (result is not cached) is refetched
