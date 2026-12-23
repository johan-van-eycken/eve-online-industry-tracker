"""One margin basis, net proceeds: margin = (net - cost) / net, for Market Orders and the planner. Fake data."""
from __future__ import annotations

import pytest

from eve_online_industry_tracker.application import market_fees
from eve_online_industry_tracker.application.daily_planner.buy_exit import planner_margin_ok
from streamlit_ui.pages import marketorders as page

from tests.test_pricing_paid_order_broker_fees import COST, SALES_TAX, _service, _suggest


def test_margin_is_on_net_proceeds():
    assert market_fees.margin(market_fees.net_unit(100, 0.03, 0.02), 80) == pytest.approx(15 / 95)
    assert market_fees.margin(0.0, 80) is None


def test_min_target_price_gives_exactly_the_min_margin():
    p = market_fees.min_target_price(80, 0.03, 0.02, 0.10)
    assert p == pytest.approx(80 / (0.9 * 0.95))
    assert market_fees.margin(market_fees.net_unit(p, 0.03, 0.02), 80) == pytest.approx(0.10)
    assert market_fees.min_target_price(None, 0.03, 0.02, 0.10) is None
    assert market_fees.break_even_price(80, 0.03, 0.02) == pytest.approx(80 / 0.95)
    assert market_fees.break_even_price(None, 0.03, 0.02) is None


def test_isk_per_day_is_the_net_profit_over_the_selling_days():
    assert market_fees.isk_per_day(95.0, 80.0, 10, 5.0) == pytest.approx(30.0)
    assert market_fees.isk_per_day(95.0, None, 10, 5.0) is None
    assert market_fees.isk_per_day(95.0, 80.0, 10, None) is None


def test_advice_and_planner_agree_on_one_case():
    result = _suggest(_service(levels=[[3_500_000.0, 10]]), 3_807_000.0)
    net = 3_807_000.0 * (1 - SALES_TAX - 0.014775)
    assert result["net_margin_pct_current"] == pytest.approx((net - COST) / net * 100)
    assert result["net_profit_per_unit_current"] == pytest.approx(net - COST)
    margin_pct = result["net_margin_pct_current"]
    assert planner_margin_ok(margin_pct - 0.01)(net, COST) and not planner_margin_ok(margin_pct + 0.01)(net, COST)


def test_market_orders_est_profit_is_unchanged_in_isk():
    # 10 units at 100, cost 80, fees 5%: 150 ISK whatever the margin basis
    order = {"cost_basis_source": "market_buy", "price": 100.0, "total_price": 1000.0,
             "net_profit_per_unit_current": 15.0, "net_margin_pct_current": 1500 / 95}
    assert page._compute_sell_stats([order])["est_profit_current"] == pytest.approx(150)


def test_a_related_owner_cost_names_its_owner_and_a_missing_source_does_not_crash():
    assert page._cost_source_label({"acquisition_source": "manufactured", "cost_basis_source": "related_owner",
                                    "cost_basis_detail": "from Knight X1 build"}) == "Built, from Knight X1 build"
    assert page._cost_source_label({"acquisition_source": None, "cost_basis_source": "asset"}) == "Unknown"
    assert page._cost_source_label({"acquisition_source": "industry_build",
                                    "cost_basis_source": "asset_history"}) == "Industry Build (from history)"
