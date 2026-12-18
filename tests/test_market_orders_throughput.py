"""Market Orders throughput: selling into the Jita buy orders, slow movers,
and the realized ISK/day next to the estimate. Fake data."""
from __future__ import annotations

from datetime import date
from types import SimpleNamespace

from sqlalchemy.orm import sessionmaker

from eve_online_industry_tracker.application.market_pricing.service import MarketPricingService
from eve_online_industry_tracker.application.market_analysis import pricing_suggestion_service as ps
from eve_online_industry_tracker.infrastructure.models import CorporationMarketOrdersModel
from eve_online_industry_tracker.infrastructure.persistence import market_orderbook_view_cache_repo as view_repo

JITA_4_4 = 60003760
Service = ps.PricingSuggestionService


# --- selling into the buy orders ---------------------------------------------------

def test_instant_sell_walks_the_buy_orders_best_first():
    sale = Service._instant_sell([[10.0, 5], [9.0, 10]], quantity=8, cost_basis=7.0, sales_tax=0.04)
    assert sale["units"] == 8
    assert sale["gross"] == 77.0                      # 5 x 10 + 3 x 9
    assert round(sale["net_profit"], 2) == 17.92      # 77 x 0.96 - 8 x 7
    assert round(sale["net_margin_pct"], 1) == 24.2  # on net proceeds: 17.92 / 73.92


def test_instant_sell_takes_only_what_the_buy_orders_hold():
    sale = Service._instant_sell([[10.0, 5]], quantity=8, cost_basis=7.0, sales_tax=0.0)
    assert (sale["units"], sale["gross"], sale["net_profit"]) == (5, 50.0, 15.0)


def test_instant_sell_without_buy_orders_or_cost():
    assert Service._instant_sell([], quantity=8, cost_basis=7.0, sales_tax=0.0) is None
    assert Service._instant_sell([[10.0, 5]], quantity=8, cost_basis=None, sales_tax=0.0)["net_profit"] is None


def test_own_buy_orders_are_no_buyers(app_engine):
    factory = sessionmaker(bind=app_engine, future=True)
    session = factory()
    view_repo.upsert_views(session, hub="jita", region_id=10000002, station_id=JITA_4_4, side="buy",
                           at_hub=True, views_by_type_id={34: [(9.0, 10), (10.0, 5)]}, depth=10)
    session.add(CorporationMarketOrdersModel(corporation_id=9, order_id=1, type_id=34, price=10.0, volume_remain=5,
                                             is_buy_order=True, location_id=JITA_4_4))
    session.commit()
    session.close()
    svc = Service.__new__(Service)
    svc._sessions = SimpleNamespace(app_session=factory)
    svc._market_pricing = MarketPricingService(state=None)  # orderbook_depth at its schema default
    assert [tuple(lv) for lv in svc._get_buy_levels(type_id=34)] == [(9.0, 10)]


def test_a_slow_order_with_a_profitable_buy_order_is_a_sell_now_candidate():
    good = {"units": 8, "net_profit": 5.0}
    assert Service._sell_now_signal(est_days_current=60.0, max_days=45.0, instant=good) == (True, True)
    assert Service._sell_now_signal(est_days_current=60.0, max_days=45.0, instant={"units": 8, "net_profit": -1.0}) \
        == (True, False)
    assert Service._sell_now_signal(est_days_current=10.0, max_days=45.0, instant=good) == (False, False)
    assert Service._sell_now_signal(est_days_current=None, max_days=45.0, instant=good) == (False, False)


# --- the page ------------------------------------------------------------------------

def test_realized_isk_per_day_is_the_last_30_days_of_ledger_profit():
    from streamlit_ui.pages import marketorders as page
    rows = [{"date": "2026-12-09T10:00:00Z", "realized_profit": 20e6},
            {"date": "2026-11-15T10:00:00Z", "realized_profit": 10e6},
            {"date": "2026-10-01T10:00:00Z", "realized_profit": 999e6},   # older than 30 days
            {"date": "2026-12-01T10:00:00Z", "realized_profit": None}]
    assert page._realized_isk_per_day(rows, today=date(2026, 12, 10)) == 1e6


def test_sell_stats_count_slow_movers_and_sell_now_candidates():
    from streamlit_ui.pages import marketorders as page
    orders = [
        {"total_price": 100.0, "price": 10.0, "slow_mover": True, "sell_now": True, "instant_sell_profit": 7.0},
        {"total_price": 50.0, "price": 5.0, "slow_mover": True, "sell_now": False, "instant_sell_profit": -3.0},
        {"total_price": 20.0, "price": 2.0, "slow_mover": False},
    ]
    stats = page._compute_sell_stats(orders)
    assert (stats["slow_count"], stats["slow_listed"]) == (2, 150.0)
    assert (stats["sell_now_count"], stats["sell_now_profit"]) == (1, 7.0)


def test_order_rows_show_the_instant_sell_profit_and_the_sell_now_flag():
    from streamlit_ui.pages import marketorders as page
    sells, _ = page._build_order_rows([
        {"type_name": "Null XL", "price": 10.0, "is_buy_order": False, "instant_sell_profit": 7.0,
         "slow_mover": True, "sell_now": True},
        {"type_name": "Void XL", "price": 10.0, "is_buy_order": False},
    ])
    assert sells[0]["Instant Sell Profit"] == 7.0 and sells[0]["Sell Now"] == "Yes"
    assert "Instant Sell Profit" not in sells[1] and "Sell Now" not in sells[1]


def test_below_market_cost_counts_the_listed_value():
    """The enriched order has total_price and "volume" as "remain/total", no volume_remain."""
    from streamlit_ui.pages import marketorders as page
    order = {"total_price": 300.0, "price": 10.0, "volume": "30/40", "hub_price": 5.0, "cost_basis": 8.0,
             "cost_basis_source": "ledger_fifo"}
    assert page._compute_sell_stats([order])["below_cost_isk"] == 300.0


def test_the_hub_buy_price_is_the_best_real_buy_order_not_a_smoothed_lowball():
    """Radio XL, 2026-12-10: buy orders at 0.02 ISK for 10M units made the smoothed buy price ~0."""
    svc = Service.__new__(Service)
    assert svc._get_hub_buy_price(type_id=34, buy_levels=[[422300.0, 100], [0.02, 10_000_000]]) == 422300.0
