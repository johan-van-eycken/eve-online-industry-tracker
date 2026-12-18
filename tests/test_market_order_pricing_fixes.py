"""Market Orders price advice: own sales speed over the real window, market
volume over calendar days, own orders out of the book and the hub price, no
cost-basis price signal, recent trades instead of the 42-week average. Fake data."""
from __future__ import annotations

from datetime import datetime, timedelta
from types import SimpleNamespace

from sqlalchemy.orm import sessionmaker

from eve_online_industry_tracker.application.market_pricing.service import MarketPricingService
from eve_online_industry_tracker.application.market_analysis import pricing_suggestion_service as ps
from eve_online_industry_tracker.application.market_analysis.market_history_service import MarketHistoryService
from eve_online_industry_tracker.infrastructure.models import (
    CharacterMarketOrdersModel,
    CorporationMarketOrdersModel,
    MarketHistoryModel,
)
from eve_online_industry_tracker.infrastructure.persistence import market_orderbook_view_cache_repo as view_repo

JITA_4_4 = 60003760


def _day(days_ago: int) -> str:
    return (datetime.utcnow() - timedelta(days=days_ago)).date().isoformat()


def _service(factory=None, **attrs):
    svc = ps.PricingSuggestionService.__new__(ps.PricingSuggestionService)
    svc._sessions = SimpleNamespace(app_session=factory)
    svc._market_pricing = MarketPricingService(state=None)  # orderbook_depth at its schema default
    for name, value in attrs.items():
        setattr(svc, name, value)
    return svc


# --- 1. own sales speed --------------------------------------------------------

def test_own_sales_speed_counts_the_days_since_the_first_sale_not_between_sales():
    """Two sales on one day 30 days ago: 100 units over 31 days, not 100 a day."""
    stamp = (datetime.utcnow() - timedelta(days=30)).isoformat() + "Z"
    history = [{"quantity": 60, "unit_price": 10.0, "date": stamp},
               {"quantity": 40, "unit_price": 10.0, "date": stamp}]
    sales = SimpleNamespace(get_sold_history=lambda **kw: history)
    fill = _service(_sales_history=sales)._get_fill_rate_velocity(
        character_id=1, type_id=34, current_price=10.0, lookback_days=90)
    assert fill["day_span"] == 31
    assert fill["daily_velocity_raw"] == round(100 / 31, 3)


# --- 2. market volume over calendar days ---------------------------------------

def test_market_volume_is_a_calendar_day_average_over_30_days(app_engine):
    factory = sessionmaker(bind=app_engine, future=True)
    session = factory()
    for days_ago in (2, 10, 20):   # 3 trading days in the last 30
        session.add(MarketHistoryModel(type_id=34, region_id=10000002, date=_day(days_ago), close=5.0,
                                       volume=30, order_count=1))
    session.add(MarketHistoryModel(type_id=34, region_id=10000002, date=_day(100), close=5.0,
                                   volume=9000, order_count=1))   # outside the window
    session.commit()
    session.close()
    stats = MarketHistoryService(state=None, sessions=SimpleNamespace(app_session=factory)).get_volume_stats(
        type_id=34, region_id=10000002)
    assert stats["avg_daily_volume"] == 3.0


def test_recent_trade_price_is_the_volume_weighted_close_of_the_last_trading_days(app_engine):
    factory = sessionmaker(bind=app_engine, future=True)
    session = factory()
    for days_ago, close, volume in ((1, 10.0, 1), (3, 20.0, 3), (40, 99.0, 100)):
        session.add(MarketHistoryModel(type_id=34, region_id=10000002, date=_day(days_ago), close=close,
                                       volume=volume, order_count=1))
    session.commit()
    session.close()
    history = MarketHistoryService(state=None, sessions=SimpleNamespace(app_session=factory))
    assert history.get_recent_trade_price(type_id=34, region_id=10000002, trading_days=5) == 17.5
    assert history.get_recent_trade_price(type_id=35, region_id=10000002, trading_days=5) is None


# --- 3. own orders are no competition and no market price ----------------------

def _seed_book(factory, levels):
    session = factory()
    view_repo.upsert_views(session, hub="jita", region_id=10000002, station_id=JITA_4_4, side="sell",
                           at_hub=True, views_by_type_id={34: levels}, depth=10)
    session.commit()
    session.close()


def test_own_sell_orders_at_jita_are_taken_out_of_the_book(app_engine):
    factory = sessionmaker(bind=app_engine, future=True)
    _seed_book(factory, [(5.0, 20), (6.0, 10), (7.0, 4)])
    session = factory()
    session.add(CorporationMarketOrdersModel(corporation_id=9, order_id=1, type_id=34, price=5.0, volume_remain=15,
                                             is_buy_order=False, location_id=JITA_4_4))
    # A pilot's own order, and the same corp order seen from the pilot: counted once.
    session.add(CharacterMarketOrdersModel(character_id=2, order_id=2, type_id=34, price=7.0, volume_remain=4,
                                           is_buy_order=False, location_id=JITA_4_4))
    session.add(CharacterMarketOrdersModel(character_id=2, order_id=1, type_id=34, price=5.0, volume_remain=15,
                                           is_buy_order=False, location_id=JITA_4_4, is_corporation=True))
    # Not on this book: elsewhere, or a buy order.
    session.add(CorporationMarketOrdersModel(corporation_id=9, order_id=3, type_id=34, price=6.0, volume_remain=10,
                                             is_buy_order=False, location_id=123))
    session.add(CorporationMarketOrdersModel(corporation_id=9, order_id=4, type_id=34, price=6.0, volume_remain=10,
                                             is_buy_order=True, location_id=JITA_4_4))
    session.commit()
    session.close()
    levels = _service(factory)._get_orderbook_levels(type_id=34)
    assert [tuple(lv) for lv in levels] == [(5.0, 5), (6.0, 10)]


def test_the_hub_price_comes_from_the_competitors_levels():
    seen = {}

    def summarize(levels):
        seen["levels"] = [tuple(lv) for lv in levels]
        return {"unit_price": 6.0}
    svc = _service(_market_pricing=SimpleNamespace(_summarize_levels=summarize))
    assert svc._get_hub_price(type_id=34, competitor_levels=[[6.0, 10], [7.0, 3]]) == 6.0
    assert seen["levels"] == [(6.0, 10), (7.0, 3)]


# --- 4. and 5. the price signals -----------------------------------------------

def _breakdown(**kw):
    args = dict(my_sales={}, market_data={"has_data": False}, volume_data={"has_data": False}, hub_price=100.0,
                hub_buy_price=None, cost_basis=50.0, current_price=100.0, orderbook_levels=[],
                recent_trade_price=None)
    args.update(kw)
    return _service()._calculate_breakdown(**args)


def test_the_cost_basis_is_no_price_signal():
    breakdown = _breakdown()
    assert "your_cost_basis" not in breakdown["components"]
    assert breakdown["weighted_price"] == 100.0


def test_recent_trades_replace_the_42_week_trend():
    market = {"has_data": True, "avg_42w": 50.0, "trend_pct": 0.0, "avg_7d": 50.0, "volatility_pct": 0.0}
    components = _breakdown(market_data=market, recent_trade_price=80.0)["components"]
    assert "market_trend" not in components
    assert components["recent_trades"]["value"] == 80.0
    assert "recent_trades" not in _breakdown(market_data=market)["components"]
