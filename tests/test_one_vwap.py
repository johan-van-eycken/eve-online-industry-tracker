"""One VWAP over the last N trading days (volume > 0, close > 0) within 30 days,
shared by Market Orders, the depth collector and the overview fallback."""
from __future__ import annotations

from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy.orm import sessionmaker

from eve_online_industry_tracker.application.market_pricing.service import MarketPricingService
from eve_online_industry_tracker.application.market_analysis.market_history_service import MarketHistoryService
from eve_online_industry_tracker.infrastructure.models import MarketDepthCacheModel, MarketHistoryModel


def _seed(factory, rows, region_id=10000002):
    session = factory()
    today = datetime.utcnow().date()
    for type_id, days_ago, close, volume in rows:
        session.add(MarketHistoryModel(type_id=type_id, region_id=region_id,
                                       date=(today - timedelta(days=days_ago)).isoformat(), close=close,
                                       volume=volume, order_count=1))
    session.commit()
    session.close()


def test_a_zero_volume_day_is_not_counted_as_a_trading_day(app_engine):
    factory = sessionmaker(bind=app_engine, future=True)
    _seed(factory, [(34, 1, 10, 100), (34, 2, 99, 0), (34, 3, 12, 100), (34, 4, 14, 100),
                    (34, 5, 16, 100), (34, 6, 18, 100), (35, 40, 5, 10)])
    svc = MarketHistoryService(state=None, sessions=SimpleNamespace(app_session=factory))
    prices = svc.recent_trade_prices([34, 35, 36], region_id=10000002, trading_days=5)
    assert prices[34] == pytest.approx((10 + 12 + 14 + 16 + 18) * 100 / 500)
    assert 35 not in prices and 36 not in prices          # older than 30 days / no history


def test_the_overview_fallback_follows_planner_vwap_days(app_engine):
    factory = sessionmaker(bind=app_engine, future=True)
    _seed(factory, [(4, 1, 10, 100), (4, 2, 12, 100), (4, 3, 40, 100)])
    service = object.__new__(MarketPricingService)
    service._sessions = SimpleNamespace(app_session=factory)
    service._state = SimpleNamespace(admin_settings=SimpleNamespace(get=lambda category, key: 2))
    out = service.product_prices({4: {"unit_price": 1_000_000.0}}, "jita")
    assert out[4]["unit_price"] == pytest.approx(11.0)
    assert out[4]["price_source"] == "market_history:vwap_5d"
