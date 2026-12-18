"""The product price is the lower of the recent trade price and the cheapest
competitor ask at Jita 4-4, one rule for the overview and the Daily Planner."""
from __future__ import annotations

from types import SimpleNamespace

from eve_online_industry_tracker.application.daily_planner.profitability_scorer import _sell_price
from eve_online_industry_tracker.application.market_pricing.price_policy import SellBook, product_sell_price
from eve_online_industry_tracker.application.market_pricing.service import MarketPricingService
from eve_online_industry_tracker.infrastructure.models import MarketDepthCacheModel, MarketHistoryModel


class _Query:
    def __init__(self, rows):
        self._rows = rows

    def filter(self, *args):
        return self

    def order_by(self, *args):
        return self

    def all(self):
        return self._rows


class _Session:
    def __init__(self, depth):
        self._rows = {MarketDepthCacheModel: depth, MarketHistoryModel: []}

    def query(self, model):
        return _Query(self._rows[model])

    def close(self):
        pass


def _service(depth, levels):
    service = object.__new__(MarketPricingService)
    service._sessions = SimpleNamespace(app_session=lambda: _Session(list(depth)))
    service._state = None
    service.sell_books = lambda ids: {t: SellBook(levels=tuple(lv), vwap=None, fetched_at=None, unknown_reason=None)
                                      for t, lv in levels.items()}
    return service


def test_an_outstation_ask_is_not_the_spot_price():
    from eve_online_industry_tracker.application.market_intelligence.market_depth_collector import MarketDepthCollector
    from eve_online_industry_tracker.domain.eve_constants import JITA_4_4_STATION_ID
    orders = [{"price": 900_000.0, "volume_remain": 5, "order_id": 1, "location_id": 60008494},
              {"price": 1_000_000.0, "volume_remain": 5, "order_id": 2, "location_id": JITA_4_4_STATION_ID}]
    assert MarketDepthCollector._spot_at_station(orders, set(), JITA_4_4_STATION_ID) == 1_000_000.0


def test_the_overview_fallback_is_the_cheapest_competitor_ask():
    # own ask at 90 is already left out of the book; vwap unknown
    out = _service([], {7: [(100.0, 3), (120.0, 9)]}).product_prices({7: {"unit_price": 5.0}}, "jita")
    assert out[7]["unit_price"] == 100.0
    assert out[7]["order_book_unit_price"] == 5.0


def test_scorer_and_overview_use_one_rule():
    depth = [SimpleNamespace(type_id=1, vwap_5d=100.0, spot_sell_price=80.0)]
    out = _service(depth, {}).product_prices({1: {"unit_price": 190.0}}, "jita")
    assert out[1]["unit_price"] == _sell_price({"vwap_5d": 100.0, "spot_sell_price": 80.0}) == 80.0
    assert product_sell_price(100.0, None) == (100.0, "vwap")
    assert product_sell_price(None, 90.0) == (90.0, "spot")
    assert product_sell_price(None, None) == (None, None)
