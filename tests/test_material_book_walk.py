"""Overview materials walk the full Jita 4-4 sell book, our own orders left
out; Market Orders keeps reading the top orderbook_depth levels. Fake data."""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from sqlalchemy import text
from sqlalchemy.orm import sessionmaker

from eve_online_industry_tracker.application.industry.service import IndustryService
from eve_online_industry_tracker.application.market_analysis import pricing_suggestion_service as ps
from eve_online_industry_tracker.application.market_pricing.price_policy import SellBook
from eve_online_industry_tracker.application.market_pricing.service import MarketPricingService
from eve_online_industry_tracker.infrastructure.models import CharacterMarketOrdersModel, CorporationMarketOrdersModel
from eve_online_industry_tracker.infrastructure.persistence import market_orderbook_view_cache_repo as view_repo

JITA_4_4 = 60003760
BOOK = SellBook(levels=((10.0, 100), (12.0, 100)), vwap=11.0, fetched_at=None, unknown_reason=None)


class _Esi:
    def __init__(self, rows=None):
        self.rows = rows or {}
        self.calls: list[list[int]] = []

    def get_sell_order_book(self, type_ids, region_id=None):
        self.calls.append(list(type_ids))
        return {int(t): self.rows.get(int(t), []) for t in type_ids}

    def order_book_unavailable_reason(self, type_id, *, side="sell", region_id=None):
        return None


def _pricing(factory, esi):
    return MarketPricingService(
        state=SimpleNamespace(admin_settings=None, cfg_manager=None, esi_service=esi),
        sessions=SimpleNamespace(app_session=factory),
    )


def _seed_book(factory, levels):
    session = factory()
    view_repo.upsert_views(session, hub="jita", region_id=10000002, station_id=JITA_4_4, side="sell",
                           at_hub=True, views_by_type_id={34: levels}, depth=5)
    session.commit()
    session.close()


def _own_corp_order_seen_twice(factory, *, price, units):
    session = factory()
    session.add(CorporationMarketOrdersModel(corporation_id=9, order_id=1, type_id=34, price=price,
                                             volume_remain=units, is_buy_order=False, location_id=JITA_4_4))
    session.add(CharacterMarketOrdersModel(character_id=2, order_id=1, type_id=34, price=price, volume_remain=units,
                                           is_buy_order=False, location_id=JITA_4_4, is_corporation=True))
    session.commit()
    session.close()


def test_own_sell_orders_are_left_out_once(app_engine):
    factory = sessionmaker(bind=app_engine, future=True)
    _seed_book(factory, [(5.0, 20), (6.0, 10)])
    _own_corp_order_seen_twice(factory, price=5.0, units=15)
    esi = _Esi()
    books = _pricing(factory, esi).sell_books([34])
    assert books[34].levels == ((5.0, 5), (6.0, 10))
    assert esi.calls == []


def test_a_view_of_the_old_cache_version_is_refetched(app_engine):
    factory = sessionmaker(bind=app_engine, future=True)
    _seed_book(factory, [(5.0, 20)])
    with app_engine.begin() as conn:
        conn.execute(text("UPDATE market_orderbook_view_cache SET version = 1"))
    rows = [{"location_id": JITA_4_4, "price": float(p), "volume_remain": 10} for p in range(1, 8)]
    esi = _Esi({34: rows})
    books = _pricing(factory, esi).sell_books([34])
    assert esi.calls == [[34]]
    assert len(books[34].levels) == 7          # the full station book, not the top 5


def test_the_overview_buy_line_walks_its_own_quantity():
    entries = [{"type_id": 34, "quantity": 60}, {"type_id": 34, "quantity": 60}]
    planned, _ = IndustryService._plan_take_or_buy_material_nodes(
        entries, available_owned_item_quantity_by_type_id={}, owned_item_unit_cost_by_type_id={},
        sell_price_map={34: {"unit_price": 99.0, "price_source": "old", "book": BOOK}}, adjusted_price_map={},
    )
    assert [(line["buy_unit_price"], line["price_source"]) for line in planned] == [(10.0, "jita_4_4_book")] * 2


def test_a_short_book_line_carries_its_note():
    planned, _ = IndustryService._plan_take_or_buy_material_nodes(
        [{"type_id": 34, "quantity": 500}], available_owned_item_quantity_by_type_id={34: 100},
        owned_item_unit_cost_by_type_id={34: 1.0}, sell_price_map={34: {"book": BOOK}}, adjusted_price_map={},
    )
    # 100 owned at their own cost, 400 bought: 200 walked, 200 at vwap.
    assert planned[0]["buy_unit_price"] == pytest.approx((1000 + 1200 + 200 * 11) / 400)
    assert planned[0]["price_note"] == "Jita 4-4 book holds 200 of 400"


def test_buy_side_input_pricing_is_unchanged():
    assert IndustryService._resolve_preferred_unit_value(
        type_id=34, type_payload={}, sell_price_map={34: {"unit_price": 7.0, "price_source": "market_jita_buy"}},
        adjusted_price_map={}, quantity=500,
    ) == (7.0, "market_jita_buy")


def test_market_orders_still_reads_five_levels(app_engine):
    factory = sessionmaker(bind=app_engine, future=True)
    _seed_book(factory, [(float(p), 10) for p in range(1, 8)])
    _own_corp_order_seen_twice(factory, price=2.0, units=10)   # our whole level inside the top 5
    svc = ps.PricingSuggestionService.__new__(ps.PricingSuggestionService)
    svc._sessions = SimpleNamespace(app_session=factory)
    svc._market_pricing = MarketPricingService(state=None, sessions=svc._sessions)
    assert [tuple(lv) for lv in svc._get_orderbook_levels(type_id=34)] == [(1.0, 10), (3.0, 10), (4.0, 10), (5.0, 10)]
