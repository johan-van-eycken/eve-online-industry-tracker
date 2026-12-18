"""Daily Jita 4-4 buy-book snapshots: one row per type per UTC day, the day's
last read wins, levels cut to the order-book depth. Fake data."""
from __future__ import annotations

import json
from datetime import date

from sqlalchemy.orm import sessionmaker

from eve_online_industry_tracker.application.market_pricing.service import MarketPricingService
from eve_online_industry_tracker.infrastructure.models import MarketBuyBookSnapshotModel
from eve_online_industry_tracker.infrastructure.persistence import market_buy_book_snapshots_repo as repo


def _rows(session):
    return sorted((r.snapshot_date, r.type_id, json.loads(r.levels) if isinstance(r.levels, str) else r.levels,
                   r.total_volume, r.best_price) for r in session.query(MarketBuyBookSnapshotModel))


def test_the_snapshot_keeps_the_days_last_read_truncated_to_depth(app_engine):
    session = sessionmaker(bind=app_engine, future=True)()
    day = date(2026, 12, 10)
    repo.record(session, {34: [(10.0, 5, 1)], 35: []}, depth=2, today=day)
    repo.record(session, {34: [(12.0, 3, 1), (11.0, 4, 1), (9.0, 10, 4)]}, depth=2, today=day)
    session.commit()
    assert _rows(session) == [("2026-12-10", 34, [[12.0, 3, 1], [11.0, 4, 1]], 7, 12.0),   # volume of the kept levels
                              ("2026-12-10", 35, [], 0, None)]


def test_each_day_gets_its_own_snapshot_row(app_engine):
    session = sessionmaker(bind=app_engine, future=True)()
    repo.record(session, {34: [(10.0, 5, 1)]}, depth=5, today=date(2026, 12, 10))
    repo.record(session, {34: [(9.0, 2, 1)]}, depth=5, today=date(2026, 12, 11))
    session.commit()
    assert [(r[0], r[4]) for r in _rows(session)] == [("2026-12-10", 10.0), ("2026-12-11", 9.0)]


def test_market_orders_buy_levels_record_a_snapshot_and_tell_unknown_apart(app_engine):
    from types import SimpleNamespace

    from eve_online_industry_tracker.application.market_analysis.pricing_suggestion_service import (
        PricingSuggestionService,
    )
    from eve_online_industry_tracker.infrastructure.persistence import market_orderbook_view_cache_repo as view_repo

    factory = sessionmaker(bind=app_engine, future=True)
    session = factory()
    view_repo.upsert_views(session, hub="jita", region_id=10000002, station_id=60003760, side="buy",
                           at_hub=True, views_by_type_id={34: [(9.0, 10), (10.0, 5)], 35: []}, depth=10)
    session.commit()
    svc = PricingSuggestionService.__new__(PricingSuggestionService)
    svc._sessions = SimpleNamespace(app_session=factory)
    svc._market_pricing = MarketPricingService(state=None)  # orderbook_depth at its schema default
    assert svc._get_buy_levels(type_id=34) == [[10.0, 5], [9.0, 10]]
    assert svc._buy_levels_unknown_reason(34) is None
    assert svc._buy_levels_unknown_reason(35) is None          # cached, no buyers
    assert svc._buy_levels_unknown_reason(36) == "not cached"
    assert [(r[1], r[4]) for r in _rows(factory())] == [(34, 10.0)]


def _market_orders(app_engine, views):
    from types import SimpleNamespace

    from eve_online_industry_tracker.application.market_analysis.pricing_suggestion_service import (
        PricingSuggestionService,
    )
    from eve_online_industry_tracker.infrastructure.persistence import market_orderbook_view_cache_repo as view_repo

    factory = sessionmaker(bind=app_engine, future=True)
    session = factory()
    view_repo.upsert_views(session, hub="jita", region_id=10000002, station_id=60003760, side="buy",
                           at_hub=True, views_by_type_id=views, depth=10)
    session.commit()
    session.close()
    svc = PricingSuggestionService.__new__(PricingSuggestionService)
    svc._sessions = SimpleNamespace(app_session=factory)
    svc._market_pricing = MarketPricingService(state=None)  # orderbook_depth at its schema default
    return svc, factory


def test_a_market_orders_read_never_overwrites_the_plans_row(app_engine):
    svc, factory = _market_orders(app_engine, {34: [(9.0, 10)]})
    session = factory()
    repo.record(session, {34: [(12.0, 3, 1), (11.0, 4, 1)]}, depth=5)   # the plan's read, today
    session.commit()
    before = _rows(factory())
    svc._get_buy_levels(type_id=34)
    svc._get_buy_levels(type_id=34)
    assert _rows(factory()) == before == [(before[0][0], 34, [[12.0, 3, 1], [11.0, 4, 1]], 7, 12.0)]


def test_a_market_orders_read_fills_a_day_without_a_row(app_engine):
    svc, factory = _market_orders(app_engine, {34: [(9.0, 10), (10.0, 5)]})
    svc._get_buy_levels(type_id=34)
    assert [r[1:] for r in _rows(factory())] == [(34, [[10.0, 5], [9.0, 10]], 15, 10.0)]
