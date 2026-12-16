"""Daily market order snapshots: one row per order per UTC day, with the day's
last price and remaining volume, so the real time to sell can be measured
later. Fake data."""
from __future__ import annotations

from datetime import date
from types import SimpleNamespace

from sqlalchemy.orm import sessionmaker

from eve_online_industry_tracker.application.characters.character import Character
from eve_online_industry_tracker.infrastructure.models import MarketOrderSnapshotModel
from eve_online_industry_tracker.infrastructure.persistence import market_order_snapshots_repo as repo


def _order(order_id=77, *, price=5.0, remain=10, **extra):
    return {"order_id": order_id, "type_id": 34, "location_id": 60003760, "region_id": 10000002,
            "is_buy_order": False, "price": price, "volume_total": 10, "volume_remain": remain,
            "issued": "2026-12-01T10:00:00Z", "duration": 90, **extra}


def _rows(session):
    return sorted((r.snapshot_date, r.order_id, r.owner_kind, r.owner_id, r.price, r.volume_remain)
                  for r in session.query(MarketOrderSnapshotModel))


def test_a_second_refresh_on_one_day_keeps_the_days_last_state(app_engine):
    session = sessionmaker(bind=app_engine, future=True)()
    day = date(2026, 12, 10)
    repo.record(session, [_order(remain=10)], owner_kind="corporation", owner_id=9, today=day)
    repo.record(session, [_order(price=4.9, remain=6)], owner_kind="corporation", owner_id=9, today=day)
    session.commit()
    assert _rows(session) == [("2026-12-10", 77, "corporation", 9, 4.9, 6)]


def test_each_day_gets_its_own_row(app_engine):
    session = sessionmaker(bind=app_engine, future=True)()
    repo.record(session, [_order(remain=10)], owner_kind="corporation", owner_id=9, today=date(2026, 12, 10))
    repo.record(session, [_order(remain=3)], owner_kind="corporation", owner_id=9, today=date(2026, 12, 11))
    session.commit()
    assert [r[0] for r in _rows(session)] == ["2026-12-10", "2026-12-11"]


def test_a_corp_order_seen_from_a_pilot_stays_the_corps_row(app_engine):
    session = sessionmaker(bind=app_engine, future=True)()
    day = date(2026, 12, 10)
    repo.record(session, [_order(remain=8)], owner_kind="corporation", owner_id=9, today=day)
    repo.record(session, [_order(remain=8, is_corporation=True)], owner_kind="character", owner_id=2, today=day)
    session.commit()
    assert _rows(session) == [("2026-12-10", 77, "corporation", 9, 5.0, 8)]


def test_saving_a_pilots_orders_records_their_snapshot(app_engine):
    session = sessionmaker(bind=app_engine, future=True)()
    pilot = object.__new__(Character)
    pilot._db_app = SimpleNamespace(session=session)
    pilot.character_name, pilot.character_id = "Pilot 2", 2
    pilot.save_market_orders([{**_order(), "character_id": 2}])
    assert [(r[1], r[2], r[3]) for r in _rows(session)] == [(77, "character", 2)]
