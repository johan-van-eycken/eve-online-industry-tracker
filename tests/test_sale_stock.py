"""Sale stock: the assets inside the named containers plus manufacturing jobs
still to deliver into them. Fake data."""
from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy.orm import sessionmaker

from eve_online_industry_tracker.application.daily_planner.sale_stock import container_names, sale_stock
from eve_online_industry_tracker.config.admin_settings import ADMIN_SETTINGS_SCHEMA
from eve_online_industry_tracker.infrastructure.models import (
    CorporationAssetHistoryModel, CorporationAssetsModel, CorporationIndustryJobsModel,
)
from fakes import _manager

NOW = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)
CONTAINER = 5000
CORP = 9


def _asset(item_id, type_id, *, location_id=CONTAINER, category=7, qty=3, name=None, container=False,
           unit_cost=100.0, source="manufactured"):
    return CorporationAssetsModel(
        corporation_id=CORP, item_id=item_id, type_id=type_id, type_name=f"type{type_id}",
        container_name=name, type_category_id=category,
        type_category_name="Blueprint" if category == 9 else "Module", location_id=location_id,
        is_singleton=False, is_blueprint_copy=False, quantity=qty, is_container=container,
        acquisition_unit_cost=unit_cost, acquisition_source=source)


def _job(job_id, status, *, end="2026-12-10T08:00:00Z", completed=None, out_loc=CONTAINER, qty=4,
         unit_cost=50.0, activity=1):
    return CorporationIndustryJobsModel(
        corporation_id=CORP, job_id=job_id, status=status, end_date=end, completed_date=completed,
        activity_id=activity, product_type_id=77, runs=2, output_location_id=out_loc, output_quantity=qty,
        unit_build_cost=unit_cost)


def _from_job(asset, job_id):
    asset.acquisition_reference_type, asset.acquisition_reference_id = "industry_job", job_id
    return asset


def _snapshot(observed_at):
    return CorporationAssetHistoryModel(corporation_id=CORP, item_id=1, observed_at=observed_at, type_id=1)


def _db(app_engine, *rows):
    session = sessionmaker(bind=app_engine, future=True)()
    session.add(_asset(CONTAINER, 17366, location_id=1, name="Market", container=True, qty=1, unit_cost=None))
    session.add_all(rows)
    session.commit()
    return session


def test_container_names_split_strip_and_drop_empty():
    assert container_names(" Market, ,Stock ,") == ["Market", "Stock"]


def test_market_contents_are_the_assets_inside_the_named_container(app_engine):
    session = _db(app_engine, _asset(1, 34, qty=5), _asset(2, 35, location_id=1))
    lines = sale_stock(session, ["Market"], now=NOW)
    assert [(l.type_id, l.units, l.unit_cost, l.cost_source, l.status, l.owner_kind, l.owner_id)
            for l in lines] == [(34, 5, 100.0, "manufactured", "in Market", "corporation", CORP)]


def test_blueprints_never_count_though_is_blueprint_copy_is_0_for_items(app_engine):
    session = _db(app_engine, _asset(1, 900, category=9), _asset(2, 34))
    assert [l.type_id for l in sale_stock(session, ["Market"], now=NOW)] == [34]


def test_an_item_without_cost_says_why(app_engine):
    session = _db(app_engine, _asset(1, 34, unit_cost=None))
    (line,) = sale_stock(session, ["Market"], now=NOW)
    assert line.unit_cost is None and "no acquisition cost" in line.cost_source


def test_an_ended_undelivered_job_shows_as_to_deliver(app_engine):
    session = _db(app_engine, _job(1, "active"), _job(2, "ready"),
                  _job(3, "active", end="2026-12-11T08:00:00Z"), _job(4, "active", out_loc=1),
                  _job(5, "active", activity=3))
    lines = sale_stock(session, ["Market"], now=NOW)
    assert sorted((l.status, l.units, l.unit_cost, l.type_id) for l in lines) == [
        ("to deliver", 4, 50.0, 77), ("to deliver", 4, 50.0, 77)]


def test_a_delivered_job_counts_until_the_assets_show_it(app_engine):
    session = _db(app_engine, _snapshot("2026-12-10T10:00:00+00:00"), _snapshot("2026-12-09T23:00:00Z"),
                  _job(1, "delivered", completed="2026-12-10T10:30:00Z"),
                  _job(2, "delivered", completed="2026-12-10T09:59:00Z"))
    lines = sale_stock(session, ["Market"], now=NOW)
    assert [(l.status, l.delivered_at) for l in lines] == [
        ("to deliver", datetime(2026, 12, 10, 10, 30, tzinfo=timezone.utc))]


def test_a_job_whose_output_is_already_in_market_counts_once(app_engine):
    session = _db(app_engine, _snapshot("2026-12-10T10:00:00Z"), _from_job(_asset(1, 77, qty=4), 1),
                  _job(1, "active"), _from_job(_asset(2, 77, qty=4), 2),
                  _job(2, "delivered", completed="2026-12-10T10:30:00Z"))
    assert [(l.status, l.units) for l in sale_stock(session, ["Market"], now=NOW)] == [
        ("in Market", 4), ("in Market", 4)]


def test_the_str_setting_round_trips(tmp_path):
    spec = ADMIN_SETTINGS_SCHEMA["daily_planner"]["settings"]["sale_stock_containers"]
    assert spec["type"] == "str" and spec["default"] == "Market"
    manager = _manager(tmp_path)
    assert manager.get("daily_planner", "sale_stock_containers") == "Market"
    manager.set("daily_planner", "sale_stock_containers", "  Market, Stock ")
    assert _manager(tmp_path).get("daily_planner", "sale_stock_containers") == "Market, Stock"
    try:
        manager.set("daily_planner", "sale_stock_containers", 5)
    except ValueError as exc:
        assert "daily_planner/sale_stock_containers" in str(exc)
    else:
        raise AssertionError("a non-string must be refused")
