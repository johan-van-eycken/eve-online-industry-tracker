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


def _snapshot(observed_at, source="asset_refresh"):
    return CorporationAssetHistoryModel(corporation_id=CORP, item_id=1, observed_at=observed_at, type_id=1,
                                        snapshot_source=source)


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
    assert line.unit_cost is None and line.cost_source == (
        "unknown: no cost basis (no asset, asset history or related-owner cost)")  # no FIFO was consulted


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


def test_a_jobs_own_backfill_row_is_no_asset_snapshot(app_engine):
    """The jobs refresh writes a historical_backfill row stamped with the completion time."""
    session = _db(app_engine, _snapshot("2026-12-10T06:00:00Z"),
                  _snapshot("2026-12-10T10:30:00Z", source="historical_backfill"),
                  _job(1, "delivered", completed="2026-12-10T10:30:00Z"))
    assert [l.status for l in sale_stock(session, ["Market"], now=NOW)] == ["to deliver"]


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


# ---- Ready to sell route ----

class _Pricing:
    """Stub of PricingSuggestionService: a known Jita buy book of 3 units at 150, then 2 at 90."""
    suggested: list = []
    fifo = (120.0, "manufactured", "ledger_fifo", "fifo: industry job 1")  # differs from the asset cost 100
    unknown_book = None
    hub = 200.0
    fees = (0.05, 0.03, None)

    reads: list = []
    expire_after_first_read = False
    warm_calls: list = []
    warm_fails = False
    cold_until_warm = False

    def __init__(self, *, state):
        from types import SimpleNamespace
        self._market_pricing = SimpleNamespace(get_type_price_map=self._warm)

    def _warm(self, **kwargs):
        _Pricing.warm_calls.append(kwargs)
        if _Pricing.warm_fails:
            from sqlalchemy.exc import SQLAlchemyError
            raise SQLAlchemyError("boom")
        _Pricing.cold_until_warm = False
        return {}

    def _read(self, type_id):
        _Pricing.reads.append(type_id)
        if _Pricing.unknown_book:
            return None, _Pricing.unknown_book
        if _Pricing.cold_until_warm or (_Pricing.expire_after_first_read and len(_Pricing.reads) > 1):
            return None, "not cached"
        return [[150.0, 3], [90.0, 2]], None

    def _buy_levels_unknown_reason(self, type_id):
        return self._read(type_id)[1]

    def _get_buy_levels(self, *, type_id):
        return self._read(type_id)[0] or []

    def _get_buy_levels_with_reason(self, *, type_id):
        levels, reason = self._read(type_id)
        return levels or [], reason

    def _get_orderbook_levels(self, *, type_id):
        return [[200.0, 10]]

    def _get_hub_price(self, *, type_id, competitor_levels=None):
        return _Pricing.hub

    def _fifo_unit_costs(self, owner_scope, owner_id):
        cost, _source, _kind, detail = _Pricing.fifo
        return {34: (cost, detail), 77: (cost, detail)}

    def _get_fees(self, *, character_id):
        return _Pricing.fees

    def suggest_price(self, **kwargs):
        _Pricing.suggested.append(kwargs)
        return {"advised_price": 210.0, "estimated_sell_days_advised": 2.5, "isk_per_day_advised": 400.0,
                "net_margin_pct_advised": 12.0}


def _route_client(app_engine, sde_engine, monkeypatch, *rows):
    from types import SimpleNamespace
    from flask_app.app import create_app
    import flask_app.routes.daily_planner as routes

    _db(app_engine, *rows).close()
    _Pricing.suggested, _Pricing.reads, _Pricing.warm_calls = [], [], []
    _Pricing.expire_after_first_read = _Pricing.warm_fails = _Pricing.cold_until_warm = False
    _Pricing.fifo = (120.0, "manufactured", "ledger_fifo", "fifo: industry job 1")
    _Pricing.unknown_book, _Pricing.hub, _Pricing.fees = None, 200.0, (0.05, 0.03, None)
    monkeypatch.setattr(routes, "require_ready", lambda s: None)
    monkeypatch.setattr(routes, "PricingSuggestionService", _Pricing)
    app = create_app()
    app.extensions["app_state"] = SimpleNamespace(
        admin_settings=None, db_app=SimpleNamespace(Session=sessionmaker(bind=app_engine, future=True)),
        db_sde=SimpleNamespace(Session=sessionmaker(bind=sde_engine, future=True)),
        db_oauth=None,
        char_manager=SimpleNamespace(get_corp_director=lambda: SimpleNamespace(character_id=42),
                                     get_main_character=lambda: None),
        cfg_manager=None)
    return app.test_client()


def test_the_route_splits_each_line_into_buy_orders_and_a_sell_order(app_engine, sde_engine, monkeypatch):
    client = _route_client(app_engine, sde_engine, monkeypatch, _asset(1, 34, qty=5))
    (row,) = client.get("/planner/ready_to_sell").get_json()["data"]["rows"]
    # FIFO cost 120 (asset cost is 100), tax 5%: 90 * 0.95 < 120, so only the 3 units at 150.
    assert row["status"] == "in Market" and row["unit_cost"] == 120.0
    assert row["buy"] == {"units": 3, "floor_price": 150.0, "profit": 3 * (150 * 0.95 - 120), "unknown_reason": None}
    assert row["sell"]["units"] == 2 and row["sell"]["advised_price"] == 210.0
    (call,) = _Pricing.suggested
    assert call["quantity"] == 2 and call["current_price"] == 200.0 and call["corporation_id"] == CORP
    assert call["character_id"] == 42


def test_a_to_deliver_line_uses_the_jobs_build_cost(app_engine, sde_engine, monkeypatch):
    client = _route_client(app_engine, sde_engine, monkeypatch, _job(1, "active", unit_cost=60.0, qty=4))
    (row,) = client.get("/planner/ready_to_sell").get_json()["data"]["rows"]
    assert row["status"] == "to deliver" and row["unit_cost"] == 60.0 and row["type_name"] == "type 77"
    assert row["buy"]["units"] == 4 and row["sell"]["units"] == 0


def _rows(client):
    return client.get("/planner/ready_to_sell").get_json()["data"]


def test_an_in_market_line_without_asset_cost_uses_the_fifo_cost(app_engine, sde_engine, monkeypatch):
    client = _route_client(app_engine, sde_engine, monkeypatch, _asset(1, 34, qty=5, unit_cost=None))
    (row,) = _rows(client)["rows"]
    assert row["unit_cost"] == 120.0 and row["cost_unknown_reason"] is None and row["buy"]["units"] == 3


def test_an_in_market_line_unknown_after_fifo_says_why_once(app_engine, sde_engine, monkeypatch):
    client = _route_client(app_engine, sde_engine, monkeypatch, _asset(1, 34, qty=5, unit_cost=None))
    _Pricing.fifo = (None, None, None, "fifo: no open lot")
    (row,) = _rows(client)["rows"]
    assert row["unit_cost"] is None and "fifo: no open lot" in row["cost_unknown_reason"]
    assert "unknown: unknown" not in row["buy"]["unknown_reason"]


def test_a_to_deliver_line_with_unknown_cost_has_no_doubled_prefix(app_engine, sde_engine, monkeypatch):
    client = _route_client(app_engine, sde_engine, monkeypatch, _job(1, "active", unit_cost=None))
    (row,) = _rows(client)["rows"]
    assert row["cost_unknown_reason"] == "job has no unit_build_cost"
    assert row["buy"]["unknown_reason"] == "cost unknown: job has no unit_build_cost"


def test_a_nameless_to_deliver_line_gets_a_note(app_engine, sde_engine, monkeypatch):
    client = _route_client(app_engine, sde_engine, monkeypatch, _job(1, "active"))
    data = _rows(client)
    assert any("type 77" in n and "name" in n for n in data["notes"])
    assert data["rows"][0]["name_unknown"] is True


def test_assumed_fees_are_in_the_row(app_engine, sde_engine, monkeypatch):
    client = _route_client(app_engine, sde_engine, monkeypatch, _asset(1, 34, qty=5))
    _Pricing.fees = (0.05, 0.03, "fees assumed: no stored fees")
    (row,) = _rows(client)["rows"]
    assert row["fees_note"] == "fees assumed: no stored fees"


def test_a_blank_container_setting_is_noted(app_engine, sde_engine, monkeypatch):
    client = _route_client(app_engine, sde_engine, monkeypatch, _asset(1, 34))
    import flask_app.routes.daily_planner as routes
    monkeypatch.setattr("eve_online_industry_tracker.application.daily_planner.admin_setting.planner_setting",
                        lambda admin, key, fallback=None: "  ")
    data = _rows(client)
    assert data["rows"] == [] and "no sale-stock containers set" in data["notes"][0]


def test_an_unknown_book_reason_reaches_the_buy_part(app_engine, sde_engine, monkeypatch):
    client = _route_client(app_engine, sde_engine, monkeypatch, _asset(1, 34, qty=5))
    _Pricing.unknown_book = "not cached"
    (row,) = _rows(client)["rows"]
    assert row["buy"]["units"] == 0 and row["buy"]["unknown_reason"] == "not cached" and row["sell"]["units"] == 5


def test_an_unknown_hub_price_makes_the_sell_part_unknown(app_engine, sde_engine, monkeypatch):
    client = _route_client(app_engine, sde_engine, monkeypatch, _asset(1, 34, qty=5))
    _Pricing.hub = None
    (row,) = _rows(client)["rows"]
    assert row["sell"]["advised_price"] is None and row["sell"]["unknown_reason"] == "hub sell price unknown"
    assert not _Pricing.suggested


def test_a_cold_buy_view_cache_is_warmed_once_for_all_types(app_engine, sde_engine, monkeypatch):
    client = _route_client(app_engine, sde_engine, monkeypatch, _asset(1, 34, qty=5), _asset(2, 35, qty=2))
    _Pricing.cold_until_warm = True
    rows = _rows(client)["rows"]
    assert _Pricing.warm_calls == [{"type_ids": [34, 35], "hub": "jita", "side": "buy"}]
    assert all(r["buy"]["unknown_reason"] is None for r in rows)


def test_a_failed_warm_up_keeps_the_explicit_unknown_reason(app_engine, sde_engine, monkeypatch):
    client = _route_client(app_engine, sde_engine, monkeypatch, _asset(1, 34, qty=5))
    _Pricing.cold_until_warm = _Pricing.warm_fails = True
    (row,) = _rows(client)["rows"]
    assert row["buy"]["unknown_reason"] == "not cached"


def test_one_buy_book_read_cannot_turn_unknown_into_no_buyers(app_engine, sde_engine, monkeypatch):
    client = _route_client(app_engine, sde_engine, monkeypatch, _asset(1, 34, qty=5))
    _Pricing.expire_after_first_read = True  # a second read would find the cache expired
    (row,) = _rows(client)["rows"]
    assert len(_Pricing.reads) == 1 and row["buy"]["units"] == 3 and row["buy"]["unknown_reason"] is None


def test_the_planners_naive_utc_now_is_accepted(app_engine):
    """2026-12-10 live: the planner passes utc_now() (naive UTC); comparing it with
    the jobs' aware end dates raised "can't compare offset-naive and offset-aware"."""
    session = _db(app_engine, _job(1, "active"))
    naive_now = NOW.replace(tzinfo=None)
    assert [l.status for l in sale_stock(session, ["Market"], now=naive_now)] == ["to deliver"]


def test_without_delivered_jobs_the_asset_history_is_not_read(app_engine):
    """The last snapshot per owner scanned all ~1.8M history rows on every Ready-to-sell load."""
    from sqlalchemy import event
    session = _db(app_engine, _asset(1, 34), _job(1, "active"))
    reads = []
    listener = lambda conn, cur, stmt, *a: reads.append(stmt) if "asset_history" in stmt else None  # noqa: E731
    event.listen(app_engine, "before_cursor_execute", listener)
    try:
        sale_stock(session, ["Market"], now=NOW)
    finally:
        event.remove(app_engine, "before_cursor_execute", listener)
    assert reads == []
