"""Every (order, issued) we see: placement and each price modification, so a
broker fee can be linked to its order also after a second change that day or
for an order that never appeared in a daily snapshot. Fake data."""
from __future__ import annotations

from types import SimpleNamespace

from sqlalchemy.orm import sessionmaker

from eve_online_industry_tracker.application.characters.realized_profit import (
    CorporationRealizedProfitLedgerService,
)
from eve_online_industry_tracker.application.corporations.corporation import Corporation
from eve_online_industry_tracker.infrastructure.models import (
    CorporationMarketOrdersModel,
    CorporationWalletJournalModel,
    CorporationWalletTransactionsModel,
    MarketOrderIssueModel,
)
from eve_online_industry_tracker.infrastructure.persistence import market_order_issues_repo as repo
from eve_online_industry_tracker.infrastructure.persistence import market_order_snapshots_repo


def _order(order_id=77, *, issued="2026-12-01T10:00:00Z", price=5.0, remain=10, **extra):
    return {"order_id": order_id, "type_id": 34, "location_id": 60003760, "is_buy_order": False,
            "price": price, "volume_total": 10, "volume_remain": remain, "issued": issued, **extra}


def _rows(session):
    return sorted((r.order_id, r.issued, r.price, r.volume_remain) for r in session.query(MarketOrderIssueModel))


def test_each_issued_of_an_order_keeps_its_own_row(app_session):
    repo.record(app_session, [_order(issued="2026-12-01T10:00:00Z")], owner_kind="corporation", owner_id=9)
    repo.record(app_session, [_order(issued="2026-12-01T12:00:00Z", price=4.9, remain=8)],
                owner_kind="corporation", owner_id=9)
    app_session.commit()
    assert _rows(app_session) == [(77, "2026-12-01T10:00:00Z", 5.0, 10), (77, "2026-12-01T12:00:00Z", 4.9, 8)]


def test_the_same_issued_twice_keeps_the_first_record(app_session):
    repo.record(app_session, [_order(remain=10)], owner_kind="corporation", owner_id=9)
    repo.record(app_session, [_order(remain=3)], owner_kind="corporation", owner_id=9)
    app_session.commit()
    assert _rows(app_session) == [(77, "2026-12-01T10:00:00Z", 5.0, 10)]


def _corp(app_session, esi_get):
    corp = object.__new__(Corporation)
    corp.corporation_id, corp.corporation_name = 98765, "Corp"
    corp._db_app = SimpleNamespace(session=app_session)
    corp._db_sde = SimpleNamespace(session=app_session, language="en")
    corp._default_esi_character = SimpleNamespace(
        ensure_esi=lambda: None, _esi_client=SimpleNamespace(esi_get=esi_get),
        esi_service=SimpleNamespace(get_location_info=lambda _id: {"name": "Jita"}))
    return corp


def test_the_corp_refresh_records_open_and_history_orders(app_session, monkeypatch):
    monkeypatch.setattr("eve_online_industry_tracker.application.corporations.corporation._in_query",
                        lambda *a, **kw: [])

    def esi_get(path, **kw):
        if path.endswith("/orders/history"):
            return [_order(2, issued="2026-12-11T08:27:40Z", remain=0, state="expired")]
        return [_order(1)]

    _corp(app_session, esi_get).refresh_market_orders()

    assert [(r.order_id, r.owner_kind, r.owner_id) for r in app_session.query(MarketOrderIssueModel)
            .order_by(MarketOrderIssueModel.order_id)] == [(1, "corporation", 98765), (2, "corporation", 98765)]


def test_a_failing_history_call_does_not_stop_the_orders_refresh(app_session, monkeypatch):
    monkeypatch.setattr("eve_online_industry_tracker.application.corporations.corporation._in_query",
                        lambda *a, **kw: [])

    def esi_get(path, **kw):
        if path.endswith("/orders/history"):
            raise RuntimeError("403")
        return [_order(1)]

    _corp(app_session, esi_get).refresh_market_orders()

    assert [r.order_id for r in app_session.query(CorporationMarketOrdersModel)] == [1]
    assert [r.order_id for r in app_session.query(MarketOrderIssueModel)] == [1]


def _fee(session, journal_id, date, amount):
    session.add(CorporationWalletJournalModel(corporation_id=9, wallet_journal_id=journal_id, amount=-amount,
                                              balance=0.0, date=date, ref_type="brokers_fee"))


def _sell(session, tx_id, date, price, quantity, type_id=34):
    session.add(CorporationWalletTransactionsModel(corporation_id=9, transaction_id=tx_id, date=date, is_buy=False,
                                                   location_id=60003760, quantity=quantity, type_id=type_id,
                                                   unit_price=price))


def _per_unit_fees(session):
    service = CorporationRealizedProfitLedgerService(app_session=session, sde_session=None, market_prices=[])
    return service._load_owner_context(owner_id=9)["per_unit_broker_fees"]


def test_an_order_known_only_from_its_issues_gets_its_placement_fee(app_session):
    # Placed and sold out between two refreshes: only the order history saw it.
    repo.record(app_session, [_order(2, issued="2026-12-11T08:27:40Z", remain=0)],
                owner_kind="corporation", owner_id=9)
    _fee(app_session, 1, "2026-12-11T08:27:40Z", 1.0)
    _sell(app_session, 99, "2026-12-11T08:27:50Z", 100.0, 1, type_id=35)  # the time-cluster guess would take this one
    _sell(app_session, 100, "2026-12-11T08:28:00Z", 5.0, 10)
    app_session.commit()

    assert _per_unit_fees(app_session) == {100: 1.0}


def test_two_modifications_on_one_day_both_reach_the_order(app_session):
    first, second = _order(issued="2026-12-11T09:00:00Z", price=5.0), _order(issued="2026-12-11T15:00:00Z", price=4.9)
    for order in (first, second):  # two refreshes that day: the snapshot keeps only the last issued
        repo.record(app_session, [order], owner_kind="corporation", owner_id=9)
        market_order_snapshots_repo.record(app_session, [order], owner_kind="corporation", owner_id=9)
    _fee(app_session, 1, "2026-12-11T09:00:00Z", 1.0)
    _fee(app_session, 2, "2026-12-11T15:00:00Z", 1.0)
    _sell(app_session, 100, "2026-12-11T16:00:00Z", 4.9, 10)
    app_session.commit()

    assert _per_unit_fees(app_session)[100] == 2.0


def _pilot(app_session, esi_get, *, corporation_id=9):
    from eve_online_industry_tracker.application.characters.character import Character
    pilot = object.__new__(Character)
    pilot._db_app = SimpleNamespace(session=app_session)
    pilot.character_name, pilot.character_id, pilot.corporation_id = "Pilot", 2, corporation_id
    pilot._esi_client = SimpleNamespace(esi_get=esi_get)
    return pilot


def test_a_pilots_order_history_records_corp_orders_under_the_corp(app_session):
    def esi_get(path, **kw):
        assert path == "/characters/2/orders/history" and kw.get("paginate")
        # ESI leaves is_buy_order out of a sell order's history.
        history = [_order(3, remain=0, is_corporation=True), _order(4, remain=0, is_corporation=False)]
        return [{k: v for k, v in o.items() if k != "is_buy_order"} for o in history]

    pilot = _pilot(app_session, esi_get)
    pilot.save_market_orders([], pilot._closed_market_orders())

    assert [(r.order_id, r.owner_kind, r.owner_id, r.is_buy_order) for r in app_session.query(MarketOrderIssueModel)
            .order_by(MarketOrderIssueModel.order_id)] == [(3, "corporation", 9, False), (4, "character", 2, False)]


def test_a_failing_pilot_history_call_does_not_stop_the_orders_save(app_session):
    def esi_get(path, **kw):
        raise RuntimeError("403")

    pilot = _pilot(app_session, esi_get)
    pilot.save_market_orders([{**_order(1), "character_id": 2}], pilot._closed_market_orders())

    assert [r.order_id for r in app_session.query(MarketOrderIssueModel)] == [1]


def test_a_corp_sale_from_an_order_only_a_pilots_history_saw_gets_its_fee(app_session):
    pilot = _pilot(app_session, lambda path, **kw: [_order(2, issued="2026-12-11T08:27:40Z", remain=0,
                                                              is_corporation=True)])
    pilot.save_market_orders([], pilot._closed_market_orders())
    _fee(app_session, 1, "2026-12-11T08:27:40Z", 1.0)
    _sell(app_session, 99, "2026-12-11T08:27:50Z", 100.0, 1, type_id=35)
    _sell(app_session, 100, "2026-12-11T08:28:00Z", 5.0, 10)
    app_session.commit()

    assert _per_unit_fees(app_session) == {100: 1.0}
