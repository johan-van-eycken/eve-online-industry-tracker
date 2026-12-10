from eve_online_industry_tracker.application.daily_planner.buy_exit import (
    ExitSplit,
    advice_margin_ok,
    planner_margin_ok,
    split_exits,
)

TAX = 0.04


def test_buy_units_stop_where_the_margin_drops():
    levels = [(12, 30, 1), (11.5, 20, 1), (10.5, 50, 1)]
    r = split_exits(60, 10, levels, sales_tax=TAX, keep=planner_margin_ok(10))
    assert (r.buy_units, r.floor_price, r.sell_units) == (30, 12, 30)


def test_min_volume_larger_than_the_rest_is_skipped():
    r = split_exits(20, 10, [(12, 30, 50)], sales_tax=TAX, keep=planner_margin_ok(10))
    assert r.buy_units == 0 and r.sell_units == 20 and r.floor_price is None


def test_two_element_levels_have_min_volume_one():
    r = split_exits(3, 10, [(12, 5)], sales_tax=TAX, keep=planner_margin_ok(10))
    assert r.buy_units == 3 and r.sell_units == 0


def test_unknown_book_cost_or_tax_keeps_its_reason():
    keep = planner_margin_ok(10)
    lv = [(12, 5)]
    assert split_exits(7, 10, None, sales_tax=TAX, keep=keep, unknown_reason="no book") == ExitSplit(0, 0.0, 0.0, None, 7, "no book")
    assert split_exits(7, None, lv, sales_tax=TAX, keep=keep).unknown_reason == "cost unknown"
    assert split_exits(7, 10, lv, sales_tax=None, keep=keep).unknown_reason == "sales tax unknown"


def test_book_smaller_than_the_batch():
    r = split_exits(20, 10, [(12, 5, 1)], sales_tax=TAX, keep=planner_margin_ok(10))
    assert (r.buy_units, r.sell_units, r.buy_gross) == (5, 15, 60)
    assert abs(r.buy_net - 57.6) < 1e-9 and r.unknown_reason is None


def test_the_advice_margin_is_on_gross():
    # net 11.52, cost 10: 13.2% of net, but only 12.67% of gross
    args = (3, 10, [(12, 5)])
    assert split_exits(*args, sales_tax=TAX, keep=planner_margin_ok(10)).buy_units == 3
    assert split_exits(*args, sales_tax=TAX, keep=advice_margin_ok(0.13, TAX, 0.0)).buy_units == 0
    assert split_exits(*args, sales_tax=TAX, keep=advice_margin_ok(0.12, TAX, 0.0)).buy_units == 3


# --- the plan-wide ledger and the buy books at plan time ------------------------------

from types import SimpleNamespace  # noqa: E402

from sqlalchemy.orm import sessionmaker  # noqa: E402

from eve_online_industry_tracker.application.daily_planner.buy_exit import BuyBookLedger, draw_sale_stock  # noqa: E402
from eve_online_industry_tracker.application.daily_planner.sale_stock import StockLine  # noqa: E402
from eve_online_industry_tracker.application.daily_planner.service import DailyPlannerService  # noqa: E402
from eve_online_industry_tracker.infrastructure.models import (  # noqa: E402
    CharacterMarketOrdersModel,
    CorporationMarketOrdersModel,
    MarketBuyBookSnapshotModel,
)

JITA_4_4 = 60003760


class _FakePricing:
    def __init__(self, books=None, failed=None, *, esi=True, depth=5):
        self._state = SimpleNamespace(esi_service=object() if esi else None)
        self._depth = depth
        self._books, self._failed, self.calls = books or {}, failed or {}, []

    def _fetch_order_book(self, *, type_ids, region_id, side):
        self.calls.append((sorted(type_ids), region_id, side))
        return self._books

    def _order_book_unavailable_reasons(self, *, type_ids, region_id, side, books):
        return {t: r for t, r in self._failed.items() if t in type_ids}

    def orderbook_depth(self):
        return self._depth


def _order(order_id, price, volume, *, location=JITA_4_4, min_volume=1):
    return {"order_id": order_id, "price": price, "volume_remain": volume, "min_volume": min_volume,
            "location_id": location}


def _row(type_id, *, margin=0.2, region_volume=100.0, tax=4.0, gross=100.0):
    raw = {"type_id": type_id, "region_daily_volume_7d_avg": region_volume,
           "sales_tax_amount": tax, "gross_sale_value": gross}
    return SimpleNamespace(type_id=type_id, profit_margin_fraction=margin, raw=raw)


def _planner(app_engine, pricing):
    svc = DailyPlannerService.__new__(DailyPlannerService)
    svc._market_pricing = pricing
    svc._session_provider = SimpleNamespace(app_session=sessionmaker(bind=app_engine, future=True))
    svc._admin = None
    return svc


def test_phase1_buy_books_are_jita_station_best_first_without_own_orders(app_engine):
    session = sessionmaker(bind=app_engine, future=True)()
    session.add(CorporationMarketOrdersModel(corporation_id=9, order_id=2, type_id=34, price=11.0, volume_remain=5,
                                             is_buy_order=True, location_id=JITA_4_4))
    session.add(CharacterMarketOrdersModel(character_id=7, order_id=3, type_id=34, price=10.5, volume_remain=5,
                                           is_buy_order=True, location_id=JITA_4_4))
    session.commit()
    ascending = [_order(1, 9.0, 10, min_volume=4), _order(5, 9.5, 8, location=60008494),
                 _order(3, 10.5, 5), _order(2, 11.0, 5), _order(4, 12.0, 3)]
    pricing = _FakePricing({34: ascending}, depth=1)
    rows = [_row(34), _row(35, margin=None), _row(36, region_volume=None)]  # 35, 36: not buildable candidates
    ledger, taxes = _planner(app_engine, pricing)._collect_buy_exit(rows, sell_velocities={})
    assert pricing.calls == [([34], 10000002, "buy")]
    assert ledger.books[34] == [(12.0, 3, 1), (9.0, 10, 4)]   # the plan keeps the whole station book
    assert taxes == {34: 0.04, 35: 0.04, 36: 0.04}
    snap = session.query(MarketBuyBookSnapshotModel).one()
    # the snapshot is cut to depth (1) after our own orders are left out
    assert (snap.type_id, snap.levels, snap.best_price, snap.total_volume) == (34, [[12.0, 3, 1]], 12.0, 3)


def test_a_failed_fetch_and_no_esi_are_unknowns_not_empty_books(app_engine):
    failed = _planner(app_engine, _FakePricing(failed={34: "HTTP 502"}))._get_buy_books([34])
    assert failed == ({}, {34: "buy book unknown: HTTP 502"})
    pricing = _FakePricing(esi=False)
    assert _planner(app_engine, pricing)._get_buy_books([34, 35]) == ({}, {34: "ESI unavailable", 35: "ESI unavailable"})
    assert pricing.calls == []
    split = BuyBookLedger({}, {34: "ESI unavailable"}).peek(34, 5, 10.0, sales_tax=TAX, keep=planner_margin_ok(10))
    assert (split.buy_units, split.sell_units, split.unknown_reason) == (0, 5, "ESI unavailable")
    unfetched = BuyBookLedger({}, {}).peek(99, 5, 10.0, sales_tax=TAX, keep=planner_margin_ok(10))
    assert unfetched.unknown_reason is not None


def test_an_empty_book_is_known_no_buyers(app_engine):
    books, unknown = _planner(app_engine, _FakePricing({}))._get_buy_books([34])
    assert (books, unknown) == ({34: []}, {})
    split = BuyBookLedger(books, unknown).peek(34, 5, 10.0, sales_tax=TAX, keep=planner_margin_ok(10))
    assert (split.buy_units, split.sell_units, split.unknown_reason) == (0, 5, None)


def test_the_ledger_hands_each_buy_unit_out_once():
    ledger = BuyBookLedger({34: [(12.0, 30, 1)]}, {})
    keep = planner_margin_ok(10)
    assert ledger.peek(34, 20, 10.0, sales_tax=TAX, keep=keep).buy_units == 20
    assert ledger.take(34, 20, 10.0, sales_tax=TAX, keep=keep).buy_units == 20
    second = ledger.take(34, 20, 10.0, sales_tax=TAX, keep=keep)
    assert (second.buy_units, second.sell_units) == (10, 10)
    assert ledger.peek(34, 5, 10.0, sales_tax=TAX, keep=keep).buy_units == 0


def _stock(units, cost):
    return StockLine(34, "Thing", "corporation", 9, units, cost, "asset" if cost else "unknown: none", None, "in Market")


def test_sale_stock_draws_the_book_first():
    ledger = BuyBookLedger({34: [(12.0, 30, 1)]}, {})
    draw_sale_stock(ledger, [_stock(25, 10.0)], {34: TAX}, min_target_fraction=0.08)
    assert ledger.take(34, 20, 10.0, sales_tax=TAX, keep=planner_margin_ok(10)).buy_units == 5


def test_sale_stock_with_unknown_cost_or_tax_claims_the_book_regardless_of_margin():
    ledger = BuyBookLedger({34: [(12.0, 30, 1)]}, {})
    draw_sale_stock(ledger, [_stock(10, None)], {34: TAX}, min_target_fraction=0.08)
    draw_sale_stock(ledger, [_stock(15, 100.0)], {}, min_target_fraction=0.08)  # tax unknown: margin not tested
    assert ledger.take(34, 20, 10.0, sales_tax=TAX, keep=planner_margin_ok(10)).buy_units == 5
