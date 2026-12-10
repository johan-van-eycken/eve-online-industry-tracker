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


# --- scoring, deciding and ranking on the split ----------------------------------------

import pytest  # noqa: E402

from test_daily_planner_decisions import _make_admin, _make_pipeline  # noqa: E402
from test_daily_planner_scoring import _input_row  # noqa: E402

from eve_online_industry_tracker.application.daily_planner import character_assigner as ca  # noqa: E402
from eve_online_industry_tracker.application.daily_planner.item_decision_engine import (  # noqa: E402
    DAY_SECONDS,
    ItemDecisionEngine,
    profit_at,
)
from eve_online_industry_tracker.application.daily_planner.profitability_scorer import ProfitabilityScorer  # noqa: E402

PRODUCT = 7


def _batch(*, units=50, unit_cost=100.0, sell_net=135.0, net_share=0.9, job_days=10.0):
    """An overview row of `units` units (one a run) at `unit_cost`, selling at sell_net / net_share net
    of sales tax and broker fee."""
    sell_price = sell_net / net_share
    row = {
        "type_id": PRODUCT, "type_name": "Thing", "quantity": units, "market_unit_price": sell_price,
        "gross_sale_value": sell_price * units, "net_proceeds": sell_net * units,
        "sales_tax_amount": TAX * sell_price * units,
        "manufacturing_job": {"runs": units, "total_cost": unit_cost * units,
                              "elapsed_time_seconds": None if job_days is None else job_days * DAY_SECONDS},
    }
    profit = (sell_net - unit_cost) * units
    return row, _input_row(type_id=PRODUCT, quantity=units, runs=units, profit_amount=profit,
                           profit_margin_fraction=profit / (sell_net * units), raw=row), sell_price


def _score(row, input_row, sell_price, book):
    ledger = None if book is None else BuyBookLedger({PRODUCT: book}, {})
    return ProfitabilityScorer().score(
        _make_pipeline(type_id=PRODUCT), input_row, None, {"vwap_5d": sell_price, "spot_sell_price": sell_price},
        None, buy_ledger=ledger, sales_tax=TAX, min_margin_pct=10.0)


def _decision(book, *, pipeline_days=0.0, velocity=10.0, **batch):
    row, input_row, sell_price = _batch(**batch)
    scored = _score(row, input_row, sell_price, book)
    pipeline = _make_pipeline(type_id=PRODUCT, total_pipeline_days=pipeline_days, velocity=velocity)
    return ItemDecisionEngine().decide(scored, pipeline, row, _make_admin())


def test_a_batch_the_buy_orders_take_scores_their_profit_without_broker_fee():
    row, input_row, sell_price = _batch(sell_net=135.0)
    scored = _score(row, input_row, sell_price, [(150.0, 100, 1)])
    # 50 x 150 x (1 - 4% tax), no broker fee, less the 5000 cost
    assert scored.absolute_profit_per_batch == pytest.approx(50 * 144.0 - 5000)
    assert (scored.exit_split.buy_units, scored.exit_split.sell_units) == (50, 0)
    assert scored.margin_pct == pytest.approx((7200 - 5000) / 7200 * 100)


def test_the_margin_gate_tests_the_blend():
    # 37 units to buy orders at a 30% margin, 13 to a sell order at 2%: 24.4% blended, built.
    buy_net, sell_net = 100 / 0.7, 100 / 0.98
    book = [(buy_net / (1 - TAX), 37, 1), (100.0, 100, 1)]
    assert _decision(None, sell_net=sell_net).decision == "skip"  # the sell order alone: 2%
    d = _decision(book, sell_net=sell_net)
    proceeds = 37 * buy_net + 13 * sell_net
    assert d.margin_pct == pytest.approx((proceeds - 5000) / proceeds * 100)
    assert (d.decision, d.exit_split.buy_units, d.exit_split.sell_units) == ("build", 37, 13)
    assert d.expected_days_to_sell == pytest.approx(13 / 10)


def test_capital_return_counts_the_build_time():
    d = _decision([(150.0, 100, 1)], job_days=10.0)
    assert d.decision == "build" and d.expected_days_to_sell == 0
    assert d.capital_return_per_day == pytest.approx(2200 / 5000 / 10)


def test_without_buy_orders_only_the_build_time_changes_the_return():
    # 50 units at 5 a day: 10 days to sell (the old days, clear of the 1-day floor), plus 2 days of job.
    old = _decision(None, velocity=5.0, job_days=2.0)
    new = _decision([], velocity=5.0, job_days=2.0)
    assert (new.exit_split.buy_units, new.exit_split.unknown_reason) == (0, None)
    assert new.absolute_profit_per_batch == old.absolute_profit_per_batch
    assert new.margin_pct == old.margin_pct and new.expected_days_to_sell == old.expected_days_to_sell == 10
    profit = old.absolute_profit_per_batch
    assert new.capital_return_per_day == pytest.approx(profit / 5000 / 12)
    for runs in (20, 50):
        assert profit_at(new, runs) == profit_at(old, runs) == profit * runs / 50
        assert ca._resource_value(new, runs, 3, 1e6, 45) == ca._resource_value(old, runs, 3, 1e6, 45)


def test_an_unknown_build_time_is_noted_not_skipped():
    d = _decision([(150.0, 100, 1)], job_days=None)
    assert d.decision == "build" and d.decision_reason.endswith("; build time unknown")


def test_an_unknown_sales_tax_prices_the_batch_as_a_sell_order_with_its_reason():
    row, input_row, sell_price = _batch()
    scored = ProfitabilityScorer().score(
        _make_pipeline(type_id=PRODUCT), input_row, None, {"vwap_5d": sell_price, "spot_sell_price": sell_price},
        None, buy_ledger=BuyBookLedger({PRODUCT: [(150.0, 100, 1)]}, {}), sales_tax=None, min_margin_pct=10.0)
    assert scored.exit_split.unknown_reason == "sales tax unknown" and scored.exit_split.buy_units == 0
    assert scored.absolute_profit_per_batch == pytest.approx(50 * 135.0 - 5000)


def test_a_full_market_stays_watch_even_with_a_deep_buy_book():
    d = _decision([(150.0, 10_000, 1)], pipeline_days=50.0, velocity=1.0)
    assert d.decision == "watch" and d.decision_reason.startswith("market full")


def test_a_capped_batch_ranks_on_its_profit_at_its_runs():
    # 30 units to buy orders at 144 net, the rest at 99: the first 20 runs all go to the buy orders.
    d = _decision([(150.0, 30, 1)], sell_net=99.0)
    assert d.absolute_profit_per_batch == pytest.approx(30 * 144 + 20 * 99 - 5000)
    assert profit_at(d, 20) == pytest.approx(20 * 144 - 2000)  # not 1300 x 20/50
    # 20 runs of a 10-day batch: 4 slot-days of 1 slot, no budget
    assert ca._resource_value(d, 20, 1, None, 45) == pytest.approx((20 * 144 - 2000) / 4)
    # A second job of 20 runs gets 10 buy units and 10 sell units.
    assert ca._resource_value(d, 20, 1, None, 45, prior_runs=20) == pytest.approx(
        (10 * 144 + 10 * 99 - 2000) / 4)


def test_phase_3_scores_on_the_plan_buy_ledger_and_the_row_sales_tax():
    row, input_row, sell_price = _batch()
    svc = DailyPlannerService.__new__(DailyPlannerService)
    svc._admin, svc._profitability_scorer = None, ProfitabilityScorer()
    phase1 = {"input_rows": [input_row], "weights": {}, "margin_correlations": {},
              "market_depth_cache": {PRODUCT: {"vwap_5d": sell_price, "spot_sell_price": sell_price}},
              "buy_ledger": BuyBookLedger({PRODUCT: [(150.0, 100, 1)]}, {}), "sales_tax_by_type": {PRODUCT: TAX}}
    [scored] = svc._phase_3_score([_make_pipeline(type_id=PRODUCT)], phase1)
    assert scored.exit_split.buy_units == 50
    assert scored.absolute_profit_per_batch == pytest.approx(50 * 144.0 - 5000)
