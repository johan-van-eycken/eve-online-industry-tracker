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
