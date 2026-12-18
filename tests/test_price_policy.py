import pytest

from eve_online_industry_tracker.application.market_pricing.price_policy import (
    MaterialBookLedger,
    SellBook,
    ccp_value,
    ccp_value_map,
    material_buy_price,
)


def test_eiv_is_adjusted_only():
    assert ccp_value({"average_price": 5.0}, "eiv") is None
    assert ccp_value({"average_price": 5.0, "adjusted_price": 4.0}, "eiv") == 4.0


def test_an_adjusted_price_of_zero_is_a_real_eiv_of_zero():
    # ESI reports 0.0 for e.g. Zero-Point Condensate; the game's job cost counts it as 0.
    assert ccp_value({"adjusted_price": 0.0}, "eiv") == 0.0
    assert ccp_value({"adjusted_price": 0}, "eiv") == 0.0
    assert ccp_value({"average_price": 0.0, "adjusted_price": 0.0}, "valuation") is None


def test_valuation_is_average_then_adjusted():
    assert ccp_value({"average_price": 5.0, "adjusted_price": 4.0}, "valuation") == 5.0
    assert ccp_value({"average_price": 0, "adjusted_price": 4.0}, "valuation") == 4.0


def test_unreadable_or_missing_rows_have_no_value():
    assert ccp_value(None, "valuation") is None
    assert ccp_value({"average_price": "x", "adjusted_price": float("nan")}, "valuation") is None
    assert ccp_value({"adjusted_price": -1}, "eiv") is None


def test_map_skips_rows_without_type_or_value():
    rows = [{"type_id": 34, "average_price": 5.0}, {"type_id": 0, "average_price": 1.0},
            {"type_id": 35}, "junk", {"type_id": "36", "adjusted_price": "2.5"}]
    assert ccp_value_map(rows, "valuation") == {34: 5.0, 36: 2.5}
    assert ccp_value_map(None, "eiv") == {}


BOOK = SellBook(levels=((10.0, 100), (12.0, 100)), vwap=11.0, fetched_at=None, unknown_reason=None)


def test_the_walk_prices_exactly_the_needed_units():
    q = material_buy_price(150, BOOK)
    assert (q.unit_price, q.source) == (pytest.approx((100*10 + 50*12) / 150), "jita_4_4_book")


def test_units_the_book_lacks_are_priced_at_vwap_with_the_reason():
    q = material_buy_price(500, BOOK)            # 200 of 500 listed
    assert q.unit_price == pytest.approx((1000 + 1200 + 300*11) / 500)
    assert (q.source, q.note) == ("jita_4_4_book+vwap", "Jita 4-4 book holds 200 of 500")


def test_no_asks_is_priced_at_vwap():
    assert material_buy_price(500, SellBook((), 11.0, None, None)).unit_price == 11.0


def test_cost_never_falls_when_the_quantity_rises():
    book = SellBook(levels=((10.0, 100), (30.0, 100)), vwap=11.0, fetched_at=None, unknown_reason=None)
    costs = [material_buy_price(q, book).unit_price * q for q in range(1, 450)]
    assert all(b >= a for a, b in zip(costs, costs[1:]))


def test_an_ask_above_three_times_vwap_is_not_walked():
    troll = SellBook(levels=((10.0, 90), (330.0, 10)), vwap=10.0, fetched_at=None, unknown_reason=None)
    assert material_buy_price(100, troll).unit_price == pytest.approx(10.0)


def test_no_book_and_no_vwap_is_unknown():
    assert material_buy_price(5, SellBook((), None, None, "ESI 503")).unit_price is None


def test_the_ledger_takes_only_the_walked_units_and_records_the_spend():
    ledger = MaterialBookLedger({34: BOOK})
    assert ledger.take(34, 60).unit_price == 10.0
    assert ledger.take(34, 60).unit_price == pytest.approx((40*10 + 20*12) / 60)
    ledger.take(34, 100)                         # 80 walked, 20 at vwap
    assert ledger.peek(34, 10).unit_price == 11.0
    assert (ledger.bought[34], ledger.spent[34]) == (220, pytest.approx(600 + 640 + 80*12 + 20*11))


def test_an_emptied_book_without_vwap_keeps_pricing_at_its_last_ask():
    ledger = MaterialBookLedger({1: SellBook(((10.0, 5), (12.0, 5)), None, None, None)})
    first = ledger.take(1, 15)
    assert first.unit_price == pytest.approx((5*10 + 5*12 + 5*12) / 15)
    assert first.source == "jita_4_4_book+last_ask"
    peeked = ledger.peek(1, 1)
    taken = ledger.take(1, 1)
    assert taken.unit_price == 12.0 and taken.source == "jita_4_4_book+last_ask"
    assert (peeked.unit_price, peeked.source) == (taken.unit_price, taken.source)


def test_an_emptied_book_never_fills_with_a_troll_ask():
    ledger = MaterialBookLedger({1: SellBook(((10.0, 5), (500.0, 5)), 11.0, None, None)})
    ledger.take(1, 5)
    assert ledger.take(1, 1).unit_price == 11.0


def test_ledger_units_stay_int_for_int_takes():
    ledger = MaterialBookLedger({1: SellBook(((10.0, 5), (12.0, 5)), None, None, None)})
    ledger.take(1, 3)
    ledger.take(1, 4)
    assert ledger.bought == {1: 7} and isinstance(ledger.bought[1], int)
