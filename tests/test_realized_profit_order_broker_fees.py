"""Corp broker fees are linked to the sell order whose `issued` equals the fee's
date (placement and each modification) before any time-cluster guess. Fake ids."""
from types import SimpleNamespace

import pytest

from eve_online_industry_tracker.application.characters.realized_profit import (
    CorporationRealizedProfitLedgerService,
    _corp_journal_fee_breakdown,
    _observed_tax_rate,
)

_split = CorporationRealizedProfitLedgerService._precompute_per_unit_broker_fees


def _sell(tx_id, date, type_id, unit_price, quantity, location_id=60003760):
    return SimpleNamespace(transaction_id=tx_id, type_id=type_id, unit_price=unit_price, quantity=quantity,
                           is_buy=False, date=date, location_id=location_id)


def _fee(journal_id, date, amount, first_party_id=None):
    return SimpleNamespace(wallet_journal_id=journal_id, amount=-amount, date=date, first_party_id=first_party_id)


def _order(order_id, type_id, price, issued, volume_total, volume_remain, location_id=60003760):
    return SimpleNamespace(order_id=order_id, type_id=type_id, price=price, issued=issued, is_buy_order=False,
                           volume_total=volume_total, volume_remain=volume_remain, location_id=location_id)


SHARED_AT = "2026-12-17T09:24:54Z"
CYNO = 28646


def _real_case():
    orders = [
        # The cyno order: placement, then two price modifications (issued moves each time).
        _order(1, CYNO, 3_900_000.0, "2026-12-09T13:47:25Z", 200, 200),
        _order(1, CYNO, 3_850_000.0, "2026-12-15T11:30:19Z", 200, 150),
        _order(1, CYNO, 3_807_000.0, "2026-12-17T10:49:20Z", 200, 120),
        # Four orders placed at once, paying one fee.
        _order(2, 101, 1_000_000.0, SHARED_AT, 10, 10),
        _order(3, 102, 2_000_000.0, SHARED_AT, 10, 10),
        _order(4, 103, 3_000_000.0, SHARED_AT, 10, 10),
        _order(4, 103, 3_000_000.0, SHARED_AT, 10, 2),  # a later snapshot of the same issue
        _order(5, 104, 4_000_000.0, SHARED_AT, 10, 10),
    ]
    fees = [
        _fee(10, "2026-12-09T13:47:25Z", 29_767_805.0),
        _fee(11, "2026-12-15T11:30:19Z", 2_281_796.0),
        _fee(12, SHARED_AT, 3_800_000.0),
        _fee(13, "2026-12-17T10:49:20Z", 2_249_883.0),
    ]
    sells = [
        _sell(100, "2026-12-17T11:22:00Z", CYNO, 3_807_000.0, 11),
        _sell(101, "2026-12-17T11:43:00Z", CYNO, 3_807_000.0, 10),
        _sell(102, "2026-12-17T12:00:00Z", 103, 3_000_000.0, 2),
    ]
    return sells, fees, orders


def test_cyno_sells_get_their_own_orders_fees_and_none_of_the_shared_fee():
    sells, fees, orders = _real_case()

    result, consumed = _split(sells, fees, orders)

    per_unit = 34_299_484.0 / 200
    assert result[100] == pytest.approx(per_unit * 11)
    assert result[101] == pytest.approx(per_unit * 10)
    assert consumed == {10, 11, 12, 13}


def test_the_shared_fee_is_split_over_its_orders_by_price_times_volume_remain():
    sells, fees, orders = _real_case()

    result, _ = _split(sells, fees, orders)

    # Order 4 holds 3M x 10 of the 100M placed at that second.
    assert result[102] == pytest.approx(3_800_000.0 * 30 / 100 / 10 * 2)


def test_a_sell_with_no_linkable_order_uses_the_cluster_fallback():
    sell = _sell(200, "2026-10-01T00:10:00Z", 34, 1_000_000.0, 100)
    fee = _fee(20, "2026-10-01T00:00:00Z", 3_000_000.0)

    result, consumed = _split([sell], [fee], [_order(9, 35, 1_000_000.0, "2026-09-01T00:00:00Z", 100, 100)])

    assert result == {200: pytest.approx(3_000_000.0)}
    assert consumed == {20}


def test_an_ambiguous_link_falls_back_to_the_cluster():
    sell = _sell(300, "2026-10-01T00:10:00Z", 34, 1_000_000.0, 100)
    orders = [
        _order(7, 34, 1_000_000.0, "2026-09-01T00:00:00Z", 100, 100),
        _order(8, 34, 1_000_000.0, "2026-09-02T00:00:00Z", 100, 100),
    ]
    fees = [
        _fee(30, "2026-09-01T00:00:00Z", 1_000_000.0),
        _fee(31, "2026-09-02T00:00:00Z", 1_000_000.0),
        _fee(32, "2026-10-01T00:00:00Z", 3_000_000.0),
    ]

    result, consumed = _split([sell], fees, orders)

    assert result == {300: pytest.approx(3_000_000.0)}
    assert consumed == {30, 31, 32}


def test_a_fee_at_an_issued_timestamp_is_never_used_by_the_fallback():
    # The fee belongs to order 6 (another type); the unlinked sell 10 minutes later must not take it.
    sell = _sell(400, "2026-10-01T00:10:00Z", 34, 1_000_000.0, 100)
    order = _order(6, 99, 5_000.0, "2026-10-01T00:00:00Z", 1, 1)

    result, consumed = _split([sell], [_fee(40, "2026-10-01T00:00:00Z", 3_000_000.0)], [order])

    assert 400 not in result
    assert consumed == {40}


BATCH_AT = "2026-11-18T10:08:59Z"


def test_a_batch_fee_over_a_partially_known_batch_is_capped_at_the_placement_rate():
    # Two single-order placements set the observed rate at 1.48%.
    orders = [
        _order(20, 201, 1_000_000.0, "2026-11-01T00:00:00Z", 100, 100),
        _order(21, 202, 1_000_000.0, "2026-11-02T00:00:00Z", 100, 100),
        # Only three orders of a larger batch are still known for this second.
        _order(22, 203, 8_964_000.0, BATCH_AT, 10, 10),
        _order(23, 204, 9_988_000.0, BATCH_AT, 1, 1),
        _order(24, 205, 50_000.0, BATCH_AT, 100, 100),
    ]
    fees = [
        _fee(50, "2026-11-01T00:00:00Z", 1_480_000.0),
        _fee(51, "2026-11-02T00:00:00Z", 1_480_000.0),
        _fee(52, BATCH_AT, 61_661_301.0),
    ]
    sells = [_sell(500, "2026-11-20T00:00:00Z", 203, 8_964_000.0, 2)]

    result, consumed = _split(sells, fees, orders)

    assert result[500] == pytest.approx(8_964_000.0 * 0.0148 * 1.05 * 2)
    assert consumed == {50, 51, 52}


def test_a_fully_known_batch_is_split_as_before():
    orders = [
        _order(20, 201, 1_000_000.0, "2026-11-01T00:00:00Z", 100, 100),
        _order(22, 203, 1_000_000.0, BATCH_AT, 10, 10),
        _order(23, 204, 3_000_000.0, BATCH_AT, 10, 10),
    ]
    fees = [_fee(50, "2026-11-01T00:00:00Z", 1_480_000.0), _fee(52, BATCH_AT, 600_000.0)]
    sells = [_sell(500, "2026-11-20T00:00:00Z", 203, 1_000_000.0, 2)]

    result, _ = _split(sells, fees, orders)

    assert result[500] == pytest.approx(600_000.0 * 10 / 40 / 10 * 2)


def test_the_placement_rate_defaults_to_three_percent_without_observations():
    orders = [_order(22, 203, 1_000_000.0, BATCH_AT, 10, 10), _order(23, 204, 1_000_000.0, BATCH_AT, 10, 10)]
    sells = [_sell(500, "2026-11-20T00:00:00Z", 203, 1_000_000.0, 1)]

    result, _ = _split(sells, [_fee(52, BATCH_AT, 5_000_000.0)], orders)

    assert result[500] == pytest.approx(1_000_000.0 * 0.03 * 1.05)


TAX_AT = "2026-12-02T03:20:02Z"


def _tax(journal_id, date, amount, first_party_id=None):
    return SimpleNamespace(wallet_journal_id=journal_id, amount=-amount, date=date, context_id=None, division=1,
                           first_party_id=first_party_id)


def _tax_for(gross, tax_entries, used, rate=0.03375, tax_rate_by_character=None):
    from datetime import datetime
    return _corp_journal_fee_breakdown(
        gross_revenue=gross, sell_date=datetime.fromisoformat(TAX_AT.replace("Z", "+00:00")),
        sell_transaction_id=None, sell_division=1, brokers_fee_entries=[],
        transaction_tax_entries=tax_entries, used_journal_ids=used, expected_tax_rate=rate,
        tax_rate_by_character=tax_rate_by_character,
    )[1]


def test_sells_in_the_same_second_each_get_their_own_tax():
    taxes = [_tax(60, TAX_AT, 77_625_000.0 * 0.03375), _tax(61, TAX_AT, 3_868_000.0 * 0.03375)]
    used: set[int] = set()

    assert _tax_for(3_868_000.0, taxes, used) == pytest.approx(3_868_000.0 * 0.03375)
    assert _tax_for(77_625_000.0, taxes, used) == pytest.approx(77_625_000.0 * 0.03375)


def test_a_tax_entry_far_from_the_expected_rate_is_rejected():
    used: set[int] = set()

    assert _tax_for(3_868_000.0, [_tax(62, TAX_AT, 2_620_620.0)], used) == 0.0
    assert used == set()


def test_the_expected_tax_rate_is_the_median_of_nearest_plausible_matches():
    sells = [_sell(600 + i, TAX_AT, 34, 1_000_000.0, 1) for i in range(3)]
    taxes = [_tax(70, TAX_AT, 33_750.0), _tax(71, TAX_AT, 33_750.0), _tax(72, TAX_AT, 680_000.0)]

    assert _observed_tax_rate(sells, taxes) == pytest.approx(0.03375)
    assert _observed_tax_rate([], []) == pytest.approx(0.03375)


COUNTESS = 2124914010


def _batch_paid_by(first_party_id):
    orders = [
        _order(20, 201, 1_000_000.0, "2026-11-01T00:00:00Z", 100, 100),
        _order(22, 203, 8_964_000.0, BATCH_AT, 10, 10),
        _order(23, 204, 9_988_000.0, BATCH_AT, 1, 1),
    ]
    fees = [_fee(50, "2026-11-01T00:00:00Z", 1_480_000.0), _fee(52, BATCH_AT, 61_661_301.0, first_party_id)]
    sells = [_sell(500, "2026-11-20T00:00:00Z", 203, 8_964_000.0, 1)]
    return _split(sells, fees, orders, broker_rate_by_character={COUNTESS: 0.03})[0][500]


def test_a_fee_is_capped_at_the_paying_characters_broker_rate():
    assert _batch_paid_by(COUNTESS) == pytest.approx(8_964_000.0 * 0.03 * 1.05)


def test_a_fee_of_an_unknown_character_is_capped_at_the_observed_rate():
    assert _batch_paid_by(12345) == pytest.approx(8_964_000.0 * 0.0148 * 1.05)


def test_a_tax_entry_is_expected_at_its_characters_sales_tax_rate():
    tax = [_tax(63, TAX_AT, 3_868_000.0 * 0.075, COUNTESS)]

    assert _tax_for(3_868_000.0, tax, set(), tax_rate_by_character={COUNTESS: 0.075}) == pytest.approx(
        3_868_000.0 * 0.075)
    assert _tax_for(3_868_000.0, tax, set(), tax_rate_by_character={}) == 0.0
