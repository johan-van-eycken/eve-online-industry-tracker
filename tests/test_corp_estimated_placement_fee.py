"""A known corp sell order whose placement fee is not linked (it was modified before
we recorded every issued) pays an estimated placement fee per unit over all its fills,
also the fills at an earlier price when no other known order could have made them. Fake ids."""
from types import SimpleNamespace

import pytest

from eve_online_industry_tracker.application.characters.realized_profit import (
    CorporationRealizedProfitLedgerService,
)

_split = CorporationRealizedProfitLedgerService._precompute_per_unit_broker_fees

DUKE, RATE, TYPE = 2121433846, 0.0148, 47934
MODIFIED_AT = "2026-12-04T12:49:45Z"


def _sell(tx_id, date, unit_price, quantity, type_id=TYPE, location_id=60003760):
    return SimpleNamespace(transaction_id=tx_id, type_id=type_id, unit_price=unit_price, quantity=quantity,
                           is_buy=False, date=date, location_id=location_id)


def _fee(journal_id, date, amount, first_party_id=DUKE):
    return SimpleNamespace(wallet_journal_id=journal_id, amount=-amount, date=date, first_party_id=first_party_id)


def _order(order_id, price, issued, volume_total, volume_remain=0, type_id=TYPE, location_id=60003760):
    return SimpleNamespace(order_id=order_id, type_id=type_id, price=price, issued=issued, is_buy_order=False,
                           volume_total=volume_total, volume_remain=volume_remain, location_id=location_id)


def _modified_order_case():
    # Only the last modification (2631 -> 2623) is recorded; its fee is linked.
    orders = [_order(1, 2623.0, MODIFIED_AT, 400_000)]
    fees = [_fee(10, MODIFIED_AT, 274_866.0)]
    sells = [
        _sell(100, "2026-11-27T11:23:52Z", 2631.0, 300_000),
        _sell(101, "2026-12-03T00:39:00Z", 2631.0, 60_000),
        _sell(102, "2026-12-04T13:30:22Z", 2623.0, 40_000),
    ]
    return sells, fees, orders


def test_a_modified_orders_fills_pay_an_estimated_placement_at_the_first_price():
    sells, fees, orders = _modified_order_case()
    estimated: set[int] = set()

    result, consumed = _split(sells, fees, orders, {DUKE: RATE}, 0.03, estimated)

    placement = 2631.0 * RATE  # per unit: volume_total x first price x the payer's rate / volume_total
    assert result[100] == pytest.approx(placement * 300_000)
    assert result[101] == pytest.approx(placement * 60_000)
    assert result[102] == pytest.approx((placement + 274_866.0 / 400_000) * 40_000)
    assert estimated == {100, 101, 102}
    assert consumed == {10}


def test_without_a_known_payer_the_estimate_uses_the_fallback_rate():
    sells, fees, orders = _modified_order_case()

    result, _ = _split(sells, fees, orders, {}, 0.02, set())

    assert result[100] == pytest.approx(2631.0 * 0.02 * 300_000)


def test_an_earlier_price_fill_another_known_order_could_have_made_is_left_alone():
    sells, fees, orders = _modified_order_case()
    orders.append(_order(2, 2500.0, "2026-12-10T00:00:00Z", 100_000))  # placed when? unknown
    estimated: set[int] = set()

    result, _ = _split(sells, fees, orders, {DUKE: RATE}, 0.03, estimated)

    assert 100 not in result and 101 not in result
    assert result[102] == pytest.approx((2623.0 * RATE + 274_866.0 / 400_000) * 40_000)
    assert estimated == {102}


def test_a_linked_placement_gets_no_estimate():
    orders = [_order(1, 2631.0, "2026-11-27T09:00:00Z", 400_000, 400_000),
              _order(1, 2623.0, MODIFIED_AT, 400_000)]
    fees = [_fee(9, "2026-11-27T09:00:00Z", 400_000 * 2631.0 * RATE), _fee(10, MODIFIED_AT, 274_866.0)]
    sells = [_sell(102, "2026-12-04T13:30:22Z", 2623.0, 40_000)]
    estimated: set[int] = set()

    result, _ = _split(sells, fees, orders, {DUKE: RATE}, 0.03, estimated)

    assert result[102] == pytest.approx((2631.0 * RATE + 274_866.0 / 400_000) * 40_000)
    assert estimated == set()


def test_a_placement_the_cluster_fallback_links_is_not_estimated_on_top():
    orders = [_order(1, 2623.0, MODIFIED_AT, 400_000)]
    placement = 400_000 * 2631.0 * RATE
    # The placement's issued was never recorded; the cluster fallback finds it.
    fees = [_fee(10, MODIFIED_AT, 274_866.0), _fee(11, "2026-11-27T10:00:00Z", placement)]
    sells = [_sell(100, "2026-11-27T11:23:52Z", 2631.0, 390_000), _sell(102, "2026-12-04T13:30:22Z", 2623.0, 10_000)]
    estimated: set[int] = set()

    result, consumed = _split(sells, fees, orders, {DUKE: RATE}, 0.03, estimated)

    assert result[100] == pytest.approx(placement)
    assert result[102] == pytest.approx(274_866.0 / 400_000 * 10_000)
    assert estimated == set()
    assert consumed == {10, 11}


def test_more_earlier_fills_than_the_order_holds_are_not_its_fills():
    sells, fees, orders = _modified_order_case()
    sells.append(_sell(103, "2026-11-20T00:00:00Z", 2640.0, 100_000))

    result, _ = _split(sells, fees, orders, {DUKE: RATE}, 0.03, set())

    assert 103 not in result and 100 not in result


def test_an_estimated_placement_is_marked_in_the_fee_mode(app_session):
    ledger = CorporationRealizedProfitLedgerService(app_session=app_session, sde_session=None, market_prices=[])
    context = {"per_unit_broker_fees": {1: 3_000.0}, "estimated_placement_tx_ids": {1},
               "current_tx": SimpleNamespace(transaction_id=1, date="2026-12-01T10:00:00Z", division=1)}

    broker, _tax, _net, mode, notes = ledger._fee_breakdown(gross_revenue=100_000.0, journal=None,
                                                            owner_context=context)

    assert broker == pytest.approx(3_000.0)
    assert mode == "estimated_market_fees"
    assert any("placement fee" in note and "estimated" in note for note in notes)


def test_an_order_whose_only_fills_overflow_it_keeps_none():
    sells = [_sell(100, "2026-11-27T11:23:52Z", 2631.0, 500_000)]

    result, _ = _split(sells, [_fee(10, MODIFIED_AT, 274_866.0)], [_order(1, 2623.0, MODIFIED_AT, 400_000)],
                       {DUKE: RATE}, 0.03, set())

    assert result == {}
