"""The corp cluster fallback attributes a broker fee to the sells after it only when
its rate on them fits the paying character's broker rate (x 1.05); a larger fee is
another order's placement and is not charged to them at all. Fake data."""
from types import SimpleNamespace

import pytest

from eve_online_industry_tracker.application.characters.realized_profit import (
    CorporationRealizedProfitLedgerService,
)

_split = CorporationRealizedProfitLedgerService._precompute_per_unit_broker_fees
DUKE, UNKNOWN = 2121433846, 777


def _sell(tx_id, minute, type_id=34, unit_price=1_000_000.0, quantity=100):
    return SimpleNamespace(transaction_id=tx_id, type_id=type_id, unit_price=unit_price, quantity=quantity,
                           is_buy=False, date=f"2026-10-01T00:{minute:02d}:00Z")


def _fee(amount, payer):
    return SimpleNamespace(wallet_journal_id=1, amount=-amount, date="2026-10-01T00:00:00Z", first_party_id=payer)


def _fees(amount, payer, sells=None):
    return _split(sells or [_sell(1, 10)], [_fee(amount, payer)],
                  broker_rate_by_character={DUKE: 0.014775}, fallback_broker_rate=0.03)


def test_a_fee_within_the_payers_rate_is_taken():
    assert _fees(1_477_500.0, DUKE) == ({1: pytest.approx(1_477_500.0)}, {1})


def test_a_fee_above_the_payers_rate_is_not_charged_to_the_sell():
    assert _fees(20_000_000.0, DUKE) == ({}, set())


def test_an_unknown_payer_is_judged_at_the_fallback_rate():
    assert _fees(3_000_000.0, UNKNOWN)[0] == {1: pytest.approx(3_000_000.0)}
    assert _fees(4_000_000.0, UNKNOWN) == ({}, set())


def test_a_fee_too_large_for_the_first_sells_goes_to_a_later_order_it_fits():
    sells = [_sell(1, 10, type_id=34, unit_price=1_000_000.0), _sell(2, 20, type_id=35, unit_price=10_000_000.0)]

    assert _fees(14_775_000.0, DUKE, sells) == ({2: pytest.approx(14_775_000.0)}, {1})
