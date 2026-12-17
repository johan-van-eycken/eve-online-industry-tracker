"""The corp ±1h nearest broker fee is taken for a sale only when its rate on the
sale fits the paying character's broker rate (x 1.05), so another order's
placement fee is not attached to an instant sale. Fake data."""
from __future__ import annotations

from datetime import datetime
from types import SimpleNamespace

import pytest

from eve_online_industry_tracker.application.characters.realized_profit import _corp_journal_fee_breakdown

SOLD_AT = "2026-12-02T03:20:02Z"
DUKE, UNKNOWN = 2121433846, 777


def _broker_for(fee_amount, payer, gross=1_000_000.0):
    fee = SimpleNamespace(wallet_journal_id=1, amount=-fee_amount, date="2026-12-02T03:10:00Z", division=1,
                          first_party_id=payer)
    return _corp_journal_fee_breakdown(
        gross_revenue=gross, sell_date=datetime.fromisoformat(SOLD_AT.replace("Z", "+00:00")),
        sell_transaction_id=None, sell_division=1, brokers_fee_entries=[fee], transaction_tax_entries=[],
        used_journal_ids=set(), broker_rate_by_character={DUKE: 0.014775}, fallback_broker_rate=0.03,
    )[0]


def test_a_fee_within_the_payers_rate_is_taken():
    assert _broker_for(14_775.0, DUKE) == pytest.approx(14_775.0)


def test_a_fee_above_the_payers_rate_is_another_orders_and_is_rejected():
    assert _broker_for(20_000.0, DUKE) == 0.0


def test_an_unknown_payer_is_judged_at_the_fallback_rate():
    assert _broker_for(30_000.0, UNKNOWN) == pytest.approx(30_000.0)
    assert _broker_for(40_000.0, UNKNOWN) == 0.0
