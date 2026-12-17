"""A corp sale with no linked order and no broker fee within the cap pays an
estimated broker fee (gross x the seller's broker rate) only before the corp's
order records start; after that it went into a buy order and pays none. Fake data."""
from __future__ import annotations

from datetime import datetime
from types import SimpleNamespace

import pytest

from eve_online_industry_tracker.application.characters.realized_profit import (
    CorporationRealizedProfitLedgerService,
    _corp_journal_fee_breakdown,
)
from eve_online_industry_tracker.infrastructure.models import MarketOrderIssueModel

CORP, DUKE, UNKNOWN = 9, 2121433846, 777
GROSS = 1_000_000.0


def _breakdown(*, tax_payer=None, estimate=True):
    taxes = [SimpleNamespace(wallet_journal_id=2, amount=-33_750.0, date="2026-09-01T10:00:00Z", division=1,
                             context_id=None, first_party_id=tax_payer)] if tax_payer else []
    return _corp_journal_fee_breakdown(
        gross_revenue=GROSS, sell_date=datetime(2026, 9, 1, 10, 0), sell_transaction_id=None, sell_division=1,
        brokers_fee_entries=[], transaction_tax_entries=taxes, used_journal_ids=set(),
        broker_rate_by_character={DUKE: 0.014775}, fallback_broker_rate=0.03, estimate_broker_fee=estimate)


def test_before_the_order_records_the_broker_fee_is_the_sellers_rate():
    broker, tax, net, mode, notes = _breakdown(tax_payer=DUKE)
    assert broker == pytest.approx(GROSS * 0.014775)
    assert tax == pytest.approx(33_750.0)
    assert net == pytest.approx(GROSS - broker - tax)
    assert mode == "journal_plus_estimated_broker_fee"
    assert any("estimated" in note for note in notes)


def test_an_unknown_seller_is_estimated_at_the_fallback_rate():
    broker, _tax, _net, mode, _notes = _breakdown()
    assert broker == pytest.approx(GROSS * 0.03)
    assert mode == "estimated_market_fees"


def test_without_the_estimate_an_unmatched_sale_pays_no_broker_fee():
    assert _breakdown(tax_payer=DUKE, estimate=False)[0] == 0.0


def _fee_for(session, sold_at):
    session.add(MarketOrderIssueModel(order_id=5, issued="2026-09-18T12:00:00Z", owner_kind="corporation",
                                      owner_id=CORP, type_id=34, location_id=60003760, is_buy_order=False,
                                      price=100.0, volume_total=10, volume_remain=10,
                                      captured_at=datetime(2026, 12, 17)))
    session.commit()
    ledger = CorporationRealizedProfitLedgerService(app_session=session, sde_session=None, market_prices=[])
    context = ledger._load_owner_context(owner_id=CORP)
    context["current_tx"] = SimpleNamespace(transaction_id=1, date=sold_at, division=1)
    return ledger._fee_breakdown(gross_revenue=GROSS, journal=None, owner_context=context)[0]


def test_a_sale_before_the_corps_first_order_issue_is_estimated(app_session):
    assert _fee_for(app_session, "2026-09-01T10:00:00Z") == pytest.approx(GROSS * 0.03)


def test_a_sale_after_the_corps_first_order_issue_stays_without_broker_fee(app_session):
    assert _fee_for(app_session, "2026-10-01T10:00:00Z") == 0.0
