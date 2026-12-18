"""A character sale pays the broker fees its own sell order paid (placement and
modifications, per unit of volume_total); a sale that matches none of its
known sell orders went into a buy order and pays none. Before the character's
order records start the broker fee is estimated as before. Fake data."""
from __future__ import annotations

import json
from datetime import datetime
from types import SimpleNamespace

import pytest

from eve_online_industry_tracker.application.characters.realized_profit import CharacterRealizedProfitLedgerService
from eve_online_industry_tracker.infrastructure.models import (
    CharacterModel,
    CharacterWalletJournalModel,
    MarketOrderIssueModel,
)

PILOT = 2112000001
JITA = 60003760
PLACED, REPRICED = "2026-12-01T10:00:00Z", "2026-12-03T08:00:00Z"
GROSS = 90.0 * 10


def _ledger(session_provider):
    session = session_provider.app_session()
    session.add(CharacterModel(character_id=PILOT, character_name="Pilot", market_fees=json.dumps(
        {"jita_4_4": {"skills": {"accounting_level": 5, "broker_relations_level": 5},
                      "standings": {"faction_standing": 0.0, "corp_standing": 0.0}}})))
    for issued, price in ((PLACED, 100.0), (REPRICED, 90.0)):
        session.add(MarketOrderIssueModel(order_id=5, issued=issued, owner_kind="character", owner_id=PILOT,
                                          type_id=34, location_id=JITA, is_buy_order=False, price=price,
                                          volume_total=1000, volume_remain=1000,
                                          captured_at=datetime(2026, 12, 1, 10, 5)))
    for journal_id, date, amount in ((1, PLACED, 1_500.0), (2, REPRICED, 300.0)):
        session.add(CharacterWalletJournalModel(character_id=PILOT, wallet_journal_id=journal_id, amount=-amount,
                                                balance=0.0, date=date, ref_type="brokers_fee",
                                                first_party_id=PILOT))
    session.commit()
    ledger = CharacterRealizedProfitLedgerService(app_session=session, sde_session=None)
    return ledger, ledger._load_owner_context(owner_id=PILOT)


def _fees(ledger, context, *, date, unit_price, type_id=34):
    context["current_tx"] = SimpleNamespace(transaction_id=1, date=date, type_id=type_id, unit_price=unit_price,
                                            quantity=10, location_id=JITA)
    journal = SimpleNamespace(amount=unit_price * 10 * (1 - 0.03375), tax=unit_price * 10 * 0.03375)
    return ledger._fee_breakdown(gross_revenue=unit_price * 10, journal=journal, owner_context=context)


def test_a_sale_from_its_order_pays_that_orders_paid_fees_per_unit(session_provider):
    ledger, context = _ledger(session_provider)
    broker, tax, net, mode, _notes = _fees(ledger, context, date="2026-12-04T00:00:00Z", unit_price=90.0)
    assert broker == pytest.approx(1_800.0 / 1000 * 10)
    assert tax == pytest.approx(GROSS * 0.03375)
    assert net == pytest.approx(GROSS - broker - tax)
    assert mode == "journal_amount"


def test_a_sale_matching_no_known_sell_order_pays_no_broker_fee(session_provider):
    ledger, context = _ledger(session_provider)
    broker, _tax, _net, mode, notes = _fees(ledger, context, date="2026-12-04T00:00:00Z", unit_price=80.0)
    assert broker == 0.0
    assert mode == "journal_amount"
    assert any("buy order" in note for note in notes)


def test_a_sale_before_the_order_records_start_keeps_the_estimated_broker_fee(session_provider):
    ledger, context = _ledger(session_provider)
    broker, _tax, _net, mode, notes = _fees(ledger, context, date="2026-11-20T00:00:00Z", unit_price=80.0)
    assert broker == pytest.approx(80.0 * 10 * context["broker_fee_fraction"])
    assert mode == "journal_plus_estimated_broker_fee"
    assert any("order records" in note for note in notes)
