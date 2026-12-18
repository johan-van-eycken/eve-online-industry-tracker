"""A character's sell orders are priced from the broker fees they already paid,
like the corp orders: its own brokers_fee journal entries linked to its own
order records. Fake data."""
from __future__ import annotations

from datetime import datetime
from types import SimpleNamespace

import pytest

from eve_online_industry_tracker.application.characters import realized_profit as rp
from eve_online_industry_tracker.application.characters import service as char_service
from eve_online_industry_tracker.infrastructure.models import (
    CharacterMarketOrdersModel,
    CharacterWalletJournalModel,
    MarketOrderIssueModel,
)

PILOT = 2112000001
PLACED, REPRICED = "2026-12-01T10:00:00Z", "2026-12-03T08:00:00Z"


def test_a_characters_own_fees_are_linked_to_its_own_orders(session_provider):
    session = session_provider.app_session()
    session.add(MarketOrderIssueModel(order_id=5, issued=PLACED, owner_kind="character", owner_id=PILOT, type_id=34,
                                      location_id=60003760, is_buy_order=False, price=100.0, volume_total=1000,
                                      volume_remain=1000, captured_at=datetime(2026, 12, 1)))
    session.add(CharacterMarketOrdersModel(character_id=PILOT, order_id=5, type_id=34, location_id=60003760,
                                           price=90.0, is_buy_order=False, volume_total=1000, volume_remain=800,
                                           issued=REPRICED))
    for journal_id, date, amount in ((1, PLACED, 1_500.0), (2, REPRICED, 300.0)):
        session.add(CharacterWalletJournalModel(character_id=PILOT, wallet_journal_id=journal_id, amount=-amount,
                                                balance=0.0, date=date, ref_type="brokers_fee",
                                                first_party_id=PILOT))
    # Another character's fee at the same second is not this order's.
    session.add(CharacterWalletJournalModel(character_id=999, wallet_journal_id=3, amount=-50.0, balance=0.0,
                                            date=PLACED, ref_type="brokers_fee", first_party_id=999))
    session.commit()

    fees = rp.order_broker_fees(session, owner_kind="character", owner_id=PILOT, admin_settings=None)

    assert fees == {5: pytest.approx(1_800.0)}


def test_the_character_market_orders_get_their_paid_fees(monkeypatch):
    seen: list[dict] = []
    monkeypatch.setattr(char_service, "enrich_market_order", lambda order, **k: seen.append(k) or dict(order))
    monkeypatch.setattr(char_service, "paid_order_broker_fees",
                        lambda state, *, owner_kind, owner_id: {(owner_kind, owner_id): 1.0})
    orders = [{"character_id": PILOT, "corporation_id": 98000001, "market_orders": [
        {"order_id": 5, "character_id": PILOT, "type_id": 34, "is_corporation": False},
        {"order_id": 6, "character_id": PILOT, "type_id": 35, "is_corporation": True}]}]
    state = SimpleNamespace(esi_service=None, char_manager=SimpleNamespace(get_market_orders=lambda refresh: orders),
                            admin_settings=None, db_app=None, db_sde=None, db_oauth=None)

    char_service.CharactersService(state=state).get_market_orders_enriched(include_orderbook_comparison=False)

    assert [k["paid_broker_fees"] for k in seen] == [{("character", PILOT): 1.0},
                                                     {("corporation", 98000001): 1.0}]
