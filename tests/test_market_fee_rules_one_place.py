"""The fee rules live in application.market_fees: the modification fee, and
the corp fallbacks come from the director's stored market fees (a constant
only without them). Fake data."""
from __future__ import annotations

import json

import pytest

from eve_online_industry_tracker.application import market_fees
from eve_online_industry_tracker.application.characters import realized_profit as rp
from eve_online_industry_tracker.infrastructure.models import (
    CharacterModel,
    CorporationWalletJournalModel,
    MarketOrderIssueModel,
)

CORP = 98000001
AT = "2026-12-01T10:00:00Z"


def _stored(accounting, broker_relations):
    return json.dumps({"jita_4_4": {"skills": {"accounting_level": accounting,
                                               "broker_relations_level": broker_relations},
                                    "standings": {"faction_standing": 0.0, "corp_standing": 0.0}}})


def _director_rates(accounting=4, broker_relations=4):
    tax, broker, _ = market_fees.fees_from_stored_market_fees(
        _stored(accounting, broker_relations), market_fees.MarketFeeSettings.from_admin(None))
    return tax, broker


def _add_director(session, *, director=True, market_fees_raw=None):
    session.add(CharacterModel(character_id=1, character_name="Director", corporation_id=CORP,
                               is_corp_director=director, market_fees=market_fees_raw or _stored(4, 4)))
    session.commit()


def test_the_modification_fee_is_the_broker_rate_less_the_abr_discount():
    assert market_fees.modification_fee_fraction(0.014775, 5) == pytest.approx(0.002955)
    assert market_fees.modification_fee_fraction(0.03, 0) == pytest.approx(0.015)
    assert market_fees.modification_fee_fraction(0.03, 9) == 0.0


def test_the_corp_fallback_rates_are_the_directors_stored_fees(session_provider):
    session = session_provider.app_session()
    _add_director(session)
    rates = rp._character_fee_rates(session, None)
    assert rp._director_fee_rates(session, CORP, rates) == pytest.approx(_director_rates())


def test_without_a_director_with_fees_the_constants_are_the_last_resort(session_provider):
    session = session_provider.app_session()
    _add_director(session, director=False)
    rates = rp._character_fee_rates(session, None)
    assert rp._director_fee_rates(session, CORP, rates) == (rp._DEFAULT_CORP_TAX_RATE, rp._DEFAULT_BROKER_RATE)


def test_the_observed_tax_rate_falls_back_to_the_given_rate():
    assert rp._observed_tax_rate([], [], default_rate=0.045) == pytest.approx(0.045)


def test_a_batch_fee_without_an_observed_rate_is_capped_at_the_directors_broker_rate(session_provider):
    session = session_provider.app_session()
    _add_director(session)
    for order_id, price in ((1, 1_000_000.0), (2, 3_000_000.0)):
        session.add(MarketOrderIssueModel(order_id=order_id, issued=AT, owner_kind="corporation", owner_id=CORP,
                                          type_id=34, location_id=60003760, is_buy_order=False, price=price,
                                          volume_total=10, volume_remain=10, captured_at=rp.datetime(2026, 12, 1)))
    # Paid by an unknown character, ten times the placement rate: only the cap is linked.
    session.add(CorporationWalletJournalModel(corporation_id=CORP, wallet_journal_id=9, amount=-4_000_000.0,
                                              balance=0.0, date=AT, ref_type="brokers_fee", first_party_id=777))
    session.commit()
    fees = rp.order_broker_fees(session, owner_kind="corporation", owner_id=CORP, admin_settings=None)
    broker = _director_rates()[1]
    assert fees[1] == pytest.approx(10_000_000.0 * broker * 1.05)
    assert fees[2] == pytest.approx(30_000_000.0 * broker * 1.05)
