"""The advised price of an existing sell order leaves out the broker fees that
order already paid (sunk: shown per unit of volume_total, not counted) and
counts only the future fees: the modification fee for a new price; without
linked fees the broker rate as before. Fake data."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from eve_online_industry_tracker.application.characters.realized_profit import _link_order_broker_fees
from eve_online_industry_tracker.application.market_analysis import market_order_enrichment as moe
from eve_online_industry_tracker.application.market_analysis import pricing_suggestion_service as ps
from eve_online_industry_tracker.infrastructure.models import CharacterModel

from tests.test_realized_profit_order_broker_fees import _real_case

SALES_TAX, BROKER, COST = 0.0225, 0.014775, 3_000_000.0
RELIST = BROKER * 0.2   # Advanced Broker Relations 5
PAID, VOLUME_TOTAL = 34_299_484.0, 200


def _service(*, levels, abr_level=5):
    svc = ps.PricingSuggestionService.__new__(ps.PricingSuggestionService)
    none = {"has_data": False}
    svc._sales_history = SimpleNamespace(suggest_sell_price=lambda **k: none)
    svc._market_history = SimpleNamespace(get_price_stats=lambda **k: none, get_volume_stats=lambda **k: none,
                                          get_recent_trade_price=lambda **k: None)
    stubs = dict(
        _get_cost_basis=lambda **k: (COST, "manufactured", "ledger_fifo", None),
        _get_orderbook_levels=lambda **k: levels, _get_hub_price=lambda **k: levels[0][0] if levels else None,
        _get_buy_levels=lambda **k: [], _get_hub_buy_price=lambda **k: None,
        _get_fees=lambda **k: (SALES_TAX, BROKER, None), _get_min_target_margin=lambda: 0.0,
        _get_fill_rate_velocity=lambda **k: None, _planner_setting=lambda key: 30, _vwap_days=lambda: 5,
        _advanced_broker_relations_level=lambda **k: abr_level,
    )
    for name, value in stubs.items():
        setattr(svc, name, value)
    return svc


def _suggest(svc, current_price, **kwargs):
    return svc.suggest_price(character_id=1, type_id=28646, current_price=current_price, quantity=120, **kwargs)


def test_the_linked_fees_per_order_are_the_realised_profit_ones():
    _sells, fees, orders = _real_case()
    _orders, order_fee, consumed = _link_order_broker_fees(fees, orders)
    assert order_fee[1] == pytest.approx(PAID)
    assert consumed == {10, 11, 12, 13}


def test_break_even_leaves_out_the_sunk_paid_fees_and_uses_the_modification_fee():
    result = _suggest(_service(levels=[[3_500_000.0, 10]]), 3_807_000.0,
                      paid_broker_fee=PAID, volume_total=VOLUME_TOTAL)
    paid_per_unit = 171_497.42
    assert result["broker_fee_basis"] == "paid_order_fees"
    assert result["paid_broker_fee_per_unit"] == pytest.approx(paid_per_unit)
    assert result["relist_broker_fee_fraction"] == pytest.approx(0.002955)
    assert result["break_even_price"] == pytest.approx(COST / (1 - SALES_TAX - RELIST))


def test_a_new_price_adds_the_modification_fee_the_current_price_does_not():
    result = _suggest(_service(levels=[[3_500_000.0, 10]]), 3_807_000.0,
                      paid_broker_fee=PAID, volume_total=VOLUME_TOTAL)
    advised, current = result["advised_price"], 3_807_000.0
    assert advised != current
    assert result["net_margin_pct_advised"] == pytest.approx(
        (advised * (1 - SALES_TAX - RELIST) - COST) / (advised * (1 - SALES_TAX - RELIST)) * 100)
    assert result["net_margin_pct_current"] == pytest.approx(
        (current * (1 - SALES_TAX) - COST) / (current * (1 - SALES_TAX)) * 100)


def test_an_advised_price_equal_to_the_current_price_adds_no_modification_fee():
    svc = _service(levels=[[3_900_000.0, 10]])
    svc._calculate_breakdown = lambda **k: {"weighted_price": 3_807_000.0}
    svc._find_gap_position = lambda **k: None
    result = _suggest(svc, 3_807_000.0, paid_broker_fee=PAID, volume_total=VOLUME_TOTAL)
    assert result["advised_price"] == 3_807_000.0
    assert result["net_margin_pct_advised"] == result["net_margin_pct_current"]


def test_without_linked_fees_the_numbers_are_the_broker_rate_ones():
    before = _suggest(_service(levels=[[3_500_000.0, 10]]), 3_807_000.0)
    unlinked = _suggest(_service(levels=[[3_500_000.0, 10]]), 3_807_000.0, paid_broker_fee=None, volume_total=200)
    assert before["broker_fee_basis"] == unlinked["broker_fee_basis"] == "rate"
    assert before["paid_broker_fee_per_unit"] is None
    assert before["break_even_price"] == pytest.approx(COST / (1 - SALES_TAX - BROKER))
    advised = before["advised_price"]
    assert before["net_margin_pct_advised"] == pytest.approx(
        (advised * (1 - SALES_TAX - BROKER) - COST) / (advised * (1 - SALES_TAX - BROKER)) * 100)
    assert before == unlinked


def test_the_abr_level_is_read_from_the_stored_skills_by_name(session_provider):
    session = session_provider.app_session()
    session.add(CharacterModel(character_id=1, character_name="Pilot", skills=json.dumps(
        {"skills": [{"skill_id": 3446, "skill_name": "Advanced Broker Relations", "trained_skill_level": 4}]})))
    session.add(CharacterModel(character_id=2, character_name="New", skills=None))
    session.commit()
    svc = ps.PricingSuggestionService(state=SimpleNamespace(), sessions=session_provider)
    assert svc._advanced_broker_relations_level(character_id=1) == 4
    assert svc._advanced_broker_relations_level(character_id=2) == 0


def test_the_enrichment_passes_the_orders_paid_fees_and_volume_total():
    seen = {}
    moe.enrich_market_order(
        {"order_id": 7, "type_id": 34, "is_buy_order": False, "price": 9.0, "issued": "2026-10-18T12:00:00Z",
         "duration": 2, "volume_remain": 3, "volume_total": 5},
        now=datetime(2026, 10, 19, tzinfo=timezone.utc),
        buy_order_book={}, sell_order_book={}, compare_with_books=False, history_unavailable={},
        pricing_svc=SimpleNamespace(suggest_price=lambda **k: seen.update(k) or {"advised_price": 8.0}),
        pricing_character_id=1, corporation_id=2, owner="Corp", station="Jita", region_name=None,
        is_corporation=True, price_label="x", pricing_failure_label="x", paid_broker_fees={7: 1234.0})
    assert seen["paid_broker_fee"] == 1234.0 and seen["volume_total"] == 5


def test_keeping_the_order_listed_and_selling_now_share_the_cost_without_the_sunk_fees():
    svc = _service(levels=[[3_900_000.0, 10]])
    svc._get_buy_levels = lambda **k: [[3_500_000.0, 200]]
    svc._calculate_breakdown = lambda **k: {"weighted_price": 3_807_000.0}
    svc._find_gap_position = lambda **k: None
    result = _suggest(svc, 3_807_000.0, paid_broker_fee=PAID, volume_total=VOLUME_TOTAL)
    assert result["instant_sell_profit"] == pytest.approx(120 * (3_500_000.0 * (1 - SALES_TAX) - COST))
    assert result["net_margin_pct_current"] == pytest.approx(
        (3_807_000.0 * (1 - SALES_TAX) - COST) / (3_807_000.0 * (1 - SALES_TAX)) * 100)
