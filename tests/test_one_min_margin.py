"""One minimum margin: daily_planner/planner_min_margin_pct drives Market Orders,
the fragile flag, the proven status and the Industry Builder filter default."""
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
import streamlit as st

from eve_online_industry_tracker.application.industry.service import IndustryService
from eve_online_industry_tracker.application.market_analysis import pricing_suggestion_service as ps
from eve_online_industry_tracker.application.market_analysis.pricing_suggestion_service import min_target_margin
from streamlit_ui.state import industry_builder_page as page


def _admin(**planner):
    return SimpleNamespace(get=lambda section, key: planner[key])


def test_market_orders_reads_the_planner_min_margin():
    assert min_target_margin(SimpleNamespace(admin_settings=_admin(planner_min_margin_pct=12.5))) == 0.125
    assert min_target_margin(SimpleNamespace()) == 0.10  # schema default, no settings store


def _enriched(margin, **planner):
    svc = object.__new__(IndustryService)
    svc._state = SimpleNamespace(admin_settings=_admin(**planner) if planner else None)
    row: dict[str, Any] = {"profit_margin_fraction": margin, "manufacturing_job": {}}
    return svc._enrich_product_rows_with_manufacturing_signals([row])[0]


def test_fragile_is_below_the_min_margin():
    assert _enriched(0.07)["fragile_margin"] is True
    assert _enriched(0.07, planner_min_margin_pct=5.0)["fragile_margin"] is False


def _track(session_provider, avg, **planner):
    from eve_online_industry_tracker.db_models import CorporationRealizedSalesLedgerModel
    from fakes import _CorpManager

    session = session_provider.app_session()
    session.add(CorporationRealizedSalesLedgerModel(
        corporation_id=1, transaction_id=1, type_id=7, date="2026-06-01", quantity=1, realized_margin_fraction=avg))
    session.commit()
    session.close()
    state = SimpleNamespace(corp_manager=_CorpManager([{"corporation_id": 1}]),
                            admin_settings=_admin(**planner) if planner else None)
    service = IndustryService(state=state, sessions=session_provider)
    return service.get_type_track_record(type_ids=[7], today_iso="2026-06-30")[7]


def test_proven_follows_the_min_margin(session_provider):
    assert _track(session_provider, 0.11)["status"] == "proven"


def test_proven_is_marginal_under_a_higher_min_margin(session_provider):
    assert _track(session_provider, 0.11, planner_min_margin_pct=12.0)["status"] == "marginal"


def test_the_advice_has_no_cost_times_1_05_floor():
    svc = ps.PricingSuggestionService.__new__(ps.PricingSuggestionService)
    out = svc._calculate_breakdown(
        my_sales={}, market_data={"has_data": False}, volume_data={"has_data": False}, hub_price=101.0,
        hub_buy_price=None, cost_basis=100.0, current_price=101.0, orderbook_levels=[], recent_trade_price=None)
    assert out["weighted_price"] == pytest.approx(101.0)


def test_the_builder_margin_filter_starts_at_the_planner_min_margin(monkeypatch):
    monkeypatch.setattr(st, "session_state", {})
    monkeypatch.setattr(page, "settings_values",
                        lambda category, keys: ({"planner_min_margin_pct": 12.5}, []))
    page.ensure_overview_refresh_state()
    assert st.session_state["industry_builder_min_margin_pct"] == 12.5
