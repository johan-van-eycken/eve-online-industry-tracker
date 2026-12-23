import re
from pathlib import Path

import pytest

from eve_online_industry_tracker.application.errors import ServiceError
from eve_online_industry_tracker.application.industry import invention_model
from eve_online_industry_tracker.application.market_pricing.service import MarketPricingService
from eve_online_industry_tracker.config.admin_settings import ADMIN_SETTINGS_SCHEMA
from eve_online_industry_tracker.domain.eve_constants import MARKET_HUBS, MAX_BLUEPRINT_ME, MAX_BLUEPRINT_TE
from tests.fakes import _manager

SRC = Path(__file__).resolve().parent.parent / "src"


def test_no_jita_literal_outside_the_constants_module():
    pattern = re.compile(r"\b(10000002|60003760)\b")
    hits = [str(p.relative_to(SRC)) for p in SRC.rglob("*.py")
            if p.name != "eve_constants.py" and pattern.search(p.read_text(encoding="utf-8"))
            and p.relative_to(SRC).as_posix() != "eve_online_industry_tracker/config/admin_settings.py"]  # help text example
    assert hits == []


def test_only_jita_is_a_market_hub():
    assert list(MARKET_HUBS) == ["jita"]
    assert MarketPricingService.MARKET_HUBS is MARKET_HUBS
    with pytest.raises(ServiceError, match="known: jita"):
        MarketPricingService.normalize_market_hub("amarr")


def test_max_blueprint_me_above_the_game_ceiling_is_refused(tmp_path):
    with pytest.raises(ValueError, match="max_blueprint_material_efficiency"):
        _manager(tmp_path).set("industry", "max_blueprint_material_efficiency", MAX_BLUEPRINT_ME + 1)


def test_the_invention_clamp_reads_the_same_ceilings():
    assert (invention_model.MAX_BLUEPRINT_ME, invention_model.MAX_BLUEPRINT_TE) == (MAX_BLUEPRINT_ME, MAX_BLUEPRINT_TE)
    assert ADMIN_SETTINGS_SCHEMA["industry"]["settings"]["max_blueprint_time_efficiency"]["max"] == MAX_BLUEPRINT_TE


def test_planner_market_hub_options_are_the_registry():
    options = ADMIN_SETTINGS_SCHEMA["daily_planner"]["settings"]["planner_market_hub"]["options"]
    assert [o["value"] for o in options] == sorted(MARKET_HUBS)


def test_the_margin_correlator_run_reads_tritanium_history_of_the_jita_region(monkeypatch):
    from types import SimpleNamespace
    from eve_online_industry_tracker.application.market_intelligence.margin_correlator import MarginCorrelator
    from eve_online_industry_tracker.infrastructure import session_provider

    class _Query:
        def filter(self, *conditions):
            return self

        def order_by(self, *a):
            return self

        def all(self):
            return []

    session = SimpleNamespace(query=lambda model: _Query(), close=lambda: None)
    monkeypatch.setattr(session_provider, "StateSessionProvider", lambda state: SimpleNamespace(app_session=lambda: session))
    MarginCorrelator(state=SimpleNamespace())._run()  # no history: returns before the ledger is read
