"""Sub-builds and ahead sub-builds timed at the assigned pilot's skills and
implants, not the builder pilot's. Fake data."""
from __future__ import annotations

import copy
import math
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

import test_research_first as R
from eve_online_industry_tracker.application.daily_planner import character_assigner as ca
from eve_online_industry_tracker.application.daily_planner.chain_planner import ChainPlanner
from eve_online_industry_tracker.application.daily_planner.character_assigner import CharacterAssigner
from planner_skill_fakes import NO_SKILL_REQUIREMENTS
from pricing_fakes import flat_books
from test_blueprint_ledger import _bpo, _dec, _planner
from test_sub_build_wait_and_ahead import _Gate

NOW = datetime(2026, 11, 18, 13, 30).astimezone()
BASE = 3600.0                        # a run without skills and implants
AT_5_5 = (1 - 0.20) * (1 - 0.15)     # the builder pilot: Industry 5, Advanced Industry 5
AT_3_0 = 1 - 0.12                    # the assigned pilot: Industry 3


@pytest.fixture(autouse=True)
def _plan_at_13_30(monkeypatch):
    monkeypatch.setattr(ca, "_now", lambda: NOW)


def _slots():
    return {1: {"character_id": 1, "character_name": "Knight", "free_mfg": 1, "free_research": 0,
                "total_active_jobs": 0, "skills": {"Industry": 3}, "skills_by_id": {3380: 3}}}


def _ahead_sub(*, base=True, runs=20):
    row = {
        "blueprint_type_id": 888, "sub_seconds_per_run": BASE * AT_5_5, "market_buy_cost": 100.0,
        "sub_implant_time_multiplier_by_character_id": {"1": 1.0},
        "sub_job_batches": [{"runs": runs, "output": runs * 10, "quantity": runs * 10,
                             "materials": {34: 2 * runs}, "cost": 2.0 * runs, "fee": 1.0 * runs,
                             "after_job": None}],
    }
    if base:
        row["sub_base_seconds_per_run"] = BASE
    return SimpleNamespace(type_id=54321, type_name="Widget",
                           decision_reason="Sub-manufacture ahead: components for the next batch of Thing",
                           overview_row=row)


def _ahead(sub, wars=None):
    assigner = CharacterAssigner()
    assigner._deadlines = [10 * 3600.0]
    if wars is not None:
        assigner._war_hold = lambda type_id, parents, seconds: wars.append(seconds)
    return assigner._ahead_sub_build(sub, _slots(), [], _Gate(), None)


def test_an_ahead_build_fits_its_runs_to_the_assigned_pilot():
    assert math.floor(36000 / (BASE * AT_5_5)) == 14
    wars: list[float] = []
    (action,) = _ahead(_ahead_sub(), wars=wars)
    assert action.runs == 11                   # floor(36000 / 3168), not the builder's 14
    assert wars == [pytest.approx(11 * BASE * AT_3_0)]


def test_a_sub_manufacture_action_gets_the_pilot_completion_and_note():
    (action,) = _ahead(_ahead_sub())
    assert action.estimated_completion == NOW + timedelta(seconds=math.ceil(BASE * AT_3_0 * 11))
    assert "at Knight's skills" in action.notes


def test_a_component_without_a_base_keeps_the_builder_time():
    (action,) = _ahead(_ahead_sub(base=False))
    assert action.runs == 14
    assert "no base time published" in action.notes
    assert action.estimated_completion == NOW + timedelta(seconds=math.ceil(BASE * AT_5_5 * 14))


def test_the_component_row_publishes_its_base_time_and_implants_on_the_sub_row():
    component = {"type_id": 54321, "manufacturing_job": {
        "runs": 10, "time_seconds": 600, "job_segments": [{"runs": 10, "duration_seconds_base": 1000}],
        "manufacturing_implant_time_multiplier_by_character_id": {"1": 0.95}}}
    phase1 = {"overview_rows": [component]}
    assert ChainPlanner._component_base_seconds_per_run(54321, phase1) == 100
    assert ChainPlanner._component_implant_multipliers(54321, phase1) == {"1": 0.95}
    assert ChainPlanner._component_base_seconds_per_run(54321, {"overview_rows": []}) is None


def test_a_queued_sub_job_ends_after_its_earlier_job():
    """One component BPO, jobs of 40, 40 and 20 runs on one pilot: each
    queued job starts when the one before it ends."""
    bp = copy.deepcopy(R.BLUEPRINT_DATA)
    bp[888]["max_production_limit"] = 40
    component = {"type_id": 54321, "manufacturing_job": {
        "runs": 10, "time_seconds": 600, "job_segments": [{"runs": 10, "duration_seconds_base": 1000}]}}
    plan = _planner().plan_chain([_dec(R._row(**R.BPO_ROW), 12345, "Thing", 1.0, 1)], {
        "bpo_assets_by_type_id": {999: [_bpo(1, 999)], 888: [_bpo(2, 888)]},
        "blueprint_data": bp, "material_books": flat_books(R.MARKET), "market_depth_cache": R.MARKET,
        "variant_rows_by_type_id": {}, "overview_rows": [component],
    })
    pilot = {"character_id": 1, "character_name": "Pilot", "skills": {"skills": [
        {"skill_id": 3387, "skill_name": "Mass Production", "trained_skill_level": 1},
    ]}}
    actions = CharacterAssigner().assign(plan, [], R._Chars(pilot), R._Admin(), blueprint_data=NO_SKILL_REQUIREMENTS)
    subs = [a for a in actions if a.action_type == "sub_manufacture"]
    assert [a.runs for a in subs] == [40, 40, 20]
    assert [a.estimated_completion for a in subs] == [
        NOW + timedelta(seconds=4000), NOW + timedelta(seconds=8000), NOW + timedelta(seconds=10000)]
    assert "at Pilot's skills; implants unknown, none applied" in subs[0].notes
