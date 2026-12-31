"""Top-level manufacture actions timed at the assigned pilot's skills and
implants, not the builder pilot's. Fake data."""
from __future__ import annotations

import math
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

from eve_online_industry_tracker.application.daily_planner import character_assigner
from eve_online_industry_tracker.application.daily_planner.character_assigner import CharacterAssigner
from eve_online_industry_tracker.application.daily_planner.models import ChainPlan, ItemDecision
from eve_online_industry_tracker.application.daily_planner.wallet_budget import WalletBudget
from fakes import _Chars
from planner_skill_fakes import NO_SKILL_REQUIREMENTS
from pricing_fakes import flat_books

MAT = 34
M = 1_000_000
HOUR = 3600
NOW = datetime(2026, 11, 18, 13, 30).astimezone()
LAST_CHECK = 69.5 * HOUR  # the third 11:00 check from 13:30
BASE = 3600               # a run's time without skills and implants
AT_5_5 = (1 - 0.20) * (1 - 0.15)  # Industry 5, Advanced Industry 5: 0.68
AT_3_0 = 1 - 0.12                                         # Industry 3: 0.88


class _AdminStub:
    def get(self, section, key, default=None):
        return {"planner_max_job_days": 3, "planner_daily_check_hour": 11}.get(key, default)


def _char(industry, advanced_industry, *, char_id=1, name="Earl X1"):
    skills = [
        {"skill_id": 3380, "skill_name": "Industry", "trained_skill_level": industry},
        {"skill_id": 3388, "skill_name": "Advanced Industry", "trained_skill_level": advanced_industry},
    ]
    return {"character_id": char_id, "character_name": name, "skills": {"skills": skills, "total_sp": 0}}


def _decision(*, builder_multiplier, runs=10, base=True, implants=None, base_per_run=BASE):
    """A batch of `runs` on one owned BPO, its producer time at the builder
    pilot's skills (`builder_multiplier`), 1M ISK a run."""
    segment = {"runs": runs, "source": "owned_blueprint_original", "item_id": 1,
               "blueprint_material_efficiency": 10, "blueprint_time_efficiency": 20}
    if base:
        segment["duration_seconds_base"] = base_per_run * runs
    job = {
        "runs": runs, "time_seconds": BASE * builder_multiplier * runs,
        "material_cost": 1.0 * M * runs, "total_cost": 1.0 * M * runs, "manufacturing_job_cost": 0.0,
        "materials": {str(MAT): {"type_id": MAT, "quantity": runs}},
        "job_segments": [segment],
    }
    if implants is not None:
        job["manufacturing_implant_time_multiplier_by_character_id"] = implants
    return ItemDecision(
        type_id=100, type_name="Product 100", decision="build", decision_reason="margin 20.0%",
        adjusted_score=1.0, absolute_profit_per_batch=5 * M, isk_per_hour=1.0, margin_pct=20.0,
        days_of_supply_current=1.0, effective_velocity=1.0, meta_group_id=1, pipeline_stage="manufacturing",
        capital_return_per_day=0.1, market_cap_runs=runs, market_room_runs=1000,
        overview_row={"type_id": 100, "quantity": runs * 100, "blueprint_type_id": 101, "manufacturing_job": job},
    )


def _job(decision, char, budget=None):
    plan = ChainPlan(decisions=[decision], sub_request_parent_type_ids=frozenset())
    actions = CharacterAssigner().assign(
        plan, [], _Chars([char]), _AdminStub(), flat_books({MAT: {"vwap_5d": 1.0 * M}}),
        blueprint_data=NO_SKILL_REQUIREMENTS, budget=budget,
    )
    return [a for a in actions if a.action_type == "manufacture"][0]


@pytest.fixture(autouse=True)
def _plan_at_13_30(monkeypatch):
    monkeypatch.setattr(character_assigner, "_now", lambda: NOW)


def test_a_slower_pilot_gets_the_runs_it_finishes_before_the_check():
    type_runs = math.floor(LAST_CHECK / (BASE * AT_5_5))
    pilot_runs = math.floor(LAST_CHECK / (BASE * AT_3_0))
    assert (type_runs, pilot_runs) == (102, 78)
    budget = WalletBudget(balance=1000 * M, reserve_pct=0)
    job = _job(_decision(builder_multiplier=AT_5_5, implants={"1": 1.0}), _char(3, 0), budget=budget)
    assert job.runs == 78
    assert "sized to 78 runs" in job.notes
    assert "at Earl X1's skills" in job.notes
    assert budget.spent == pytest.approx(78 * M)


def test_a_faster_pilot_keeps_the_type_day_runs():
    job = _job(_decision(builder_multiplier=AT_3_0, implants={"1": 1.0}), _char(5, 5))
    assert job.runs == 78


def test_no_run_fits_keeps_the_type_runs_and_says_so():
    # One run takes the pilot 88h, past the last check (69.5h).
    job = _job(_decision(builder_multiplier=AT_5_5, implants={"1": 1.0}, base_per_run=100 * HOUR), _char(3, 0))
    assert job.runs == 102
    assert "ends after the daily check at Earl X1's skills" in job.notes


def test_without_a_base_the_builder_time_is_used_and_said():
    job = _job(_decision(builder_multiplier=AT_5_5, base=False), _char(3, 0))
    assert job.runs == 102
    assert "no base time published" in job.notes
    assert job.estimated_completion == NOW + timedelta(seconds=math.ceil(BASE * AT_5_5 * 102))


def test_unknown_implants_apply_none():
    job = _job(_decision(builder_multiplier=AT_5_5), _char(3, 0))
    assert job.estimated_completion == NOW + timedelta(seconds=math.ceil(BASE * AT_3_0 * job.runs))
    assert "implants unknown, none applied" in job.notes
    faster = _job(_decision(builder_multiplier=AT_5_5, implants={"1": 0.9}), _char(3, 0))
    assert faster.estimated_completion == NOW + timedelta(seconds=math.ceil(BASE * AT_3_0 * 0.9 * faster.runs))
    assert "implants unknown" not in faster.notes


def test_the_manufacture_action_gets_its_completion():
    job = _job(_decision(builder_multiplier=AT_5_5, implants={"1": 1.0}), _char(3, 0))
    assert job.estimated_completion == NOW + timedelta(seconds=math.ceil(BASE * AT_3_0 * 78))
    assert "duration 2d 20h 38m" in job.notes


def test_a_parallel_job_is_sized_and_timed_at_its_own_pilot():
    from test_daily_planner_parallel_jobs import _Blueprints
    blueprints = _Blueprints({"item_id": 2, "owner_character_id": None, "kind": "bpo"})
    plan = ChainPlan(decisions=[_decision(builder_multiplier=AT_5_5, implants={"1": 1.0, "2": 1.0})],
                     claim_parallel_blueprint=blueprints, sub_request_parent_type_ids=frozenset())
    actions = CharacterAssigner().assign(
        plan, [], _Chars([_char(5, 5, char_id=1, name="Duke X1"), _char(3, 0, char_id=2, name="Earl X1")]),
        _AdminStub(), flat_books({MAT: {"vwap_5d": 1.0 * M}}), blueprint_data=NO_SKILL_REQUIREMENTS,
    )
    jobs = {a.character_name: a for a in actions if a.action_type == "manufacture"}
    assert set(jobs) == {"Duke X1", "Earl X1"}
    assert jobs["Duke X1"].runs == 102
    assert jobs["Earl X1"].runs == 78
    for name, multiplier in (("Duke X1", AT_5_5), ("Earl X1", AT_3_0)):
        job = jobs[name]
        assert job.estimated_completion == NOW + timedelta(seconds=math.ceil(BASE * multiplier * job.runs))
        assert f"at {name}'s skills" in job.notes


# --- final review fixes ---------------------------------------------------------

def test_no_run_fits_does_not_also_say_it_ends_before_a_check():
    job = _job(_decision(builder_multiplier=AT_5_5, implants={"1": 1.0}, base_per_run=100 * HOUR), _char(3, 0))
    assert "ends before a daily check" not in job.notes


def test_the_war_gate_holds_a_job_that_ends_after_the_cutoff_at_its_pilots_time():
    from eve_online_industry_tracker.application.daily_planner.war_cutoff import WarGate
    # 10 runs: 6.8h at the builder's skills, 8.8h at Industry 3; the cutoff is 8h away.
    decision = _decision(builder_multiplier=AT_5_5, implants={"1": 1.0})
    decision.overview_row["manufacturing_job"]["industry_profile"] = {"location_id": 7}
    decision.overview_row["manufacturing_job"]["job_segments"][0]["source"] = "owned_blueprint_copy"
    gate = WarGate({7: {"label": "Home", "live_at": NOW, "cutoff": NOW + timedelta(hours=8)}},
                   [decision.overview_row], NOW)
    plan = ChainPlan(decisions=[decision], sub_request_parent_type_ids=frozenset())
    actions = CharacterAssigner().assign(
        plan, [], _Chars([_char(3, 0)]), _AdminStub(), flat_books({MAT: {"vwap_5d": 1.0 * M}}),
        blueprint_data=NO_SKILL_REQUIREMENTS, war_gate=gate,
    )
    assert [a for a in actions if a.action_type == "manufacture"] == []
    assert "war: Home" in gate.held[100]


def test_a_job_without_any_known_time_gets_no_completion():
    decision = _decision(builder_multiplier=AT_5_5, base=False)
    decision.overview_row["manufacturing_job"]["job_segments"][0]["source"] = "owned_blueprint_copy"
    del decision.overview_row["manufacturing_job"]["time_seconds"]
    job = _job(decision, _char(3, 0))
    assert job.estimated_completion is None
    assert "duration unknown" in job.notes


def test_a_parent_waiting_for_its_sub_build_completes_after_the_next_check():
    sub = SimpleNamespace(is_sub_component=True, type_id=54321, overview_row={"requested_by_type_ids": [100]})
    parent = SimpleNamespace(action_type="manufacture", type_id=100, notes="Build",
                             estimated_completion=NOW + timedelta(hours=2))
    built = SimpleNamespace(action_type="sub_manufacture", type_id=54321, type_name="Widget",
                            character_name="Knight", for_next_batch=False)
    character_assigner._note_waiting_parents([sub], [parent, built], first_check_seconds=21.5 * HOUR)
    assert parent.estimated_completion == NOW + timedelta(hours=23.5)
