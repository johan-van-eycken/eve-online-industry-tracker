"""The daily planner holds back builds that would outlive a war-exposed highsec structure."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from test_daily_planner_assignment import _Chars, _decision

from eve_online_industry_tracker.application.daily_planner.war_cutoff import war_exposure
from streamlit_ui.state.war_banner import plan_war_banners

NOW = datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc)
RAITARU, NPC_STATION, LOWSEC = 1_035_000_000_001, 60_003_760, 1_035_000_000_002


def _corp(state="shield_vulnerable", security=0.9, reason=None):
    return {
        "corporation_id": 98000001, "corporation_name": "Our Corp", "alliance_id": None,
        "war_status_unknown_reason": reason,
        "wars": [] if reason else [{
            "war_id": 7, "aggressor_corporation_id": 98666, "aggressor_alliance_id": None,
            "aggressor_name": "Gankers", "defender_corporation_id": 98000001, "defender_alliance_id": None,
            "defender_name": "Our Corp", "declared": "2026-12-20T20:00:00Z",
            "started": "2026-12-22T04:00:00Z",  # pending, live in 16h
            "finished": None, "allies_json": [],
        }],
        "structures": [
            {"structure_id": RAITARU, "structure_name": "Home Raitaru", "system_security": security, "state": state},
            {"structure_id": LOWSEC, "structure_name": "Low Raitaru", "system_security": 0.3, "state": "shield_vulnerable"},
        ],
    }


def _row(type_id, location_id, hours):
    return {"type_id": type_id, "manufacturing_job": {
        "runs": 1, "elapsed_time_seconds": hours * 3600,
        "industry_profile": {"facility_id": location_id, "location_id": location_id}}}


def _gate(corp, *decisions, grace=24.0):
    from eve_online_industry_tracker.application.daily_planner.service import DailyPlannerService

    svc = DailyPlannerService(
        industry_service=SimpleNamespace(), corporations_service=SimpleNamespace(list_corporations=lambda: [corp]),
        characters_service=_Chars([]), sales_history_service=SimpleNamespace(),
        market_pricing_service=SimpleNamespace(), repo=SimpleNamespace(),
        admin_settings=SimpleNamespace(get=lambda section, key: grace),
        session_provider=SimpleNamespace(app_session=lambda: None, sde_session=lambda: None),
    )
    phase1: dict = {}
    svc._phase_4_war_gate(list(decisions), phase1, now=NOW)
    return phase1["war_summary"]


def _build(type_id, location_id, hours):
    return _decision(type_id=type_id, decision_reason="Build", overview_row=_row(type_id, location_id, hours))


def test_a_job_ending_after_the_war_cutoff_is_held_back_with_the_war_reason():
    long_job = _build(1, RAITARU, 30)  # live in 16h + 24h grace: the cutoff is 40h away
    too_long = _build(2, RAITARU, 41)
    summary = _gate(_corp(), long_job, too_long)
    assert long_job.decision == "build"
    assert (too_long.decision, too_long.pipeline_stage) == ("skip", "blocked")
    assert too_long.decision_reason == (
        "Build; not built: war: Home Raitaru exposed from 22-12-2026 04:00 UTC; job would end 23-12-2026 05:00 UTC")
    assert summary["war"] == {
        "corporation": "Our Corp", "opponent": "Gankers", "live_at": "2026-12-22T04:00:00+00:00",
        "cutoff": "2026-12-23T04:00:00+00:00", "exposed_structures": ["Home Raitaru"], "held_back": 1,
    }


def test_a_job_ending_before_the_cutoff_is_planned():
    ten_hours = _build(1, RAITARU, 10)
    _gate(_corp(), ten_hours, grace=0.0)  # ends 22:00, before the war goes live at 04:00
    assert ten_hours.decision == "build"
    thirty = _build(2, RAITARU, 30)
    _gate(_corp(), thirty, grace=0.0)
    assert thirty.decision == "skip"


def test_a_reinforced_structure_gets_no_new_jobs():
    short = _build(1, RAITARU, 1)
    summary = _gate(_corp(state="armor_reinforce"), short)
    assert short.decision == "skip"
    assert "war: Home Raitaru (armor_reinforce) exposed from 22-12-2026 04:00 UTC; job would end" in short.decision_reason
    assert summary["war"]["held_back"] == 1


def test_a_lowsec_or_npc_station_job_is_untouched():
    npc, low = _build(1, NPC_STATION, 100), _build(2, LOWSEC, 100)
    summary = _gate(_corp(), npc, low)
    assert (npc.decision, low.decision) == ("build", "build")
    assert summary["war"]["held_back"] == 0


def test_unknown_war_status_plans_as_before_with_a_warning():
    job = _build(1, RAITARU, 100)
    summary = _gate(_corp(reason="missing scope esi-characters.read_notifications.v1"), job)
    assert job.decision == "build" and job.decision_reason == "Build"
    assert summary == {"war_status_unknown": "war status unknown: missing scope esi-characters.read_notifications.v1"}


def test_unknown_security_counts_as_highsec():
    job = _build(1, RAITARU, 100)
    _gate(_corp(security=None), job)
    assert job.decision == "skip"


def test_war_exposure_without_corporations_is_empty():
    assert war_exposure([], grace_hours=24.0, now=NOW) == ({}, {})


def test_the_planner_page_shows_the_plans_war_and_unknown_status():
    summary = {"war": {"corporation": "Our Corp", "opponent": "Gankers", "live_at": "2026-12-22T04:00:00+00:00",
                       "cutoff": "2026-12-23T04:00:00+00:00", "exposed_structures": ["Home Raitaru"], "held_back": 2},
               "war_status_unknown": "war status unknown: x"}
    banners = plan_war_banners(summary, NOW)
    assert [level for level, _ in banners] == ["error", "warning"]
    assert "Gankers" in banners[0][1] and "2 job(s) held back" in banners[0][1] and "Home Raitaru" in banners[0][1]
    assert banners[1][1] == "war status unknown: x"
    assert plan_war_banners({}, NOW) == []
    assert plan_war_banners({}, NOW - timedelta(days=1)) == []
