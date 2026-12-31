"""The daily planner holds back builds that would outlive a war-exposed highsec structure."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from test_daily_planner_assignment import _Chars, _decision

from eve_online_industry_tracker.config.admin_settings import schema_default
from eve_online_industry_tracker.application.daily_planner.war_cutoff import WarGate, sub_waits, war_exposure
from streamlit_ui.state.war_banner import plan_war_banners

NOW = datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc)
RAITARU, NPC_STATION, LOWSEC = 1_035_000_000_001, 60_003_760, 1_035_000_000_002


def _corp(state="shield_vulnerable", security=0.9, reason=None):
    return {
        "corporation_id": 98000001, "corporation_name": "Our Corp", "alliance_id": None,
        "war_status_unknown_reason": reason, "wars_refreshed_at": "2026-12-21T11:00:00+00:00",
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


def _service(corp, grace=24.0):
    from eve_online_industry_tracker.application.daily_planner.service import DailyPlannerService

    svc = DailyPlannerService(
        industry_service=SimpleNamespace(), corporations_service=SimpleNamespace(list_corporations=lambda: [corp]),
        characters_service=_Chars([]), sales_history_service=SimpleNamespace(),
        market_pricing_service=SimpleNamespace(), repo=SimpleNamespace(),
        admin_settings=SimpleNamespace(get=lambda section, key: grace if key == "planner_war_grace_hours"
                                    else schema_default(section, key)),
        session_provider=SimpleNamespace(app_session=lambda: None, sde_session=lambda: None),
    )
    return svc


def _gate(corp, *decisions, grace=24.0, phase1=None):
    phase1 = {} if phase1 is None else phase1
    _service(corp, grace)._phase_4_war_gate(list(decisions), phase1, now=NOW)
    summary = phase1["war_summary"]
    if "war" in summary:
        summary["war"]["held_back"] = len(phase1["war_gate"].held)  # as phase 9 does
    return summary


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
    assert summary["war"]["exposed_structures"] == ["Home Raitaru (armor_reinforce)"]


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
    assert "Gankers" in banners[0][1] and "2 product(s) held back" in banners[0][1] and "Home Raitaru" in banners[0][1]
    assert banners[1][1] == "war status unknown: x"
    assert plan_war_banners({}, NOW) == []
    assert plan_war_banners({}, NOW - timedelta(days=1)) == []


# ── fix round 1: the assigner's own jobs, and the wait for today's sub-builds ─────────────

def test_a_corp_at_war_without_readable_structures_still_gets_the_war_summary():
    corp = {**_corp(), "structures": []}
    summary = _gate(corp)
    assert summary["war"]["exposed_structures"] == [] and summary["war"]["opponent"] == "Gankers"


def test_a_lightweight_corp_adds_no_unknown_warning():
    lightweight = {"corporation_id": 1, "wars": [], "structures": [], "war_status_unknown_reason": "not a director"}
    assert war_exposure([lightweight], grace_hours=24.0, now=NOW) == ({}, {})


def test_a_parent_waiting_for_its_sub_builds_is_held_back_by_their_time():
    """Parent 30h + 12h of components today vs a 40h cutoff: it really ends after 42h."""
    parent = _build(1, RAITARU, 30)
    phase1 = {"overview_rows": [{"type_id": 54321, "manufacturing_job": {"runs": 12, "elapsed_time_seconds": 12 * 3600}}]}
    svc = _service(_corp())
    svc._phase_4_war_gate([parent], phase1, now=NOW)
    assert parent.decision == "build"  # alone it ends 40h from now: at the cutoff
    sub = SimpleNamespace(is_sub_component=True, decision="build", type_id=54321, overview_row={
        "requested_by_type_ids": [1], "sub_job_batches": [{"runs": 12, "after_job": None}]})
    svc._war_sub_waits(SimpleNamespace(decisions=[parent, sub]), phase1)
    gate = phase1["war_gate"]
    assert gate.waits[1] >= 12 * 3600
    assert gate.manufacture(1, parent.overview_row).startswith("war: Home Raitaru exposed from ")


def test_sub_waits_follow_the_longest_job_chain():
    sub = SimpleNamespace(is_sub_component=True, decision="build", type_id=7, overview_row={
        "requested_by_type_ids": [1, 2],
        "sub_job_batches": [{"runs": 2, "after_job": None}, {"runs": 5, "after_job": None}, {"runs": 4, "after_job": 1}]})
    assert sub_waits([sub], lambda t: 100.0) == {1: 600.0, 2: 600.0}
    assert sub_waits([sub], lambda t: None) == {1: None, 2: None}


class _HoldAll:
    """A war gate that holds back every job but the top-level manufacture."""
    exposed = {1: {}}

    def __init__(self):
        self.calls = []

    def manufacture(self, type_id, row, seconds=None):
        return None

    def hold(self, type_id, type_ids, seconds):
        self.calls.append((type_id, list(type_ids), seconds))
        return "war: X exposed from then; job would end later"


def test_the_assigner_holds_a_manufacture_the_gate_holds():
    from test_daily_planner_skill_check import ALGID, ALGID_BP, EWR, _pilot, _row as _bp_row, _skill

    class _HoldMfg(_HoldAll):
        def manufacture(self, type_id, row):
            return "war: X exposed from then; job would end later"

    decision = _decision(type_id=ALGID, decision_reason="Build", overview_row=_bp_row(ALGID, ALGID_BP))
    from eve_online_industry_tracker.application.daily_planner.character_assigner import CharacterAssigner
    from eve_online_industry_tracker.application.daily_planner.models import ChainPlan
    from test_daily_planner_assignment import _AdminStub
    from test_daily_planner_skill_check import BLUEPRINTS
    actions = CharacterAssigner().assign(ChainPlan(decisions=[decision]), [], _Chars([_pilot(3, "Skilled", _skill("Energy Weapon Rigging", 4, EWR))]), _AdminStub(),
                                         blueprint_data=BLUEPRINTS, war_gate=_HoldMfg())
    assert [a for a in actions if a.action_type == "manufacture"] == []
    assert "no manufacture today: war: X exposed from then" in decision.decision_reason


def test_an_ahead_sub_build_in_an_exposed_structure_is_held_back():
    from test_sub_build_wait_and_ahead import _Gate, _ahead_sub, _assigner

    def slots():
        return {1: {"character_id": 1, "character_name": "Knight", "free_mfg": 1, "free_research": 0,
                    "total_active_jobs": 0}}
    exposed = {RAITARU: {"label": "Home Raitaru", "live_at": NOW, "cutoff": NOW + timedelta(hours=3)}}
    parent_row = _row(12345, RAITARU, 1)

    def run(cutoff_hours):
        exposed[RAITARU]["cutoff"] = NOW + timedelta(hours=cutoff_hours)
        sub = _ahead_sub()
        sub.overview_row["requested_by_type_ids"] = [12345]
        assigner = _assigner(4 * 3600 + 5)  # cut to 4 runs of 1h
        assigner._war_gate = WarGate(exposed, [parent_row], NOW)
        charged = []
        budget = SimpleNamespace(charge=lambda amount: charged.append(amount) or True)
        return assigner._ahead_sub_build(sub, slots(), [], _Gate(), budget), charged, assigner._war_gate

    actions, charged, gate = run(3)
    assert actions == [] and charged == []
    assert gate.held[54321].startswith("war: Home Raitaru exposed from ")
    actions, _charged, _gate = run(5)
    assert [a.runs for a in actions] == [4]


def test_an_idle_copy_in_an_exposed_structure_is_held_back():
    import test_idle_science as I

    bpos = {998: [I.L._bpo(77 + i, 998) for i in range(3)]}
    bpcs = {998: [I.L._bpc(701, 998, 10)]}
    plan = I.L._planner().plan_chain([I._built_t1()], {
        "bpo_assets_by_type_id": bpos, "bpc_assets_by_type_id": bpcs, "blueprint_data": I.L.BP_B,
        "material_books": I.flat_books(I.A.PRICES), "market_depth_cache": I.A.PRICES, "variant_rows_by_type_id": {},
    })
    from eve_online_industry_tracker.application.daily_planner.character_assigner import CharacterAssigner
    gate = _HoldAll()
    actions = CharacterAssigner().assign(plan, [], I._Chars([I.A._copier()]), I.A._Admin(), I.flat_books(I.A.PRICES),
                                         blueprint_data=I.BLUEPRINTS, blueprint_stock=I._stock(bpos, bpcs),
                                         war_gate=gate)
    assert [a.action_type for a in actions] == ["manufacture"]  # no stock or idle copies
    # The stock and the idle copy, on the product's row (this fixture has no SDE copy time: unknown, so held).
    assert gate.calls == [(998, [12344], None), (998, [12344], None)]


def test_idle_research_in_an_exposed_structure_is_held_back():
    import test_idle_science as I
    from eve_online_industry_tracker.application.daily_planner.character_assigner import CharacterAssigner

    plan, decision = I._research_plan(200)
    actions = CharacterAssigner().assign(plan, list(I._MFG_BUSY), I._Chars([I._researcher()]), I._PaybackAdmin(), {},
                                         blueprint_data=I.NO_SKILL_REQUIREMENTS, war_gate=_HoldAll())
    assert [a for a in actions if a.action_type in ("me_research", "te_research")] == []


# ── final review: stale war state, past cutoff ─────────────

def test_a_war_status_older_than_12h_is_unknown_and_keeps_the_known_war():
    corp = {**_corp(), "wars_refreshed_at": "2026-12-20T22:00:00+00:00"}  # 14h before NOW
    _, summary = war_exposure([corp], grace_hours=24.0, now=NOW)
    assert summary["war_status_unknown"] == "war status unknown: war status 14h old"
    assert summary["war"]["opponent"] == "Gankers"
    _, fresh = war_exposure([_corp()], grace_hours=24.0, now=NOW)
    assert "war_status_unknown" not in fresh


def test_a_past_cutoff_says_no_new_jobs_while_the_war_is_live():
    summary = {"war": {"corporation": "Our Corp", "opponent": "Gankers", "live_at": "2026-12-19T04:00:00+00:00",
                       "cutoff": "2026-12-20T04:00:00+00:00", "exposed_structures": ["Home Raitaru"], "held_back": 3}}
    [(_, text)] = plan_war_banners(summary, NOW)
    assert "no new jobs in Home Raitaru while the war is live" in text
    assert "would end after" not in text


def _war_refresh_service(session_provider, planner_repo, tmp_path, refresh_war_state):
    from eve_online_industry_tracker.application.daily_planner.service import DailyPlannerService
    from eve_online_industry_tracker.config.admin_settings import AdminSettingsManager
    from test_daily_planner_end_to_end import GOOD_ROW

    corporations = SimpleNamespace(refresh_wallet_balances=lambda: None, refresh_war_state=refresh_war_state,
                                   list_corporations=lambda: [])
    return DailyPlannerService(
        industry_service=SimpleNamespace(get_cached_overview_rows=lambda: [GOOD_ROW]),
        corporations_service=corporations, characters_service=_Chars([]),
        sales_history_service=SimpleNamespace(), market_pricing_service=SimpleNamespace(),
        repo=planner_repo, admin_settings=AdminSettingsManager(file_path=str(tmp_path / "admin.json")),
        session_provider=session_provider,
    )


def test_compute_refreshes_the_war_state_and_survives_its_failure(session_provider, planner_repo, tmp_path):
    from eve_online_industry_tracker.application.corporations.corporation_manager import CorporationRefreshError

    calls = []

    def boom():
        calls.append("wars")
        raise CorporationRefreshError("refresh_war_state", {"Corp": "esi down"})

    svc = _war_refresh_service(session_provider, planner_repo, tmp_path, boom)
    svc._run_compute()
    assert svc._status == "done", svc._error
    assert calls == ["wars"]


@pytest.mark.parametrize("age_hours, refreshed", [(None, True), (2.0, True), (0.5, False)])
def test_the_war_state_is_refreshed_only_when_older_than_an_hour(age_hours, refreshed):
    from eve_online_industry_tracker.application.corporations.corporation import Corporation

    calls = []
    corp = SimpleNamespace(
        wars_refreshed_at=None if age_hours is None else datetime.now(timezone.utc) - timedelta(hours=age_hours),
        refresh_wars=lambda: calls.append("wars"), refresh_structures=lambda: calls.append("structures"))
    Corporation.refresh_war_state(corp)
    assert calls == (["wars", "structures"] if refreshed else [])
