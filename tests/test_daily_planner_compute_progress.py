"""The status poll says which step the compute is in, its phase and how long it runs."""
from __future__ import annotations

from fakes import _bare_service


def test_the_status_names_the_running_step_its_phase_and_the_elapsed_time():
    svc = _bare_service()
    seen = {}

    def collect():
        seen.update(svc.get_compute_status())
        raise RuntimeError("stop after phase 1")

    svc._phase_1_collect = collect
    svc._run_compute()

    assert seen["step"] == "collecting data (phase 1)"
    assert (seen["phase"], seen["phases"]) == (1, 9)
    assert seen["elapsed_seconds"] is not None and seen["elapsed_seconds"] >= 0


def test_an_inner_step_keeps_the_phase_of_its_outer_step():
    svc = _bare_service()
    from eve_online_industry_tracker.application.daily_planner.service import _ComputeStep
    seen = {}

    def collect():
        with _ComputeStep(svc, "reading corp assets"):
            seen.update(svc.get_compute_status())
        raise RuntimeError("stop")

    svc._phase_1_collect = collect
    svc._run_compute()
    assert (seen["step"], seen["phase"]) == ("reading corp assets", 1)
