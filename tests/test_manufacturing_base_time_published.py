"""The producer publishes each manufacturing job's time without skills and implants, and each pilot's
manufacturing implant multiplier: the daily planner times a job at the assigned pilot's own."""
from eve_online_industry_tracker.application.industry import overview_row as orow
from sde_industry_fakes import _producer


def _service():
    S = _producer()
    return S(state=type("S", (), {"admin_settings": None})())


def test_a_job_carries_its_time_reduction_without_skills_and_implants():
    job = _service()._compute_activity_job(
        activity="manufacturing", base_time_seconds=1000, runs=10, process_value=None,
        selected_industry_profile=None, selected_character_modifiers=None,
        character_skill_levels_by_name={"Industry": 5, "Advanced Industry": 5}, blueprint_time_efficiency=20,
    )
    assert abs(job["time_reduction_base"] - 0.2) < 1e-12
    assert job["duration_seconds"] == 5440


def test_a_segment_carries_its_duration_without_skills_and_implants():
    service = _service()
    segments = [{"runs": 10, "blueprint_time_efficiency": 20}]
    costs = [service._compute_activity_job(
        activity="manufacturing", base_time_seconds=1000, runs=10, process_value=None,
        selected_industry_profile=None, selected_character_modifiers=None,
        character_skill_levels_by_name={"Industry": 5, "Advanced Industry": 5}, blueprint_time_efficiency=20,
    )]
    service._fill_job_segments(segments, costs, base_time_seconds=1000, materials=[])
    assert segments[0]["duration_seconds_base"] == 8000
    assert segments[0]["duration_seconds"] == 5440


def test_the_base_is_the_sum_of_the_segments():
    job = lambda *segs: {"manufacturing_job": {"job_segments": list(segs)}}  # noqa: E731
    assert orow.get_manufacturing_base_seconds(job({"duration_seconds_base": 8000}, {"duration_seconds_base": 2000})) == 10000
    assert orow.get_manufacturing_base_seconds(job({"duration_seconds_base": 8000}, {"duration_seconds": 2000})) is None
    assert orow.get_manufacturing_base_seconds({"manufacturing_job": {}}) is None


def test_the_implant_multiplier_is_read_per_pilot():
    row = lambda v: {"manufacturing_job": {"manufacturing_implant_time_multiplier_by_character_id": {"7": v}}}  # noqa: E731
    assert orow.get_manufacturing_implant_time_multiplier(row(0.96), 7) == 0.96
    assert orow.get_manufacturing_implant_time_multiplier(row(0.96), 8) is None
    assert orow.get_manufacturing_implant_time_multiplier(row(0), 7) is None
    assert orow.get_manufacturing_implant_time_multiplier(row(1.5), 7) is None
