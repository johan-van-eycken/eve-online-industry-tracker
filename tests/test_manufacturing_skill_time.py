from eve_online_industry_tracker.application.industry.pilot_modifiers import PilotModifiersMixin
from eve_online_industry_tracker.application.industry.research_time import manufacturing_skill_time_multiplier


def test_industry_and_advanced_industry_combine_multiplicatively():
    assert abs(manufacturing_skill_time_multiplier(5, 5, []) - 0.8 * 0.85) < 1e-12
    assert abs(manufacturing_skill_time_multiplier(3, 0, []) - 0.88) < 1e-12


def test_each_other_required_skill_takes_one_percent_per_trained_level():
    assert abs(manufacturing_skill_time_multiplier(5, 5, [4, 2]) - 0.68 * 0.96 * 0.98) < 1e-12
    assert manufacturing_skill_time_multiplier(0, 0, [0]) == 1.0


def test_the_producer_uses_the_shared_table():
    levels = {"Industry": 4, "Advanced Industry": 2}
    entries = [{"type_name": "Mechanical Engineering", "trained_skill_level": 3},
               {"type_name": "Industry", "trained_skill_level": 4}]
    reduction = PilotModifiersMixin._skill_time_reduction(
        activity="manufacturing", skill_levels_by_name=levels, required_skill_entries=entries)
    assert abs(reduction - (1 - manufacturing_skill_time_multiplier(4, 2, [3]))) < 1e-12
