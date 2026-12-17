"""Rows under planner_component_priority_return get cash and slots after
build-ahead and component stock. Fake data."""
from __future__ import annotations

from eve_online_industry_tracker.application.daily_planner.character_assigner import CharacterAssigner
from eve_online_industry_tracker.application.daily_planner.models import ChainPlan
from eve_online_industry_tracker.application.daily_planner.wallet_budget import WalletBudget
from fakes import _Chars
from planner_skill_fakes import NO_SKILL_REQUIREMENTS, blueprint, skill
from test_daily_planner_budget_assignment import COMP, M, PRICES, _char, _parent, _sub
from test_sub_build_wait_and_ahead import _ahead_sub


class _Admin:
    def __init__(self, **values):
        self.values = values

    def get(self, section, key, default=None):
        return self.values.get(key, default)


def ahead_sub():
    return _ahead_sub(seconds=60)


def stock_sub(type_id=54321):
    sub = _ahead_sub(seconds=60)
    sub.type_id = type_id
    sub.overview_row["for_stock"] = True
    sub.decision_reason = "Stock: one batch of Thing"
    return sub


class _SkillFor201:
    """Blueprint 201's manufacture needs a skill no test pilot has."""

    def get(self, blueprint_type_id, default=None):
        if int(blueprint_type_id) == 201:
            return blueprint(manufacturing=[skill(3380, "Industry", 5)])
        return NO_SKILL_REQUIREMENTS.get(blueprint_type_id, default)


def _run(priority, decisions, plan_kw, budget=None, regular=None, blueprint_data=NO_SKILL_REQUIREMENTS):
    plan = ChainPlan(decisions=decisions, **plan_kw)
    return CharacterAssigner().assign(plan, [], _Chars([_char(1, mfg_slots=2)]),
                                      _Admin(planner_component_priority_return=priority), dict(PRICES),
                                      blueprint_data=blueprint_data,
                                      budget=budget or WalletBudget(balance=1e12, reserve_pct=0),
                                      regular_products=regular)


def test_a_low_return_row_waits_for_the_ahead_build():
    high, low = _parent(100, runs=1, crpd=0.05), _parent(200, runs=1, crpd=0.01)
    actions = _run(2.0, [high, low], {"plan_ahead_sub_builds": lambda built, busy: [ahead_sub()] if 100 in built else []})
    assert [a.type_id for a in actions if a.action_type == "manufacture"] == [100]
    assert [a.for_next_batch for a in actions if a.action_type == "sub_manufacture"] == [True]


def test_priority_zero_keeps_todays_order():
    high, low = _parent(100, runs=1, crpd=0.05), _parent(200, runs=1, crpd=0.01)
    actions = _run(0.0, [high, low], {"plan_ahead_sub_builds": lambda built, busy: [ahead_sub()] if 100 in built else []})
    assert [a.type_id for a in actions if a.action_type == "manufacture"] == [100, 200]
    assert not [a for a in actions if a.action_type == "sub_manufacture"]


def test_a_row_without_a_return_figure_is_not_held_back():
    high, unknown = _parent(100, runs=1, crpd=0.05), _parent(200, runs=1, crpd=None)
    actions = _run(2.0, [high, unknown], {"plan_ahead_sub_builds": lambda built, busy: [ahead_sub()]})
    assert sorted(a.type_id for a in actions if a.action_type == "manufacture") == [100, 200]


def test_a_held_back_parent_cut_by_the_wallet_leaves_no_sub_job_and_names_the_stock_build():
    # the budget pays the high job (1 run, 10M) and the stock job, not the low job's 30 runs
    high, low = _parent(100, runs=1, crpd=0.05), _parent(200, runs=30, crpd=0.01)
    actions = _run(2.0, [high, low, _sub(parents=(200,))],
                   {"plan_stock_sub_builds": lambda regular, taken, busy: [stock_sub()]},
                   budget=WalletBudget(balance=11 * M + 100, reserve_pct=0), regular={200})
    assert [a.type_id for a in actions if a.action_type == "manufacture"] == [100]
    assert [a for a in actions if a.for_stock]
    assert not [a for a in actions if a.action_type == "sub_manufacture" and a.type_id == COMP]
    assert "wallet used for component stock: Widget" in low.decision_reason


def test_a_held_back_parents_one_bpo_component_gets_no_stock_job():
    seen = {}

    def stock(regular, taken, busy):
        seen.update(busy=busy)
        return [] if COMP in busy else [stock_sub(type_id=COMP)]

    high, low = _parent(100, runs=1, crpd=0.05), _parent(200, runs=1, crpd=0.01)
    actions = _run(2.0, [high, low, _sub(parents=(200,))], {"plan_stock_sub_builds": stock}, regular={200})
    assert COMP in seen["busy"]
    assert not [a for a in actions if a.for_stock]


def test_held_back_rows_batch_materials_count_as_taken():
    seen = {}
    high, low = _parent(100, runs=1, crpd=0.05), _parent(200, runs=3, crpd=0.01)
    _run(2.0, [high, low], {"plan_stock_sub_builds": lambda regular, taken, busy: seen.update(taken=taken) or []},
         regular={200})
    assert seen["taken"] == {34: 4}   # 1 run of 100 built + 3 runs of the held-back 200


def test_a_skill_blocked_held_back_row_does_not_blame_component_stock():
    high, low = _parent(100, runs=1, crpd=0.05), _parent(200, runs=1, crpd=0.01)
    actions = _run(2.0, [high, low], {"plan_stock_sub_builds": lambda regular, taken, busy: [stock_sub()]},
                   regular={200}, blueprint_data=_SkillFor201())
    assert [a for a in actions if a.for_stock]
    assert "wallet used for component stock" not in low.decision_reason


def test_a_component_shared_by_a_high_and_a_held_back_parent_gets_one_set_of_jobs():
    high, low = _parent(100, runs=1, crpd=0.05), _parent(200, runs=1, crpd=0.01)
    actions = _run(2.0, [high, low, _sub(parents=(100, 200))], {})
    assert len([a for a in actions if a.action_type == "sub_manufacture" and a.type_id == COMP]) == 1
