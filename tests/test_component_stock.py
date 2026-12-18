"""Component stock: a product built often keeps one batch of its components
in corp stock, built on the manufacturing slots and wallet left over."""
from __future__ import annotations

import logging
from types import SimpleNamespace

import pytest

import test_chain_planner_keying as K
from test_daily_planner_budget_assignment import MAT, PRICES, _AdminStub, _char, _parent
from test_sub_build_wait_and_ahead import _ahead_sub
from eve_online_industry_tracker.application.daily_planner import component_stock
from eve_online_industry_tracker.application.daily_planner.character_assigner import CharacterAssigner
from eve_online_industry_tracker.application.daily_planner.models import AssignedAction, ChainPlan
from eve_online_industry_tracker.application.daily_planner.service import DailyPlannerService
from eve_online_industry_tracker.application.daily_planner.shopping_list_builder import ShoppingListBuilder
from fakes import _Admin, _Chars, _NoBlueprints
from planner_skill_fakes import NO_SKILL_REQUIREMENTS
from pricing_fakes import flat_books

JOB = lambda status="active", activity=1: SimpleNamespace(corporation_id=1, activity_id=activity, status=status,  # noqa: E731
                                                          runs=2, blueprint_type_id=888, product_type_id=54321)


def test_running_output_counts_active_corp_manufacturing_jobs_only():
    pilot_job = SimpleNamespace(character_id=77, activity_id=1, status="active", runs=2,
                                blueprint_type_id=888, product_type_id=54321)   # no corporation_id
    jobs = [JOB(), JOB(status="delivered"), JOB(activity=5), pilot_job]
    assert component_stock.running_output(jobs, K.SUB_BLUEPRINT_DATA) == {54321: 20}


def _stock_plan(stock, jobs=()):
    row = K._row(materials=K._batch_materials(**{"54321": 100}))   # a regular product, not built today
    phase1 = {**K._SUB_PHASE1, "overview_rows": [row], "corp_material_stock": stock, "industry_jobs": list(jobs)}
    return K._planner().plan_chain([], phase1)


def test_a_regular_product_gets_a_stock_build_for_one_batch_net_of_stock_jobs_and_todays_take():
    (sub,) = _stock_plan({54321: 30}, [JOB()]).plan_stock_sub_builds({12345}, {54321: 10}, set())
    assert (sub.overview_row["quantity_requested"], sub.overview_row["quantity_needed"]) == (100, 60)
    assert sub.overview_row["for_stock"] is True
    assert sub.decision_reason.startswith("Stock: 60 of 100 for one batch of Thing; building saves ")


def test_no_stock_job_when_stock_and_running_jobs_cover_the_batch():
    assert _stock_plan({54321: 80}, [JOB()]).plan_stock_sub_builds({12345}, {}, set()) == []


def test_a_component_built_today_or_ahead_gets_no_stock_job():
    assert _stock_plan({}).plan_stock_sub_builds({12345}, {}, {54321}) == []


def test_a_regular_product_without_an_overview_row_is_left_out(caplog):
    caplog.set_level(logging.INFO)
    assert _stock_plan({}).plan_stock_sub_builds({99999}, {}, set()) == []
    assert "99999" in caplog.text


def _ranked(market, cost, fee, runs, seconds):
    return SimpleNamespace(overview_row={"market_buy_cost": market, "sub_manufacture_cost": cost,
                                         "sub_install_fee": fee, "sub_runs": runs, "sub_seconds_per_run": seconds})


def test_rank_puts_the_best_saving_per_slot_day_first():
    a = _ranked(200, 90, 10, 1, 86_400)        # 100 over 1 slot-day
    b = _ranked(300, 140, 10, 3, 86_400)       # 150 over 3 slot-days
    unknown = _ranked(10_000, 0, 0, 1, None)
    assert component_stock.rank_stock_builds([unknown, b, a]) == [a, b, unknown]


def _stock_sub():
    sub = _ahead_sub(seconds=60)
    sub.overview_row["for_stock"] = True
    sub.decision_reason = "Stock: 60 of 100 for one batch of Thing; building saves 0.1M"
    return sub


def test_leftover_slots_build_component_stock():
    seen = {}
    plan = ChainPlan(decisions=[_parent()], plan_stock_sub_builds=lambda regular, taken, busy: seen.update(
        regular=regular, taken=taken) or [_stock_sub()])
    actions = CharacterAssigner().assign(plan, [], _Chars([_char(1, mfg_slots=2)]), _AdminStub(), flat_books(PRICES),
                                         blueprint_data=NO_SKILL_REQUIREMENTS, regular_products={100})
    (job,) = [a for a in actions if a.action_type == "sub_manufacture"]
    assert (job.for_stock, job.for_next_batch) == (True, True) and job.notes.startswith("Stock: 60 of 100")
    assert seen == {"regular": {100}, "taken": {MAT: 30}}


def test_no_regular_products_means_no_stock_pass():
    plan = ChainPlan(decisions=[_parent()], plan_stock_sub_builds=lambda *a: pytest.fail("called"))
    CharacterAssigner().assign(plan, [], _Chars([_char(1, mfg_slots=2)]), _AdminStub(), flat_books(PRICES),
                               blueprint_data=NO_SKILL_REQUIREMENTS)


def test_stock_job_inputs_go_under_component_stock():
    action = AssignedAction(
        type_id=54321, type_name="Widget", action_type="sub_manufacture", character_id=1, character_name="Pilot",
        quantity=100, runs=10, estimated_cost_isk=None, estimated_profit_isk=None, estimated_completion=None,
        notes=None, materials={34: 20}, for_next_batch=True, for_stock=True,
    )
    items = ShoppingListBuilder().build(
        assigned_actions=[action], corp_assets=[], material_books=flat_books({34: {"vwap_5d": 5.0}}),
        admin_settings=_Admin(), blueprint_data=K.SUB_BLUEPRINT_DATA, meta_resolver=_NoBlueprints(),
    )
    assert [(i.type_id, i.shopping_category) for i in items] == [(34, "component_stock")]


class _Settings:
    def __init__(self, **values):
        self._values = values

    def get(self, section, key):
        return self._values[key]


def _service(admin, repo):
    svc = DailyPlannerService.__new__(DailyPlannerService)
    svc._admin, svc._repo = admin, repo
    return svc


def test_regular_products_need_min_plans():
    svc = _service(_Settings(planner_component_stock_min_plans=5, planner_component_stock_window_plans=30),
                   SimpleNamespace(manufacture_plan_counts=lambda w: {1: 5, 2: 4}))
    assert svc._regular_products() == {1}


def test_min_plans_zero_turns_stock_targets_off():
    def _fail(_window):
        raise AssertionError("repo called")
    svc = _service(_Settings(planner_component_stock_min_plans=0, planner_component_stock_window_plans=30),
                   SimpleNamespace(manufacture_plan_counts=_fail))
    assert svc._regular_products() == set()
