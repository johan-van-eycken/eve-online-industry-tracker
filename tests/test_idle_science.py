"""Plan 62, 2026-12-11: research slots still free after today's science and
stock passes get extra copies of the BPOs of today's builds (up to
planner_idle_copy_target), then ME/TE research that pays back within
planner_idle_research_payback_days on a BPO not built from today. Fake data."""
from __future__ import annotations

from types import SimpleNamespace

import test_blueprint_ledger as L
import test_daily_planner_assigned_inventor as A
from test_daily_planner_blueprint_stock import BLUEPRINTS, _t1_row as _skip_t1_row
from test_research_payback import _Admin as _PaybackAdmin, _decision as _research_decision, _row as _research_row

from eve_online_industry_tracker.application.daily_planner.blueprint_stock import stock_gaps
from eve_online_industry_tracker.application.daily_planner.chain_planner import ChainPlanner
from eve_online_industry_tracker.application.daily_planner.character_assigner import CharacterAssigner
from fakes import _Chars
from planner_skill_fakes import NO_SKILL_REQUIREMENTS
from pricing_fakes import flat_books

COPIER = A.COPIER_ID   # one manufacturing slot, two research slots


def _stock(bpos, bpcs=None, *, min_bpc=3, idle=6):
    return {"bpo_assets_by_type_id": bpos, "bpc_assets_by_type_id": bpcs or {},
            "busy_blueprint_item_ids": set(), "min_bpc": min_bpc, "min_invented": 0, "idle_copy_target": idle}


def _built_t1():
    row = L._t1_row()
    row["manufacturing_job"]["copy_job_cost_per_run"] = 0.25
    return L._dec(row, 12344, "Widget I", 1.0, 1)


def _assign(plan, chars, stock, jobs=(), admin=None, blueprint_data=BLUEPRINTS):
    return CharacterAssigner().assign(plan, list(jobs), _Chars(chars), admin or A._Admin(), flat_books(A.PRICES),
                                      blueprint_data=blueprint_data, blueprint_stock=stock)


def _research_busy(char_id, n):
    return [{"character_id": char_id, "activity_id": 4, "status": "active", "end_date": None,
             "blueprint_type_id": 5, "product_type_id": 5, "runs": 1} for _ in range(n)]


def test_stock_gaps_can_include_bpos_that_are_no_invention_source():
    kw = dict(bpo_type_ids=[10], bpc_counts={10: 1}, in_progress={}, invention_source_index={},
              min_bpc=6, min_invented=0, product_of={10: 100}.get)
    assert stock_gaps(**kw) == []
    (gap,) = stock_gaps(**kw, include_non_sources=True)
    assert (gap.kind, gap.blueprint_type_id, gap.have, gap.want) == ("copy", 10, 1, 6)


def _copies_with(n_bpos):
    bpos = {998: [L._bpo(77 + i, 998) for i in range(n_bpos)]}
    bpcs = {998: [L._bpc(701, 998, 10)]}
    plan = L._planner().plan_chain([_built_t1()], {
        "bpo_assets_by_type_id": bpos, "bpc_assets_by_type_id": bpcs,
        "blueprint_data": L.BP_B, "material_books": flat_books(A.PRICES), "market_depth_cache": A.PRICES, "variant_rows_by_type_id": {},
    })
    actions = _assign(plan, [A._copier()], _stock(bpos, bpcs))
    assert [a.action_type for a in actions if a.action_type == "manufacture"] == ["manufacture"]
    return [a for a in actions if a.action_type == "copy"]


def test_idle_slots_copy_bpos_of_todays_builds_up_to_the_idle_target():
    copies = _copies_with(3)
    assert [a.quantity for a in copies] == [2, 3]                  # the minimum 3, then up to 6
    assert copies[0].notes.startswith("stock: 1 of 3 BPCs")
    assert copies[1].notes.startswith("idle stock: 3 of 6 BPCs")
    # Two BPOs: one builds today, the other makes the minimum copies; the idle pass takes neither.
    assert [a.quantity for a in _copies_with(2)] == [2]


def test_idle_copies_skip_products_not_built_today():
    bpos = {998: [L._bpo(i, 998) for i in (77, 78)]}
    from eve_online_industry_tracker.application.daily_planner.models import ChainPlan
    actions = _assign(ChainPlan(decisions=[_skip_t1_row()]), [A._copier()],
                      _stock(bpos, {998: [L._bpc(701, 998, 10)]}))
    assert [(a.action_type, a.quantity) for a in actions] == [("copy", 2)]


def _research_plan(material_cost):
    """The only BPO (ME 0) of a product; ME 0 -> 10 takes 10 days. 200 a batch
    of materials pays back in 50 days, 100 in 100 days (normal max 30)."""
    planner = ChainPlanner(industry_service=None, session_provider=None, admin_settings=_PaybackAdmin())
    planner._compute_optimal_me = lambda bp_data, runs=1: 10
    decision = _research_decision(_research_row(material_cost=material_cost))
    asset = SimpleNamespace(type_id=999, item_id=900, is_blueprint_copy=False,
                            blueprint_material_efficiency=0, blueprint_time_efficiency=20)
    plan = planner.plan_chain([decision], {
        "bpo_assets_by_type_id": {999: [asset]}, "bpc_assets_by_type_id": {},
        "blueprint_data": {999: {"manufacturing": {"products": [{"type_id": 12345, "quantity": 1}],
                                                   "materials": [{"type_id": 34, "quantity": 100}]}}},
    })
    return plan, decision


def _researcher():
    """One manufacturing slot, two research slots."""
    return {"character_id": 9, "character_name": "Lab", "skills": {"skills": [
        {"skill_id": 3406, "skill_name": "Laboratory Operation", "group_name": "Science", "trained_skill_level": 1},
    ]}}


def _research(plan, jobs):
    return [a for a in CharacterAssigner().assign(plan, list(jobs), _Chars([_researcher()]), _PaybackAdmin(), {},
                                                  blueprint_data=NO_SKILL_REQUIREMENTS)
            if a.action_type in ("me_research", "te_research")]


_MFG_BUSY = [{"character_id": 9, "activity_id": 1, "status": "active", "end_date": None}]


def test_idle_research_takes_a_90_day_payback_only_in_free_slots():
    plan, decision = _research_plan(200)
    row = decision.overview_row
    assert "needs_me_research" not in row and row["idle_me_research"] is True
    assert "no ME research: pays back in 50 days (max 30)" in decision.decision_reason
    (action,) = _research(plan, _MFG_BUSY)                          # the BPO builds nothing today
    assert (action.action_type, action.type_id, action.character_id) == ("me_research", 999, 9)
    assert "idle science: pays back in 50 days" in action.notes
    # 100 days is beyond the idle limit too.
    plan, decision = _research_plan(100)
    assert "idle_me_research" not in decision.overview_row
    assert _research(plan, _MFG_BUSY) == []


def test_idle_research_never_takes_a_bpo_built_from_today():
    plan, _decision = _research_plan(200)
    actions = CharacterAssigner().assign(plan, [], _Chars([_researcher()]), _PaybackAdmin(), {},
                                         blueprint_data=NO_SKILL_REQUIREMENTS)
    assert [a.action_type for a in actions] == ["manufacture"]


def test_no_idle_pass_without_free_research_slots():
    plan, _decision = _research_plan(200)
    assert _research(plan, _MFG_BUSY + _research_busy(9, 2)) == []
    bpos = {998: [L._bpo(i, 998) for i in (77, 78, 79)]}
    plan = L._planner().plan_chain([_built_t1()], {
        "bpo_assets_by_type_id": bpos, "bpc_assets_by_type_id": {},
        "blueprint_data": L.BP_B, "material_books": flat_books(A.PRICES), "market_depth_cache": A.PRICES, "variant_rows_by_type_id": {},
    })
    actions = _assign(plan, [A._copier()], _stock(bpos), jobs=_research_busy(COPIER, 2))
    assert [a for a in actions if a.action_type == "copy"] == []


# --- Decision B: no idle research on a BPO whose product fell out for money ---

class _MoneyAdmin(_PaybackAdmin):
    def __init__(self, cap_pct=None):
        self._cap = cap_pct

    def get(self, section, key, default=None):
        if key == "planner_max_product_capital_pct":
            return self._cap
        if key == "planner_science_budget_pct":
            return 0.0
        return super().get(section, key, default)


def _money_run(balance, *, cap_pct=None, jobs=()):
    """The 50-day row, 100 ISK of materials a run (1,000 units at 1 ISK, 10 runs)."""
    from eve_online_industry_tracker.application.daily_planner.wallet_budget import WalletBudget
    plan, decision = _research_plan(200)
    actions = CharacterAssigner().assign(
        plan, list(jobs), _Chars([_researcher()]), _MoneyAdmin(cap_pct), flat_books({34: {"vwap_5d": 1.0}}),
        blueprint_data=NO_SKILL_REQUIREMENTS, budget=WalletBudget(balance=balance, reserve_pct=0))
    return decision, [a.action_type for a in actions]


def test_a_row_dropped_by_the_wallet_gets_no_idle_research():
    decision, kinds = _money_run(50)
    assert "not built today: wallet (50 ISK left, 1 run needs 100)" in decision.decision_reason
    assert kinds == []


def test_a_row_dropped_as_a_sliver_gets_no_idle_research():
    decision, kinds = _money_run(150)
    assert "under a quarter of the batch" in decision.decision_reason
    assert kinds == []


def test_a_row_dropped_by_the_product_cap_gets_no_idle_research():
    decision, kinds = _money_run(10_000, cap_pct=0.1)
    assert "not built today: product capital cap" in decision.decision_reason
    assert kinds == []


def test_a_row_without_a_manufacturing_slot_still_gets_idle_research():
    _decision, kinds = _money_run(10_000, jobs=_MFG_BUSY)
    assert kinds == ["me_research"]
