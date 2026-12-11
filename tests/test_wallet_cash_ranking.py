"""Plan 62, 2026-12-11: while the wallet is a limit a job ranks on the cash it
takes from the wallet (inputs to buy after the corp stock, plus fees), not its
whole build cost; a cut note names the limit that cut the job. Fake data."""
from __future__ import annotations

from eve_online_industry_tracker.application.daily_planner import character_assigner as ca
from eve_online_industry_tracker.application.daily_planner.character_assigner import CharacterAssigner
from eve_online_industry_tracker.application.daily_planner.models import ChainPlan
from eve_online_industry_tracker.application.daily_planner.wallet_budget import WalletBudget
from fakes import _Chars
from planner_skill_fakes import NO_SKILL_REQUIREMENTS
from test_daily_planner_day_sized_jobs import _AdminStub, _char, _row_decision

M = 1_000_000
STOCKED, BOUGHT = 34, 35


def _row(type_id, mat, *, fee=1.0 * M):
    """10 runs, 10 units of `mat` (1M each) plus `fee` of job fees, 5M profit."""
    d = _row_decision(type_id=type_id, runs=10, source="owned_blueprint_copy")
    job = d.overview_row["manufacturing_job"]
    job["materials"] = {str(mat): {"type_id": mat, "quantity": 10}}
    job["manufacturing_job_cost"] = fee
    job["total_cost"] = job["material_cost"] + fee
    return d


def _price(type_id):
    return {STOCKED: 1.0 * M, BOUGHT: 1.0 * M}.get(type_id)


def _value_order(decisions, budget, stock):
    assigner = CharacterAssigner()
    assigner.assign(ChainPlan(decisions=decisions), [], _Chars([_char(1, 5)]), _AdminStub(),
                    {STOCKED: {"vwap_5d": 1.0 * M}, BOUGHT: {"vwap_5d": 1.0 * M}},
                    blueprint_data=NO_SKILL_REQUIREMENTS, budget=budget, corp_material_stock=stock)
    return assigner


def test_a_job_on_stock_ranks_on_its_fees():
    on_stock, buying = _row(100, STOCKED), _row(200, BOUGHT)
    stock = {STOCKED: 10}
    assert ca._job_cash(on_stock, 10, stock, _price) == 1.0 * M          # fees only
    assert ca._job_cash(buying, 10, stock, _price) == 11.0 * M           # whole build cost
    assigner = _value_order([buying, on_stock], WalletBudget(balance=20 * M, reserve_pct=0), stock)
    assert assigner._job_value(on_stock) > assigner._job_value(buying)
    assert [r["type_id"] for r in assigner.slot_order["rows"]] == [100, 200]


def test_without_a_budget_ranking_is_unchanged():
    on_stock, buying = _row(100, STOCKED), _row(200, BOUGHT)
    assigner = _value_order([buying, on_stock], None, {STOCKED: 10})
    for d in (on_stock, buying):
        assert assigner._job_value(d) == ca._resource_value(d, 10, 5, None, 45.0)
    key = CharacterAssigner().plan_order_key(
        characters_service=_Chars([_char(1, 5)]), industry_jobs=[], budget=None, admin_settings=_AdminStub(),
        corp_material_stock={STOCKED: 10}, price_map={STOCKED: {"vwap_5d": 1.0 * M}})
    assert key(on_stock) == key(buying)


def test_an_unpriced_stock_material_keeps_the_whole_build_cost():
    on_stock = _row(100, STOCKED)
    assert ca._job_cash(on_stock, 10, {STOCKED: 10}, lambda _t: None) == ca._job_capital(on_stock, 10) == 11.0 * M
    # Half the batch: half the cash, the stock covers its 5 units.
    assert ca._job_cash(on_stock, 5, {STOCKED: 10}, _price) == 0.5 * M
