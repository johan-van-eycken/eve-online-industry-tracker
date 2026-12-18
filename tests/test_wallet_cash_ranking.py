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
from pricing_fakes import flat_books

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


def _price(type_id, quantity):
    """The book cost of `quantity` at 1M a unit (a flat book)."""
    unit = {STOCKED: 1.0 * M, BOUGHT: 1.0 * M}.get(type_id)
    return None if unit is None else unit * quantity


def _value_order(decisions, budget, stock):
    assigner = CharacterAssigner()
    assigner.assign(ChainPlan(decisions=decisions), [], _Chars([_char(1, 5)]), _AdminStub(),
                    flat_books({STOCKED: {"vwap_5d": 1.0 * M}, BOUGHT: {"vwap_5d": 1.0 * M}}),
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
        corp_material_stock={STOCKED: 10}, material_books=flat_books({STOCKED: {"vwap_5d": 1.0 * M}}))
    assert key(on_stock) == key(buying)


def test_an_unpriced_stock_material_keeps_the_whole_build_cost():
    on_stock = _row(100, STOCKED)
    assert ca._job_cash(on_stock, 10, {STOCKED: 10}, lambda _t, _q: None) == ca._job_capital(on_stock, 10) == 11.0 * M
    # Half the batch: half the cash, the stock covers its 5 units.
    assert ca._job_cash(on_stock, 5, {STOCKED: 10}, _price) == 0.5 * M


# --- Task 2: the cut note names the limit that cut the job --------------------

def _cut_job(*, balance, room_runs=100, cap_pct=None):
    from test_daily_planner_parallel_jobs import MAT, _jobs, _missiles

    class _Admin:
        def get(self, section, key, default=None):
            return cap_pct if key == "planner_max_product_capital_pct" and cap_pct is not None else default

    actions = CharacterAssigner().assign(
        ChainPlan(decisions=[_missiles(room_runs=room_runs)]), [], _Chars([_char(1, 5)]), _Admin(),
        flat_books({MAT: {"vwap_5d": 1.0 * M}}), blueprint_data=NO_SKILL_REQUIREMENTS,
        budget=WalletBudget(balance=balance, reserve_pct=0))
    (job,) = _jobs(actions)
    return job


def test_a_wallet_cut_names_the_wallet_left_and_the_next_run():
    job = _cut_job(balance=6.5 * M)                                       # 1M a run: 6 of 10 fit
    assert job.runs == 6
    assert "cut from 10 to 6 runs: wallet (500,000 ISK left, the next run needs 1,000,000)" in job.notes
    assert "wallet / market" not in job.notes


def test_a_product_cap_cut_names_the_cap():
    job = _cut_job(balance=20 * M, cap_pct=25.0)                          # 5M cap: 5 of 10 runs
    assert job.runs == 5
    assert "cut from 10 to 5 runs: product capital cap (5,000,000 ISK a product)" in job.notes


def test_a_market_cut_names_the_runs_that_sell_in_time():
    job = _cut_job(balance=1000 * M, room_runs=6)
    assert job.runs == 6
    assert "cut from 10 to 6 runs: market (6 runs sell within 45 days)" in job.notes


def test_the_limit_that_set_the_final_runs_is_named():
    # The market allows 8, the wallet only 6: the wallet cut.
    job = _cut_job(balance=6 * M, room_runs=8)
    assert "cut from 10 to 6 runs: wallet (0 ISK left, the next run needs 1,000,000)" in job.notes
    # The market allows 4 of a 5-run cap: the market cut.
    job = _cut_job(balance=20 * M, room_runs=4, cap_pct=25.0)
    assert "cut from 10 to 4 runs: market (4 runs sell within 45 days)" in job.notes


# --- Final review: extra jobs and the wallet flag ------------------------------

def test_an_extra_job_ranks_on_the_stock_the_earlier_jobs_leave():
    """Stock for one batch: the second job of that product buys everything."""
    on_stock, buying = _row(100, STOCKED), _row(200, BOUGHT)
    stock = {STOCKED: 10}
    assert ca._job_cash(on_stock, 10, stock, _price, prior_runs=10) == 11.0 * M
    assert ca._job_cash(on_stock, 10, {STOCKED: 15}, _price, prior_runs=10) == 6.0 * M
    assigner = _value_order([buying, on_stock], WalletBudget(balance=20 * M, reserve_pct=0), stock)
    assert assigner._job_value(on_stock) > assigner._job_value(buying)
    assert assigner._job_value(on_stock, 1) == assigner._job_value(buying, 1)


def test_a_wallet_cut_under_an_unknown_build_cost_cap_flags_the_wallet():
    """Build cost unknown: the cap (5.2M) limits the charge, but the 6th run
    (6M) does not fit the 5.5M wallet either: a wallet cut, and the slots say so."""
    from test_daily_planner_parallel_jobs import MAT, _jobs, _missiles

    class _Admin:
        def get(self, section, key, default=None):
            return {"planner_max_product_capital_pct": 26.0, "planner_science_budget_pct": 72.5}.get(key, default)

    product = _missiles(room_runs=100)
    product.overview_row["manufacturing_job"]["total_cost"] = None
    assigner = CharacterAssigner()
    budget = WalletBudget(balance=20 * M, reserve_pct=0)
    actions = assigner.assign(ChainPlan(decisions=[product]), [], _Chars([_char(1, 5)]), _Admin(),
                              flat_books({MAT: {"vwap_5d": 1.0 * M}}), blueprint_data=NO_SKILL_REQUIREMENTS, budget=budget)
    (job,) = _jobs(actions)
    assert job.runs == 5
    assert "cut from 10 to 5 runs: wallet (500,000 ISK left, the next run needs 1,000,000)" in job.notes
    assert assigner.free_slots_after[1]["manufacturing_reason"] == "wallet"
