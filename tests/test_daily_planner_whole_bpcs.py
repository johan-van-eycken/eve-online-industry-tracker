"""A BPC job uses its BPC whole: a job that must be cut moves to a free BPC
that fits, and parallel jobs take remnants that fit the market room. Fake data."""
from __future__ import annotations

from types import SimpleNamespace

from test_chain_planner_keying import _SUB_PHASE1, _decision, _planner, _row


def _bpc(item_id, *, runs, me=10, owner=None):
    return SimpleNamespace(type_id=999, item_id=item_id, is_blueprint_copy=True, blueprint_runs=runs,
                           blueprint_material_efficiency=me, blueprint_time_efficiency=20,
                           character_id=owner)


def _plan(*free):
    """A 10-run batch on BPC 501 (ME 10) and the given free BPCs of the same blueprint."""
    row = _row(runs=10, blueprint_source_kind="owned_blueprint_copy",
               blueprint_copy={"item_id": 501},
               job_segments=[{"runs": 10, "source": "owned_blueprint_copy", "blueprint_item_id": 501,
                              "blueprint_material_efficiency": 10, "blueprint_time_efficiency": 20}],
               materials={"34": {"type_id": 34, "quantity": 10}})
    decision = _decision(row)
    phase1 = {**_SUB_PHASE1, "bpc_assets_by_type_id": {999: [_bpc(501, runs=10), *free]}}
    return _planner(own_parent_blueprints=False).plan_chain([decision], phase1), decision


# --- ChainPlanner's ledger hooks ----------------------------------------------

def test_swap_takes_the_largest_free_bpc_that_fits_whole():
    plan, decision = _plan(_bpc(502, runs=5), _bpc(503, runs=6, me=8), _bpc(504, runs=4), _bpc(506, runs=8))
    assert plan.swap_to_fitting_bpc(decision, 6, 10, 1) == {"item_id": 502, "owner_character_id": None, "runs": 5}
    assert plan.swap_to_fitting_bpc(decision, 6, 10, 1)["item_id"] == 504
    # The batch's own BPC went back to the free pool.
    assert plan.claim_parallel_blueprint(decision, 10, 10)["item_id"] == 501


def test_swap_skips_another_pilots_bpc_and_prefers_corp_on_equal_runs():
    plan, decision = _plan(_bpc(502, runs=5, owner=7), _bpc(503, runs=5), _bpc(504, runs=5, owner=1))
    assert plan.swap_to_fitting_bpc(decision, 6, 10, 1)["item_id"] == 503
    assert plan.swap_to_fitting_bpc(decision, 6, 10, 1) == {"item_id": 504, "owner_character_id": 1, "runs": 5}
    assert plan.swap_to_fitting_bpc(decision, 6, 10, 1) is None


def test_swap_without_a_fitting_bpc_changes_nothing():
    plan, decision = _plan(_bpc(502, runs=8))
    assert plan.swap_to_fitting_bpc(decision, 6, 10, 1) is None
    # 501 is still the batch's: a parallel claim gets the other one.
    assert plan.claim_parallel_blueprint(decision, 10, 10)["item_id"] == 502
    assert plan.claim_parallel_blueprint(decision, 10, 10) is None


def test_swap_needs_a_bpc_of_at_least_min_runs():
    """Ice Harvester I, plan 60: 50 of 80 runs fit, and a 14-run BPC is too small a trade."""
    plan, decision = _plan(_bpc(502, runs=14))
    assert plan.swap_to_fitting_bpc(decision, 50, 10, 1, min_runs=38) is None
    assert plan.claim_parallel_blueprint(decision, 10, 10, max_runs=14)["item_id"] == 502   # 501 still the batch's
    plan, decision = _plan(_bpc(502, runs=14), _bpc(503, runs=40))
    assert plan.swap_to_fitting_bpc(decision, 50, 10, 1, min_runs=38)["item_id"] == 503


def test_parallel_claim_takes_a_remnant_within_the_bound():
    plan, decision = _plan(_bpc(502, runs=10), _bpc(504, runs=4))
    assert plan.claim_parallel_blueprint(decision, 10, 10, max_runs=4) == {
        "item_id": 504, "owner_character_id": None, "kind": "bpc", "runs": 4}


# --- The charger swaps a cut job onto a BPC it uses whole ---------------------

from eve_online_industry_tracker.application.daily_planner.character_assigner import CharacterAssigner  # noqa: E402
from eve_online_industry_tracker.application.daily_planner.models import ChainPlan  # noqa: E402
from eve_online_industry_tracker.application.daily_planner.wallet_budget import WalletBudget  # noqa: E402
from fakes import _Chars  # noqa: E402
from planner_skill_fakes import NO_SKILL_REQUIREMENTS  # noqa: E402
from test_daily_planner_parallel_jobs import MAT, M, _AdminStub, _char, _jobs, _missiles  # noqa: E402
from pricing_fakes import flat_books


class _Swap:
    """Stands in for ChainPlanner's swap hook: hands out the given BPC once."""

    def __init__(self, bpc=None):
        self.bpc, self.calls = bpc, []

    def __call__(self, decision, max_runs, material_efficiency, character_id, *, min_runs=1):
        self.calls.append((decision.type_id, max_runs, material_efficiency, character_id, min_runs))
        bpc, self.bpc = self.bpc, None
        return bpc if bpc is None or bpc["runs"] >= min_runs else None


def _charged(decision, swap, balance):
    budget = WalletBudget(balance=balance, reserve_pct=0)
    plan = ChainPlan(decisions=[decision], swap_to_fitting_bpc=swap)
    actions = CharacterAssigner().assign(
        plan, [], _Chars([_char(1, 5)]), _AdminStub(), flat_books({MAT: {"vwap_5d": 1.0 * M}}),
        blueprint_data=NO_SKILL_REQUIREMENTS, budget=budget,
    )
    return _jobs(actions), budget


def test_a_cut_job_moves_to_a_bpc_it_uses_whole():
    swap = _Swap({"item_id": 9, "owner_character_id": None, "runs": 5})
    (job,), budget = _charged(_missiles(room_runs=100), swap, 6 * M)   # 1M a run: 6 runs fit
    assert job.runs == 5 and job.blueprint_item_id == 9
    assert job.materials == {MAT: 5}
    assert budget.spent == 5 * M
    assert "built on BPC item 9 with 5 runs (uses it whole) instead of cutting from 10 to 6 runs" in job.notes
    assert swap.calls == [(100, 6, 10, 1, 5)]   # at least 75% of the 6 runs that fit


def test_without_a_fitting_bpc_the_job_is_cut_as_before():
    (job,), _ = _charged(_missiles(room_runs=100), _Swap(None), 6 * M)
    assert job.runs == 6
    assert "cut from 10 to 6 runs: wallet (0 ISK left, the next run needs 1,000,000)" in job.notes


def test_a_whole_small_bpc_is_no_sliver():
    swap = _Swap({"item_id": 9, "owner_character_id": None, "runs": 2})
    (job,), _ = _charged(_missiles(room_runs=100), swap, 2 * M)   # 2 of 10 runs: a sliver when cut
    assert job.runs == 2 and job.blueprint_item_id == 9


def test_no_swap_for_a_bpo_batch_or_an_uncut_job():
    bpo = _missiles(room_runs=100)
    bpo.overview_row["manufacturing_job"]["job_segments"][0]["source"] = "owned_blueprint_original"
    swap = _Swap({"item_id": 9, "owner_character_id": None, "runs": 5})
    _charged(bpo, swap, 6 * M)
    _charged(_missiles(room_runs=100), swap, 100 * M)
    assert swap.calls == []


def test_a_market_cut_swap_is_not_blamed_on_the_wallet():
    from eve_online_industry_tracker.application.daily_planner.character_assigner import _BuildCharger
    seen = {}
    real = _BuildCharger.charge

    def spy(self, decision, action, batch_runs, **kw):
        ok = real(self, decision, action, batch_runs, **kw)
        seen["wallet_limited"] = self.wallet_limited
        return ok
    _BuildCharger.charge = spy
    try:
        swap = _Swap({"item_id": 9, "owner_character_id": None, "runs": 5})
        (job,), _ = _charged(_missiles(room_runs=6), swap, 1000 * M)   # the market takes 6 of 10
    finally:
        _BuildCharger.charge = real
    assert job.runs == 5
    assert seen["wallet_limited"] is False


def test_a_research_first_fallback_to_the_bpo_is_never_swapped():
    """No research slot: the job builds from the kept BPO row, while the
    decision's row is the BPC variant. The BPO batch keeps today's cut."""
    import copy
    decision = _missiles(room_runs=100)
    bpo_row = copy.deepcopy(decision.overview_row)
    bpo_row["manufacturing_job"]["job_segments"][0]["source"] = "owned_blueprint_original"
    decision.overview_row["research_first"] = {"mode": "variant", "kept_row": bpo_row, "note": "test"}
    swap = _Swap({"item_id": 9, "owner_character_id": None, "runs": 5})
    jobs, _ = _charged(decision, swap, 6 * M)
    assert swap.calls == []
    assert [j.runs for j in jobs] == [6]


def test_a_bpc_under_75_percent_of_the_runs_that_fit_is_no_swap():
    swap = _Swap({"item_id": 9, "owner_character_id": None, "runs": 5})
    (job,), _ = _charged(_missiles(room_runs=100), swap, 8 * M)   # 8 runs fit: at least 6 wanted
    assert job.runs == 8 and job.blueprint_item_id is None
    assert "cut from 10 to 8 runs: wallet (0 ISK left, the next run needs 1,000,000)" in job.notes


def test_a_parallel_bpo_job_only_needs_the_market_room():
    """A BPO leaves no remnant: a wallet bound under the batch keeps it (bpo_ok), the room decides."""
    from test_chain_planner_keying import _bpo
    _, decision = _plan()
    # Two BPOs: the row's research or copy plan may book one of them.
    bpos = [SimpleNamespace(**{**vars(_bpo(999, me=10, te=20)), "item_id": i}) for i in (601, 602)]
    phase1 = {**_SUB_PHASE1, "bpc_assets_by_type_id": {999: [_bpc(501, runs=10)]},
              "bpo_assets_by_type_id": {**_SUB_PHASE1["bpo_assets_by_type_id"], 999: bpos}}
    plan_bpo = _planner(own_parent_blueprints=False).plan_chain([decision], phase1)
    assert plan_bpo.claim_parallel_blueprint(decision, 10, 10, max_runs=4, bpo_ok=False) is None
    assert plan_bpo.claim_parallel_blueprint(decision, 10, 10, max_runs=4, bpo_ok=True)["kind"] == "bpo"
