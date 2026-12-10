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


def test_parallel_claim_takes_a_remnant_within_the_bound():
    plan, decision = _plan(_bpc(502, runs=10), _bpc(504, runs=4))
    assert plan.claim_parallel_blueprint(decision, 10, 10, max_runs=4) == {
        "item_id": 504, "owner_character_id": None, "kind": "bpc", "runs": 4}
