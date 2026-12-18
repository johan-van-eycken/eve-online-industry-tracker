"""Sub-builds on free corp BPCs, when the component has no unclaimed corp BPO."""
from __future__ import annotations

from types import SimpleNamespace

from eve_online_industry_tracker.application.daily_planner import chain_planner
from test_chain_planner_keying import _SUB_PHASE1, _batch_materials, _bpo, _decision, _planner, _row
from test_daily_planner_budget_assignment import _assign, _char, _parent, _sub
from pricing_fakes import flat_books


def _bpc(item, runs, me=10, owner=None):
    return SimpleNamespace(type_id=888, item_id=item, is_blueprint_copy=True, blueprint_runs=runs,
                           blueprint_material_efficiency=me, blueprint_time_efficiency=20, character_id=owner)


def _chain(bpcs, *, bpos=None, busy=(), stock=None):
    # The parent needs 100 x 54321: 10 runs of blueprint 888 (10 per run).
    row = _row(materials=_batch_materials(**{"54321": 100}))
    phase1 = {**_SUB_PHASE1, "bpo_assets_by_type_id": bpos or {}, "bpc_assets_by_type_id": {888: bpcs},
              "busy_blueprint_item_ids": set(busy), "corp_material_stock": stock or {}}
    parent = _decision(row)
    return _planner().plan_chain([parent], phase1), parent


def _plan(bpcs, **kwargs):
    plan, parent = _chain(bpcs, **kwargs)
    return [d for d in plan.decisions if d.is_sub_component], parent


def test_a_component_with_only_corp_bpcs_is_sub_built_on_them_smallest_first():
    (sub,), _ = _plan([_bpc(3, 80), _bpc(1, 5), _bpc(2, 14)])
    jobs = sub.overview_row["sub_job_batches"]
    assert [(j["blueprint_item_id"], j["runs"], j["after_job"]) for j in jobs] == [(1, 5, None), (2, 5, None)]
    assert sub.overview_row["quantity_needed"] == 100


def test_a_free_bpo_is_preferred_over_bpcs():
    (sub,), _ = _plan([_bpc(1, 5)], bpos={888: [_bpo(888, me=10, te=20)]})
    assert all(j.get("blueprint_item_id") is None for j in sub.overview_row["sub_job_batches"])


def test_bpc_runs_that_do_not_cover_the_need_build_part_and_buy_the_rest():
    (sub,), parent = _plan([_bpc(1, 3)])
    assert sub.overview_row["quantity_needed"] == 30
    assert parent.overview_row["component_buy_reasons"][54321] == "component Widget partly bought: BPC runs cover 30 of 100"


def test_a_pilot_owned_bpc_is_not_used():
    subs, _ = _plan([_bpc(1, 80, owner=77)])
    assert subs == []


def test_a_bpc_in_a_running_job_is_not_used():
    subs, _ = _plan([_bpc(1, 80)], busy=[1])
    assert subs == []


def _recorded_ledgers(monkeypatch):
    ledgers = []

    class _Recorded(chain_planner.BlueprintLedger):
        def __init__(self, *args):
            super().__init__(*args)
            ledgers.append(self)

    monkeypatch.setattr(chain_planner, "BlueprintLedger", _Recorded)
    return ledgers


def test_a_resize_skips_a_bpc_another_owner_claimed(monkeypatch):
    ledgers = _recorded_ledgers(monkeypatch)
    plan, _ = _chain([_bpc(1, 5), _bpc(2, 14)])
    (ledger,) = ledgers
    assert ledger.claim_of(1)[0] == 54321 and ledger.claim_of(2)[0] == 54321
    # Between sizings another row's job takes item 1 (as the assigner or a re-plan does).
    ledger.transfer(1, 4242, "invention for Other (4242)")
    (sub,) = [d for d in plan.resize_sub_components(set()) if d.is_sub_component]
    assert [j["blueprint_item_id"] for j in sub.overview_row["sub_job_batches"]] == [2]
    # A second re-size re-books item 2 and still never item 1 (release + reclaim).
    (sub,) = [d for d in plan.resize_sub_components(set()) if d.is_sub_component]
    assert [j["blueprint_item_id"] for j in sub.overview_row["sub_job_batches"]] == [2]
    assert ledger.claim_of(1)[0] == 4242 and ledger.claim_of(2)[0] == 54321


def test_a_resize_frees_the_bpcs_it_no_longer_uses(monkeypatch):
    ledgers = _recorded_ledgers(monkeypatch)
    plan, _ = _chain([_bpc(1, 5), _bpc(2, 14)])
    (ledger,) = ledgers
    # Half the parent's batch: 50 units fit on item 1 alone, so item 2 is free again.
    (sub,) = [d for d in plan.resize_sub_components(set(), scale={12345: 0.5}) if d.is_sub_component]
    assert [j["blueprint_item_id"] for j in sub.overview_row["sub_job_batches"]] == [1]
    assert ledger.claim_of(2) is None
    # A parent the assigner drops takes no sub-build: its BPCs are free again.
    assert [d for d in plan.resize_sub_components(set(), dropped={12345}) if d.is_sub_component] == []
    assert ledger.claim_of(1) is None


def test_a_sub_job_on_a_bpc_records_its_item():
    sub = _sub()
    sub.overview_row["sub_job_batches"][0]["blueprint_item_id"] = 7
    actions = _assign([_parent(), sub], [_char(1, mfg_slots=2)], None)
    (job,) = [a for a in actions if a.action_type == "sub_manufacture"]
    assert job.blueprint_item_id == 7 and "on BPC item 7" in job.notes


def test_a_bpc_with_more_runs_than_one_job_allows_makes_one_job_and_the_rest_is_bought():
    # Blueprint 888 allows at most 4 runs per job: the 9-run BPC makes one 4-run job.
    data = {**_SUB_PHASE1["blueprint_data"], 888: {**_SUB_PHASE1["blueprint_data"][888], "max_production_limit": 4}}
    row = _row(materials=_batch_materials(**{"54321": 100}))
    phase1 = {**_SUB_PHASE1, "bpo_assets_by_type_id": {}, "bpc_assets_by_type_id": {888: [_bpc(1, 9)]},
              "blueprint_data": data}
    parent = _decision(row)
    (sub,) = [d for d in _planner().plan_chain([parent], phase1).decisions if d.is_sub_component]
    assert [(j["blueprint_item_id"], j["runs"]) for j in sub.overview_row["sub_job_batches"]] == [(1, 4)]
    assert sub.overview_row["quantity_needed"] == 40
    assert parent.overview_row["component_buy_reasons"][54321] == "component Widget partly bought: BPC runs cover 40 of 100"


def test_a_partly_covered_component_buys_only_what_the_bpc_runs_do_not_cover():
    from eve_online_industry_tracker.application.daily_planner.shopping_list_builder import ShoppingListBuilder
    from fakes import _Admin, _NoBlueprints

    plan, _ = _chain([_bpc(1, 7)])  # 70 of the 100 units
    actions = _assign(plan.decisions, [_char(1, mfg_slots=2)], None, plan=plan)
    assert sum(a.quantity for a in actions if a.action_type == "sub_manufacture") == 70
    items = ShoppingListBuilder().build(
        assigned_actions=actions, corp_assets=[], material_books=flat_books(_SUB_PHASE1["market_depth_cache"]),
        admin_settings=_Admin(), blueprint_data=_SUB_PHASE1["blueprint_data"], meta_resolver=_NoBlueprints(),
    )
    assert sum(i.quantity for i in items if i.type_id == 54321) == 30


_WHY = "component Widget bought: "


def test_a_manufacturable_component_without_any_blueprint_says_so():
    _subs, parent = _plan([])
    assert parent.overview_row["component_buy_reasons"][54321] == _WHY + "no blueprint owned"


def test_a_raw_material_stays_silent():
    row = _row(materials=_batch_materials(**{"34": 5}))
    parent = _decision(row)
    _planner().plan_chain([parent], {**_SUB_PHASE1, "bpo_assets_by_type_id": {}})
    assert 34 not in (parent.overview_row.get("component_buy_reasons") or {})


def test_only_a_pilots_blueprint_says_its_output_would_not_reach_corp_stock():
    _subs, parent = _plan([_bpc(1, 80, owner=77)])
    assert parent.overview_row["component_buy_reasons"][54321] == (
        _WHY + "only character 77's blueprint; its output would not reach corp stock")


def test_blueprints_in_running_jobs_say_so():
    _subs, parent = _plan([_bpc(1, 80)], busy=[1])
    assert parent.overview_row["component_buy_reasons"][54321] == _WHY + "its blueprints are in running industry jobs"


def test_bpcs_with_unknown_me_are_bought_with_a_reason():
    _subs, parent = _plan([_bpc(1, 80, me=None)])
    assert parent.overview_row["component_buy_reasons"][54321] == _WHY + "the ME of its BPCs is unknown"


def test_a_component_corp_stock_covers_gets_no_reason():
    _subs, parent = _plan([], stock={54321: 100})
    assert 54321 not in parent.overview_row["component_buy_reasons"]


def test_the_pilot_is_named_in_the_persisted_reason():
    from eve_online_industry_tracker.application.daily_planner import character_assigner as ca
    decision = SimpleNamespace(decision_reason="build", overview_row={"component_buy_reasons": {
        54321: _WHY + "only character 77's blueprint; its output would not reach corp stock"}})
    action = SimpleNamespace(materials={54321: 1}, notes="Build")
    ca._component_buy_reasons(decision, action, [{"character_id": 77, "character_name": "Duke X1"}])
    assert "only Duke X1's blueprint" in decision.decision_reason and "only Duke X1's blueprint" in action.notes


def test_ahead_skips_bpcs_claimed_by_todays_sub_builds():
    # Today's sub-build holds both BPCs: the next batch has none left to build on.
    plan, _ = _chain([_bpc(1, 5), _bpc(2, 14)])
    assert plan.plan_ahead_sub_builds({12345}, set()) == []


def test_a_bpc_booked_for_an_ahead_or_stock_job_survives_a_resize(monkeypatch):
    ledgers = _recorded_ledgers(monkeypatch)
    plan, _ = _chain([_bpc(1, 5), _bpc(2, 14)])
    (ledger,) = ledgers
    (sub,) = [d for d in plan.resize_sub_components(set(), scale={12345: 0.5}) if d.is_sub_component]
    assert ledger.claim_of(2) is None
    assert plan.claim_sub_blueprint(sub, 2)
    # A full-size re-size (or a re-plan's free_bpcs) no longer sees item 2 as free.
    (sub,) = [d for d in plan.resize_sub_components(set()) if d.is_sub_component]
    assert [j["blueprint_item_id"] for j in sub.overview_row["sub_job_batches"]] == [1]
    assert ledger.claim_of(2) is not None
