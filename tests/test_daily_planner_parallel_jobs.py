"""Parallel jobs of one top-level product: while the market has room for
another whole batch, a free blueprint of the same ME, a manufacturing slot and
the wallet allow it, the product gets another job. Fake data."""
from __future__ import annotations

from eve_online_industry_tracker.application.daily_planner.character_assigner import CharacterAssigner
from eve_online_industry_tracker.application.daily_planner.models import ChainPlan, ItemDecision
from eve_online_industry_tracker.application.daily_planner.wallet_budget import WalletBudget
from fakes import _Chars
from planner_skill_fakes import NO_SKILL_REQUIREMENTS

MAT = 34
M = 1_000_000


class _AdminStub:
    def get(self, section, key, default=None):
        return default


def _char(char_id, mfg_slots):
    skills = [{"skill_id": 0, "skill_name": "Mass Production", "group_name": "Production",
               "trained_skill_level": mfg_slots - 1}] if mfg_slots > 1 else []
    return {"character_id": char_id, "character_name": f"Pilot {char_id}", "skills": {"skills": skills, "total_sp": 0}}


def _missiles(room_runs, runs=10, type_id=100):
    """A 10-run batch of a product without components, on one owned blueprint at ME 10."""
    return ItemDecision(
        type_id=type_id, type_name=f"Product {type_id}", decision="build", decision_reason="Build: test",
        adjusted_score=1.0, absolute_profit_per_batch=5 * M, isk_per_hour=1.0, margin_pct=20.0,
        days_of_supply_current=1.0, effective_velocity=1.0, meta_group_id=1, pipeline_stage="manufacturing",
        capital_return_per_day=0.1, market_cap_runs=min(runs, room_runs), market_room_runs=room_runs,
        overview_row={
            "type_id": type_id, "quantity": runs * 100, "blueprint_type_id": type_id + 1,
            "manufacturing_job": {
                "runs": runs, "material_cost": 1.0 * M * runs, "total_cost": 1.0 * M * runs,
                "manufacturing_job_cost": 0.0,
                "materials": {str(MAT): {"type_id": MAT, "quantity": runs}},
                "job_segments": [{"runs": runs, "source": "owned_blueprint_copy", "item_id": 1,
                                  "blueprint_material_efficiency": 10, "blueprint_time_efficiency": 20}],
            },
        },
    )


class _Blueprints:
    """Stands in for ChainPlanner's ledger hook: hands out the given blueprints once each."""

    def __init__(self, *blueprints):
        self.free = list(blueprints)
        self.calls = []

    def __call__(self, decision, runs, material_efficiency, *, max_runs=None, bpo_ok=None):
        bound = runs if max_runs is None else max_runs
        self.calls.append((decision.type_id, runs, material_efficiency, bound))
        # Like the ledger hook: the fitting blueprint with the most runs.
        fits = [i for i, b in enumerate(self.free) if b.get("runs", runs) <= bound]
        if not fits:
            return None
        index = max(fits, key=lambda i: (self.free[i].get("runs", runs), -i))
        return {"runs": runs, **self.free.pop(index)}


def _assign(decisions, chars, blueprints, budget=None, sub_parents=frozenset()):
    plan = ChainPlan(decisions=decisions, claim_parallel_blueprint=blueprints,
                     sub_request_parent_type_ids=frozenset(sub_parents))
    return CharacterAssigner().assign(
        plan, [], _Chars(chars), _AdminStub(), flat_books({MAT: {"vwap_5d": 1.0 * M}}),
        blueprint_data=NO_SKILL_REQUIREMENTS, budget=budget,
    )


def _jobs(actions, type_id=100):
    return [a for a in actions if a.action_type == "manufacture" and a.type_id == type_id]


def test_room_for_three_more_batches_and_two_free_blueprints_gives_three_jobs():
    blueprints = _Blueprints({"item_id": 2, "owner_character_id": None}, {"item_id": 3, "owner_character_id": None})
    jobs = _jobs(_assign([_missiles(room_runs=40)], [_char(1, 5)], blueprints))
    assert len(jobs) == 3
    assert [j.runs for j in jobs] == [10, 10, 10]
    assert [j.blueprint_item_id for j in jobs[1:]] == [2, 3]
    assert all(j.materials == {MAT: 10} for j in jobs)
    assert "parallel job 2 of" in jobs[1].notes
    # Each extra job asks for a blueprint of the batch's runs at the batch's ME.
    assert blueprints.calls[0] == (100, 10, 10, 10)


def test_a_remnant_fills_the_room_left():
    blueprints = _Blueprints({"item_id": 2, "owner_character_id": None, "runs": 9})
    jobs = _jobs(_assign([_missiles(room_runs=19)], [_char(1, 5)], blueprints))
    assert [j.runs for j in jobs] == [10, 9]
    assert jobs[1].blueprint_item_id == 2 and jobs[1].materials == {MAT: 9}
    assert blueprints.calls[0] == (100, 10, 10, 9)


def test_no_extra_job_when_no_free_bpc_fits_the_room():
    blueprints = _Blueprints({"item_id": 2, "owner_character_id": None, "runs": 10})
    jobs = _jobs(_assign([_missiles(room_runs=19)], [_char(1, 5)], blueprints))
    assert len(jobs) == 1


def test_room_14_with_bpcs_of_10_and_4_gives_jobs_of_10_10_4():
    blueprints = _Blueprints({"item_id": 2, "owner_character_id": None, "runs": 4},
                             {"item_id": 3, "owner_character_id": None, "runs": 10})
    jobs = _jobs(_assign([_missiles(room_runs=24)], [_char(1, 5)], blueprints))
    assert [j.runs for j in jobs] == [10, 10, 4]
    assert [j.blueprint_item_id for j in jobs[1:]] == [3, 2]


def test_no_extra_job_without_a_free_blueprint():
    jobs = _jobs(_assign([_missiles(room_runs=100)], [_char(1, 5)], _Blueprints()))
    assert len(jobs) == 1


def test_no_extra_job_without_a_free_slot():
    blueprints = _Blueprints({"item_id": 2, "owner_character_id": None})
    jobs = _jobs(_assign([_missiles(room_runs=100)], [_char(1, 1)], blueprints))
    assert len(jobs) == 1


def test_a_product_with_components_gets_extra_jobs_that_buy_them():
    """Its components are sized for the first job; an extra job buys them
    (the producer prices them at the market, so the batch's profit stands)."""
    blueprints = _Blueprints({"item_id": 2, "owner_character_id": None})
    jobs = _jobs(_assign([_missiles(room_runs=100)], [_char(1, 5)], blueprints, sub_parents={100}))
    assert len(jobs) == 2
    assert "its components are sub-built with the first job's when a slot is free, else bought" in jobs[1].notes
    assert "components are sub-built" not in jobs[0].notes


def test_an_extra_job_beats_a_weaker_products_first_job():
    """Slots go by profit per slot-day: a second job of a 5M product before the first of a 1M one."""
    high = _missiles(room_runs=100, type_id=100)
    low = _missiles(room_runs=10, type_id=200)
    low.absolute_profit_per_batch = 1 * M
    for d in (high, low):
        d.overview_row["manufacturing_job"]["time_seconds"] = 3600.0
    blueprints = _Blueprints({"item_id": 2, "owner_character_id": None})
    actions = _assign([high, low], [_char(1, 2)], blueprints)
    assert len(_jobs(actions, 100)) == 2 and not _jobs(actions, 200)


def test_an_extra_job_cut_by_the_wallet_does_not_resize_the_first_jobs_components():
    from eve_online_industry_tracker.application.daily_planner.character_assigner import _BuildCharger
    seen = {}
    real = _BuildCharger.charge

    def spy(self, decision, action, batch_runs, *, extra=False, **kw):
        ok = real(self, decision, action, batch_runs, extra=extra, **kw)
        seen[extra] = dict(self.scale)
        return ok
    _BuildCharger.charge = spy
    try:
        blueprints = _Blueprints({"item_id": 2, "owner_character_id": None, "runs": 5})
        budget = WalletBudget(balance=15 * M, reserve_pct=0)   # 10M a batch: the extra job takes a 5-run BPC
        jobs = _jobs(_assign([_missiles(room_runs=100)], [_char(1, 5)], blueprints, budget=budget,
                             sub_parents={100}))
    finally:
        _BuildCharger.charge = real
    assert [j.runs for j in jobs] == [10, 5]
    assert seen[True] == {}


def test_extra_jobs_are_charged_to_the_wallet():
    blueprints = _Blueprints(*({"item_id": i, "owner_character_id": None} for i in range(2, 9)))
    budget = WalletBudget(balance=25 * M, reserve_pct=0)   # 10M a batch
    jobs = _jobs(_assign([_missiles(room_runs=100)], [_char(1, 9)], blueprints, budget=budget))
    # No third job cut to the 5M left: it would leave a 5-run remnant.
    assert [j.runs for j in jobs] == [10, 10]
    assert budget.spent == 20 * M


def test_the_wallet_left_picks_a_remnant_the_extra_job_uses_whole():
    blueprints = _Blueprints({"item_id": 2, "owner_character_id": None, "runs": 10},
                             {"item_id": 3, "owner_character_id": None, "runs": 10},
                             {"item_id": 4, "owner_character_id": None, "runs": 5})
    budget = WalletBudget(balance=25 * M, reserve_pct=0)
    jobs = _jobs(_assign([_missiles(room_runs=100)], [_char(1, 9)], blueprints, budget=budget))
    assert [(j.runs, j.blueprint_item_id) for j in jobs] == [(10, None), (10, 2), (5, 4)]
    assert "cut from" not in jobs[2].notes
    assert blueprints.calls[-1] == (100, 10, 10, 5)


def test_an_owner_bound_blueprint_is_installed_by_its_owner():
    blueprints = _Blueprints({"item_id": 2, "owner_character_id": 2})
    jobs = _jobs(_assign([_missiles(room_runs=20)], [_char(1, 5), _char(2, 5)], blueprints))
    assert len(jobs) == 2
    assert jobs[1].character_id == 2


def test_first_jobs_of_every_product_come_before_extra_jobs():
    """Breadth first: a lower product's first job is not pushed out by a higher product's extras."""
    high = _missiles(room_runs=100, type_id=100)
    low = _missiles(room_runs=10, type_id=200)
    low.capital_return_per_day = 0.05
    blueprints = _Blueprints({"item_id": 2, "owner_character_id": None})
    actions = _assign([high, low], [_char(1, 2)], blueprints)
    assert len(_jobs(actions, 100)) == 1 and len(_jobs(actions, 200)) == 1


# --- ChainPlanner's hook: a real free blueprint from the plan's ledger -----------

def _bpc(item_id, *, runs, me, owner=None):
    from types import SimpleNamespace
    return SimpleNamespace(type_id=999, item_id=item_id, is_blueprint_copy=True, blueprint_runs=runs,
                           blueprint_material_efficiency=me, blueprint_time_efficiency=20,
                           owner_character_id=owner)


def test_the_chain_planner_books_free_bpcs_of_the_batchs_me_and_runs_once_each():
    from test_chain_planner_keying import _SUB_PHASE1, _decision, _planner, _row
    row = _row(runs=10, blueprint_source_kind="owned_blueprint_copy",
               blueprint_copy={"item_id": 501},
               job_segments=[{"runs": 10, "source": "owned_blueprint_copy", "blueprint_item_id": 501,
                              "blueprint_material_efficiency": 10, "blueprint_time_efficiency": 20}],
               materials={"34": {"type_id": 34, "quantity": 10}})
    decision = _decision(row)
    phase1 = {**_SUB_PHASE1, "bpc_assets_by_type_id": {999: [
        _bpc(501, runs=10, me=10),   # the batch's own BPC
        _bpc(502, runs=10, me=10),   # free, the batch's runs, same ME
        _bpc(503, runs=10, me=8),    # other ME: other materials
        _bpc(504, runs=5, me=10),    # a remnant: only within a bound of 5
        _bpc(505, runs=10, me=10),   # in an active job
        _bpc(507, runs=20, me=10),   # more runs than the batch: cut, it would leave a remnant
    ]}, "busy_blueprint_item_ids": [505]}
    plan = _planner(own_parent_blueprints=False).plan_chain([decision], phase1)
    first = plan.claim_parallel_blueprint(decision, 10, 10)
    assert first == {"item_id": 502, "owner_character_id": None, "kind": "bpc", "runs": 10}
    assert plan.claim_parallel_blueprint(decision, 10, 10, max_runs=4) is None
    assert plan.claim_parallel_blueprint(decision, 10, 10, max_runs=5)["item_id"] == 504
    assert plan.claim_parallel_blueprint(decision, 10, 10) is None


def test_an_extra_job_grows_the_parents_components_for_the_sub_pass():
    """2026-11-24: the second Mobile Large Warp Disruptor II job bought its 14
    Mobile Large Warp Disruptor I while the first job's were sub-built. The
    re-size now gets the first job plus the extra job: scale 2.0."""
    seen = {}

    def resize(fallen, dropped=frozenset(), scale=None):
        seen["scale"] = dict(scale or {})
        return []

    blueprints = _Blueprints({"item_id": 2, "owner_character_id": None})
    decision = _missiles(room_runs=20)
    decision.overview_row["manufacturing_job"]["time_seconds"] = 3600.0   # ranked: an extra job before the sub pass
    plan = ChainPlan(decisions=[decision], claim_parallel_blueprint=blueprints,
                     sub_request_parent_type_ids=frozenset({100}), resize_sub_components=resize)
    CharacterAssigner().assign(
        plan, [], _Chars([_char(1, 5)]), _AdminStub(), flat_books({MAT: {"vwap_5d": 1.0 * M}}),
        blueprint_data=NO_SKILL_REQUIREMENTS, budget=WalletBudget(balance=1e12, reserve_pct=0),
    )
    assert seen["scale"] == {100: 2.0}


# --- the buy book at each job's final runs ------------------------------------------------

from functools import partial  # noqa: E402

from eve_online_industry_tracker.application.daily_planner.buy_exit import (  # noqa: E402
    BuyBookLedger,
    ExitSplit,
    planner_margin_ok,
)

TAX = 0.04


def on_book(book, *, runs=50, room_runs=None, unit_cost=1.0 * M, sell_net=1.35 * M):
    """_missiles of one unit a run, split over `book` (a plan ledger) and a sell order at sell_net."""
    d = _missiles(room_runs=room_runs or runs, runs=runs)
    d.overview_row["quantity"] = runs
    d.overview_row["manufacturing_job"]["total_cost"] = unit_cost * runs
    ledger = BuyBookLedger({100: book}, {})
    bound = {"unit_cost": unit_cost, "sales_tax": TAX, "keep": planner_margin_ok(10.0)}
    d.exit_peek, d.exit_take = partial(ledger.peek, 100, **bound), partial(ledger.take, 100, **bound)
    d.exit_split, d.sell_unit_net = d.exit_peek(runs), sell_net
    proceeds = d.exit_split.buy_net + d.exit_split.sell_units * sell_net
    d.absolute_profit_per_batch = proceeds - unit_cost * runs
    d.margin_pct = d.absolute_profit_per_batch / proceeds * 100
    return d, ledger


def test_a_parallel_job_gets_only_the_buy_units_left():
    d, ledger = on_book([(1.5 * M, 30, 1)], runs=20, room_runs=40)
    jobs = _jobs(_assign([d], [_char(1, 5)], _Blueprints({"item_id": 2, "owner_character_id": None})))
    assert [(j.runs, j.buy_exit_units, j.buy_exit_floor_price) for j in jobs] == [(20, 20, 1.5 * M), (20, 10, 1.5 * M)]
    assert "; sell 20 to buy orders down to 1,500,000.00 ISK; list 0 at the advised price" in jobs[0].notes
    assert "; sell 10 to buy orders down to 1,500,000.00 ISK; list 10 at the advised price" in jobs[1].notes
    assert jobs[0].estimated_profit_isk == pytest.approx(20 * 1.44 * M - 20 * M)
    assert jobs[1].estimated_profit_isk == pytest.approx(10 * 1.44 * M + 10 * 1.35 * M - 20 * M)
    assert ledger.books[100] == []


def test_a_parallel_job_without_buy_units_is_regated_on_its_own_margin():
    # 37 units to buy orders at a 30% margin, 13 to a sell order at 2%: the first job's blend passes,
    # an extra job of 50 would sell all at 2%.
    buy_net, sell_net = 100 / 0.7, 100 / 0.98
    d, ledger = on_book([(buy_net / (1 - TAX), 37, 1), (100.0, 100, 1)], runs=50, room_runs=100,
                        unit_cost=100.0, sell_net=sell_net)
    blueprints = _Blueprints({"item_id": 2, "owner_character_id": None})
    jobs = _jobs(_assign([d], [_char(1, 5)], blueprints))
    assert len(jobs) == 1 and (jobs[0].buy_exit_units, len(blueprints.free)) == (37, 1)
    assert "; sell 37 to buy orders down to 148.81 ISK; list 13 at the advised price" in jobs[0].notes


def test_a_row_without_a_buy_part_gets_no_note_and_an_unknown_book_its_reason():
    d, _ledger = on_book([], runs=10)
    [job] = _jobs(_assign([d], [_char(1, 5)], _Blueprints()))
    assert (job.buy_exit_units, job.buy_exit_floor_price) == (0, None)
    assert "buy orders" not in job.notes and "buy book" not in job.notes
    d, _ledger = on_book([], runs=10)
    unknown = BuyBookLedger({}, {100: "buy book unknown: HTTP 502"})
    d.exit_take = partial(unknown.take, 100, unit_cost=1.0 * M, sales_tax=TAX, keep=planner_margin_ok(10.0))
    [job] = _jobs(_assign([d], [_char(1, 5)], _Blueprints()))
    assert job.buy_exit_units is None   # unknown, not a known empty book
    assert "; buy book unknown: HTTP 502" in job.notes and "unknown: buy book" not in job.notes


def test_an_unknown_sell_price_or_batch_cost_is_no_book_reason():
    d, _ledger = on_book([], runs=10)
    d.exit_take = None
    d.exit_split = ExitSplit(0, 0.0, 0.0, None, 10, "sell price or batch cost unknown")
    [job] = _jobs(_assign([d], [_char(1, 5)], _Blueprints()))
    assert "; buy split unknown: sell price or batch cost unknown" in job.notes and "buy book" not in job.notes


def test_a_variant_row_gates_the_buy_orders_on_its_own_unit_cost():
    """A research-first variant builds from another row: 1.4M a unit leaves 1.5M buy orders (1.44M net)
    under the 10% margin, though the scored row's 1M passes them."""
    from eve_online_industry_tracker.application.daily_planner.character_assigner import _take_buy_exit
    from eve_online_industry_tracker.application.daily_planner.models import AssignedAction

    d, ledger = on_book([(1.5 * M, 30, 1)], runs=20)
    variant = {**d.overview_row, "manufacturing_job": {**d.overview_row["manufacturing_job"], "total_cost": 28 * M}}
    action = AssignedAction(type_id=100, type_name="P", action_type="manufacture", character_id=1, character_name="P",
                            quantity=20, runs=20, estimated_cost_isk=None, estimated_profit_isk=1.0,
                            estimated_completion=None, notes="Build")
    _take_buy_exit(d, action, variant)
    assert (action.buy_exit_units, action.buy_exit_floor_price, action.notes) == (0, None, "Build")
    assert ledger.books[100] == [(1.5 * M, 30, 1)]
    assert action.estimated_profit_isk == pytest.approx(20 * 1.35 * M - 28 * M)
    _take_buy_exit(d, action, d.overview_row)
    assert action.buy_exit_units == 20


import pytest  # noqa: E402
from pricing_fakes import flat_books
