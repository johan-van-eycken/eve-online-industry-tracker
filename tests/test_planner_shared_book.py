"""The daily plan shares one Jita 4-4 sell book: each purchase continues where
the previous one stopped, in the order the wallet is charged."""
from __future__ import annotations

import logging
from types import SimpleNamespace

import pytest

from eve_online_industry_tracker.application.daily_planner.character_assigner import CharacterAssigner
from eve_online_industry_tracker.application.daily_planner.material_reprice import reprice_at_planner_prices
from eve_online_industry_tracker.application.daily_planner.models import AssignedAction, ChainPlan
from eve_online_industry_tracker.application.daily_planner.service import DailyPlannerService
from eve_online_industry_tracker.application.daily_planner.shopping_list_builder import (
    ShoppingListBuilder, book_cost,
)
from eve_online_industry_tracker.application.daily_planner.wallet_budget import StockLedger, WalletBudget
from eve_online_industry_tracker.application.industry import overview_row as orow
from eve_online_industry_tracker.application.market_pricing.price_policy import (
    MaterialBookLedger, SellBook, material_buy_price,
)
from fakes import _Admin, _Chars, _NoBlueprints
from planner_skill_fakes import NO_SKILL_REQUIREMENTS
from streamlit_ui.components.daily_planner.status_bar import compute_capital_reserved
from test_daily_planner_budget_assignment import COMP, SUB_INPUT, _AdminStub, _char, _sub
from test_daily_planner_budget_assignment import _parent as _budget_parent
from test_daily_planner_wallet_invariant import _StockAdmin

#: 100 units at 10, then 1000 at 12.
BOOK = SellBook(((10.0, 100), (12.0, 1000)), None, None, None)
BOOKS = {34: BOOK}


class _Recording(WalletBudget):
    """A wallet that remembers each charge, in order."""

    def __init__(self, balance=1e12):
        super().__init__(balance=balance, reserve_pct=0)
        self.charges: list[float] = []

    def charge(self, amount):
        ok = super().charge(amount)
        if ok:
            self.charges.append(amount)
        return ok


def _parent(name, mat, type_id=None):
    decision = _budget_parent(type_id=type_id or 100 + ord(name), runs=30, materials=mat)
    decision.type_name = name
    return decision


def _ahead_sub(mat):
    return SimpleNamespace(
        type_id=54321, type_name="Ahead", decision_reason="Sub-manufacture ahead",
        overview_row={
            "blueprint_type_id": 888, "sub_seconds_per_run": 1.0, "market_buy_cost": 1e9,
            "sub_job_batches": [{"runs": 10, "output": 10, "quantity": 10, "materials": dict(mat),
                                 "cost": 1.0, "fee": 0.0, "after_job": None}],
        },
    )


def _assign(decisions, ahead=None, budget=None, books=BOOKS, assigner=None):
    budget = budget or _Recording()
    plan = ChainPlan(decisions=decisions,
                     plan_ahead_sub_builds=(lambda built, busy: [ahead]) if ahead is not None else None)
    actions = (assigner or CharacterAssigner()).assign(
        plan, [], _Chars([_char(1, mfg_slots=4)]), _AdminStub(), books,
        blueprint_data=NO_SKILL_REQUIREMENTS, budget=budget,
    )
    return actions, budget


def _charged_material_cost(result):
    """{job name: what the wallet was charged for it} (the fixtures have no fees)."""
    actions, budget = result
    jobs = [a for a in actions if a.action_type in ("manufacture", "sub_manufacture")]
    assert len(jobs) == len(budget.charges)
    return {a.type_name: charge for a, charge in zip(jobs, budget.charges)}


def _assign_twice(decisions):
    assigner = CharacterAssigner()
    _assign(decisions, assigner=assigner)
    return _assign([_parent("A", mat={34: 60})], assigner=assigner)


def test_two_jobs_of_one_material_share_the_book_in_charge_order():
    charged = _charged_material_cost(_assign([_parent("A", mat={34: 60}), _parent("B", mat={34: 60})]))
    assert charged == {"A": 600.0, "B": pytest.approx(40 * 10 + 20 * 12)}


def test_a_build_ahead_job_takes_from_the_same_book():
    charged = _charged_material_cost(_assign([_parent("A", mat={34: 60})], ahead=_ahead_sub(mat={34: 60})))
    assert sum(charged.values()) == pytest.approx(600 + 640)


def test_a_replan_pass_starts_from_the_full_book():
    assert _charged_material_cost(_assign_twice([_parent("A", mat={34: 60}), _parent("B", mat={34: 60})]))["A"] == 600.0


def test_the_deeper_levels_cut_the_later_job_for_the_wallet():
    # 1000 ISK: A takes 600; B's 60 units would cost 640, so B is cut to the 40 units at 10 (20 runs).
    actions, budget = _assign([_parent("A", mat={34: 60}), _parent("B", mat={34: 60})], budget=_Recording(1000))
    b = next(a for a in actions if a.type_name == "B")
    assert b.runs == 20 and "cut from 30 to 20 runs: wallet" in b.notes
    assert budget.spent == pytest.approx(1000.0)


def _plan(decisions, books, *, ahead=None, stock=None, claim=None):
    svc = DailyPlannerService(
        industry_service=SimpleNamespace(), corporations_service=SimpleNamespace(),
        characters_service=_Chars([_char(1, mfg_slots=4)]), sales_history_service=SimpleNamespace(),
        market_pricing_service=SimpleNamespace(), repo=SimpleNamespace(), admin_settings=_StockAdmin(),
        session_provider=SimpleNamespace(),
    )
    phase1 = {
        "wallet_budget": WalletBudget(balance=1e12, reserve_pct=0), "corp_material_stock": dict(stock or {}),
        "industry_jobs": [], "material_books": books, "market_depth_cache": {},
        "blueprint_data": NO_SKILL_REQUIREMENTS,
        "corp_assets": [{"type_id": t, "quantity": q} for t, q in (stock or {}).items()],
        "bpo_assets_by_type_id": {}, "bpc_assets_by_type_id": {},
    }
    svc._meta_resolver = _NoBlueprints()
    chain = ChainPlan(decisions=decisions, claim_sub_blueprint=claim,
                      plan_ahead_sub_builds=(lambda built, busy: [ahead]) if ahead is not None else None)
    assigned = svc._phase_6_assign(chain, phase1)
    phase1["blueprint_data"] = {}
    rows = svc._phase_8_actions(assigned, svc._phase_7_shopping(assigned, phase1), phase1, chain)
    actions = [{"action_type": r.action_type, "status": "pending", "estimated_cost_isk": r.estimated_cost_isk,
                "estimated_job_fee_isk": r.estimated_job_fee_isk} for r in rows]
    ledger = svc._character_assigner.material_ledger
    return SimpleNamespace(actions=actions, fees=sum(a["estimated_job_fee_isk"] or 0.0 for a in actions),
                           ledger_spent=sum(ledger.spent.values()), ledger=ledger, assigned=assigned,
                           wallet_spent=phase1["wallet_budget"].spent)


def test_capital_reserved_equals_the_wallet_material_charge():
    plan = _plan([_parent("A", mat={34: 60}), _parent("B", mat={34: 60})], books={34: BOOK})
    assert plan.ledger_spent == pytest.approx(1240.0)
    assert compute_capital_reserved(plan.actions).total - plan.fees == pytest.approx(plan.ledger_spent)


def _row_priced_by_overview(book, buy):
    price = material_buy_price(buy, book).unit_price
    line = {"type_id": 34, "type_name": "Tritanium", "quantity": buy, "take_quantity": 0, "buy_quantity": buy,
            "unit_price": price, "buy_unit_price": price, "line_total": price * buy}
    return {"type_id": 100, "type_name": "Thing", "quantity": 1, "net_proceeds": 2000.0,
            "manufacturing_job": {"runs": 1, "material_cost": price * buy, "total_cost": price * buy,
                                  "procurement_materials": {"34": line}, "materials": {"34": dict(line)}}}


def test_the_reprice_check_is_zero_on_the_overview_book_and_logged(caplog):
    caplog.set_level(logging.INFO)
    rows = [_row_priced_by_overview(BOOK, buy=60)]
    reprice_at_planner_prices(rows, {34: BOOK})
    assert orow.get_manufacturing_job(rows[0])["material_reprice_delta"] == 0.0
    assert "material re-price check: 0 row(s) moved" in caplog.text


def test_a_row_the_fresher_book_moves_over_2_percent_is_a_warning(caplog):
    caplog.set_level(logging.INFO)
    rows = [_row_priced_by_overview(BOOK, buy=60)]
    reprice_at_planner_prices(rows, {34: SellBook(((11.0, 100),), None, None, None)})
    assert orow.get_manufacturing_job(rows[0])["material_reprice_delta"] == pytest.approx(60.0)
    assert "material re-price check: 1 row(s) moved, largest 10.0% (Thing)" in caplog.text
    assert any(r.levelno == logging.WARNING and "Thing" in r.getMessage() for r in caplog.records)


def test_book_cost_walks_the_untouched_book_and_is_none_when_unknown():
    assert book_cost(BOOKS, 34, 120) == pytest.approx(100 * 10 + 20 * 12)
    assert book_cost(BOOKS, 35, 1) is None


def test_purchase_cost_buys_only_the_gap_after_stock_and_takes_on_commit():
    ledger, books = StockLedger({34: 20}), MaterialBookLedger(BOOKS)

    def buy(type_id, gap, commit):
        quote = (books.take if commit else books.peek)(type_id, gap)
        return None if quote.unit_price is None else quote.unit_price * gap

    assert ledger.purchase_cost({34: 80}, buy, commit=False) == pytest.approx(600.0)
    assert books.spent == {}
    assert ledger.purchase_cost({34: 80, 35: 1}, buy, commit=True) is None
    assert books.spent == {} and ledger.available(34) == 20  # an unknown price buys nothing
    assert ledger.purchase_cost({34: 80}, buy, commit=True) == pytest.approx(600.0)
    assert books.bought == {34: 60.0} and ledger.available(34) == 0


def _job(name, quantity):
    return AssignedAction(
        type_id=hash(name) % 1000 + 1000, type_name=name, action_type="manufacture", character_id=1,
        character_name="P", quantity=1, runs=1, estimated_cost_isk=None, estimated_profit_isk=None,
        estimated_completion=None, notes=None, materials={34: quantity})


def _shopping(actions, ledger):
    return ShoppingListBuilder().build(
        assigned_actions=actions, corp_assets=[], material_books=BOOKS, admin_settings=_Admin(),
        blueprint_data={}, meta_resolver=_NoBlueprints(), ledger=ledger)


def test_the_shopping_list_costs_what_the_ledger_spent():
    ledger = MaterialBookLedger(BOOKS)
    ledger.take(34, 60)
    ledger.take(34, 60)
    (line,) = _shopping([_job("A", 60), _job("B", 60)], ledger)
    assert line.quantity == 120 and line.estimated_total == pytest.approx(1240.0)


def test_a_buffer_the_charge_bought_is_in_the_lines_cost(caplog):
    ledger = MaterialBookLedger(BOOKS)
    ledger.take(34, 120)
    (line,) = _shopping([_job("A", 60)], ledger)
    assert line.estimated_total == pytest.approx(1240.0)
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


def test_lines_that_buy_more_than_the_charge_warn_and_pay_the_next_levels(caplog):
    ledger = MaterialBookLedger(BOOKS)
    ledger.take(34, 60)
    (line,) = _shopping([_job("A", 120)], ledger)
    assert line.estimated_total == pytest.approx(600 + 40 * 10 + 20 * 12)
    assert any(r.levelno == logging.WARNING and "34" in r.getMessage() for r in caplog.records)


def test_without_a_ledger_each_line_walks_the_untouched_book():
    (line,) = _shopping([_job("A", 120)], None)
    assert line.estimated_total == pytest.approx(1240.0)


#: The sub's input: 60 units at 1, then 2 ISK.
SUB_BOOK = SellBook(((1.0, 60), (2.0, 10**9)), None, None, None)


def _sub_plan(**kw):
    parent = _parent("A", mat={SUB_INPUT: 50, COMP: 10})
    sub = _sub(need=10, parents=(int(parent.type_id),), run_cost=10.0)   # 8 SUB_INPUT and a 2 ISK fee a run
    return _plan([parent, sub], books={SUB_INPUT: SUB_BOOK, 34: BOOK}, **kw)


def test_a_sub_builds_inputs_walk_the_book_after_the_parents():
    plan = _sub_plan()
    assert [a.action_type for a in plan.assigned] == ["manufacture", "sub_manufacture"]
    # 50 for the parent, 80 for the sub's 10 runs, 1 rounding unit: 60 at 1, 71 at 2; plus the sub's 20 ISK of fees.
    assert plan.ledger.bought == {SUB_INPUT: 131.0}
    assert plan.wallet_spent == pytest.approx(60 + 71 * 2 + 20)


def test_capital_reserved_equals_the_charge_with_a_sub_build_and_an_ahead_job_on_stock(caplog):
    plan = _sub_plan(ahead=_ahead_sub(mat={34: 60}), stock={34: 30})
    assert plan.ledger.bought == {SUB_INPUT: 131.0, 34: 30.0}   # the ahead job draws the 30 in stock first
    assert compute_capital_reserved(plan.actions).total == pytest.approx(plan.wallet_spent)
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING and "wallet charge bought" in r.getMessage()]


def test_a_failed_bpc_claim_on_the_ahead_path_takes_nothing():
    ahead = _ahead_sub(mat={34: 60})
    ahead.overview_row["sub_job_batches"][0]["blueprint_item_id"] = 7
    plan = _plan([_parent("A", mat={35: 1})], books={34: BOOK, 35: BOOK}, ahead=ahead, claim=lambda sub, item: False)
    assert 34 not in plan.ledger.bought and plan.wallet_spent == pytest.approx(10.0)


def test_a_charge_for_a_type_without_a_line_gets_its_own_line():
    # The wallet paid for 5 of type 35 that no job line lists: Capital Reserved must still hold it.
    ledger = MaterialBookLedger({**BOOKS, 35: SellBook(((7.0, 50),), None, None, None)})
    ledger.take(34, 60)
    ledger.take(35, 5)
    lines = _shopping([_job("A", 60)], ledger)
    assert sorted((line.type_id, line.quantity, line.estimated_total) for line in lines) == pytest.approx(
        [(34, 60, 600.0), (35, 5, 35.0)])
    assert sum(line.estimated_total for line in lines) == pytest.approx(sum(ledger.spent.values()))


def test_extra_units_past_an_emptied_book_cost_its_last_ask():
    ledger = MaterialBookLedger({34: SellBook(((10.0, 100),), None, None, None)})
    ledger.take(34, 100)
    (line,) = _shopping([_job("A", 120)], ledger)
    assert line.estimated_total == pytest.approx(100 * 10 + 20 * 10)


def test_an_unlisted_charge_for_an_invention_input_is_an_invention_input_line():
    # The stock covers the invent's 2 decryptors on the list, but the wallet charge bought 2 anyway.
    invent = AssignedAction(type_id=5, type_name="Thing II", action_type="invent", character_id=1, character_name="P",
                            quantity=None, runs=2, estimated_cost_isk=None, estimated_profit_isk=None,
                            estimated_completion=None, notes=None, decryptor_type_id=34201)
    ledger = MaterialBookLedger({34201: SellBook(((7.0, 50),), None, None, None)})
    ledger.take(34201, 2)
    (line,) = ShoppingListBuilder().build(
        assigned_actions=[invent], corp_assets=[SimpleNamespace(type_id=34201, quantity=2)], material_books={},
        admin_settings=_Admin(), blueprint_data={}, meta_resolver=_NoBlueprints(), ledger=ledger)
    assert (line.type_id, line.shopping_category, line.estimated_total) == (34201, "invention_input", 14.0)


def test_an_unlisted_charge_for_a_stock_job_input_is_a_component_stock_line():
    # The stock covers the stock job's 5 Tritanium on the list, but the wallet charge bought 5 anyway.
    stock_job = _job("Stock", 5)
    stock_job.for_stock = True
    ledger = MaterialBookLedger(BOOKS)
    ledger.take(34, 5)
    (line,) = ShoppingListBuilder().build(
        assigned_actions=[stock_job], corp_assets=[SimpleNamespace(type_id=34, quantity=5)], material_books={},
        admin_settings=_Admin(), blueprint_data={}, meta_resolver=_NoBlueprints(), ledger=ledger)
    assert (line.type_id, line.shopping_category) == (34, "component_stock")
