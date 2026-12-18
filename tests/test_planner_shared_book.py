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
from test_daily_planner_budget_assignment import _AdminStub, _char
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


def _plan(decisions, books):
    svc = DailyPlannerService(
        industry_service=SimpleNamespace(), corporations_service=SimpleNamespace(),
        characters_service=_Chars([_char(1, mfg_slots=4)]), sales_history_service=SimpleNamespace(),
        market_pricing_service=SimpleNamespace(), repo=SimpleNamespace(), admin_settings=_StockAdmin(),
        session_provider=SimpleNamespace(),
    )
    phase1 = {
        "wallet_budget": WalletBudget(balance=1e12, reserve_pct=0), "corp_material_stock": {},
        "industry_jobs": [], "material_books": books, "market_depth_cache": {},
        "blueprint_data": NO_SKILL_REQUIREMENTS, "corp_assets": [],
        "bpo_assets_by_type_id": {}, "bpc_assets_by_type_id": {},
    }
    chain = ChainPlan(decisions=decisions)
    assigned = svc._phase_6_assign(chain, phase1)
    phase1["blueprint_data"] = {}
    rows = svc._phase_8_actions(assigned, svc._phase_7_shopping(assigned, phase1), phase1, chain)
    actions = [{"action_type": r.action_type, "status": "pending", "estimated_cost_isk": r.estimated_cost_isk,
                "estimated_job_fee_isk": r.estimated_job_fee_isk} for r in rows]
    return SimpleNamespace(actions=actions, fees=sum(a["estimated_job_fee_isk"] or 0.0 for a in actions),
                           ledger_spent=sum(svc._character_assigner.material_ledger.spent.values()))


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


def test_a_line_quantity_the_ledger_did_not_buy_warns_and_costs_its_average(caplog):
    ledger = MaterialBookLedger(BOOKS)
    ledger.take(34, 120)
    (line,) = _shopping([_job("A", 60)], ledger)
    assert line.estimated_total == pytest.approx(60 * 1240.0 / 120)
    assert any(r.levelno == logging.WARNING and "34" in r.getMessage() for r in caplog.records)


def test_without_a_ledger_each_line_walks_the_untouched_book():
    (line,) = _shopping([_job("A", 120)], None)
    assert line.estimated_total == pytest.approx(1240.0)
