"""CharacterAssigner — Phase 6: assign planned jobs to characters.

Every job goes only to a pilot whose loaded skills meet the SDE skills of
its activity (manufacturing or reaction, copying, ME / TE research; invention
checks its own required levels): _SkillGate. A pilot whose skills are not
loaded never qualifies. No pilot qualifying: no job, and the row's reason
names the missing skills with the best pilot's level.

Priority rules, among the qualifying pilots:
  1. Manufacturing / sub-manufacture → character with most free manufacturing slots
  2. Invention → free research slot + highest invention skill factor for the
     item's own skills (the producer's invention_chance); a row without
     them falls back to the generic science skill sum
  3. Copy → character with most free research slots
  4. ME/TE research → character with most free research slots
"""
from __future__ import annotations

import copy
import dataclasses
import logging
import math
import re
from datetime import datetime, timedelta
from collections.abc import Callable, Iterable
from typing import Any

from eve_online_industry_tracker.infrastructure.sde.blueprints import reduced_batch_quantity
from eve_online_industry_tracker.application.daily_planner.values import attr as _job_attr, utc_now as _now
from eve_online_industry_tracker.application.daily_planner.assigned_invention import (
    assigned_invention,
    assigned_invention_lanes,
    invention_probability_floor,
)
from eve_online_industry_tracker.application.daily_planner import blueprint_stock as _stock
from eve_online_industry_tracker.application.daily_planner import component_stock
from eve_online_industry_tracker.application.daily_planner import research_first
from eve_online_industry_tracker.application.daily_planner.blueprint_ledger import BlueprintLedger
from eve_online_industry_tracker.application.daily_planner.chain_planner import (
    NOT_BUILT_STAGE,
    _copy_seconds,
    _max_runs_per_job,
    build_invention_source_index,
    build_product_to_blueprint_index,
)
from eve_online_industry_tracker.application.daily_planner.input_row import require_batch_runs
from eve_online_industry_tracker.application.daily_planner.admin_setting import (
    planner_setting as _adm,
    schema_default,
)
from eve_online_industry_tracker.application.daily_planner.item_decision_engine import (
    DAY_SECONDS,
    batch_fraction as _batch_fraction,
    check_deadlines,
    day_sized_runs,
    exit_at,
    profit_at,
    slot_day_profit as _slot_day_profit,
)
from eve_online_industry_tracker.application.daily_planner.models import AssignedAction, ItemDecision
from eve_online_industry_tracker.application.daily_planner.shopping_list_builder import (
    action_material_needs,
    book_cost,
    build_invention_source_index,
    invention_input_needs,
)
from eve_online_industry_tracker.application.daily_planner.wallet_budget import (
    StockLedger,
    WalletBudget,
    max_affordable_runs,
)
from eve_online_industry_tracker.application.industry import overview_row as orow
from eve_online_industry_tracker.application.industry.research_time import (
    manufacturing_skill_time_multiplier,
    research_skill_time_multiplier,
)
from eve_online_industry_tracker.application.market_pricing.price_policy import MaterialBookLedger
# The slot model and skill readers are shared with the producer's parallel
# invention lanes, so both count the same slots.
from eve_online_industry_tracker.application.industry.character_slots import (
    MFG_SLOT_SKILLS,
    activity_skill_requirements,
    meets_skill_levels,
    required_skill_levels,
    research_slot_capacity,
    skill_shortfall,
    skill_levels_by_id,
    skill_levels_by_name,
    skills_loaded as _skills_loaded,
    slot_capacity as _slot_capacity,
)
from eve_online_industry_tracker.application.industry.invention_model import (
    InventionSkillSet,
    can_run_invention,
    invention_skill_factor,
    required_invention_skill_levels,
)

logger = logging.getLogger(__name__)

#: On the copy / invent actions of a row that cannot manufacture yet.
NO_MANUFACTURE_NOTE = "no manufacture until a T2 BPC exists"
#: Why a row gets no invent action today.
NO_FREE_RESEARCH_SLOT_REASON = "no free research slot today"
NO_FREE_SKILLED_INVENTOR_REASON = "no free pilot with the invention skills"

# EVE activity IDs (domain.industry_activities)
from eve_online_industry_tracker.domain.industry_activities import (  # noqa: E402
    ACTIVITY_COPYING,
    ACTIVITY_INVENTION,
    ACTIVITY_MANUFACTURING,
    ACTIVITY_ME_RESEARCH as ACTIVITY_RESEARCHING_ME,
    ACTIVITY_TE_RESEARCH as ACTIVITY_RESEARCHING_TE,
)

# Fallback inventor ranking for a row without the producer's invention skills.
SCIENCE_SKILLS = ("Science", "Advanced Industry", "Metallurgy", "Research")


#: A swap needs a whole BPC of at least this share of the runs that fit (user ruling 2026-12-10).
WHOLE_BPC_MIN_SHARE = 0.75

class CharacterAssigner:
    """Phase 6: skill-aware job-to-character assignment."""

    _MFG_ACTIONS = ("manufacture", "sub_manufacture")
    _RESEARCH_ACTIONS = ("invent", "copy", "me_research", "te_research")

    #: Per pilot after the last assign: {char_id: {"character_name", "manufacturing",
    #: "science" (slots left), "manufacturing_reason" / "science_reason" (why
    #: those slots are left, else None)}}.
    free_slots_after: dict[int, dict[str, Any]] = {}

    def assign(
        self,
        chain_plan: Any,                     # ChainPlan
        industry_jobs: list[Any],            # active corp + character industry jobs
        characters_service: Any,             # CharactersService
        admin_settings: Any,
        material_books: dict[int, Any] | None = None,
        *,
        blueprint_data: Any,
        # shortcut: None = unlimited for the 57 existing test calls; the service always passes a budget
        budget: WalletBudget | None = None,
        corp_material_stock: dict[int, int] | None = None,
        blueprint_stock: dict[str, Any] | None = None,
        regular_products: set[int] | None = None,
        war_gate: Any = None,
    ) -> list[AssignedAction]:
        """Return list of AssignedAction for all planned jobs.

        material_books: phase 1's Jita 4-4 sell books. Every purchase of the
        run takes from one shared copy (_BuildCharger.books, after the run
        material_ledger) in the order the wallet is charged; pricing without
        buying (ranking, invention inputs) walks the untouched books.
        blueprint_data: phase 1's SDE blueprint map
        (get_blueprint_manufacturing_data): the skills each job's activity
        requires (_SkillGate). Required: no caller may skip the check.
        budget: the corp wallet left for jobs. Each manufacture is charged
        its install fee plus the inputs to buy after `corp_material_stock`
        (consumed in assignment order), its runs cut to what is affordable
        (_BuildCharger).
        blueprint_stock: phase 1's blueprint indexes and the two stock
        minimums, for the stock pass (_stock_pass); None skips it.
        regular_products: the products built often enough to keep one batch
        of their components in corp stock (ChainPlan.plan_stock_sub_builds),
        on the manufacturing slots the ahead pass leaves; None or empty skips it.
        war_gate: war_cutoff.WarGate; every new job it holds back (it would end after a war-exposed
        structure's cutoff) is not planned. None: no war check."""
        now = _now()
        self._war_gate = war_gate
        self.free_slots_after = {}
        self.slot_order = None
        self.material_ledger = None
        self._charger = None
        self.science_drops = []
        self._stock_drops: list[dict[str, Any]] = []

        # Build character capability map
        characters = self._get_characters(characters_service)
        if not characters:
            logger.warning("CharacterAssigner: no characters available")
            return []

        char_slots = self._compute_available_slots(characters, industry_jobs, now)
        skill_gate = _SkillGate(blueprint_data, char_slots)
        # The producer's floor, so an assigned pilot's chance is floored the same way.
        probability_floor = invention_probability_floor(admin_settings)
        assigned_actions: list[AssignedAction] = []

        # Two passes: every top-level item first (highest score first), then
        # sub-components. A sub-component's quantity is its parents' need, so
        # it must never take a slot ahead of a parent. Slots only decrease, so
        # a parent left without a slot leaves none for its components either.
        build_decisions = [d for d in chain_plan.decisions if d.decision in ("build", "pause")]
        top_level = [d for d in build_decisions if not d.is_sub_component]
        # {type_id: runs} of the BPO batches sized to whole days of job time.
        with_subs = {int(t) for t in getattr(chain_plan, "sub_request_parent_type_ids", None) or ()}
        self._with_subs = with_subs
        max_job_days = int(_adm(admin_settings, "planner_max_job_days") or schema_default(
            "daily_planner", "planner_max_job_days"))
        check_hour = int(_adm(admin_settings, "planner_daily_check_hour") or schema_default(
            "daily_planner", "planner_daily_check_hour"))
        deadlines = check_deadlines(now, check_hour, max_job_days)
        self._deadlines = deadlines
        self._day_runs = {
            int(d.type_id): runs for d in top_level
            if (runs := _day_sized_batch(d, with_subs, deadlines)) is not None
        }
        # Order by profit per share of the two limits a job uses: its slot-days
        # of the free slots, and its capital for the days it takes to sell of
        # budget x max days to sell. Plenty of money: the slots decide (profit
        # per slot-day); a short wallet: a batch that ties capital up for
        # weeks drops (plan 40: R-O Trigger, 10% and 42 days, ahead of a
        # Prototype Cloaking Device I that sells in a day).
        slots = sum(int(c.get("free_mfg", 0)) for c in char_slots.values())
        max_sell_days = float(_adm(admin_settings, "planner_max_days_to_sell") or schema_default(
            "daily_planner", "planner_max_days_to_sell"))
        money = None if budget is None else budget.available
        min_margin = _adm(admin_settings, "planner_min_margin_pct")
        self._min_margin_pct = float(
            schema_default("daily_planner", "planner_min_margin_pct") if min_margin is None else min_margin)

        cash = _cash_of(budget, corp_material_stock, material_books)

        def value(d: ItemDecision, prior_jobs: int = 0) -> float:
            runs = self._job_runs(d)
            return _resource_value(d, runs, slots, money, max_sell_days, prior_runs=(runs or 0) * prior_jobs,
                                   cash=cash)
        self._job_value = value
        top_level.sort(key=lambda d: (-value(d), -(d.capital_return_per_day or 0), -d.adjusted_score))
        need = sum(_job_capital(d, self._job_runs(d)) for d in top_level[:slots])
        # Persisted in the plan summary: why the slots went where they went.
        self.slot_order = {
            "order": "profit per share of slots and capital",
            "free_slots": slots, "need_for_best": round(need),
            "available": None if budget is None else round(budget.available),
            "rows": [
                {"type_id": int(d.type_id), "type_name": getattr(d, "type_name", None), "runs": self._job_runs(d),
                 "slot_day_profit": round(_slot_day_profit(d, self._job_runs(d))),
                 "value": round(value(d)),
                 "capital": round(_job_capital(d, self._job_runs(d))),
                 "day_sized": int(d.type_id) in self._day_runs,
                 "not_day_sized": None if int(d.type_id) in self._day_runs else _day_size_skip(d, with_subs)}
                for d in top_level[:40]
            ],
        }
        sub_components = [d for d in build_decisions if d.is_sub_component]
        charger = None if budget is None else _BuildCharger(
            self, budget, StockLedger(corp_material_stock or {}), material_books or {}, blueprint_data,
            sub_components, char_slots, characters, skill_gate,
        )
        # None (no settings store): no cap. The app's settings always carry one (default 25%).
        pct = _adm(admin_settings, "planner_max_product_capital_pct")
        if charger is not None and pct is not None:
            charger.product_cap = budget.spendable * float(pct) / 100
        if charger is not None:
            charger.swap_bpc = getattr(chain_plan, "swap_to_fitting_bpc", None)
            charger.max_sell_days = max_sell_days
            # The shopping list costs its lines from it (phase 7).
            self.material_ledger, self._charger = charger.books, charger

        resize = getattr(chain_plan, "resize_sub_components", None)
        # Research-first parents that got no research slot and build from
        # their kept BPO row instead (filled by _assign_decision).
        fell_back: set[int] = set()
        # The T1 BPCs ("bpcs") and T1 BPOs ("bpos") already given to an
        # invent / copy job, across rows: one job per
        # blueprint, so each is used once, in assignment order. "released":
        # {T1 blueprint type_id: BPCs} a row could not invent from today,
        # offered to the lower rows of that source.
        bpc_pool: dict[str, Any] = {}
        # The actions of each top-level row: which claims they use.
        emitted: dict[int, list[AssignedAction]] = {}
        # The rows that got a research / copy / invent action (the fill pass skips them).
        with_science: set[int] = set()

        def _candidates(fits: Callable[[float | None], bool] | None = None) -> list[tuple[ItemDecision, str, float | None]]:
            return self._science_candidates(
                top_level, char_slots, characters, skill_gate, bpc_pool,
                probability_floor=probability_floor, material_books=material_books or {}, fits=fits,
            )

        if budget is not None:
            # Science first: what the candidates for the free research slots
            # cost is set aside before any build takes the wallet.
            # Greedy in rank order: a job the wallet cannot pay reserves nothing.
            # Its own name: `slots` (manufacturing) is read by value() and _with_extras.
            science_slots = sum(int(s.get("free_research", 0)) for s in char_slots.values())
            reserved: list[float] = []

            def _fits(cost: float | None) -> bool:
                if len(reserved) >= science_slots or cost is None or sum(reserved) + cost > budget.available:
                    return False
                reserved.append(cost)
                return True

            _candidates(_fits)
            total = sum(reserved)
            # At least planner_science_budget_pct of the budget stays for science
            # (copies, research, invention), so the builds cannot take it all
            # (plan 41: 2.69B of 2.73B built, 8 science slots idle on "wallet").
            # None (no settings store): only the candidates' costs, as before.
            pct = _adm(admin_settings, "planner_science_budget_pct")
            floor = budget.spendable * float(pct) / 100 if pct is not None else 0.0
            budget.set_aside(max(total, floor))

        def _assign_one(decision: ItemDecision) -> list[AssignedAction]:
            actions = self._assign_decision(
                decision=decision,
                row=decision.overview_row,
                char_slots=char_slots,
                characters=characters,
                now=now,
                probability_floor=probability_floor,
                material_books=material_books or {},
                fell_back=fell_back,
                can_resize=callable(resize),
                bpc_pool=bpc_pool,
                skill_gate=skill_gate,
                charger=charger,
            )
            if any(a.action_type in self._RESEARCH_ACTIONS for a in actions):
                with_science.add(id(decision))
            return actions

        # Extra (parallel) jobs of a product: {id(decision): lane}, see _parallel_step.
        claim_parallel = getattr(chain_plan, "claim_parallel_blueprint", None)
        lanes: dict[int, dict[str, Any] | None] = {}
        # Held back: build rows under this return on capital per day get cash
        # and slots after build-ahead and component stock (0 turns it off).
        threshold = float(_adm(admin_settings, "planner_component_priority_return") or 0.0)
        low = [
            d for d in top_level
            if threshold > 0 and d.decision == "build" and d.capital_return_per_day is not None
            and 100 * d.capital_return_per_day < threshold
        ]
        high = [d for d in top_level if all(d is not h for h in low)]

        def _first_jobs(segment: list[ItemDecision]) -> None:
            for decision, extra in _with_extras(segment, slots, self._job_runs, self._job_value):
                if extra:
                    if callable(claim_parallel):
                        job = self._parallel_step(
                            lanes, decision, emitted, claim_parallel, char_slots, characters, skill_gate,
                            bpc_pool, charger,
                        )
                        if job is not None:
                            assigned_actions.append(job)
                    continue
                actions = _assign_one(decision)
                emitted[id(decision)] = actions
                # Slots are consumed inside _assign_decision, as each action is
                # created -- two research actions on one item must not share a slot.
                assigned_actions.extend(actions)

        def _leftover(rows: list[ItemDecision]) -> None:
            # Manufacturing slots still free after every row (a first job
            # that failed, an extra job without a blueprint) go to more jobs
            # of the top-level products, best per slot-day first.
            if callable(claim_parallel):
                for decision in rows:
                    while (job := self._parallel_step(
                        lanes, decision, emitted, claim_parallel, char_slots, characters, skill_gate,
                        bpc_pool, charger,
                    )) is not None:
                        assigned_actions.append(job)

        def _ahead_and_stock(held_back: list[ItemDecision]) -> list[AssignedAction]:
            """Ahead pass: free manufacturing slots build the components of
            the next batch of today's parents. Then the component stock pass:
            one batch of the regular products' components. Every current
            sub-build type is busy: a BPO sub-build does not claim the ledger,
            and a held-back parent's sub job still needs its BPO. Returns the
            stock actions."""
            claim = getattr(chain_plan, "claim_sub_blueprint", None)
            def busy() -> set[int]:
                return {int(d.type_id) for d in chain_plan.decisions if d.is_sub_component} | {
                    int(a.type_id) for a in assigned_actions if a.action_type == "sub_manufacture"
                }

            def free() -> bool:
                return any(int(s.get("free_mfg", 0)) > 0 for s in char_slots.values())

            ahead = getattr(chain_plan, "plan_ahead_sub_builds", None)
            if callable(ahead) and free():
                built = {int(a.type_id) for a in assigned_actions if a.action_type == "manufacture"}
                for sub in ahead(built, busy()) if built else []:
                    assigned_actions.extend(self._ahead_sub_build(sub, char_slots, characters, skill_gate, budget,
                                                                  claim))
            stock_builds = getattr(chain_plan, "plan_stock_sub_builds", None)
            stock: list[AssignedAction] = []
            if regular_products and callable(stock_builds) and free():
                # Held-back rows may still take that stock today.
                consumed: dict[int, int] = {}
                for materials in [a.materials for a in assigned_actions if a.action_type == "manufacture"] + [
                        orow.get_batch_materials(d.overview_row) for d in held_back]:
                    for t, q in (materials or {}).items():
                        consumed[int(t)] = consumed.get(int(t), 0) + int(q)
                for sub in component_stock.rank_stock_builds(stock_builds(set(regular_products), consumed, busy())):
                    stock.extend(self._ahead_sub_build(sub, char_slots, characters, skill_gate, budget, claim))
                assigned_actions.extend(stock)
            return stock

        stock_actions: list[AssignedAction] = []
        if low:
            _first_jobs(high)
            _leftover(high)
            stock_actions = _ahead_and_stock(low)
            _first_jobs(low)
        else:
            _first_jobs(top_level)

        # Blueprints claimed for a job that
        # got no action go back; rows not built for them are planned
        # again, before any sub-component takes a slot.
        replan = getattr(chain_plan, "replan_released", None)
        undo = getattr(chain_plan, "undo_replan", None)
        tried: set[int] = set()
        for _pass in range(MAX_REPLAN_PASSES if callable(replan) else 0):
            release, used_by = _unused_claims(top_level, emitted, bpc_pool)
            eligible = {int(d.type_id) for d in top_level if not emitted.get(id(d)) and id(d) not in tried}
            revived = replan(release, used_by, eligible)
            if not revived:
                break
            for decision in revived:
                tried.add(id(decision))
                actions = _assign_one(decision)
                if not actions and callable(undo):
                    # Still nothing to do today: back to its
                    # not-built plan, saying why.
                    undo(decision, _replan_cause(decision, char_slots))
                    bpc_pool["releases"] = [e for e in bpc_pool.get("releases") or [] if e[0] is not decision]
                    continue
                logger.info("CharacterAssigner: type_id=%s re-planned after a blueprint release", decision.type_id)
                emitted[id(decision)] = actions
                assigned_actions.extend(actions)
        else:
            if callable(replan):
                # The last pass may have undone a re-plan: reword
                # the rows still not built from the final ledger,
                # once the BPCs rows took from the pool are booked,
                # so a taken BPC is not called free.
                _release, used_by = _unused_claims(top_level, emitted, bpc_pool)
                replan({}, used_by, set())
        # A parent with no manufacture action
        # (owner binding, no slot) gets no sub-builds either: a
        # component's quantity is its parents' need.
        # Every parent with sub-manufacture requests (the plan's
        # requests_by_parent), not only those a current sub decision
        # names: a later re-size would otherwise revive the
        # sub-builds of a parent not built today.
        requesters = {
            int(p) for d in sub_components for p in d.overview_row.get("requested_by_type_ids") or []
        } | {int(p) for p in getattr(chain_plan, "sub_request_parent_type_ids", None) or ()}
        no_build = {
            int(d.type_id) for d in top_level
            if d.decision == "build" and int(d.type_id) in requesters
            and not any(a.action_type == "manufacture" for a in emitted.get(id(d)) or [])
        }
        scale = charger.scale if charger is not None else {}
        if (fell_back or no_build or scale) and callable(resize):
            # Their components were sized for the research-first
            # batch, or the whole batch of a parent cut to the
            # wallet: re-plan them for the batch actually built,
            # before any sub-component takes a slot.
            resized = (
                resize(set(fell_back), dropped=no_build, scale=scale) if scale
                else resize(set(fell_back), dropped=no_build) if no_build else resize(set(fell_back))
            )
            sub_components = [d for d in resized if d.decision in ("build", "pause")]
            if charger is not None:
                charger.carry_reservations(sub_components)
            rebuild = getattr(chain_plan, "rebuild_decisions", None)
            # One ItemDecision per type_id: the planner's own merge.
            chain_plan.decisions[:] = rebuild(resized) if callable(rebuild) else [
                *(d for d in chain_plan.decisions if not d.is_sub_component), *sub_components,
            ]
            logger.info(
                "CharacterAssigner: re-sized the sub-components for type_id(s) %s (built from "
                "their kept BPO row), scaled those of %s (cut to the wallet or market) and "
                "dropped those of %s (no manufacture today)",
                sorted(fell_back), sorted(scale), sorted(no_build),
            )
        # Held-back split: an ahead or stock job on the BPO of a component the
        # re-size now sub-builds today gives way (one job per BPO; a BPC one
        # is booked in the ledger, so no re-size reuses it).
        today_subs = {int(d.type_id) for d in sub_components if d.decision == "build"}
        for a in [a for a in assigned_actions if a.for_next_batch and a.blueprint_item_id is None
                  and int(a.type_id) in today_subs]:
            logger.info("CharacterAssigner: type_id=%s ahead/stock job dropped: its BPO builds today's need", a.type_id)
            assigned_actions.remove(a)
            stock_actions = [s for s in stock_actions if s is not a]
            self._release_slot(char_slots, a.character_id, a.action_type)
            if budget is not None:
                budget.refund((a.estimated_cost_isk or 0.0) + (a.estimated_job_fee_isk or 0.0))
            if charger is not None:
                charger.give_back(a)
        for decision in sub_components:
            assigned_actions.extend(_assign_one(decision))

        _leftover(top_level)

        # A parent whose components are sub-built today waits for them: it
        # starts at the next daily check (ChainPlanner counted that wait).
        _note_waiting_parents(chain_plan.decisions, assigned_actions, (self._deadlines or [None])[0])
        if not low:
            stock_actions = _ahead_and_stock([])
        if low and stock_actions:
            # Only a row the wallet cut, or that got no slot or cash; not one
            # blocked by its blueprint's owner or by skills.
            names = ", ".join(dict.fromkeys(a.type_name for a in stock_actions))
            scale = charger.scale if charger is not None else {}
            money = charger.money_dropped if charger is not None else set()
            for d in low:
                tid = int(d.type_id)
                if scale.get(tid, 1.0) < 1 or tid in money or (
                        not any(a.action_type == "manufacture" for a in emitted.get(id(d)) or [])
                        and _replan_cause(d, char_slots) == "no free manufacturing slot"):
                    _append_reason(d, f"wallet used for component stock: {names}")

        # Fill pass: research slots still free go to the candidates with no
        # science job yet, in rank order.
        for decision, kind, _cost in _candidates():
            if not any(int(s.get("free_research", 0)) > 0 for s in char_slots.values()):
                break
            if id(decision) in with_science:
                continue
            actions = self._fill_science(
                decision, kind, top_level, emitted, char_slots, characters, skill_gate, bpc_pool,
                now=now, probability_floor=probability_floor, material_books=material_books or {}, charger=charger,
            )
            if actions:
                with_science.add(id(decision))
                assigned_actions.extend(actions)

        # Stock pass: research slots still free keep a minimum of BPCs.
        stock_dropped: dict[int, str] = {}
        if blueprint_stock is not None:
            assigned_actions.extend(self._stock_pass(
                chain_plan, industry_jobs, blueprint_stock, assigned_actions, char_slots, characters,
                skill_gate, bpc_pool, blueprint_data=blueprint_data, budget=budget,
                probability_floor=probability_floor, material_books=material_books or {}, stock_dropped=stock_dropped,
            ))
        # Idle science (plan 62): research slots still free copy the BPOs of
        # today's builds up to the idle target, then take slower research.
        if blueprint_stock is not None and blueprint_stock.get("idle_copy_target") is not None:
            assigned_actions.extend(self._stock_pass(
                chain_plan, industry_jobs, {**blueprint_stock, "min_bpc": blueprint_stock["idle_copy_target"],
                                            "min_invented": 0, "idle": True},
                assigned_actions, char_slots, characters, skill_gate, bpc_pool, blueprint_data=blueprint_data,
                budget=budget, probability_floor=probability_floor, material_books=material_books or {},
                stock_dropped=stock_dropped,
            ))
        assigned_actions.extend(self._idle_research(
            top_level, emitted, assigned_actions, char_slots, characters, skill_gate, bpc_pool, now=now, charger=charger,
        ))

        if fell_back:
            _reword_unused_research_claims(chain_plan.decisions, assigned_actions, fell_back)
        _reword_released_bpcs(chain_plan.decisions, bpc_pool)
        dropped = charger.science_dropped if charger is not None else {}
        self.science_drops = ((charger.science_drops if charger is not None else []) + self._stock_drops)[:50]
        blocked = budget.blocked_reason if budget is not None else None
        mfg_reason = blocked or ("wallet" if charger is not None and charger.wallet_limited else "no eligible job")
        self.free_slots_after = {
            cid: {
                "character_name": slot["character_name"],
                "manufacturing": int(slot["free_mfg"]),
                "science": int(slot["free_research"]),
                "manufacturing_reason": mfg_reason if slot["free_mfg"] > 0 else None,
                "science_reason": (
                    blocked or stock_dropped.get(cid) or dropped.get(cid, "no eligible job")
                ) if slot["free_research"] > 0 else None,
            }
            for cid, slot in char_slots.items()
        }
        return assigned_actions

    def plan_order_key(
        self, *, characters_service: Any, industry_jobs: list[Any], budget: WalletBudget | None, admin_settings: Any,
        corp_material_stock: dict[int, int] | None = None, material_books: dict[int, Any] | None = None,
    ) -> Any:
        """The slot order's value (_resource_value) for ChainPlanner to book
        blueprints in, so the plan reserves them in the order assign() fills
        slots; None without characters. The runs are the batch at the market
        cap (assign() also sizes BPO batches to whole days, a small difference)."""
        characters = self._get_characters(characters_service)
        if not characters:
            return None
        char_slots = self._compute_available_slots(characters, industry_jobs, _now())
        slots = sum(int(c.get("free_mfg", 0)) for c in char_slots.values())
        max_sell_days = float(_adm(admin_settings, "planner_max_days_to_sell") or schema_default(
            "daily_planner", "planner_max_days_to_sell"))
        money = None if budget is None else budget.available
        cash = _cash_of(budget, corp_material_stock, material_books)

        def key(decision: ItemDecision) -> float:
            batch = orow.get_manufacturing_job(decision.overview_row).get("runs")
            runs = min(batch, getattr(decision, "market_cap_runs", None) or batch) if isinstance(batch, int) else None
            return _resource_value(decision, runs, slots, money, max_sell_days, cash=cash)
        return key

    def _job_runs(self, decision: ItemDecision) -> int | None:
        """The runs the row's job will get: its whole-day BPO size, else its
        batch at most the market cap."""
        day_runs = getattr(self, "_day_runs", {}).get(int(decision.type_id))
        if day_runs is not None:
            return day_runs
        batch = orow.get_manufacturing_job(decision.overview_row).get("runs")
        if not isinstance(batch, int) or isinstance(batch, bool):
            return None
        return min(batch, getattr(decision, "market_cap_runs", None) or batch)

    def _invention_pack(self, row: dict[str, Any]) -> tuple[float, list[float]] | None:
        """(seconds of one attempt, the next daily checks' gaps) for packing a
        row's invention lanes, or None (attempt time or checks unknown)."""
        seconds = orow.get_invention_attempt_seconds(row)
        deadlines = getattr(self, "_deadlines", None)
        return (seconds, deadlines) if seconds and deadlines else None

    def _parallel_step(
        self, lanes: dict[int, Any], decision: ItemDecision, emitted: dict[int, list[AssignedAction]],
        claim_parallel: Any, char_slots: dict[int, dict[str, Any]], characters: list[dict[str, Any]],
        skill_gate: "_SkillGate", bpc_pool: dict[str, Any], charger: "_BuildCharger | None",
    ) -> AssignedAction | None:
        """One more job of a top-level product that got one whole-batch
        manufacture, while the market has room for another whole batch
        (market_room_runs), a free blueprint of the batch's ME and runs
        (claim_parallel), a qualified pilot's slot and the wallet allow it;
        None (and the lane closes) otherwise. A product with components buys
        them for its extra jobs: they were sized and reserved for the first
        job, and the producer prices them at the market (or the stock's
        cost), so the batch's profit stands. Not for research or science on
        the row, or a batch that is not one job on one owned blueprint."""
        key = id(decision)
        if key not in lanes:
            lanes[key] = self._parallel_lane(decision, emitted, skill_gate)
        lane = lanes[key]
        if lane is None:
            return None
        runs = lane["runs"]
        # A BPC the job uses whole: the batch's runs, or a remnant that fits
        # the room and the money left (the batch's build cost a run, an upper bound).
        bound = min(lane["room"], runs)
        if charger is not None:
            wallet_runs = charger.runs_within_budget(decision, lane["first"], runs)
            if wallet_runs is not None:
                bound = min(bound, wallet_runs)
        if (bound < 1 or not any(s["free_mfg"] > 0 for s in char_slots.values())
                or _regated_out(decision, bound, getattr(self, "_min_margin_pct", 0.0))):
            lanes[key] = None
            return None
        blueprint = claim_parallel(decision, runs, lane["me"], max_runs=bound, bpo_ok=lane["room"] >= runs)
        if blueprint is None:
            lanes[key] = None
            return None
        owner = blueprint.get("owner_character_id")
        char_id, char_name = self._best_mfg_char(
            char_slots, characters, only=[int(owner)] if owner is not None else None, qualified=lane["qualified"],
        )
        if char_id is None:
            lanes[key] = None
            return None
        item_id = blueprint.get("item_id")
        lane["jobs"] += 1
        first = lane["first"]
        notes = f"Build: {decision.decision_reason}; parallel job {lane['jobs']} of this product"
        if item_id is not None:
            notes += f" (blueprint item {item_id})"
        if lane["with_subs"]:
            notes += "; its components are sub-built with the first job's when a slot is free, else bought"
        action = dataclasses.replace(
            first, character_id=char_id, character_name=char_name,
            materials=dict(first.materials) if first.materials is not None else None,
            blueprint_item_id=item_id, notes=notes,
        )
        bp_runs = int(blueprint.get("runs") or runs)
        if bp_runs < runs:
            cut_batch(action, bp_runs, runs)
        row = decision.overview_row
        skill_ids = skill_gate.other_required_skill_ids(orow.get_blueprint_type_id(row), "manufacturing")
        if blueprint.get("kind") == "bpo" and int(decision.type_id) in getattr(self, "_day_runs", {}):
            # A day-sized BPO batch at another pilot's time: fewer runs when slower.
            batch_seconds, _ = _manufacturing_seconds(row, bp_runs, char_slots[char_id], char_id, skill_ids)
            pilot_runs = day_sized_runs(seconds_per_run=batch_seconds / bp_runs,
                                        room_runs=int(lane["room"]), deadlines=self._deadlines)
            if pilot_runs is not None and pilot_runs < bp_runs:
                cut_batch(action, pilot_runs, bp_runs)
                action.notes += f"; sized to {pilot_runs} runs (ends before a daily check)"
                bp_runs = pilot_runs
        if self._pilot_war_hold(int(decision.type_id), row, bp_runs, char_slots[char_id], char_id, skill_ids):
            lanes[key] = None
            return None
        self._take_slot(char_slots, char_id, "manufacture")
        if charger is not None and not charger.charge(decision, action, bp_runs, extra=True,
                                                      require_whole=blueprint.get("kind") == "bpc"):
            self._release_slot(char_slots, char_id, "manufacture")
            lanes[key] = None
            return None
        _time_manufacture(action, row, char_slots[char_id], _now(), skill_ids)
        _take_buy_exit(decision, action, decision.overview_row)
        # One job per blueprint: no copy or invention on it today.
        if item_id is not None:
            bpc_pool.setdefault("bpos" if blueprint.get("kind") == "bpo" else "bpcs", set()).add(int(item_id))
        lane["room"] -= int(action.runs or runs)
        if lane["with_subs"] and charger is not None:
            # The parent's components are re-sized for all its jobs (scale over
            # 1), so the sub pass builds this job's too where a slot is free.
            # Its charge already paid them at the market, which a sub-build
            # (chosen only when cheaper) never exceeds.
            batch = orow.get_manufacturing_job(decision.overview_row).get("runs")
            if isinstance(batch, int) and batch > 0:
                parent = int(decision.type_id)
                charger.scale[parent] = charger.scale.get(parent, 1.0) + int(action.runs or 0) / batch
        if int(action.runs or 0) < bp_runs:
            lanes[key] = None   # cut to the wallet: nothing left for another
        return action

    def _parallel_lane(
        self, decision: ItemDecision, emitted: dict[int, list[AssignedAction]], skill_gate: "_SkillGate",
    ) -> dict[str, Any] | None:
        """The state of a product's extra jobs, or None when it gets none."""
        actions = emitted.get(id(decision)) or []
        mfg = [a for a in actions if a.action_type == "manufacture"]
        row = decision.overview_row
        segments = research_first.job_segments(row) or []
        runs = mfg[0].runs if len(mfg) == 1 else None
        if (decision.decision != "build" or runs is None or len(mfg) != len(actions)
                or _research_first_changes_batch(row)
                or len(segments) != 1
                # A BPO batch may be sized to whole days (_day_sized_batch); a BPC's is its runs.
                or (int(segments[0].get("runs") or 0) != runs and segments[0].get("source") != _BPO_SOURCE)
                or decision.market_room_runs is None):
            return None
        me = segments[0].get("blueprint_material_efficiency")
        room = int(decision.market_room_runs) - runs
        if me is None or room < 1:
            return None
        qualified, blocked = skill_gate.check(orow.get_blueprint_type_id(row), "manufacturing")
        if blocked is not None:
            return None
        return {"first": mfg[0], "runs": runs, "me": int(me), "room": room, "qualified": qualified, "jobs": 1,
                "with_subs": int(decision.type_id) in getattr(self, "_with_subs", set())}

    def _science_candidates(
        self, decisions: list[ItemDecision], char_slots: dict[int, dict[str, Any]],
        characters: list[dict[str, Any]], skill_gate: _SkillGate, bpc_pool: dict[str, Any], *,
        probability_floor: float, material_books: dict[int, Any],
        fits: Callable[[float | None], bool] | None = None,
    ) -> list[tuple[ItemDecision, str, float | None]]:
        """(row, job kind, estimated science_cost) of every science job a
        pilot could run today, in `decisions`' (rank) order: ME / TE research
        the row needs, a copy of its free T1 BPO when it has no T1 BPC, an
        invention from the T1 BPCs it has. A job no pilot has the skills for,
        or whose blueprint another job took, is no candidate. Nothing is assigned.
        fits(cost), called per candidate in that order: whether the caller reserves it;
        only then do its invents' draws carry to the later candidates."""
        out: list[tuple[ItemDecision, str, float | None]] = []
        # Invents are priced in rank order on one trial stock and book, so jobs that share corp stock
        # are not each priced as if they had all of it; a candidate not reserved draws nothing.
        charger = getattr(self, "_charger", None)
        pricer = charger.trial() if charger is not None else None

        def add(decision: ItemDecision, kind: str, cost: float | None, trial: _BuildCharger | None = None) -> None:
            nonlocal pricer
            out.append((decision, kind, cost))
            if (fits is None or fits(cost)) and trial is not None:
                pricer = trial
        for decision in decisions:
            if decision.decision != "build":
                continue
            row = decision.overview_row
            bp_type_id = orow.get_blueprint_type_id(row)
            for kind, flag, activity, current, target in (
                ("me_research", "needs_me_research", "research_material", "me_current", "me_research_target"),
                ("te_research", "needs_te_research", "research_time", "te_current", "te_research_target"),
            ):
                if row.get(flag) and bp_type_id is not None and skill_gate.check(bp_type_id, activity)[1] is None:
                    add(decision, kind, _research_fee(row, activity, current, target)[0])
            t1 = int(row.get("t1_blueprint_type_id") or 0)
            if not row.get("needs_invention") or t1 <= 0:
                continue
            inv_qualified, inv_blocked = skill_gate.check(t1, "invention")
            if inv_blocked is not None:
                continue
            bpcs = _row_bpcs(row, t1, bpc_pool.get("bpcs") or set(), carries_bpcs=bool(row.get("has_t1_bpo")))
            if bpcs:
                planned = self._planned_invents(
                    decision, char_slots, characters, bpcs, self._owners(decision, bpc_pool), inv_qualified,
                    probability_floor=probability_floor, material_books=material_books,
                )
                trial = pricer.trial() if pricer is not None else None
                costs = [science_cost(action) if trial is None else trial.trial_science_cost(action)
                         for action, _bpc in planned]
                add(decision, "invent", None if not costs or None in costs else sum(costs), trial)
            elif (
                row.get("has_t1_bpo") and _row_copy_bpos(row, t1, bpc_pool.get("bpos") or set())
                and skill_gate.check(t1, "copying")[1] is None
            ):
                _jobs, needed, _sizes = self._copy_jobs_for(
                    char_slots, characters, row, 0, 1, None,
                    probability_floor=probability_floor, material_books=material_books, qualified=inv_qualified,
                )
                add(decision, "copy", _times_runs(orow.get_source_copy_fee_per_run(row), needed))
        return out

    @staticmethod
    def _owners(decision: ItemDecision, bpc_pool: dict[str, Any]) -> dict[int, int]:
        return {**(bpc_pool.get("owners") or {}), **_owner_by_item(decision)}

    def _planned_invents(
        self, decision: ItemDecision, char_slots: dict[int, dict[str, Any]], characters: list[dict[str, Any]],
        bpcs: list[tuple[Any, int | None, int]], owner_by_item: dict[int, int], qualified: frozenset[int], *,
        probability_floor: float, material_books: dict[int, Any],
    ) -> list[tuple[AssignedAction, tuple[Any, int | None, int]]]:
        """The invent actions the free lanes would run on these T1 BPCs, one
        per BPC, as the build pass sizes them. No slot is taken."""
        row = decision.overview_row
        results, _free = self._invention_results(
            char_slots, characters, row, probability_floor=probability_floor, material_books=material_books,
            max_lanes=len(bpcs), bpc_owners=[owner_by_item.get(e[1]) if e[1] is not None else None for e in bpcs],
            qualified=qualified,
        )
        decryptor = orow.get_invention_decryptor(row)
        planned = []
        for char_id, invention, bpc in _lanes_on_bpcs(results, bpcs, owner_by_item, pack=self._invention_pack(row)):
            action = self._invent_action(
                row, decision.type_id, decision.type_name, char_id,
                str(char_slots[char_id].get("character_name") or ""), invention, decryptor,
            )
            if bpc[1] is not None:
                action.blueprint_item_id = bpc[1]
                action.notes = f"{action.notes}; from T1 BPC item {bpc[1]} ({_count(bpc[2], 'run', 'runs')})"
            planned.append((action, bpc))
        return planned

    def _fill_science(
        self, decision: ItemDecision, kind: str, top_level: list[ItemDecision],
        emitted: dict[int, list[AssignedAction]], char_slots: dict[int, dict[str, Any]],
        characters: list[dict[str, Any]], skill_gate: _SkillGate, bpc_pool: dict[str, Any], *,
        now: datetime, probability_floor: float, material_books: dict[int, Any], charger: _BuildCharger | None,
    ) -> list[AssignedAction]:
        """One fill-pass candidate's science actions on the free research
        slots, through the build pass's helpers, each charged to the wallet."""
        row = decision.overview_row
        owner_by_item = self._owners(decision, bpc_pool)
        if kind in ("me_research", "te_research"):
            if _research_bpo_in_use(decision, top_level, emitted):
                return []
            return self._research_actions(
                decision=decision, row=row, char_slots=char_slots, characters=characters, now=now,
                skill_gate=skill_gate, research_owners=_claim_owners(decision, owner_by_item, "research"),
                charger=charger,
            )
        t1 = int(row["t1_blueprint_type_id"])
        inv_qualified, _blocked = skill_gate.check(t1, "invention")
        if kind == "invent":
            used_bpcs: set[Any] = bpc_pool.setdefault("bpcs", set())
            bpcs = _row_bpcs(row, t1, used_bpcs, carries_bpcs=bool(row.get("has_t1_bpo"))) or []
            actions = []
            for action, bpc in self._planned_invents(
                decision, char_slots, characters, bpcs, owner_by_item, inv_qualified,
                probability_floor=probability_floor, material_books=material_books,
            ):
                if charger is None or charger.charge_science(decision, action):
                    used_bpcs.add(bpc[0])
                    actions.append(action)
                    self._take_slot(char_slots, action.character_id, "invent")
            return actions
        used_bpos: set[Any] = bpc_pool.setdefault("bpos", set())
        copy_bpos = _row_copy_bpos(row, t1, used_bpos)
        reserved, reserved_bpos, _blocked_owners, _unskilled = self._reserve_owned_copy_pilots(
            char_slots, row, copy_bpos, owner_by_item, skill_gate.check(t1, "copying")[0],
        )
        max_runs_per_copy = _max_runs_per_copy(row, decision.type_id)
        jobs, _needed, lane_sizes = self._copy_jobs_for(
            char_slots, characters, row, 0, len(reserved), max_runs_per_copy,
            probability_floor=probability_floor, material_books=material_books, qualified=inv_qualified,
        )
        keep = len(reserved) if jobs is None else len(jobs)
        for char_id, _name in reserved[keep:]:
            self._release_slot(char_slots, char_id, "copy")
        reserved, reserved_bpos = reserved[:keep], reserved_bpos[:keep]
        if not reserved:
            return []
        copies = self._copy_actions(
            row, decision.type_id, decision.type_name, t1, reserved, jobs,
            "no T1 BPC on hand: no invention today; it starts once these copies are delivered",
            max_runs_per_copy=max_runs_per_copy, lane_sizes=lane_sizes,
        )
        reserved_bpos = self._charge_copies(decision, copies, reserved_bpos, char_slots, charger)
        used_bpos.update(reserved_bpos)
        bpc_pool.setdefault("copy_used", {}).setdefault(int(decision.type_id), []).extend(reserved_bpos)
        return copies

    def _ahead_sub_build(
        self, sub: ItemDecision, char_slots: dict[int, dict[str, Any]], characters: list[dict[str, Any]],
        skill_gate: "_SkillGate", budget: WalletBudget | None, claim: Any = None,
    ) -> list[AssignedAction]:
        """The jobs of a component built ahead (ChainPlan.plan_ahead_sub_builds):
        one per free BPO (no queued jobs), each cut to end before the next
        daily check and charged to the wallet; none when its build time is
        unknown, no pilot has a slot or the skills, or the wallet is short.
        claim: ChainPlan.claim_sub_blueprint, which books a job's BPC; a BPC
        someone else holds makes no job."""
        row, type_id = sub.overview_row, int(sub.type_id)
        seconds = row.get("sub_seconds_per_run")
        qualified, blocked = skill_gate.check(orow.get_blueprint_type_id(row), "manufacturing")
        deadlines = getattr(self, "_deadlines", None) or []
        why = ("build time unknown (no overview row of its own)" if not seconds
               else blocked or (None if deadlines else "no daily check ahead"))
        if why is not None:
            logger.info("CharacterAssigner: type_id=%s not built ahead: %s", type_id, why)
            return []
        skill_ids = skill_gate.other_required_skill_ids(orow.get_blueprint_type_id(row), "manufacturing")
        now = _now()
        out: list[AssignedAction] = []
        for job in _sub_jobs(type_id, row):
            if job.get("after_job") is not None:
                continue
            char_id, char_name = self._best_mfg_char(char_slots, characters, qualified=qualified)
            if char_id is None:
                break
            # Fit to the chosen pilot's time: a slower pilot gets fewer runs.
            per_run, timing = _sub_seconds_per_run(row, char_slots[char_id], char_id, skill_ids)
            fit = math.floor(deadlines[0] / (per_run or seconds))
            if fit < 1:
                continue
            runs = min(int(job["runs"]), fit)
            job_seconds = math.ceil((per_run or seconds) * runs)
            war = self._war_hold(type_id, row.get("requested_by_type_ids") or [], runs * (per_run or seconds))
            if war is not None:
                logger.info("CharacterAssigner: type_id=%s not built ahead: %s", type_id, war)
                continue
            share = runs / int(job["runs"])
            per_run = job["output"] / job["runs"]
            fee = job.get("fee")
            if job.get("base_materials"):
                # A cut job is one batch of its own: rounded once for its runs, like the planner's.
                materials = {t: reduced_batch_quantity(q, runs, job["material_reduction"])
                             for t, q in job["base_materials"].items()}
            else:
                # shortcut: a job without base_materials scales the full job's rounded quantities,
                # up to 1 unit over per material; upgrade when every job carries base_materials.
                materials = {t: math.ceil(q * share) for t, q in job["materials"].items()}
            # After the corp stock, on the run's shared book (peeked here, taken once charged and
            # claimed); without a charger, the planner's estimate.
            charger = getattr(self, "_charger", None)
            cost = (charger.book_purchase(materials, commit=False) if charger is not None
                    else job["cost"] * share if job.get("cost") is not None else None)
            if cost is None or fee is None or (budget is not None and not budget.charge(cost + fee * share)):
                logger.info("CharacterAssigner: type_id=%s not built ahead: %s", type_id,
                            "cost unknown" if cost is None or fee is None else budget.blocked_reason or "wallet")
                break
            item = job.get("blueprint_item_id")
            if item is not None and callable(claim) and not claim(sub, item):
                logger.info("CharacterAssigner: type_id=%s not built ahead on BPC item %s: held by another job",
                            type_id, item)
                if budget is not None:
                    budget.refund(cost + fee * share)
                continue
            self._take_slot(char_slots, char_id, "sub_manufacture")
            out.append(AssignedAction(
                type_id=type_id, type_name=sub.type_name, action_type="sub_manufacture",
                character_id=char_id, character_name=char_name,
                quantity=min(int(job["quantity"]), math.floor(runs * per_run)), runs=runs,
                estimated_cost_isk=cost, estimated_profit_isk=None,
                estimated_completion=now + timedelta(seconds=job_seconds),
                notes=(f"{sub.decision_reason}; cheaper to build than buy (market: "
                       f"{(row.get('market_buy_cost') or 0) / 1e6:.1f}M ISK); ends before the next daily check"
                       + (f"; cut from {job['runs']} to {runs} runs" if runs < int(job["runs"]) else "")
                       + f"; duration {_format_duration(job_seconds)}, {timing}"
                       + _on_bpc_note(job)),
                materials=materials,
                for_next_batch=True,
                for_stock=bool(row.get("for_stock")),
                blueprint_item_id=job.get("blueprint_item_id"),
                **_job_fee(fee * share, None, "sub_manufacture", type_id),
            ))
            if charger is not None:
                charger.take_for(out[-1], materials)
        return out

    def _stock_pass(
        self, chain_plan: Any, industry_jobs: list[Any], stock: dict[str, Any], planned: list[AssignedAction],
        char_slots: dict[int, dict[str, Any]], characters: list[dict[str, Any]], skill_gate: _SkillGate,
        bpc_pool: dict[str, Any], *, blueprint_data: Any, budget: WalletBudget | None, probability_floor: float,
        material_books: dict[int, Any], stock_dropped: dict[int, str],
    ) -> list[AssignedAction]:
        """Copy and invent jobs on the research slots still free (design
        section 7): owned BPOs with fewer than `min_bpc` BPCs, and T2
        blueprints inventable from an owned BPO with fewer than
        `min_invented`, counting running jobs and this plan's own copy /
        invent actions as stock. Best gap first (blueprint_stock.rank_gaps);
        each job charged to what builds and science left (budget.charge)."""
        bpos = stock.get("bpo_assets_by_type_id") or {}
        bpcs = stock.get("bpc_assets_by_type_id") or {}
        # No owned BPO: no gap of either kind.
        if not bpos or not any(int(s.get("free_research", 0)) > 0 for s in char_slots.values()):
            return []
        top = {int(d.type_id): d for d in chain_plan.decisions if not d.is_sub_component}
        bp_of = {**build_product_to_blueprint_index(blueprint_data), **{
            t: bp for t, d in top.items() if (bp := orow.get_blueprint_type_id(d.overview_row)) is not None
        }}
        product_of = {bp: t for t, bp in bp_of.items()}
        sources = build_invention_source_index(blueprint_data)

        def _probability(bp: int) -> float | None:
            decision = top.get(product_of.get(bp))  # type: ignore[arg-type]
            return _stock.overview_probability(decision.overview_row) if decision is not None else None

        in_progress = _stock.count_in_progress(industry_jobs, _probability)
        for action in planned:
            if action.action_type == "copy":
                target, gain = int(action.type_id), float(action.quantity or 1)
            elif action.action_type == "invent" and int(action.type_id) in bp_of:
                p = action.invention_probability
                target = bp_of[int(action.type_id)]
                gain = (action.runs or 0) * (p if p is not None else 1.0)
            else:
                continue
            in_progress[target] = in_progress.get(target, 0.0) + gain

        # Every blueprint a job or this plan already uses is not free.
        ledger = BlueprintLedger(bpos, bpcs)
        taken: set[Any] = {int(i) for i in stock.get("busy_blueprint_item_ids") or ()}
        for decision in chain_plan.decisions:
            claims = decision.overview_row.get("ledger_claims")
            if isinstance(claims, dict):
                taken.update(k for keys in claims.values() for k in keys or ())
        taken.update(bpc_pool.get("bpos") or ())
        taken.update(bpc_pool.get("bpcs") or ())
        taken.update(a.blueprint_item_id for a in planned if a.blueprint_item_id is not None)
        # A placeholder key (a row without item ids) may be any blueprint of
        # its type; a sub-build uses one of its BPOs without a claim.
        blocked = {k[1] for k in taken if isinstance(k, tuple) and len(k) >= 2}
        blocked.update(bp_of.get(int(a.type_id)) for a in planned if a.action_type == "sub_manufacture")

        gaps = _stock.stock_gaps(
            bpo_type_ids=bpos.keys(), bpc_counts={
                # A BPC a running job or this plan uses up is not stock; a
                # running job's output counts through in_progress.
                int(t): sum(1 for e in ledger.free_bpcs(int(t)) if e[0] not in taken) for t in bpcs
            },
            in_progress=in_progress, invention_source_index=sources,
            min_bpc=int(stock["min_bpc"]), min_invented=int(stock["min_invented"]), product_of=product_of.get,
            include_non_sources=bool(stock.get("idle")),
        )
        # The T2 rows each T1 blueprint invents into: the fallback copy fee,
        # and the rank of a T1 without a row of its own.
        dependants: dict[int, list[ItemDecision]] = {}
        for t, decision in top.items():
            src = sources.get(bp_of.get(t))  # type: ignore[arg-type]
            if src is not None:
                dependants.setdefault(src, []).append(decision)

        def _copy_fee(bp: int, product: int | None) -> tuple[dict[str, Any] | None, float | None, str]:
            """(row, fee per copied run, why unknown): the BPO's own product
            row first, else a T2 row's source copy fee."""
            own = top.get(product) if product is not None else None
            deps = dependants.get(bp) or []
            if own is None and not deps:
                return None, None, "no product overview row"
            if own is not None and (fee := orow.get_copy_job_cost_per_run(own.overview_row)) is not None:
                return own.overview_row, fee, ""
            for dep in deps:
                if (fee := orow.get_source_copy_fee_per_run(dep.overview_row)) is not None:
                    return dep.overview_row, fee, ""
            reasons = [orow.get_copy_job_cost_unknown_reason(own.overview_row)] if own is not None else []
            reasons += [orow.get_invention_fee_unknown_reason(d.overview_row, "source_copy_job_cost_per_run") for d in deps]
            return None, None, f"copy fee unknown ({next((r for r in reasons if r), 'no reason recorded')})"

        if stock.get("idle"):
            # Idle copies: only BPOs of products built today (their own row, or a T2 row inventing from them).
            built = {t for t, d in top.items() if d.decision == "build"}
            gaps = [g for g in gaps if g.product_type_id in built
                    or any(int(d.type_id) in built for d in dependants.get(g.blueprint_type_id) or [])]
        ranking = dict(top)
        for gap in gaps:
            deps = dependants.get(gap.blueprint_type_id)
            if gap.kind == "copy" and gap.product_type_id is not None and gap.product_type_id not in top and deps:
                ranking[gap.product_type_id] = min(deps, key=_stock.rank_key)

        skipped: dict[str, list[int]] = {}

        def _skip(gap: _stock.StockGap, why: str) -> list[AssignedAction]:
            skipped.setdefault(f"{gap.kind}: {why}", []).append(gap.blueprint_type_id)
            return []

        out: list[AssignedAction] = []
        for gap in _stock.rank_gaps(gaps, ranking):
            if not any(int(s.get("free_research", 0)) > 0 for s in char_slots.values()):
                break
            note = f"{'idle stock' if stock.get('idle') else 'stock'}: {round(gap.have, 2):g} of {gap.want} BPCs"
            bp = gap.blueprint_type_id
            if gap.kind == "copy":
                row, fee, fee_why = _copy_fee(bp, gap.product_type_id)
                max_runs = _max_runs_per_job(blueprint_data.get(bp) or {})
                qualified, gate = skill_gate.check(bp, "copying")
                free = [] if bp in blocked else [k for k, _a in ledger.free_bpos_to_copy(bp) if k not in taken]
                if row is None:
                    why = fee_why
                elif max_runs is None:
                    why = "SDE max runs per copy unknown"
                else:
                    why = gate or (None if free else "no free BPO")
                if why is not None or row is None or max_runs is None:
                    out.extend(_skip(gap, why or ""))
                    continue
                owners = {k: o for k in free if (o := ledger.owner_of(k)) is not None}
                reserved, reserved_bpos, _b, _u = self._reserve_owned_copy_pilots(char_slots, row, free, owners, qualified)
                for char_id, _name in reserved[1:]:
                    self._release_slot(char_slots, char_id, "copy")
                if not reserved:
                    out.extend(_skip(gap, "no free pilot with the copying skills"))
                    continue
                secs = _copy_seconds(blueprint_data.get(bp) or {})
                copies = math.ceil(gap.want - gap.have - 1e-9)
                jobs = _shape_copy_jobs(copies * max_runs, [max_runs], 1, max_runs, secs)
                product = top.get(gap.product_type_id)  # type: ignore[arg-type]
                name = product.type_name if product is not None else str(
                    (blueprint_data.get(bp) or {}).get("type_name") or f"Blueprint {bp}"
                )
                (action,) = self._copy_actions(
                    {**row, "t1_max_runs_per_copy": max_runs, "t1_copy_seconds_per_run": secs},
                    gap.product_type_id or bp, name, bp, reserved[:1], jobs, "", max_runs_per_copy=max_runs,
                    lead=note, fee_per_run=(fee, None),
                )
                # Copy time before skills and structure bonuses: an upper bound.
                war = self._war_hold(bp, [int(row.get("type_id") or 0)],
                                     None if secs is None or action.runs is None else action.runs * secs)
                if war is not None:
                    self._release_slot(char_slots, action.character_id, "copy")
                    out.extend(_skip(gap, war))
                    continue
                if not self._charge_stock(action, budget, stock_dropped):
                    self._release_slot(char_slots, action.character_id, "copy")
                    continue
                taken.add(reserved_bpos[0])
                bpc_pool.setdefault("bpos", set()).add(reserved_bpos[0])
                out.append(action)
                continue
            decision = top.get(gap.product_type_id)  # type: ignore[arg-type]
            src = int(gap.source_blueprint_type_id or 0)
            qualified, gate = skill_gate.check(src, "invention")
            entries = [] if src in blocked else [e for e in ledger.free_bpcs(src) if e[0] not in taken and e[2] > 0]
            if decision is None:
                why = "no product overview row"
            elif _stock.overview_probability(decision.overview_row) is None:
                why = "invention probability unknown"
            else:
                why = gate or (None if entries else "no free T1 BPC")
            if why is not None or decision is None:
                out.extend(_skip(gap, why or ""))
                continue
            row = decision.overview_row
            owners = {e[1]: o for e in entries if e[1] is not None and (o := ledger.owner_of(e[0])) is not None}
            results, _free = self._invention_results(
                char_slots, characters, row, probability_floor=probability_floor, material_books=material_books,
                max_lanes=len(entries), bpc_owners=[owners.get(e[1]) if e[1] is not None else None for e in entries],
                qualified=qualified,
            )
            remaining = gap.want - gap.have
            best_p = max((inv.probability or 0.0 for _c, inv in results), default=0.0)
            needed = math.ceil(remaining / best_p - 1e-9) if best_p > 0 else None
            for char_id, invention, bpc in _lanes_on_bpcs(results, entries, owners,
                                                          pack=self._invention_pack(row), needed=needed):
                p = invention.probability
                if remaining <= 0:
                    break
                if p is None or p <= 0 or invention.whole_attempts is None:
                    out.extend(_skip(gap, invention.reason or "invention attempts unknown"))
                    continue
                if self._invention_pack(row) is None:
                    invention = _cap_lane(invention, math.ceil(remaining / p - 1e-9), f"the {remaining:g} BPC(s) the stock lacks")
                action = self._invent_action(
                    row, decision.type_id, decision.type_name, char_id,
                    str(char_slots[char_id].get("character_name") or ""), invention, orow.get_invention_decryptor(row),
                )
                if bpc[1] is not None:
                    action.blueprint_item_id = bpc[1]
                    action.notes = f"{action.notes}; from T1 BPC item {bpc[1]} ({_count(bpc[2], 'run', 'runs')})"
                action.notes = f"{action.notes}; {note}"
                attempt = orow.get_invention_attempt_seconds(row)
                war = self._war_hold(int(decision.type_id), [int(decision.type_id)],
                                     None if attempt is None or action.runs is None else action.runs * attempt)
                if war is not None:
                    out.extend(_skip(gap, war))
                    continue
                if not self._charge_stock(action, budget, stock_dropped):
                    continue
                self._take_slot(char_slots, char_id, "invent")
                taken.add(bpc[0])
                bpc_pool.setdefault("bpcs", set()).add(bpc[0])
                remaining -= (action.runs or 0) * p
                out.append(action)
        for why, bps in skipped.items():
            logger.info(
                "CharacterAssigner: stock pass skipped %d gap(s), %s (e.g. blueprint(s) %s)",
                len(bps), why, bps[:5],
            )
        return out

    def _idle_research(
        self, top_level: list[ItemDecision], emitted: dict[int, list[AssignedAction]], planned: list[AssignedAction],
        char_slots: dict[int, dict[str, Any]], characters: list[dict[str, Any]], skill_gate: _SkillGate,
        bpc_pool: dict[str, Any], *, now: datetime, charger: _BuildCharger | None,
    ) -> list[AssignedAction]:
        """ME / TE research ChainPlanner flagged idle (it pays back within
        planner_idle_research_payback_days, not the normal limit) on the
        research slots still free, best payback first; only on a BPO no job
        of today uses, each charged like today's science jobs."""
        used = {a.blueprint_item_id for a in planned if a.blueprint_item_id is not None}
        used.update(bpc_pool.get("bpos") or ())
        rows = sorted(
            (d for d in top_level if (d.overview_row.get("idle_me_research") or d.overview_row.get("idle_te_research"))
             # A row with normal research has its BPO in the lab already.
             and not (d.overview_row.get("needs_me_research") or d.overview_row.get("needs_te_research"))),
            key=lambda d: d.overview_row["idle_research_payback_days"])
        out: list[AssignedAction] = []
        for decision in rows:
            if not any(int(s.get("free_research", 0)) > 0 for s in char_slots.values()):
                break
            row = decision.overview_row
            item = row.get("idle_research_item_id")
            if item in used or _research_bpo_in_use(decision, top_level, emitted):
                continue
            # Dropped for money today: its BPO builds again once the wallet allows, not after weeks in the lab.
            if charger is not None and int(decision.type_id) in charger.money_dropped:
                continue
            owner = self._owners(decision, bpc_pool).get(item)
            actions = self._research_actions(
                decision=decision, row={**row, "needs_me_research": row.get("idle_me_research"),
                                        "needs_te_research": row.get("idle_te_research")},
                char_slots=char_slots, characters=characters, now=now, skill_gate=skill_gate,
                research_owners=[owner] if owner is not None else [], charger=charger,
            )
            for action in actions:
                action.notes = f"{action.notes}; idle science: pays back in {row['idle_research_payback_days']:.0f} days"
            if actions:
                used.add(item)
            out.extend(actions)
        return out

    def _charge_stock(self, action: AssignedAction, budget: WalletBudget | None, stock_dropped: dict[int, str]) -> bool:
        """Charge a stock job (science_cost) to the science pot, then the
        wallet (WalletBudget.charge_science: the pot planner_science_budget_pct
        keeps is for exactly these jobs; budget.charge left it unused, plan 42);
        False (nothing charged, the pilot's reason set) when its cost is
        unknown or does not fit. No budget: unlimited, but never unknown."""
        charger = getattr(self, "_charger", None)
        cost = science_cost(action) if charger is None else charger.science_cost(action)
        cid = int(action.character_id)
        if cost is None:
            why = f"{action.action_type} cost unknown ({_science_cost_cause(action)})"
            stock_dropped.setdefault(cid, f"no science today: {why}")
        elif budget is None or budget.charge_science(cost):
            if charger is not None:
                charger.take_science(action)
            return True
        else:
            why = stock_dropped[cid] = budget.blocked_reason or "wallet"
        logger.info("CharacterAssigner: no stock %s of type_id=%s today: %s", action.action_type, action.type_id, why)
        self._stock_drops.append({"type_id": int(action.type_id), "type_name": action.type_name,
                                  "action": action.action_type, "character_id": action.character_id,
                                  "why": why, "pass": "stock"})
        return False

    def _war_hold(self, type_id: int, type_ids: Any, seconds: float | None) -> str | None:
        """The war gate's reason to hold back a job of `seconds` (None: unknown) on the rows of `type_ids`."""
        gate = getattr(self, "_war_gate", None)
        return None if gate is None else gate.hold(type_id, type_ids, seconds)

    def _pilot_war_hold(
        self, type_id: int, row: dict[str, Any], runs: int, pilot_slot: dict[str, Any], pilot_id: int,
        required_skill_ids: Iterable[int],
    ) -> str | None:
        """The war gate's reason to hold back a top-level job of `runs` at its
        pilot's time, after today's sub-builds it waits on (WarGate.waits)."""
        gate = getattr(self, "_war_gate", None)
        if gate is None:
            return None
        seconds, _ = _manufacturing_seconds(row, runs, pilot_slot, pilot_id, required_skill_ids)
        return gate.manufacture(type_id, row, seconds) if seconds is not None else None

    def _take_slot(self, char_slots: dict[int, dict], char_id: int, action_type: str) -> None:
        """Consume one slot immediately, so sibling actions cannot reuse it."""
        slot = char_slots.get(char_id)
        if slot is None:
            return
        if action_type in self._MFG_ACTIONS:
            slot["free_mfg"] = max(0, slot.get("free_mfg", 0) - 1)
        elif action_type in self._RESEARCH_ACTIONS:
            slot["free_research"] = max(0, slot.get("free_research", 0) - 1)

    def _assign_decision(
        self,
        *,
        decision: ItemDecision,
        row: dict[str, Any],
        char_slots: dict[int, dict[str, Any]],
        characters: list[dict[str, Any]],
        now: datetime,
        probability_floor: float,
        material_books: dict[int, Any],
        fell_back: set[int] | None = None,
        can_resize: bool = False,
        bpc_pool: dict[str, Any] | None = None,
        skill_gate: _SkillGate,
        charger: _BuildCharger | None = None,
    ) -> list[AssignedAction]:
        """Return AssignedAction(s) for a single ItemDecision. A research-first
        parent that builds from its kept BPO row is added to `fell_back`;
        `can_resize` says its components will be re-sized for that row."""
        actions: list[AssignedAction] = []
        type_id = decision.type_id
        type_name = decision.type_name
        # Why this attempt got no job for lack of skills (_replan_cause).
        decision.overview_row.pop(SKILL_BLOCK_KEY, None)

        # DELIVER actions: in-flight jobs completing soon (end_date < now)
        # These are built separately in ActionPlanBuilder from industry_jobs directly.

        if decision.decision == "pause":
            # Paused items: only deliver actions (built from jobs, not here)
            return actions

        if decision.decision != "build":
            return actions

        # A pilot's own blueprint takes jobs from that pilot
        # only. Pooled across rows: a BPC a higher row released keeps its owner.
        owner_by_item = _owner_by_item(decision)
        if bpc_pool is not None:
            bpc_pool.setdefault("owners", {}).update(owner_by_item)
            owner_by_item = dict(bpc_pool["owners"])
        research_owners = _claim_owners(decision, owner_by_item, "research")

        # ME/TE research, by a pilot with the activity's skills.
        blocked_out: list[str] = []
        actions.extend(self._research_actions(
            decision=decision, row=row, char_slots=char_slots, characters=characters, now=now,
            skill_gate=skill_gate, research_owners=research_owners, charger=charger, blocked_out=blocked_out,
        ))
        research_blocked = blocked_out[0] if blocked_out else None

        # Invention and the T1 copies feeding it. Invention runs over
        # parallel lanes: one invent action per free research slot of every
        # qualifying pilot that runs at least one attempt, each at its own
        # chance, sized by the formula the producer's elapsed time uses; one
        # lane or none qualifying: the single best free pilot.
        #
        # In the copying stage (an owned T1 BPO) the copy comes
        # FIRST, for the attempts the T1 BPC runs on hand do not cover. With
        # none on hand only the copy is planned, so the invention can never
        # take every research slot while no BPC exists to invent from.
        #
        # One invention job per T1 BPC, of at most its runs, so the
        # lanes come from the row's list of BPCs (t1_bpc_runs_by_item, each
        # BPC used once across rows), and one copy job per T1 BPO, each BPO
        # used once across rows. A copy states copies x runs per copy.
        # What is copied is the T1 source blueprint, never the T2 product.
        t1_blueprint_type_id = int(row.get("t1_blueprint_type_id") or 0)
        wants_copy = bool(row.get("needs_invention") and row.get("has_t1_bpo"))
        if wants_copy and t1_blueprint_type_id <= 0:
            logger.warning(
                "CharacterAssigner: has_t1_bpo set without a t1_blueprint_type_id for "
                "type_id=%s; not creating a copy action",
                type_id,
            )
            wants_copy = False
        stage_reason: str | None = None
        # The SDE invention skills (on the T1 source blueprint) bound every
        # inventor; nobody with them: no invention, and no copy for one.
        inv_qualified, inv_blocked = (
            skill_gate.check(t1_blueprint_type_id or None, "invention") if row.get("needs_invention")
            else (frozenset(), None)
        )
        if row.get("needs_invention") and inv_blocked is not None:
            text = f"no invention today: {inv_blocked}"
            logger.info("CharacterAssigner: type_id=%s: %s", type_id, text)
            _note_skill_block(decision, text)
            if decision.pipeline_stage in ("copying", "invention"):
                stage_reason = text  # worded as its no-manufacture reason
            else:
                _append_reason(decision, text)
        elif row.get("needs_invention"):
            pools = bpc_pool if bpc_pool is not None else {}
            used_bpcs: set[Any] = pools.setdefault("bpcs", set())
            used_bpos: set[Any] = pools.setdefault("bpos", set())
            # None: a row without BPC data (not from ChainPlanner): uncapped.
            bpcs = _row_bpcs(row, t1_blueprint_type_id, used_bpcs, carries_bpcs=wants_copy)
            own_bpcs = list(bpcs or [])
            # T1 BPCs a higher row of the same source
            # could not invent from today (no qualifying pilot free) are
            # this row's too; used_bpcs keeps each in one job.
            released: dict[int, list[Any]] = pools.setdefault("released", {})
            if bpcs is not None and released.get(t1_blueprint_type_id):
                own = {e[0] for e in bpcs}
                # Unique by key (one invention job per BPC).
                pooled = {
                    e[0]: e for e in released[t1_blueprint_type_id] if e[0] not in used_bpcs and e[0] not in own
                }
                bpcs = sorted([*bpcs, *pooled.values()], key=lambda e: (-e[2], str(e[0])))
            on_hand = sum(runs for _key, _item, runs in bpcs) if bpcs is not None else 0
            if wants_copy:
                copy_bpos = _row_copy_bpos(row, t1_blueprint_type_id, used_bpos)
                if not copy_bpos:
                    stage_reason = (
                        f"no free T1 BPO ({t1_blueprint_type_id}) to copy: another row copies it today, no copy"
                    )
                    logger.info("CharacterAssigner: type_id=%s: %s", type_id, stage_reason)
                # 1. The copy's slots first, steered away from the inventors
                #    (non-inventors, then the weakest inventor first), among
                #    the pilots with the copying skills.
                copy_qualified, copy_blocked = skill_gate.check(t1_blueprint_type_id, "copying")
                reserved, reserved_bpos, blocked_owners, unskilled_owners = self._reserve_owned_copy_pilots(
                    char_slots, row, copy_bpos, owner_by_item, copy_qualified,
                )
                if not reserved and blocked_owners:
                    stage_reason = (
                        f"owner {_pilot_names(characters, blocked_owners)} has no free slot: "
                        f"no copy of its T1 BPO ({t1_blueprint_type_id}) today"
                    )
                if not reserved and copy_bpos and (copy_blocked is not None or unskilled_owners):
                    why = copy_blocked or "; ".join(
                        skill_gate.pilot_lacks(t1_blueprint_type_id, "copying", owner, prefix="owner")
                        for owner in unskilled_owners
                    )
                    stage_reason = f"no copy of its T1 BPO ({t1_blueprint_type_id}) today: {why}"
                    logger.info("CharacterAssigner: type_id=%s: %s", type_id, stage_reason)
                    _note_skill_block(decision, stage_reason)
                    if decision.pipeline_stage != "copying":
                        # The copying stage words it as its no-manufacture reason.
                        _append_reason(decision, stage_reason)
                # 2. Sized for the invent lanes actually free after the copy
                #    took its slots; none free: the weakest
                #    qualifying pilot alone (the most attempts).
                max_runs_per_copy = _max_runs_per_copy(row, type_id) if copy_bpos else None
                jobs, needed, lane_sizes = self._copy_jobs_for(
                    char_slots, characters, row, on_hand, len(reserved), max_runs_per_copy,
                    probability_floor=probability_floor, material_books=material_books, qualified=inv_qualified,
                )
                # 3. Give back the slots no copy job needs; a returned slot can
                #    free an invent lane, so the lanes AND the copies are re-sized
                #    until no further slot comes back.
                while jobs is not None and len(jobs) < len(reserved):
                    for char_id, _name in reserved[len(jobs):]:
                        self._release_slot(char_slots, char_id, "copy")
                    reserved = reserved[:len(jobs)]
                    reserved_bpos = reserved_bpos[:len(jobs)]
                    jobs, needed, lane_sizes = self._copy_jobs_for(
                        char_slots, characters, row, on_hand, len(reserved), max_runs_per_copy,
                        probability_floor=probability_floor, material_books=material_books, qualified=inv_qualified,
                    )
                if copy_bpos and not reserved and (jobs is None or jobs):
                    logger.info("CharacterAssigner: type_id=%s: no free research slot for its copy", type_id)
                if needed is None:
                    note = f"the copy runs are unknown (the invention attempts are unknown); {on_hand} T1 BPC run(s) on hand"
                elif on_hand == 0:
                    note = "no T1 BPC on hand: no invention today; it starts once these copies are delivered"
                else:
                    note = f"{on_hand} T1 BPC run(s) on hand cover part of the attempts; these copies cover the rest"
                if reserved and (jobs is None or jobs):
                    copies = self._copy_actions(
                        row, type_id, type_name, t1_blueprint_type_id, reserved, jobs, note,
                        max_runs_per_copy=max_runs_per_copy, lane_sizes=lane_sizes,
                    )
                    reserved_bpos = self._charge_copies(decision, copies, reserved_bpos, char_slots, charger)
                    actions.extend(copies)
                    used_bpos.update(reserved_bpos)
                    # Which T1 BPOs this row's copies use.
                    pools.setdefault("copy_used", {}).setdefault(int(type_id), []).extend(reserved_bpos)
                if on_hand <= 0:
                    logger.info(
                        "CharacterAssigner: type_id=%s: no T1 BPC on hand; copy first, no invent action today",
                        type_id,
                    )
            if bpcs is None or bpcs:
                # Today's lanes: at most one per T1 BPC, the best pilots first.
                bpc_owners = [owner_by_item.get(e[1]) if e[1] is not None else None for e in bpcs or []]
                results, free_lanes = self._invention_results(
                    char_slots, characters, row, probability_floor=probability_floor, material_books=material_books,
                    max_lanes=len(bpcs) if bpcs is not None else None, bpc_owners=bpc_owners,
                    qualified=inv_qualified,
                )
                lanes: list[tuple[int, Any, tuple[Any, int | None, int] | None]] = (
                    [(cid, inv, None) for cid, inv in results] if bpcs is None
                    else _lanes_on_bpcs(results, bpcs, owner_by_item, pack=self._invention_pack(row))
                )
                if bpcs is not None:
                    # The lanes kept after the cap, not the free ones.
                    free_lanes = min(free_lanes, len(lanes))
                    used_bpcs.update(bpc[0] for _cid, _inv, bpc in lanes if bpc is not None)
                    # Who invents from each BPC, for a releasing row's reason.
                    takers: dict[Any, ItemDecision] = pools.setdefault("taken_by", {})
                    for _cid, _inv, bpc in lanes:
                        if bpc is not None:
                            takers.setdefault(bpc[0], decision)
                notes = _fewer_lanes_note(row, free_lanes)
                if results and bpcs is not None:
                    # Fewer lanes than the BPCs this row
                    # claimed: the rest go to the lower rows of the source,
                    # as when the row invents nothing (worded after the loop).
                    in_lanes = {bpc[0] for _cid, _inv, bpc in lanes if bpc is not None}
                    leftover = [e for e in own_bpcs if e[0] not in in_lanes]
                    lane_pilots = {cid for cid, _inv, _bpc in lanes}
                    stuck = sorted({
                        owner_by_item[e[1]] for e in leftover
                        if e[1] in owner_by_item and owner_by_item[e[1]] not in lane_pilots
                    })
                    if stuck:
                        decision.decision_reason = (
                            f"{decision.decision_reason}; owner {_pilot_names(characters, stuck)} "
                            "has no free slot for its own T1 BPC(s)"
                        )
                    if leftover:
                        _pool_bpcs(released, t1_blueprint_type_id, leftover)
                        placeholder = _released_placeholder(type_id)
                        pools.setdefault("releases", []).append((decision, list(leftover), placeholder))
                        decision.decision_reason = (
                            f"{decision.decision_reason}; fewer invent lanes than T1 BPCs today: {placeholder}"
                        )
                if not results:
                    # Never an unqualified pilot,
                    # whose chance and attempts would be another pilot's.
                    # No research slot free at all, or free
                    # slots only on pilots without the skills.
                    why = (
                        NO_FREE_SKILLED_INVENTOR_REASON
                        if any(int(s.get("free_research", 0)) > 0 for s in char_slots.values())
                        else NO_FREE_RESEARCH_SLOT_REASON
                    )
                    if bpc_owners and all(o is not None for o in bpc_owners):
                        # Every BPC is a pilot's own: only its owner may invent.
                        owners = sorted(set(bpc_owners))
                        free = any(int((char_slots.get(o) or {}).get("free_research", 0)) > 0 for o in owners)
                        _q, owner_blocked = skill_gate.for_owners(t1_blueprint_type_id, "invention", owners)
                        if owner_blocked is not None:
                            why = owner_blocked
                            _note_skill_block(decision, f"no invention today: {owner_blocked}")
                        else:
                            why = (
                                f"owner {_pilot_names(characters, owners)} "
                                f"{'lacks the invention skills' if free else 'has no free slot'}"
                            )
                    logger.info("CharacterAssigner: type_id=%s: no invention today: %s", type_id, why)
                    if bpcs:
                        # The BPCs ChainPlanner claimed
                        # for it would sit idle all day; a lower row of the
                        # same T1 source may invent from them instead.
                        # What became of each BPC is worded after
                        # every row is assigned (_reword_released_bpcs).
                        _pool_bpcs(released, t1_blueprint_type_id, bpcs)
                        placeholder = _released_placeholder(type_id)
                        pools.setdefault("releases", []).append((decision, list(bpcs), placeholder))
                        why = f"{why}; {placeholder}"
                    if "no invention today:" not in (decision.decision_reason or ""):
                        decision.decision_reason = f"{decision.decision_reason}; no invention today: {why}"
                # The producer's choice: bought one per attempt by the shopping list.
                decryptor = orow.get_invention_decryptor(row)
                for char_id, invention, bpc in lanes:
                    action = self._invent_action(
                        row, type_id, type_name, char_id, str(char_slots[char_id].get("character_name") or ""),
                        invention, decryptor,
                    )
                    if bpc is not None and bpc[1] is not None:
                        action.blueprint_item_id = bpc[1]
                        action.notes = f"{action.notes}; from T1 BPC item {bpc[1]} ({_count(bpc[2], 'run', 'runs')})"
                    if notes:
                        action.notes = f"{action.notes}; {notes}"
                    if charger is not None and not charger.charge_science(decision, action):
                        if bpc is not None:
                            used_bpcs.discard(bpc[0])  # no job on it: free for a lower row
                        continue
                    actions.append(action)
                    self._take_slot(char_slots, char_id, "invent")

        # Sub-manufacture: one action, and one manufacturing slot, per job.
        # A job left without a slot gets no action, so the shopping list
        # neither buys its materials nor subtracts its units from the
        # parents' purchase: those units are bought instead.
        if decision.is_sub_component:
            jobs = _sub_jobs(type_id, row)
            # Only a pilot with the component blueprint's skills; none: no
            # job, the units are bought (as without a free slot).
            qualified, blocked = skill_gate.check(orow.get_blueprint_type_id(row), "manufacturing")
            if blocked is not None:
                logger.info("CharacterAssigner: sub-manufacture of type_id=%s not built: %s", type_id, blocked)
                decision.pipeline_stage = NOT_BUILT_STAGE
                _append_reason(decision, f"not built: {blocked}; its units are bought")
                _note_skill_block(decision, blocked)
                return actions
            pilots: list[tuple[int | None, str | None]] = []
            ends: list[datetime | None] = []
            skill_ids = skill_gate.other_required_skill_ids(orow.get_blueprint_type_id(row), "manufacturing")
            # The slots its parent reserved at its own turn (_BuildCharger),
            # used first; extra jobs of a re-size look for a free slot.
            reserved = list(row.get("reserved_sub_pilots") or [])
            for index, job in enumerate(jobs):
                after = job.get("after_job")
                queued = isinstance(after, int) and 1 <= after <= len(pilots)
                from_reserved = not queued and bool(reserved)
                # A job beyond the free BPOs waits for an earlier job
                # on the same BPO; it goes to that job's pilot and takes no
                # slot of its own (the earlier job's slot frees first).
                if queued:
                    char_id, char_name = pilots[after - 1]
                elif from_reserved:
                    char_id = reserved.pop(0)
                    char_name = char_slots[char_id]["character_name"]
                else:
                    char_id, char_name = self._best_mfg_char(char_slots, characters, qualified=qualified)
                if char_id is None:
                    logger.info(
                        "CharacterAssigner: no free mfg slot for %d of %d sub-manufacture "
                        "jobs of type_id=%s; their units are bought instead",
                        len(jobs) - index, len(jobs), type_id,
                    )
                    break
                # A queued job starts when the earlier job on its BPO ends.
                per_run, timing = _sub_seconds_per_run(row, char_slots[char_id], char_id, skill_ids)
                start = ends[after - 1] if queued else now
                job_seconds = None if per_run is None else math.ceil(per_run * int(job["runs"]))
                end = None if start is None or job_seconds is None else start + timedelta(seconds=job_seconds)
                duration = ("; duration unknown" if job_seconds is None
                            else f"; duration {_format_duration(job_seconds)}, {timing}")
                actions.append(AssignedAction(
                    type_id=type_id,
                    type_name=type_name,
                    action_type="sub_manufacture",
                    character_id=char_id,
                    character_name=char_name,
                    quantity=job["quantity"],
                    runs=job["runs"],
                    estimated_cost_isk=job["cost"],
                    estimated_profit_isk=None,
                    estimated_completion=end,
                    notes=_sub_manufacture_notes(row, job, index, len(jobs)) + duration + (
                        f"; sequential on the same BPO (later): starts after job {after}" if queued else ""
                    ) + _on_bpc_note(job),
                    materials=job["materials"],
                    blueprint_item_id=job.get("blueprint_item_id"),
                    # The component's fee per run x this job's runs (ChainPlanner).
                    **_job_fee(job.get("fee"), job.get("fee_unknown_reason"), "sub_manufacture", type_id),
                ))
                pilots.append((char_id, char_name))
                ends.append(end)
                if not queued and not from_reserved:
                    self._take_slot(char_slots, char_id, "sub_manufacture")
            # Reserved for jobs the re-size no longer has: free again.
            for char_id in reserved:
                self._release_slot(char_slots, char_id, "sub_manufacture")
            return actions  # sub-components don't get a manufacture action

        # Research first (research_first.py): ChainPlanner planned, before
        # sizing the sub-components, how this item builds while its BPO is
        # in the lab: from an owned-BPC variant (the row is that variant),
        # from the owned-BPC runs only, or not at all. It applies only when a
        # research action was emitted; without a free research slot the BPO
        # is not in the lab and builds from the kept row as usual. A priced
        # BPO in an active industry job (`unconditional`) applies always.
        first = row.get("research_first") if isinstance(row.get("research_first"), dict) else None
        build_note: str | None = None
        if first is not None:
            research = [a for a in actions if a.action_type in ("me_research", "te_research")]
            if not research and first["mode"] != "other_bpo" and not first.get("unconditional"):
                build_note = (
                    f"BPO research planned but no research today ({research_blocked}): built from the BPO"
                    if research_blocked is not None
                    else "BPO research planned but no free research slot: built from the BPO"
                )
                sized = (
                    "its components re-sized for the BPO's batch" if can_resize
                    else first.get("sized_note")
                )
                if sized:
                    build_note += f"; {sized}"
                logger.warning(
                    "CharacterAssigner: type_id=%s: no free research slot for the planned research "
                    "on its BPO; building from the BPO instead (%s)",
                    type_id, sized or "no sub-component change",
                )
                row = first.get("kept_row") or row
                first = None
                if fell_back is not None:
                    fell_back.add(int(type_id))
            else:
                for action in research:
                    action.notes = f"{action.notes}; {first['note']}"
                if first["mode"] == "none":
                    logger.info("CharacterAssigner: type_id=%s: no manufacture: %s", type_id, first["note"])
                    _no_manufacture_today(decision, str(first["note"]).split(": not built")[0])
                    return actions

        # No T2 BPC yet: a row still copying or inventing gets
        # no manufacture, so its batch materials are not bought and its fee
        # not reserved before invented BPCs exist. Gated on the stage: an
        # invention-stage row carries no needs_invention.
        if decision.pipeline_stage in ("copying", "invention"):
            for action in actions:
                if action.action_type in ("copy", "invent"):
                    action.notes = f"{action.notes}; {NO_MANUFACTURE_NOTE}"
            logger.info(
                "CharacterAssigner: type_id=%s: stage %s, no manufacture until a T2 BPC exists",
                type_id, decision.pipeline_stage,
            )
            _no_manufacture_today(decision, stage_reason or (
                "copying the T1 BPO for invention; no T2 BPC yet" if decision.pipeline_stage == "copying"
                else "inventing from T1 BPCs; no T2 BPC yet"
            ))
            return actions

        # Manufacturing. The batch's own blueprints decide
        # who may install it; the research BPO counts unless it is in the lab.
        researching = any(a.action_type in ("me_research", "te_research") for a in actions)
        mfg_owners = _claim_owners(
            decision, owner_by_item, "manufacture", *(() if researching else ("research",)),
        )
        if len(mfg_owners) > 1:
            _no_manufacture_today(decision, (
                f"its blueprints belong to several pilots ({_pilot_names(characters, mfg_owners)}): "
                "no one pilot can install the batch"
            ))
            return actions
        # Only a pilot with the blueprint's manufacturing (or reaction)
        # skills. None at all: not built, so nothing is bought for it and its
        # sub-builds are dropped (assign's no_build). The decision gate
        # (DailyPlannerService phase 4) already turns such a top-level row
        # into a skip; this holds for any row that reaches here.
        bp_type_id = orow.get_blueprint_type_id(row)
        mfg_qualified, blocked = skill_gate.check(bp_type_id, "manufacturing")
        if blocked is not None:
            logger.info("CharacterAssigner: type_id=%s not built: %s", type_id, blocked)
            _mark_not_built(decision, blocked)
            _note_skill_block(decision, blocked)
            return actions
        if mfg_owners and not set(mfg_owners) & mfg_qualified:
            lacks = "; ".join(
                skill_gate.pilot_lacks(bp_type_id, "manufacturing", owner, prefix="owner") for owner in mfg_owners
            )
            # Not built (stage blocked), like a row no pilot can build: the
            # decision gate passed it on a corp blueprint, but the ledger booked
            # the owner's (the batch is priced on it), and only the owner may
            # install that one.
            logger.info("CharacterAssigner: type_id=%s not built: %s", type_id, lacks)
            _mark_not_built(decision, lacks)
            _note_skill_block(decision, lacks)
            return actions
        war = self._war_gate.manufacture(type_id, row) if getattr(self, "_war_gate", None) is not None else None
        if war is not None:
            # No manufacture action: its sub-builds are dropped with it (assign's no_build).
            logger.info("CharacterAssigner: type_id=%s no manufacture today: %s", type_id, war)
            _no_manufacture_today(decision, war)
            return actions
        char_id, char_name = self._best_mfg_char(char_slots, characters, only=mfg_owners, qualified=mfg_qualified)
        if char_id is None and mfg_owners:
            logger.info("CharacterAssigner: type_id=%s: its blueprint's owner has no free mfg slot", type_id)
            _no_manufacture_today(decision, f"owner {_pilot_names(characters, mfg_owners)} has no free slot")
        mfg_skill_ids = skill_gate.other_required_skill_ids(bp_type_id, "manufacturing")
        if char_id is not None and first is not None and first["mode"] == "part":
            actions.append(AssignedAction(
                type_id=type_id,
                type_name=type_name,
                action_type="manufacture",
                character_id=char_id,
                character_name=char_name,
                quantity=first["quantity"],
                runs=first["runs"],
                # The producer priced the whole batch, not this part of it:
                # unknown, with the reason in the note, not a wrong figure.
                estimated_cost_isk=None,
                estimated_build_cost_isk=None,
                estimated_profit_isk=None,
                estimated_completion=None,
                notes=f"Build: {decision.decision_reason}; {first['note']}; {first['cost_unknown_reason']}",
                materials=dict(first["materials"]),
                **_job_fee(
                    _times_runs(orow.get_manufacturing_fee_per_run(row), first["runs"]),
                    orow.get_manufacturing_fee_unknown_reason(row),
                    "manufacture", type_id,
                ),
            ))
            war = self._pilot_war_hold(type_id, row, int(first["runs"]), char_slots[char_id], char_id, mfg_skill_ids)
            if war is not None:
                actions.pop()
                logger.info("CharacterAssigner: type_id=%s no manufacture today: %s", type_id, war)
                _no_manufacture_today(decision, war)
                return actions
            self._take_slot(char_slots, char_id, "manufacture")
            if charger is not None and not charger.charge(decision, actions[-1], int(first["runs"])):
                actions.pop()
                self._release_slot(char_slots, char_id, "manufacture")
            else:
                _time_manufacture(actions[-1], row, char_slots[char_id], now, mfg_skill_ids)
                _take_buy_exit(decision, actions[-1], row)
                _component_buy_reasons(decision, actions[-1], characters)
        elif char_id is not None:
            # Both live under manufacturing_job. A top-level runs_per_batch /
            # runs / estimated_material_cost is written by no producer, so
            # every manufacture action used to get 1 run and a 0 ISK cost --
            # and the shopping list bought materials for one run of the batch.
            runs = _batch_runs(type_id, row)
            # The batch's material cost, or None when the producer could not
            # price it -- unknown, not free.
            estimated_cost = orow.get_material_cost_total(row)
            estimated_profit = decision.absolute_profit_per_batch
            notes = f"Build: {decision.decision_reason}"
            # A lower-bound total cost is no build
            # cost to learn cost_multiplier from (FeedbackProcessor skips None).
            upper_bound = orow.get_profit_upper_bound_reason(row)
            build_cost = None if upper_bound is not None else orow.get_total_cost(row)
            if upper_bound is not None and upper_bound not in notes:
                notes += f"; {upper_bound}; build cost left unknown for feedback"
            if build_note:
                notes += f"; {build_note}"
            if first is not None and first.get("build_note"):
                notes += f"; {first['build_note']}"
            if first is not None and first["mode"] == "variant":
                # The owned-BPC variant's own profit, scored like the kept row's.
                estimated_profit = first.get("profit")
                notes += f"; {first['note']}"
                if first.get("profit_unknown_reason"):
                    notes += f"; profit unknown: {first['profit_unknown_reason']}"
            # The batch's unit total, so feedback can turn the batch cost into
            # a per-unit cost (FeedbackProcessor compares per unit). None when
            # the row carries none -- feedback then skips the cost update.
            batch_units = orow.get_product_quantity(row)
            actions.append(AssignedAction(
                type_id=type_id,
                type_name=type_name,
                action_type="manufacture",
                character_id=char_id,
                character_name=char_name,
                quantity=batch_units if batch_units > 0 else None,
                runs=runs,
                estimated_cost_isk=estimated_cost,
                # Materials + job fees for the batch: the closest counterpart
                # of a realized industry-build unit cost, which includes the
                # manufacturing install fee (FeedbackProcessor compares these;
                # the remaining differences are documented there).
                estimated_build_cost_isk=build_cost,
                estimated_profit_isk=estimated_profit,
                estimated_completion=None,
                notes=notes,
                materials=orow.get_batch_materials(row),
                **_job_fee(
                    orow.get_manufacturing_fee(row), orow.get_manufacturing_fee_unknown_reason(row),
                    "manufacture", type_id,
                ),
            ))
            day_runs = self._day_runs.get(int(type_id)) if first is None or first["mode"] == "other_bpo" else None
            late = False
            if day_runs is not None:
                # The type's runs are sized at the builder pilot's time; the
                # assigned pilot may be slower (fewer runs fit before the check).
                batch_seconds, _ = _manufacturing_seconds(row, runs, char_slots[char_id], char_id, mfg_skill_ids)
                pilot_runs = None if not batch_seconds else day_sized_runs(
                    seconds_per_run=batch_seconds / runs, room_runs=int(decision.market_room_runs),
                    deadlines=self._deadlines)
                if pilot_runs is None:
                    late = True
                    actions[-1].notes += f"; ends after the daily check at {char_name}'s skills"
                else:
                    day_runs = min(day_runs, pilot_runs)
            if day_runs is not None and day_runs != runs:
                hours = (_manufacturing_seconds(row, day_runs, char_slots[char_id], char_id, mfg_skill_ids)[0] or 0) / 3600
                cut_batch(actions[-1], day_runs, runs)
                actions[-1].notes += f"; sized to {day_runs} runs, {hours:.0f}h of job time" + (
                    "" if late else " (ends before a daily check)")
                # The charger cuts to market_cap_runs: the sized batch is the cap now.
                decision.market_cap_runs = runs = day_runs
            war = self._pilot_war_hold(type_id, row, runs, char_slots[char_id], char_id, mfg_skill_ids)
            if war is not None:
                actions.pop()
                logger.info("CharacterAssigner: type_id=%s no manufacture today: %s", type_id, war)
                _no_manufacture_today(decision, war)
                return actions
            self._take_slot(char_slots, char_id, "manufacture")
            if charger is not None and not charger.charge(
                    decision, actions[-1], runs, whole_bpc=row is decision.overview_row):
                actions.pop()
                self._release_slot(char_slots, char_id, "manufacture")
            else:
                _time_manufacture(actions[-1], row, char_slots[char_id], now, mfg_skill_ids)
                _take_buy_exit(decision, actions[-1], row)
                _component_buy_reasons(decision, actions[-1], characters)
        else:
            logger.debug("CharacterAssigner: no free mfg slot for type_id=%s", type_id)

        return actions

    def _research_actions(
        self,
        *,
        decision: ItemDecision,
        row: dict[str, Any],
        char_slots: dict[int, dict[str, Any]],
        characters: list[dict[str, Any]],
        now: datetime,
        skill_gate: _SkillGate,
        research_owners: list[int],
        charger: _BuildCharger | None = None,
        blocked_out: list[str] | None = None,
    ) -> list[AssignedAction]:
        """The row's ME / TE research actions, slots taken. Each is charged
        to the wallet's science pot (`charger`); one that does not fit is
        dropped. `blocked_out` gets why a planned research got no job, when
        it is the skills (research first then builds from the BPO, saying so)."""
        actions: list[AssignedAction] = []
        type_id, type_name = decision.type_id, decision.type_name
        me_scheduled, lab_free_at = False, now
        me_pilot: tuple[int | None, str | None] = (None, None)
        research_blocked: str | None = None
        if row.get("needs_me_research"):
            bp_type_id = self._research_blueprint_type_id(row, type_id, "ME")
            qualified, blocked = (
                (frozenset(), None) if bp_type_id is None
                else skill_gate.for_owners(bp_type_id, "research_material", research_owners)
            )
            char_id, char_name = (
                (None, None) if bp_type_id is None or blocked is not None
                else self._best_research_char(char_slots, characters, only=research_owners, qualified=qualified)
            )
            if blocked is not None:
                research_blocked = blocked
                _append_reason(decision, f"no ME research today: {blocked}")
            me_action = None
            if char_id is not None:
                me_timing = _research_timing(
                    row, "research_material", "me_current", "me_research_target", now,
                    f"ME research: {row.get('me_current', '?')} → {row.get('me_research_target', '?')}",
                    _pilot_skills(char_slots, char_id), pilot_id=char_id,
                )
                me_action = AssignedAction(
                    type_id=bp_type_id,
                    type_name=type_name + " BPO",
                    action_type="me_research",
                    character_id=char_id,
                    character_name=char_name,
                    quantity=None,
                    runs=None,
                    estimated_cost_isk=None,
                    estimated_profit_isk=None,
                    **me_timing,
                    **_job_fee(
                        *_research_fee(row, "research_material", "me_current", "me_research_target"),
                        "me_research", type_id,
                    ),
                )
            war = None if me_action is None else self._war_hold(type_id, [type_id], _seconds_until(me_action, now))
            if war is not None:
                _append_reason(decision, f"no ME research today: {war}")
                me_action = None
            if me_action is not None and (charger is None or charger.charge_science(decision, me_action)):
                # EVE runs one job per blueprint: a TE job on the same BPO starts after this one.
                lab_free_at: datetime | None = me_action.estimated_completion
                me_scheduled = True
                me_pilot = (char_id, char_name)
                actions.append(me_action)
                self._take_slot(char_slots, char_id, "me_research")
            elif char_id is None and bp_type_id is not None:
                logger.debug("CharacterAssigner: no free research slot for ME research on type_id=%s", type_id)

        if row.get("needs_te_research"):
            bp_type_id = self._research_blueprint_type_id(row, type_id, "TE")
            qualified, blocked = (
                (frozenset(), None) if bp_type_id is None
                else skill_gate.for_owners(bp_type_id, "research_time", research_owners)
            )
            if me_scheduled:
                # Queued behind the ME job on the same BPO (one job per
                # blueprint): it cannot start in this plan, so it goes to the
                # ME pilot and takes no research slot now -- if that pilot
                # has the TE research skills.
                char_id, char_name = me_pilot
                if blocked is None and char_id not in qualified:
                    blocked = skill_gate.pilot_lacks(bp_type_id, "research_time", char_id, prefix="ME pilot")
            else:
                char_id, char_name = (
                    (None, None) if bp_type_id is None or blocked is not None
                    else self._best_research_char(char_slots, characters, only=research_owners, qualified=qualified)
                )
            if blocked is not None:
                char_id, char_name = None, None
                research_blocked = research_blocked or blocked
                _append_reason(decision, f"no TE research today: {blocked}")
            if char_id is not None:
                te_action = AssignedAction(
                    type_id=bp_type_id,
                    type_name=type_name + " BPO",
                    action_type="te_research",
                    character_id=char_id,
                    character_name=char_name,
                    quantity=None,
                    runs=None,
                    estimated_cost_isk=None,
                    estimated_profit_isk=None,
                    **_research_timing(
                        row, "research_time", "te_current", "te_research_target", lab_free_at,
                        _te_research_note(row), _pilot_skills(char_slots, char_id),
                        after_me=me_scheduled, pilot_id=char_id,
                    ),
                    **_job_fee(
                        *_research_fee(row, "research_time", "te_current", "te_research_target"),
                        "te_research", type_id,
                    ),
                    queued_after_me=me_scheduled,
                )
                war = self._war_hold(type_id, [type_id], _seconds_until(te_action, now))
                if war is not None:
                    _append_reason(decision, f"no TE research today: {war}")
                elif charger is None or charger.charge_science(decision, te_action):
                    actions.append(te_action)
                    if not me_scheduled:
                        self._take_slot(char_slots, char_id, "te_research")

        if research_blocked is not None and blocked_out is not None:
            blocked_out.append(research_blocked)
        return actions

    def get_character_name_map(self, characters_service: Any) -> dict[int, str]:
        """{character_id: character_name}, resolved via list_characters().

        ActionPlanBuilder needs the pilot name for each in-flight job's
        deliver row (installer_id -> name) but must not reach for
        characters_service itself -- that is a service it does not own.
        This reuses the same characters_service.list_characters() call
        _compute_available_slots already resolves names from, so Phase 8
        does not have to invent its own name-resolution path.
        """
        characters = self._get_characters(characters_service)
        result: dict[int, str] = {}
        for char in characters:
            char_id = int(char.get("character_id") or char.get("id") or 0)
            if char_id <= 0:
                continue
            result[char_id] = str(char.get("character_name") or char.get("name") or "")
        return result

    def _get_characters(self, characters_service: Any) -> list[dict[str, Any]]:
        """Fetch characters list from service.

        CharacterManager.get_characters() raises ValueError when it has no
        cached characters yet — that is the only condition meaning "no
        characters to assign". Any other exception is a real failure deeper
        in the stack and must propagate, not be logged away as an empty
        roster (that used to hide genuine bugs behind a "no characters"
        warning).
        """
        try:
            chars = characters_service.list_characters()
        except ValueError:
            return []
        if isinstance(chars, list):
            return [c if isinstance(c, dict) else c.__dict__ for c in chars]
        return []

    def _compute_available_slots(
        self,
        characters: list[dict[str, Any]],
        industry_jobs: list[Any],
        now: datetime,
    ) -> dict[int, dict[str, Any]]:
        """Compute free slot counts per character, treating end_date < now as already delivered.

        The one place the user's industry exclusion applies: a character with
        industry_enabled=False (the flag the UI filters on) gets no slot, so
        no assignment of any type (manufacture, sub_manufacture, copy, ME/TE
        research, invent) can pick it. Its in-flight jobs are still delivered
        (ActionPlanBuilder works from the jobs, not from these slots)."""
        slot_map: dict[int, dict[str, Any]] = {}
        excluded: list[int] = []
        for char in characters:
            char_id = int(char.get("character_id") or char.get("id") or 0)
            if char_id <= 0:
                continue
            if not char.get("industry_enabled", True):
                excluded.append(char_id)
                continue

            levels = skill_levels_by_name(char)
            max_mfg = _slot_capacity(levels, MFG_SLOT_SKILLS)
            max_research = research_slot_capacity(levels)
            slot_map[char_id] = {
                "character_id": char_id,
                "character_name": str(char.get("character_name") or char.get("name") or ""),
                "free_mfg": max_mfg,
                "free_research": max_research,
                "total_active_jobs": 0,
                "skills": levels,
                # None: no skill list loaded for this pilot (unknown, not level 0).
                "skills_by_id": skill_levels_by_id(char) if _skills_loaded(char) else None,
            }
        if excluded:
            logger.info(
                "CharacterAssigner: characters %s are excluded from industry (industry_enabled=False); "
                "no job is assigned to them", sorted(excluded),
            )

        # Deduct active jobs (treat end_date < now as already delivered — slots free)
        for job in industry_jobs:
            char_id = _job_attr(job, "character_id") or _job_attr(job, "installer_id")
            if char_id is None:
                continue
            char_id = int(char_id)
            if char_id not in slot_map:
                continue

            status = str(_job_attr(job, "status") or "").lower()
            if status == "delivered":
                continue  # already done

            end_date_raw = _job_attr(job, "end_date")
            if end_date_raw is not None:
                try:
                    if isinstance(end_date_raw, str):
                        end_date = datetime.fromisoformat(end_date_raw.replace("Z", "+00:00")).replace(tzinfo=None)
                    elif isinstance(end_date_raw, datetime):
                        end_date = end_date_raw.replace(tzinfo=None)
                    else:
                        end_date = None
                    if end_date is not None and end_date <= now:
                        # Job complete but not delivered — slots already freed in game
                        continue
                except ValueError:
                    # Unparseable end_date: count the job as active (the
                    # conservative choice -- it keeps its slot).
                    pass

            # activity_id is now a real column on both job ORM models,
            # backfilled from `raw` for pre-existing rows and set directly on new
            # syncs. The `raw` fallback below stays anyway: a database that has
            # not yet run that migration still has activity_id NULL/0 on every
            # row, and without this fallback slot deduction would silently stop
            # working there. Do not remove it until every deployed database is
            # confirmed migrated.
            activity_id = int(_job_attr(job, "activity_id") or 0)
            if activity_id == 0:
                raw = _job_attr(job, "raw")
                if isinstance(raw, dict):
                    activity_id = int(raw.get("activity_id") or 0)

            if activity_id == ACTIVITY_MANUFACTURING:
                slot_map[char_id]["free_mfg"] = max(0, slot_map[char_id]["free_mfg"] - 1)
            elif activity_id in (ACTIVITY_RESEARCHING_TE, ACTIVITY_RESEARCHING_ME, ACTIVITY_COPYING, ACTIVITY_INVENTION):
                slot_map[char_id]["free_research"] = max(0, slot_map[char_id]["free_research"] - 1)

            slot_map[char_id]["total_active_jobs"] = slot_map[char_id]["total_active_jobs"] + 1

        return slot_map

    def _best_mfg_char(
        self, char_slots: dict[int, dict], characters: list[dict], only: list[int] | None = None,
        *, qualified: frozenset[int],
    ) -> tuple[int | None, str | None]:
        """Among the pilots with the job's skills (`qualified`, _SkillGate),
        the one with most free manufacturing slots; tie-break by fewest
        total active jobs. `only`: the blueprint owner(s) allowed."""
        candidates = [(s["free_mfg"], s["total_active_jobs"], s["character_id"], s["character_name"])
                      for s in char_slots.values() if s["free_mfg"] > 0
                      and s["character_id"] in qualified
                      and (not only or s["character_id"] in only)]
        if not candidates:
            return None, None
        candidates.sort(key=lambda x: (-x[0], x[1]))
        best = candidates[0]
        return best[2], best[3]

    @staticmethod
    def _research_blueprint_type_id(row: dict[str, Any], type_id: int, kind: str) -> int | None:
        """The blueprint to research, or None (WARNING): a product id is not a blueprint."""
        bp_type_id = orow.get_blueprint_type_id(row)
        # Unreachable today: needs_me/te_research is set only by
        # ChainPlanner._plan_t1_chain for an owned BPO found through this same
        # accessor (and copied onto a research-first variant of the same
        # blueprint), so a flagged row always has a blueprint id. Kept so a
        # future flag source cannot schedule research on a product id.
        if bp_type_id is None:
            logger.warning(
                "CharacterAssigner: %s research flagged for type_id=%s but its row has no "
                "blueprint type id; not creating a research action",
                kind, type_id,
            )
        return bp_type_id

    def _best_research_char(
        self, char_slots: dict[int, dict], characters: list[dict], only: list[int] | None = None,
        *, qualified: frozenset[int],
    ) -> tuple[int | None, str | None]:
        """Among the pilots with the research's skills (`qualified`), the one
        with most free research slots; tie-break by fewest active jobs.
        `only`: the blueprint owner(s) allowed."""
        candidates = [(s["free_research"], s["total_active_jobs"], s["character_id"], s["character_name"])
                      for s in char_slots.values() if s["free_research"] > 0
                      and s["character_id"] in qualified
                      and (not only or s["character_id"] in only)]
        if not candidates:
            return None, None
        candidates.sort(key=lambda x: (-x[0], x[1]))
        best = candidates[0]
        return best[2], best[3]

    def _invention_results(
        self, char_slots: dict[int, dict], characters: list[dict], row: dict[str, Any], *,
        probability_floor: float, material_books: dict[int, Any], max_lanes: int | None = None,
        bpc_owners: list[int | None] | None = None, qualified: frozenset[int],
    ) -> tuple[list[tuple[int, Any]], int]:
        """(the invent actions' (pilot, figures), the free lanes today): over
        the free qualifying lanes when there is more than one, else the single
        best free pilot. `max_lanes` (one lane per T1 BPC)
        keeps the best pilots' lanes only. `bpc_owners`: the
        owner of each BPC (None: corp); every BPC a pilot's own limits the
        lanes to their owners, and an owner keeps a lane per own BPC. No
        slot is taken here."""
        if max_lanes is not None and max_lanes <= 0:
            return [], 0
        # Only pilots with the SDE invention skills (`qualified`, _SkillGate).
        lanes = [cid for cid in self._invention_lanes(char_slots, row) if cid in qualified]
        owners = [o for o in bpc_owners or [] if o is not None]
        only = sorted(set(owners)) if bpc_owners and len(owners) == len(bpc_owners) else None
        if only is not None:
            lanes = [cid for cid in lanes if cid in only]
        if max_lanes is not None and len(lanes) > max_lanes:
            lanes = self._best_lanes(char_slots, row, lanes, max_lanes, owner_need=owners)
        if len(lanes) > 1:
            return assigned_invention_lanes(
                row, lanes=[(cid, char_slots[cid].get("skills_by_id")) for cid in lanes],
                probability_floor=probability_floor, material_books=material_books,
            ), len(lanes)
        # One lane or none: the single best free pilot with the SDE
        # invention skills, among the owners when every BPC is a pilot's own.
        # A pilot whose skills are not loaded never qualifies.
        char_id, _name = self._best_invention_char(char_slots, characters, row, only=only, qualified=qualified)
        if char_id is None:
            return [], 0
        return [(char_id, assigned_invention(
            row, character_id=char_id,
            # None: this pilot's skills are not loaded (not level 0).
            skill_levels_by_id=char_slots[char_id].get("skills_by_id"),
            probability_floor=probability_floor, material_books=material_books,
        ))], 1

    @staticmethod
    def _best_lanes(
        char_slots: dict[int, dict], row: dict[str, Any], lanes: list[int], count: int,
        owner_need: list[int] | None = None,
    ) -> list[int]:
        """The `count` lanes of the pilots with the highest invention skill
        factor for this item (ties: the lower id). `owner_need`:
        one pilot id per owner-bound BPC; those owners' lanes come first,
        one per own BPC, as only they can invent from them."""
        skills = orow.get_invention_skill_set(row)
        skill_set = InventionSkillSet(skills[0], skills[1]) if skills is not None else None

        def _factor(cid: int) -> float:
            if skill_set is None:
                return 0.0
            return invention_skill_factor(skill_set, char_slots[cid].get("skills_by_id") or {})

        ranked = sorted(lanes, key=lambda cid: (-_factor(cid), cid))
        chosen: list[int] = []
        for owner in owner_need or []:
            if owner in ranked and len(chosen) < count:
                ranked.remove(owner)
                chosen.append(owner)
        chosen.extend(ranked[:max(0, count - len(chosen))])
        return sorted(chosen, key=lambda cid: (-_factor(cid), cid))

    def _copy_jobs_for(
        self, char_slots: dict[int, dict], characters: list[dict], row: dict[str, Any], on_hand: int,
        job_count: int, max_runs_per_copy: int | None, *, probability_floor: float, material_books: dict[int, Any],
        qualified: frozenset[int],
    ) -> tuple[list[dict[str, int]] | None, int | None, list[int] | None]:
        """(copy jobs, the attempts needed, the lane sizes the copies match)
        for the invent lanes free now: the T1 BPC runs the invention needs
        (_copy_need) less the runs on hand, shaped as copies x runs per copy
        over at most `job_count` BPOs (_shape_copy_jobs). (None, None, None)
        when the attempts are unknown."""
        results, _free = self._invention_results(
            char_slots, characters, row, probability_floor=probability_floor, material_books=material_books,
            qualified=qualified,
        )
        needed = self._copy_need(
            results, char_slots, row, probability_floor=probability_floor, material_books=material_books, qualified=qualified,
        )
        if needed is None:
            return None, None, None
        copy_runs = max(0, needed - on_hand)
        wholes = [inv.whole_attempts for _cid, inv in results]
        lane_sizes = [int(w) for w in wholes] if wholes and all(w is not None for w in wholes) else [copy_runs]
        return _shape_copy_jobs(
            copy_runs, lane_sizes, max(1, job_count), max_runs_per_copy, _copy_seconds_per_run(row),
        ), needed, lane_sizes

    def _release_slot(self, char_slots: dict[int, dict], char_id: int, action_type: str) -> None:
        """Give back one slot taken by _take_slot (a reserved copy not needed)."""
        slot = char_slots.get(char_id)
        if slot is None:
            return
        if action_type in self._MFG_ACTIONS:
            slot["free_mfg"] = slot.get("free_mfg", 0) + 1
        elif action_type in self._RESEARCH_ACTIONS:
            slot["free_research"] = slot.get("free_research", 0) + 1

    def _reserve_owned_copy_pilots(
        self, char_slots: dict[int, dict], row: dict[str, Any], copy_bpos: list[Any], owner_by_item: dict[int, int],
        qualified: frozenset[int],
    ) -> tuple[list[tuple[int, str | None]], list[Any], list[int], list[int]]:
        """(pilots, the BPO each copies, owners with no free slot, owners
        without the copying skills): a pilot's own T1 BPO is copied by that
        pilot only, first; the corp BPOs then go to the
        pilots with the copying skills (`qualified`) _reserve_copy_pilots
        steers to."""
        reserved: list[tuple[int, str | None]] = []
        reserved_bpos: list[Any] = []
        blocked: list[int] = []
        unskilled: list[int] = []
        corp: list[Any] = []
        for bpo in copy_bpos:
            owner = owner_by_item.get(bpo) if isinstance(bpo, int) else None
            if owner is None:
                corp.append(bpo)
            elif owner not in qualified:
                if owner not in unskilled:
                    unskilled.append(owner)
            elif int((char_slots.get(owner) or {}).get("free_research", 0)) > 0:
                reserved.append((owner, char_slots[owner].get("character_name")))
                reserved_bpos.append(bpo)
                self._take_slot(char_slots, owner, "copy")
            elif owner not in blocked:
                blocked.append(owner)
        for pilot, bpo in zip(self._reserve_copy_pilots(char_slots, row, len(corp), qualified), corp):
            reserved.append(pilot)
            reserved_bpos.append(bpo)
        return reserved, reserved_bpos, blocked, unskilled

    def _reserve_copy_pilots(
        self, char_slots: dict[int, dict], row: dict[str, Any], count: int, qualified: frozenset[int],
    ) -> list[tuple[int, str | None]]:
        """Take up to `count` research slots for copy jobs on pilots with the
        copying skills (`qualified`), steered away from the inventors:
        pilots who cannot run this invention first (most free
        slots first), then the inventors weakest first, so the best inventor
        copies only when nobody else can."""
        skills = orow.get_invention_skill_set(row)
        skill_set = InventionSkillSet(skills[0], skills[1]) if skills is not None else None
        required = self._required_levels(row)
        reserved: list[tuple[int, str | None]] = []
        for _ in range(max(0, int(count))):
            candidates = []
            for cid, slot in char_slots.items():
                if int(slot.get("free_research", 0)) <= 0 or cid not in qualified:
                    continue
                levels = slot.get("skills_by_id")
                inventor = (
                    skill_set is not None and required is not None and levels is not None
                    and can_run_invention(required, levels)
                )
                factor = invention_skill_factor(skill_set, levels) if inventor and skill_set is not None else 0.0
                candidates.append((
                    1 if inventor else 0, factor, -int(slot.get("free_research", 0)),
                    int(slot.get("total_active_jobs", 0)), cid,
                ))
            if not candidates:
                break
            cid = min(candidates)[-1]
            reserved.append((cid, char_slots[cid].get("character_name")))
            self._take_slot(char_slots, cid, "copy")
        return reserved

    def _copy_need(
        self, results: list[tuple[int, Any]], char_slots: dict[int, dict], row: dict[str, Any], *,
        probability_floor: float, material_books: dict[int, Any], qualified: frozenset[int],
    ) -> int | None:
        """The T1 BPC runs the invention needs (one per attempt): today's
        free invent lanes' total; with none free, the weakest qualifying
        pilot alone (the most attempts: never short); nobody qualifying, the
        producer's whole attempts. None when unknown."""
        if results:
            wholes = [inv.whole_attempts for _cid, inv in results]
            return None if any(w is None for w in wholes) else sum(int(w) for w in wholes)
        required = self._required_levels(row)
        qualifying = [
            cid for cid, slot in sorted(char_slots.items())
            if required is not None and slot.get("skills_by_id") is not None and cid in qualified
            and can_run_invention(required, slot["skills_by_id"])
        ]
        if qualifying:
            wholes = [
                assigned_invention(
                    row, character_id=cid, skill_levels_by_id=char_slots[cid]["skills_by_id"],
                    probability_floor=probability_floor, material_books=material_books,
                ).whole_attempts
                for cid in qualifying
            ]
            return None if any(w is None for w in wholes) else max(int(w) for w in wholes)
        needed = (orow.get_invention_costs(row) or {}).get("whole_attempts")
        if isinstance(needed, (int, float)) and not isinstance(needed, bool) and needed > 0:
            return int(needed)
        return None

    @staticmethod
    def _required_levels(row: dict[str, Any]) -> dict[int, int] | None:
        """The row's required invention skill levels (the producer's, else
        level 1 of each skill in its set); None without a skill set."""
        skills = orow.get_invention_skill_set(row)
        if skills is None:
            return None
        return orow.get_invention_required_skill_levels(row) or required_invention_skill_levels(
            InventionSkillSet(skills[0], skills[1]), [],
        )

    def _copy_actions(
        self, row: dict[str, Any], type_id: int, type_name: str, t1_blueprint_type_id: int,
        pilots: list[tuple[int, str | None]], jobs: list[dict[str, int]] | None, note: str, *,
        max_runs_per_copy: int | None = None, lane_sizes: list[int] | None = None,
        lead: str | None = "Copy T1 BPO to feed invention pipeline",
        fee_per_run: tuple[float | None, str | None] | None = None,
    ) -> list[AssignedAction]:
        """One copy action per reserved pilot, each one copy job on its own
        free T1 BPO (a BPO is in one job at a time, a corp BPO is installed by
        any pilot). In EVE a copy job's runs are its number of copies, each
        with its own licensed runs; here `quantity` is the copies and `runs`
        the copied BPC runs in all (copies x runs per copy), which the copy
        fee is charged on (job_cost.py) and one invention attempt uses one
        of. `jobs` None: the runs are unknown. The slots are already taken.
        `lead`: the notes' first clause (a stock copy: its stock note). `fee_per_run`: (fee
        per copied run, why unknown) instead of the row's T1 source copy fee."""
        actions: list[AssignedAction] = []
        for index, (char_id, char_name) in enumerate(pilots):
            job = jobs[index] if jobs is not None and index < len(jobs) else None
            runs = None if job is None else job["copies"] * job["runs_per_copy"]
            shape: list[str] = []
            if job is not None:
                copies = job["copies"]
                shape.append(f"make {_count(copies, 'copy', 'copies')} × {_count(job['runs_per_copy'], 'run', 'runs')}")
                if lane_sizes and len(lane_sizes) > 1:
                    shape.append(f"for invent lanes of {' + '.join(str(n) for n in lane_sizes)} attempts")
                if job.get("short"):
                    shape.append(
                        f"more copies are needed than one job makes: {job['short']} more in a later plan"
                    )
                if max_runs_per_copy is None:
                    shape.append("runs per copy not capped: the SDE max runs per copy is unknown")
                if _copy_seconds_per_run(row) is None:
                    shape.append("the SDE copy time is unknown: copies per job not checked against the 30-day job limit")
            actions.append(AssignedAction(
                type_id=t1_blueprint_type_id,
                type_name=type_name + " (copy)",
                action_type="copy",
                character_id=char_id,
                character_name=char_name,
                quantity=None if job is None else job["copies"],
                # The copied BPC runs (one per invention attempt); None when
                # the attempts are unknown.
                runs=runs,
                estimated_cost_isk=None,
                estimated_profit_isk=None,
                estimated_completion=None,
                notes="; ".join([
                    *([lead] if lead else []),
                    *([f"BPO {index + 1} of {len(pilots)}"] if len(pilots) > 1 else []),
                    *shape,
                    *([note] if note else []),
                ]),
                **_job_fee(
                    _times_runs(orow.get_source_copy_fee_per_run(row), runs) if fee_per_run is None
                    else _times_runs(fee_per_run[0], runs),
                    _rate_fee_reason(
                        row, "source_copy_job_cost_per_run", runs,
                        "the copy runs are unknown (the invention attempts are unknown)",
                    ) if fee_per_run is None else fee_per_run[1],
                    "copy", type_id,
                ),
            ))
        return actions

    def _charge_copies(
        self, decision: ItemDecision, copies: list[AssignedAction], bpos: list[Any],
        char_slots: dict[int, dict], charger: _BuildCharger | None,
    ) -> list[Any]:
        """Charge each copy (its slot already taken) to the science pot; drop
        those that do not fit, in place, giving their slot back. The BPOs of
        the copies kept."""
        if charger is None:
            return bpos
        kept: list[Any] = []
        for action, bpo in list(zip(copies, bpos)):
            if charger.charge_science(decision, action):
                kept.append(bpo)
            else:
                copies.remove(action)
                self._release_slot(char_slots, action.character_id, "copy")
        return kept

    @staticmethod
    def _invention_lanes(char_slots: dict[int, dict], row: dict[str, Any]) -> list[int]:
        """One entry (the pilot's id) per FREE research slot of every pilot
        that can run this invention: its loaded skills reach every required
        level (the producer's required_skill_levels, else level 1 of each
        skill in the set). The producer counts the same pilots' total slots
        (invention_model.invention_lanes). A row without a skill set: none."""
        required = CharacterAssigner._required_levels(row)
        if required is None:
            return []
        lanes: list[int] = []
        for cid in sorted(char_slots):
            slot = char_slots[cid]
            levels = slot.get("skills_by_id")
            if levels is None or int(slot.get("free_research", 0)) <= 0:
                continue
            if can_run_invention(required, levels):
                lanes.extend([cid] * int(slot["free_research"]))
        return lanes

    @staticmethod
    def _invent_action(
        row: dict[str, Any], type_id: int, type_name: str, char_id: int, char_name: str | None,
        invention: Any, decryptor: tuple[int, str] | None,
    ) -> AssignedAction:
        """One invent action: its pilot's chance, whole attempts (runs, read
        by the shopping list; None buys nothing) and cost, and the fee of
        the attempts it launches (Capital Reserved)."""
        return AssignedAction(
            type_id=type_id,
            type_name=type_name,
            action_type="invent",
            character_id=char_id,
            character_name=char_name,
            quantity=None,
            runs=invention.whole_attempts,
            estimated_cost_isk=invention.cost_isk,
            estimated_profit_isk=None,
            estimated_completion=None,
            notes="; ".join([
                "Invention: BPC stock below pipeline threshold",
                *([f"use {decryptor[1]}"] if decryptor else []),
                *([invention.note] if invention.note else []),
            ]),
            decryptor_type_id=decryptor[0] if decryptor else None,
            decryptor_type_name=decryptor[1] if decryptor else None,
            invention_probability=invention.probability,
            invention_best_probability=invention.best_probability,
            invention_expected_attempts=invention.expected_attempts,
            invention_chance_reason=invention.reason,
            # The cash for the jobs really launched: the fee of one
            # attempt x the whole attempts (runs), not the expected.
            **_job_fee(
                _times_runs(orow.get_invention_fee_per_attempt(row), invention.whole_attempts),
                _rate_fee_reason(
                    row, "job_cost_per_attempt", invention.whole_attempts,
                    "the invention attempts are unknown",
                ),
                "invent", type_id,
            ),
        )

    def _best_invention_char(
        self, char_slots: dict[int, dict], characters: list[dict], row: dict[str, Any] | None = None,
        only: list[int] | None = None, *, qualified: frozenset[int] | None = None,
    ) -> tuple[int | None, str | None]:
        """The free pilot with the highest invention skill factor for this
        item: the producer's invention_chance skills (the same rule as the
        chance it assumed). A row without them ranks by the generic
        SCIENCE_SKILLS sum (logged at INFO). Pilots excluded from industry
        have no slot (see _compute_available_slots). Ties break toward the
        fewest active jobs.

        Only a pilot who can run the invention (every required skill level,
        _required_levels) is ranked: an unqualified
        pilot's chance would size another pilot's attempts (an under-buy). A
        pilot whose skills are not loaded never qualifies, nor one outside
        `qualified` (the SDE invention skills, _SkillGate; None only for a
        direct ranking call). None: nobody free qualifies."""
        skills = orow.get_invention_skill_set(row or {})
        skill_set = InventionSkillSet(skills[0], skills[1]) if skills is not None else None
        required = self._required_levels(row or {}) if skill_set is not None else None
        if skill_set is None:
            logger.info(
                "CharacterAssigner: type_id=%s carries no invention skills from the producer; "
                "ranking inventors by the generic %s sum",
                (row or {}).get("type_id"), "/".join(SCIENCE_SKILLS),
            )
        candidates = []
        for slot in char_slots.values():
            if slot.get("free_research", 0) <= 0:
                continue
            if only is not None and slot["character_id"] not in only:
                continue  # a pilot's own BPC is that pilot's job
            loaded = slot.get("skills_by_id")
            if loaded is None or (qualified is not None and slot["character_id"] not in qualified):
                continue
            if required is not None and not can_run_invention(required, loaded):
                continue
            if skill_set is not None:
                score = invention_skill_factor(skill_set, slot.get("skills_by_id") or {})
            else:
                levels = slot.get("skills") or {}
                score = float(sum(int(levels.get(name, 0) or 0) for name in SCIENCE_SKILLS))
            candidates.append(
                (-score, slot.get("total_active_jobs", 0),
                 slot["character_id"], slot["character_name"])
            )
        if not candidates:
            return None, None
        candidates.sort()
        return candidates[0][2], candidates[0][3]


class _SkillGate:
    """Which industry pilots can run one SDE activity of one blueprint: those
    whose loaded skills meet every level of its activities.<activity>.skills
    (the shared character_slots helpers). A pilot whose skills are not loaded
    never qualifies; requirements the SDE data does not give qualify nobody.
    Slots play no part: the callers pick among the qualified."""

    def __init__(self, blueprint_data: Any, char_slots: dict[int, dict[str, Any]]) -> None:
        self._data = blueprint_data
        self._slots = char_slots
        self._cache: dict[tuple[int | None, str], tuple[frozenset[int], str | None]] = {}

    def check(self, blueprint_type_id: int | None, activity: str) -> tuple[frozenset[int], str | None]:
        """(the qualifying pilot ids, None), or (empty, why nobody qualifies)."""
        key = (blueprint_type_id, activity)
        if key not in self._cache:
            entries, unknown = activity_skill_requirements(self._data, blueprint_type_id, activity)
            if entries is None:
                self._cache[key] = (frozenset(), unknown)
            else:
                required = required_skill_levels(entries)
                qualified = frozenset(
                    cid for cid, slot in self._slots.items()
                    if slot.get("skills_by_id") is not None and meets_skill_levels(required, slot["skills_by_id"])
                )
                self._cache[key] = (qualified, None if qualified else skill_shortfall(
                    entries, [(str(s.get("character_name") or cid), s.get("skills_by_id")) for cid, s in self._slots.items()],
                ))
        return self._cache[key]

    def for_owners(
        self, blueprint_type_id: int, activity: str, owners: list[int],
    ) -> tuple[frozenset[int], str | None]:
        """check(), and when the job is bound to its blueprint's owner(s)
        and none of them qualifies, what they lack."""
        qualified, blocked = self.check(blueprint_type_id, activity)
        if blocked is None and owners and not set(owners) & qualified:
            blocked = "; ".join(self.pilot_lacks(blueprint_type_id, activity, o, prefix="owner") for o in owners)
        return qualified, blocked

    def other_required_skill_ids(self, blueprint_type_id: int | None, activity: str) -> list[int]:
        """The activity's required skills other than Industry and Advanced
        Industry (1% time each per trained level); empty when unknown."""
        entries, _unknown = activity_skill_requirements(self._data, blueprint_type_id, activity)
        return [int(e.get("type_id") or 0) for e in entries or []
                if str(e.get("type_name") or "").strip() not in ("Industry", "Advanced Industry")]

    def pilot_lacks(self, blueprint_type_id: int | None, activity: str, char_id: int | None, *, prefix: str) -> str:
        """What one pilot lacks for the activity, e.g. "owner Pilot Alpha lacks
        the skills: Energy Weapon Rigging 4 (at 2)"."""
        slot = self._slots.get(char_id) if char_id is not None else None
        entries, unknown = activity_skill_requirements(self._data, blueprint_type_id, activity)
        if entries is None:
            return str(unknown)
        pilot = None if slot is None else (str(slot.get("character_name") or char_id), slot.get("skills_by_id"))
        return _pilot_lacks(entries, char_id, pilot, prefix=prefix)


def _pilot_lacks(
    entries: list[dict[str, Any]], char_id: int | None, pilot: tuple[str, dict[int, int] | None] | None, *, prefix: str,
) -> str:
    """What one pilot lacks of these SDE skill entries. `pilot`: (name,
    levels by type_id or None when not loaded), None when not in industry."""
    if pilot is None:
        return f"{prefix} character {char_id} is not an industry pilot"
    name, levels = pilot
    if levels is None:
        return f"{prefix} {name}'s skills are not loaded"
    names = {int(e.get("type_id") or 0): str(e.get("type_name") or f"skill {e.get('type_id')}") for e in entries}
    missing = [
        f"{names.get(tid, f'skill {tid}')} {level} (at {int(levels.get(tid, 0) or 0)})"
        for tid, level in required_skill_levels(entries).items() if int(levels.get(tid, 0) or 0) < level
    ]
    return f"{prefix} {name} lacks the skills: {', '.join(missing)}"


def sole_blueprint_owners(
    blueprint_type_id: int | None, bpo_assets_by_type_id: dict[int, list], bpc_assets_by_type_id: dict[int, list],
    busy_item_ids: set[int],
) -> list[int] | None:
    """The pilots whose own blueprints are the only ones of this type to build
    from (sorted), or None when a corp blueprint is free (any pilot may
    install it) or none is owned at all (the producer priced it without one:
    no owner binding). The same index and owner binding as ChainPlanner's
    BlueprintLedger (only its owner installs a pilot's
    blueprint); a blueprint in an active job does not count."""
    if not blueprint_type_id:
        return None
    ledger = BlueprintLedger(
        {blueprint_type_id: list(bpo_assets_by_type_id.get(blueprint_type_id) or [])},
        {blueprint_type_id: list(bpc_assets_by_type_id.get(blueprint_type_id) or [])},
    )
    keys = [k for k, _asset in ledger.free_bpos(blueprint_type_id)] + [
        k for k, _item, _runs in ledger.free_bpcs(blueprint_type_id)
    ]
    keys = [k for k in keys if k not in busy_item_ids]
    if not keys:
        return None
    owners = {ledger.owner_of(k) for k in keys}
    if None in owners:
        return None
    return sorted(o for o in owners if o is not None)


#: On a row's overview_row: why its last assignment attempt got no job for
#: lack of skills, for _replan_cause (an undone re-plan restores the reason).
SKILL_BLOCK_KEY = "skill_block_reason"


def _note_skill_block(decision: ItemDecision, reason: str) -> None:
    decision.overview_row[SKILL_BLOCK_KEY] = reason


def _append_reason(decision: ItemDecision, text: str) -> None:
    """Add one clause to the persisted decision_reason, once."""
    if text not in (decision.decision_reason or ""):
        decision.decision_reason = f"{decision.decision_reason}; {text}" if decision.decision_reason else text


def _mark_not_built(decision: ItemDecision, reason: str) -> None:
    """No pilot can run the row's manufacture: not built (ChainPlanner's
    stage), saying why, unless a "not built:" already says it."""
    decision.pipeline_stage = NOT_BUILT_STAGE
    if "not built:" not in (decision.decision_reason or ""):
        _append_reason(decision, f"not built: {reason}")


_LANE_WORDING = re.compile(r"lane \d+ of \d+")

#: Release-and-re-plan passes after the top-level rows (bounded:
#: each pass only re-plans rows that had no action yet).
MAX_REPLAN_PASSES = 3


def _research_bpo_in_use(
    decision: ItemDecision, top_level: list[ItemDecision], emitted: dict[int, list[AssignedAction]],
) -> bool:
    """The row's research BPO is built from today (its own manufacture, or
    another row's job on a claim of it after a re-plan): not free to research."""
    first = decision.overview_row.get("research_first")
    other_bpo = isinstance(first, dict) and first.get("mode") == "other_bpo"
    if not other_bpo and any(a.action_type == "manufacture" for a in emitted.get(id(decision)) or []):
        return True
    claims = decision.overview_row.get("ledger_claims")
    mine = set(claims.get("research") or []) if isinstance(claims, dict) else set()
    if row_item := decision.overview_row.get("idle_research_item_id"):   # idle research has no research claim
        mine.add(row_item)
    for other in top_level:
        theirs = other.overview_row.get("ledger_claims")
        if other is decision or not emitted.get(id(other)) or not isinstance(theirs, dict):
            continue
        if mine & {*(theirs.get("manufacture") or []), *(theirs.get("research") or [])}:
            return True
    return False


def _unused_claims(
    top_level: list[ItemDecision], emitted: dict[int, list[AssignedAction]], bpc_pool: dict[str, Any],
) -> tuple[dict[int, list[int]], dict[int, int]]:
    """({row type_id: claimed blueprint item_ids no action of it uses},
    {item_id: row type_id whose action uses it}), from ChainPlanner's
    ledger_claims. Conservative: a manufacture keeps every BPO / BPC the
    row claimed to build (and its research BPO); research keeps its BPO; a
    copy or invention claim is used only by the copy / invent action that
    names that blueprint."""
    used_by: dict[int, int] = {}
    copy_used: dict[int, list[Any]] = bpc_pool.get("copy_used") or {}
    for decision in top_level:
        for action in emitted.get(id(decision)) or []:
            if action.action_type == "invent" and action.blueprint_item_id is not None:
                used_by[int(action.blueprint_item_id)] = int(decision.type_id)
        for key in copy_used.get(int(decision.type_id)) or []:
            if isinstance(key, int) and not isinstance(key, bool):
                used_by[key] = int(decision.type_id)
    release: dict[int, list[int]] = {}
    for decision in top_level:
        claims = decision.overview_row.get("ledger_claims")
        if not isinstance(claims, dict):
            continue
        kinds = {a.action_type for a in emitted.get(id(decision)) or []}
        idle: list[int] = []
        if "manufacture" not in kinds:
            idle.extend(claims.get("manufacture") or [])
            if not kinds & {"me_research", "te_research"}:
                idle.extend(claims.get("research") or [])
        idle.extend(k for k in claims.get("copy") or [] if used_by.get(k) != int(decision.type_id))
        idle.extend(k for k in claims.get("invention") or [] if used_by.get(k) != int(decision.type_id))
        if idle:
            release[int(decision.type_id)] = idle
    return release, used_by


def _pool_bpcs(released: dict[int, list[Any]], t1_blueprint_type_id: int, entries: list[Any]) -> None:
    """Offer T1 BPCs to the lower rows of the source, each key once:
    a row that took pooled BPCs and invents nothing gives
    back the same BPCs, which must not become a second lane on one BPC."""
    pool = released.setdefault(t1_blueprint_type_id, [])
    pooled = {e[0] for e in pool}
    for entry in entries:
        if entry[0] not in pooled:
            pool.append(entry)
            pooled.add(entry[0])


_OWNER_NO_SLOT = re.compile(r"owner [^;]+? has no free slot")


def _replan_cause(decision: ItemDecision, char_slots: dict[int, dict[str, Any]]) -> str:
    """Why a re-planned row still got no action, for its
    reason once the re-plan is undone: the skill reason the assigner wrote
    when that was it (manufacture, copy, invention), else the slots."""
    skill_block = decision.overview_row.get(SKILL_BLOCK_KEY)
    if isinstance(skill_block, str) and skill_block:
        return skill_block
    match = _OWNER_NO_SLOT.search(decision.decision_reason or "")
    if match:
        return match.group(0)
    row = decision.overview_row
    if row.get("needs_invention") and row.get("has_t1_bpo"):
        return "no free research slot for the copy"
    if row.get("needs_invention"):
        free = any(int(s.get("free_research", 0)) > 0 for s in char_slots.values())
        return NO_FREE_SKILLED_INVENTOR_REASON if free else NO_FREE_RESEARCH_SLOT_REASON
    return "no free manufacturing slot"


def _owner_by_item(decision: ItemDecision) -> dict[int, int]:
    """{blueprint item_id: owning pilot} of the row's owner-bound claims
    (ChainPlanner's blueprint_owner_by_item)."""
    value = decision.overview_row.get("blueprint_owner_by_item")
    return {int(k): int(v) for k, v in value.items()} if isinstance(value, dict) else {}


def _claim_owners(decision: ItemDecision, owner_by_item: dict[int, int], *categories: str) -> list[int]:
    """The pilots owning the row's claims of these job kinds (sorted)."""
    claims = decision.overview_row.get("ledger_claims")
    if not isinstance(claims, dict) or not owner_by_item:
        return []
    return sorted({
        owner_by_item[item] for category in categories for item in claims.get(category) or []
        if item in owner_by_item
    })


def _pilot_names(characters: list[dict[str, Any]], ids: list[int]) -> str:
    """The pilots' names (their id when not listed), for a reason."""
    names = {
        int(c.get("character_id") or c.get("id") or 0): str(c.get("character_name") or c.get("name") or "")
        for c in characters
    }
    return ", ".join(names.get(int(i)) or f"character {i}" for i in ids)


def _component_buy_reasons(decision: ItemDecision, action: AssignedAction, characters: list[dict[str, Any]] = ()) -> None:
    """ChainPlanner's "component X bought: ..." reasons, added to the
    persisted reason and the action's note only for a component this
    manufacture actually buys (it is in the action's materials)."""
    reasons = decision.overview_row.get("component_buy_reasons")
    if not isinstance(reasons, dict):
        return
    for type_id, reason in reasons.items():
        if not (action.materials or {}).get(int(type_id)):
            continue
        # The planner knows the pilot by id only.
        reason = re.sub(r"character (\d+)'s blueprint", lambda m: f"{_pilot_names(characters, [int(m[1])])}'s blueprint", reason)
        if reason not in (decision.decision_reason or ""):
            decision.decision_reason = f"{decision.decision_reason}; {reason}"
        if reason not in (action.notes or ""):
            action.notes = f"{action.notes}; {reason}"


def _reword_unused_research_claims(decisions: list[ItemDecision], actions: list[AssignedAction], fell_back: set[int]) -> None:
    """A research claim whose research got no slot did not happen.
    When its row's fallback manufacture was emitted, reasons and notes that
    name the research claim (e.g. "used by TE research for Thing (12345)
    today") name that manufacture instead; when nothing was emitted (no
    manufacturing slot either), they say the BPO was kept for
    a research that got no slot."""
    for decision in decisions:
        if int(decision.type_id) not in fell_back or decision.is_sub_component:
            continue
        label = decision.overview_row.get("research_claim_label")
        if not isinstance(label, str) or not label:
            continue
        built = any(a.action_type == "manufacture" and int(a.type_id) == int(decision.type_id) for a in actions)
        # Reworded per holder, so a reason naming several jobs
        # ("used by copy for X (1), TE research for Thing (2) today") too.
        if built:
            rewords = [(label, f"manufacture of {decision.type_name} ({decision.type_id})")]
        else:
            rewords = [
                (f"used by {label} today", f"kept for {label}, which got no free slot today"),
                (label, f"{label} (kept for it, but it got no free slot)"),
            ]

        def _reword(text: str | None) -> str | None:
            if not text:
                return text
            for old, new in rewords:
                if old in text:
                    return text.replace(old, new)
            return text

        for other in decisions:
            if other is not decision:
                other.decision_reason = _reword(other.decision_reason)
        for action in actions:
            action.notes = _reword(action.notes)


def _count(n: int, one: str, many: str) -> str:
    """'1 copy', '2 copies'."""
    return f"{n} {one if n == 1 else many}"


def _no_manufacture_today(decision: ItemDecision, reason: str) -> None:
    """A build row that gets no manufacture today says why
    in its persisted decision_reason, once, and not on top of a "not built:"."""
    current = decision.decision_reason or ""
    if "not built:" in current or "no manufacture today:" in current:
        return
    decision.decision_reason = f"{current}; no manufacture today: {reason}"


def _released_placeholder(type_id: int) -> str:
    """A unique marker in a releasing row's reason, replaced once every row
    is assigned."""
    return f"\x00released-bpcs-{int(type_id)}\x00"


def _reword_released_bpcs(decisions: list[ItemDecision], bpc_pool: dict[str, Any]) -> None:
    """A row that invents nothing today released its
    T1 BPCs. Its reason names the row that invents from each BPC ("go to
    <row>") or says it stays unused today. A row ChainPlanner marked not
    built because that row's invention held the BPCs is told that row does
    not invent today."""
    taken_by: dict[Any, ItemDecision] = bpc_pool.get("taken_by") or {}
    for releaser, bpcs, placeholder in bpc_pool.get("releases") or []:
        groups: dict[int, tuple[ItemDecision, list[str]]] = {}
        unused: list[str] = []
        for key, item, _runs in bpcs:
            name = str(item) if item is not None else "unnamed"
            taker = taken_by.get(key)
            if taker is None or taker is releaser:
                unused.append(name)
            else:
                groups.setdefault(id(taker), (taker, []))[1].append(name)
        parts = [
            f"its T1 BPC(s) {', '.join(names)} go to {taker.type_name} ({taker.type_id})"
            for taker, names in groups.values()
        ]
        if unused:
            parts.append(f"its T1 BPC(s) {', '.join(unused)} stay unused today")
        releaser.decision_reason = (releaser.decision_reason or "").replace(placeholder, "; ".join(parts))
        label = f"invention for {releaser.type_name} ({releaser.type_id})"
        marked = f"{label} (which ended up not inventing)"
        for decision in decisions:
            reason = decision.decision_reason or ""
            if decision is releaser or "not built:" not in reason or f"used by {label}" not in reason:
                continue
            if marked not in reason:
                decision.decision_reason = reason.replace(label, marked)
            first = decision.overview_row.get("research_first")
            if isinstance(first, dict) and isinstance(first.get("note"), str) and marked not in first["note"]:
                first["note"] = first["note"].replace(label, marked)


def _row_bpcs(
    row: dict[str, Any], t1_blueprint_type_id: int, used: set[Any], *, carries_bpcs: bool,
) -> list[tuple[Any, int | None, int]] | None:
    """The row's free T1 BPCs not yet given to a job, as (key, item_id,
    runs), most runs first. From ChainPlanner's t1_bpc_runs_by_item; a row
    with only the older total (t1_bpc_runs_on_hand) counts as ONE BPC of
    that many runs, shared by every row of the source (conservative: never
    more lanes than BPCs). None: the row carries no BPC data (not copying,
    not from ChainPlanner), so its invention is not capped."""
    entries: list[tuple[Any, int | None, int]] = []
    listed = row.get("t1_bpc_runs_by_item")
    if isinstance(listed, list):
        for index, entry in enumerate(listed):
            try:
                item, runs = entry
                runs = int(runs or 0)
                item = int(item) if item is not None else None
            except (TypeError, ValueError):
                continue
            key = item if item is not None else ("bpc", t1_blueprint_type_id, int(row.get("type_id") or 0), index)
            entries.append((key, item, runs))
    elif carries_bpcs:
        total = max(0, int(row.get("t1_bpc_runs_on_hand") or 0))
        entries.append((("bpc-total", t1_blueprint_type_id), None, total))
    else:
        return None
    return sorted(
        (e for e in entries if e[2] > 0 and e[0] not in used), key=lambda e: (-e[2], str(e[0])),
    )


def _row_copy_bpos(row: dict[str, Any], t1_blueprint_type_id: int, used: set[Any]) -> list[Any]:
    """The T1 BPOs the row may copy that no other row's copy took: the
    items ChainPlanner claimed for it (t1_bpo_item_ids), else t1_bpo_count
    BPOs of the source shared by every row of that source."""
    items = row.get("t1_bpo_item_ids")
    if isinstance(items, list) and items and all(isinstance(i, int) and not isinstance(i, bool) for i in items):
        keys: list[Any] = list(items)
    else:
        keys = [("bpo", t1_blueprint_type_id, n) for n in range(max(1, int(row.get("t1_bpo_count") or 1)))]
    return [k for k in keys if k not in used]


def _max_runs_per_copy(row: dict[str, Any], type_id: int) -> int | None:
    """The SDE maxProductionLimit of the T1 source (ChainPlanner's
    t1_max_runs_per_copy), or None with a WARNING: the copies are then not
    capped, which may exceed what EVE allows per copy."""
    value = row.get("t1_max_runs_per_copy")
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    logger.warning(
        "CharacterAssigner: type_id=%s: no SDE max runs per copy for its T1 source (%r); "
        "runs per copy are not capped",
        type_id, value,
    )
    return None


#: EVE refuses a job of more than one run that would take longer than 30
#: days (community-verified, see max_copies_per_job).
MAX_JOB_SECONDS = 30 * 24 * 3600


def max_copies_per_job(runs_per_copy: int, copy_seconds_per_run: int | None, max_runs_per_copy: int | None) -> int | None:
    """The most copies one copy job may make.

    EVE's rule, verified as far as the sources go:
    - runs per copy: at most the "maximum production runs" of the
      blueprint original (CCP support, "Copying": "This is limited by the
      maximum number of production runs listed in the Bill of Materials");
      the SDE's blueprint maxProductionLimit. Enforced by the caller.
    - copies per job: no SDE field limits them (the SDE copying activity
      holds only its time). The job's duration is "the total number of
      licensed productions over all copies" x the copy time per run (CCP
      support), and EVE refuses a job of more than one run longer than 30
      days (EVE forums, "BPO Maximum runs", several players with a worked
      example; not an official CCP statement). So copies x runs per copy x
      copy time <= 30 days, at least one copy. The SDE base copy time is
      used: skills and structures only shorten it, so this never exceeds
      what EVE allows.
    - conservative: the earlier cap (copies <= maxProductionLimit) is kept
      on top, as it is unverified but never plans more than before.
    None: no limit known (both inputs unknown)."""
    caps: list[int] = []
    if max_runs_per_copy is not None:
        caps.append(max_runs_per_copy)
    if copy_seconds_per_run is not None and copy_seconds_per_run > 0 and runs_per_copy > 0:
        caps.append(max(1, MAX_JOB_SECONDS // (runs_per_copy * copy_seconds_per_run)))
    return min(caps) if caps else None


def _copy_seconds_per_run(row: dict[str, Any]) -> int | None:
    """The T1 source's SDE copy time per run (ChainPlanner's
    t1_copy_seconds_per_run), or None when unknown."""
    value = row.get("t1_copy_seconds_per_run")
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return value
    return None


def _shape_copy_jobs(
    copy_runs: int, lane_sizes: list[int], job_count: int, max_runs_per_copy: int | None,
    copy_seconds_per_run: int | None = None,
) -> list[dict[str, int]]:
    """The copy jobs for `copy_runs` copied runs: one copy per invent lane
    (largest lanes first, the last cut to what is left), a lane above the
    max runs per copy split into copies of that size, and the copies spread
    round-robin over at most `job_count` BPOs. A job's copies all carry the
    same runs (EVE), so a job with several lanes is sized at its largest:
    conservative (a few spare BPC runs), never short of a lane. A job never
    makes more copies than max_copies_per_job either; what it cannot make
    is `short`."""
    if copy_runs <= 0:
        return []
    lanes: list[int] = []
    left = copy_runs
    for size in sorted((max(1, n) for n in lane_sizes), reverse=True):
        if left <= 0:
            break
        lanes.append(min(size, left))
        left -= lanes[-1]
    if left > 0:
        lanes.append(left)
    if max_runs_per_copy is not None:
        split: list[int] = []
        for size in lanes:
            full, rest = divmod(size, max_runs_per_copy)
            split.extend([max_runs_per_copy] * full + ([rest] if rest else []))
        lanes = sorted(split, reverse=True)
    groups = [lanes[i::job_count] for i in range(min(job_count, len(lanes)))]
    jobs: list[dict[str, int]] = []
    for group in groups:
        copies, short = len(group), 0
        cap = max_copies_per_job(max(group), copy_seconds_per_run, max_runs_per_copy)
        if cap is not None and copies > cap:
            copies, short = cap, copies - cap
        jobs.append({"copies": copies, "runs_per_copy": max(group), "short": short})
    return jobs


def _cap_lane(invention: Any, cap: int, wording: str) -> Any:
    """One invent lane limited to `cap` attempts (its BPC's runs), keeping
    its share of the expected attempts and cost. A lane of unknown size is
    said to run at most `cap`."""
    whole = invention.whole_attempts
    if whole is None:
        return dataclasses.replace(invention, note="; ".join(n for n in (
            invention.note, f"at most {cap} attempt(s): {wording}",
        ) if n))
    if whole <= cap:
        return invention
    share = cap / whole
    return dataclasses.replace(
        invention, whole_attempts=cap,
        expected_attempts=None if invention.expected_attempts is None else invention.expected_attempts * share,
        cost_isk=None if invention.cost_isk is None else invention.cost_isk * share,
        note="; ".join(n for n in (invention.note, f"capped at {wording}") if n),
    )


def _lanes_on_bpcs(
    results: list[tuple[int, Any]], bpcs: list[tuple[Any, int | None, int]],
    owner_by_item: dict[int, int] | None = None, *,
    pack: tuple[float | None, list[float]] | None = None, needed: int | None = None,
) -> list[tuple[int, Any, tuple[Any, int | None, int]]]:
    """See _spread_lanes; `pack` (seconds an attempt, the next daily checks'
    gaps): the lanes are then packed into as few jobs as end just before a
    daily check (_pack_invention_lanes), `needed` attempts (default: the
    lanes' own total)."""
    lanes = _spread_lanes(results, bpcs, owner_by_item)
    if pack is None:
        return lanes
    if needed is None:
        needed = sum(inv.whole_attempts or 0 for _c, inv, _b in lanes) or None
    return _pack_invention_lanes(lanes, needed, *pack)


def _pack_invention_lanes(
    lanes: list[tuple[int, Any, tuple[Any, int | None, int]]], needed: int | None,
    attempt_seconds: float | None, deadlines: list[float],
) -> list[tuple[int, Any, tuple[Any, int | None, int]]]:
    """As few invention jobs as reach `needed` attempts, each sized to end
    just before a daily check: the first check it reaches the need by, else
    the last (planner_max_job_days), filled up to that check; never more than
    its BPC's runs (the largest BPC first). The industry jobs are managed
    once a day: four 1-attempt jobs took four slots for a day each where one
    job of 20 attempts fits before the next check (2026-11-24). Unknown
    attempt time or need: the lanes as they are."""
    if not lanes or not needed or needed <= 0 or not attempt_seconds or attempt_seconds <= 0 or not deadlines:
        return lanes
    fits = [math.floor(gap / attempt_seconds) for gap in deadlines]
    out: list[tuple[int, Any, tuple[Any, int | None, int]]] = []
    left = needed
    for char_id, invention, bpc in sorted(lanes, key=lambda lane: -(lane[2][2] if lane[2] else 0)):
        if left <= 0:
            break
        if invention.whole_attempts is None:
            out.append((char_id, invention, bpc))
            continue
        attempts = next((f for f in fits if f >= left), fits[-1])
        if attempts < 1:   # one attempt outlasts every check: just what is needed
            attempts = left
        if bpc is not None:
            attempts = min(attempts, int(bpc[2]))
        hours = attempts * attempt_seconds / 3600
        out.append((char_id, _resize_lane(invention, attempts, f"{attempts} attempt(s), {hours:.0f}h: ends before a daily check"), bpc))
        left -= attempts
    return [
        (cid, dataclasses.replace(inv, note=_LANE_WORDING.sub(f"lane {index} of {len(out)}", inv.note)) if inv.note else inv, bpc)
        for index, (cid, inv, bpc) in enumerate(out, start=1)
    ]


def _resize_lane(invention: Any, attempts: int, wording: str) -> Any:
    """One invent lane at `attempts` whole attempts (up or down), its
    expected attempts and cost in proportion."""
    whole = invention.whole_attempts
    if not whole or whole == attempts:
        return dataclasses.replace(invention, note="; ".join(n for n in (invention.note, wording) if n))
    share = attempts / whole
    return dataclasses.replace(
        invention, whole_attempts=attempts,
        expected_attempts=None if invention.expected_attempts is None else invention.expected_attempts * share,
        cost_isk=None if invention.cost_isk is None else invention.cost_isk * share,
        note="; ".join(n for n in (invention.note, wording) if n),
    )


def _spread_lanes(
    results: list[tuple[int, Any]], bpcs: list[tuple[Any, int | None, int]],
    owner_by_item: dict[int, int] | None = None,
) -> list[tuple[int, Any, tuple[Any, int | None, int]]]:
    """Today's invent lanes, each on its own T1 BPC: one invention job
    per BPC, of at most its runs. Largest lane first, each takes the
    smallest free BPC with enough runs (best fit), else the largest
    left (and is capped at its runs); a lane of unknown size takes the
    largest. Lanes beyond the BPCs are dropped. Kept lanes are renumbered
    "lane k of n" when some were dropped."""
    ordered = sorted(results, key=lambda r: (r[1].whole_attempts is None, -(r[1].whole_attempts or 0)))
    left = sorted(bpcs, key=lambda e: (-e[2], str(e[0])))
    out: list[tuple[int, Any, tuple[Any, int | None, int]]] = []
    owners = owner_by_item or {}

    def _owner(entry: tuple[Any, int | None, int]) -> int | None:
        return owners.get(entry[1]) if entry[1] is not None else None

    for char_id, invention in ordered:
        if not left:
            break
        # A pilot's own BPC only for its owner, who uses
        # its own BPCs before the corp's.
        allowed = [e for e in left if _owner(e) in (None, char_id)]
        if not allowed:
            continue
        pool = [e for e in allowed if _owner(e) == char_id] or allowed
        whole = invention.whole_attempts
        fits = [e for e in pool if whole is not None and e[2] >= whole]
        bpc = min(fits, key=lambda e: (e[2], str(e[0]))) if fits else pool[0]
        left.remove(bpc)
        _key, item, runs = bpc
        wording = f"the {runs} run(s) of T1 BPC item {item}" if item is not None else f"the {runs} T1 BPC run(s) on hand"
        out.append((char_id, _cap_lane(invention, runs, wording), bpc))
    if len(out) < len(results):
        out = [
            (cid, dataclasses.replace(inv, note=_LANE_WORDING.sub(f"lane {index} of {len(out)}", inv.note)) if inv.note else inv, bpc)
            for index, (cid, inv, bpc) in enumerate(out, start=1)
        ]
    return out


def _fewer_lanes_note(row: dict[str, Any], free_lanes: int) -> str | None:
    """Said on the invent actions when today has fewer free lanes than the
    producer's Build time assumes."""
    costs = orow.get_invention_costs(row) or {}
    parallel = costs.get("elapsed_parallel")
    used = int(parallel.get("lanes_used") or 0) if isinstance(parallel, dict) and parallel.get("sequential_reason") is None else 0
    if used > 1 and free_lanes < used:
        return f"{free_lanes} of {used} lanes free today; completion later than the overview's Build time"
    return None


def _job_fee(fee: float | None, reason: str | None, action_type: str, type_id: int) -> dict[str, Any]:
    """The action's install fee fields. An unknown fee logs a WARNING
    (Capital Reserved then reads "unknown", never a partial sum) and keeps
    its cause; no cause (None) means the producer recorded none: an old
    product overview, which a refresh fixes."""
    if fee is not None:
        return {"estimated_job_fee_isk": fee, "estimated_job_fee_unknown_reason": None}
    logger.warning(
        "CharacterAssigner: install fee unknown for the %s action of type_id=%s (%s); "
        "Capital Reserved shows unknown",
        action_type, type_id,
        reason or "the producer published no priced fee for it; refresh the product overview",
    )
    return {"estimated_job_fee_isk": None, "estimated_job_fee_unknown_reason": reason}


def _rate_fee_reason(row: dict[str, Any], key: str, runs: int | None, runs_unknown: str) -> str | None:
    """Why a per-attempt / per-run fee x runs is unknown: the runs, else the
    producer's reason for the rate (None = none recorded)."""
    if runs is None or runs <= 0:
        return runs_unknown
    return orow.get_invention_fee_unknown_reason(row, key)


def _times_runs(fee_per_run: float | None, runs: int | None) -> float | None:
    """A per-run (per-attempt) fee x the runs, or None when either is unknown."""
    if fee_per_run is None or runs is None or runs <= 0:
        return None
    return fee_per_run * runs


def _research_levels(row: dict[str, Any], activity: str, current_key: str, target_key: str) -> tuple[int, int] | None:
    """(from, to) research level of the row's research job, or None when a
    level is unknown. ME is stored as the level (0..10), TE as EVE's
    percentage (see _te_research_levels)."""
    try:
        current, target = int(row[current_key]), int(row[target_key])
    except (KeyError, TypeError, ValueError):
        return None
    if activity == "research_time":
        return _te_research_levels(current, target)
    return current, target


def _seconds_until(action: AssignedAction, now: datetime) -> float | None:
    """Seconds from now to the action's estimated completion (both naive UTC); None when unknown."""
    end = action.estimated_completion
    return None if end is None else (end - now).total_seconds()


def _format_duration(seconds: int) -> str:
    """'2d 1h 36m', '16h 48m', '5m' (whole minutes, rounded down)."""
    minutes = int(seconds) // 60
    days, minutes = divmod(minutes, 24 * 60)
    hours, minutes = divmod(minutes, 60)
    parts = [f"{days}d"] if days else []
    if days or hours:
        parts.append(f"{hours}h")
    parts.append(f"{minutes}m")
    return " ".join(parts)


def _pilot_skills(char_slots: dict[int, dict[str, Any]], char_id: int) -> dict[str, int] | None:
    """The assigned pilot's skill levels by name, or None when its skill
    list is not loaded (unknown, not level 0)."""
    slot = char_slots.get(char_id) or {}
    return slot.get("skills") if slot.get("skills_by_id") is not None else None


#: Which structure and implants a research duration assumes (the note).
_PRODUCER_STRUCTURE_AND_IMPLANTS = "structure and implants: the producer's"
_PILOT_IMPLANTS = "structure: the producer's; implants: the pilot's"
_NO_PILOT_IMPLANTS = "structure: the producer's; the pilot's implants are unknown, none applied"


def _pilot_seconds_per_run(
    base_per_run: float | None, producer_per_run: float | None, implants: float | None,
    pilot_slot: dict[str, Any], pilot_id: int, required_skill_ids: Iterable[int],
) -> tuple[float | None, str]:
    """(seconds of one manufacturing run for the assigned pilot, note): the
    producer's skill- and implant-free time x the pilot's manufacturing-skill
    multiplier x its implant multiplier (none applied when the producer
    published none for it: longer, never understated). Without a base time
    or the pilot's skills: the producer's time, at the builder pilot's
    skills, said in the note (None when that is unknown too)."""
    name = str(pilot_slot.get("character_name") or pilot_id)
    by_id = pilot_slot.get("skills_by_id")
    if base_per_run is None or by_id is None:
        why = ("no base time published: refresh the product overview" if base_per_run is None
               else f"{name}'s skills are not loaded")
        return producer_per_run, f"timed at the builder pilot's skills ({why})"
    skills = pilot_slot.get("skills") or {}
    multiplier = manufacturing_skill_time_multiplier(
        skills.get("Industry", 0), skills.get("Advanced Industry", 0),
        [int(by_id.get(int(tid), 0) or 0) for tid in required_skill_ids],
    )
    note = f"at {name}'s skills" + ("" if implants is not None else "; implants unknown, none applied")
    return base_per_run * multiplier * (implants or 1.0), note


def _manufacturing_seconds(
    row: dict[str, Any], runs: int, pilot_slot: dict[str, Any], pilot_id: int, required_skill_ids: Iterable[int],
) -> tuple[int | None, str]:
    """(seconds, note) of `runs` runs of a top-level row's manufacturing
    batch for the assigned pilot (_pilot_seconds_per_run)."""
    batch = int(orow.get_manufacturing_job(row).get("runs") or runs or 1)
    base, producer = orow.get_manufacturing_base_seconds(row), orow.get_elapsed_time_seconds(row)
    per_run, note = _pilot_seconds_per_run(
        None if base is None else base / batch, None if not producer else producer / batch,
        orow.get_manufacturing_implant_time_multiplier(row, pilot_id), pilot_slot, pilot_id, required_skill_ids,
    )
    return (None if per_run is None else math.ceil(per_run * runs)), note


def _sub_seconds_per_run(
    row: dict[str, Any], pilot_slot: dict[str, Any], pilot_id: int, required_skill_ids: Iterable[int],
) -> tuple[float | None, str]:
    """(seconds of one run, note) of a sub-build for the assigned pilot, from
    its component row's times (ChainPlanner); None when unknown."""
    return _pilot_seconds_per_run(
        row.get("sub_base_seconds_per_run"), row.get("sub_seconds_per_run") or None,
        orow.implant_time_multiplier(row.get("sub_implant_time_multiplier_by_character_id"), pilot_id),
        pilot_slot, pilot_id, required_skill_ids,
    )


def _time_manufacture(
    action: AssignedAction, row: dict[str, Any], pilot_slot: dict[str, Any], now: datetime,
    required_skill_ids: Iterable[int],
) -> None:
    """The manufacture action's completion and duration note, for its final
    runs (after any day-sizing and wallet cut) at its pilot's time."""
    seconds, note = _manufacturing_seconds(row, int(action.runs or 0), pilot_slot, int(action.character_id), required_skill_ids)
    if seconds is None:
        action.estimated_completion = None
        action.notes += "; duration unknown"
        return
    action.estimated_completion = now + timedelta(seconds=seconds)
    action.notes += f"; duration {_format_duration(seconds)}, {note}"


def _research_seconds(
    row: dict[str, Any], activity: str, levels: tuple[int, int], pilot_skills: dict[str, int] | None,
    pilot_id: int | None = None,
) -> tuple[int | None, str | None, str]:
    """(seconds, basis note, structure/implants note) of the research job
    over `levels`.

    The one convention for another pilot: the
    producer's skill- and implant-free duration x the assigned pilot's
    research-skill multiplier x its own implant multiplier (none applied
    when the producer published none for it: longer, never understated).
    A row without that table: the producer's unskilled duration (its own
    character's implants) x the pilot's skills; else the producer's figure
    (its own character's skills), said in the note; None when neither is
    published."""
    if pilot_skills is not None and pilot_id is not None:
        base = orow.get_research_duration_seconds(row, activity, *levels, base=True)
        if base is not None:
            implants = orow.get_research_implant_time_multiplier(row, pilot_id, activity)
            seconds = base * research_skill_time_multiplier(activity, pilot_skills) * (implants or 1.0)
            return math.ceil(seconds), None, (_PILOT_IMPLANTS if implants is not None else _NO_PILOT_IMPLANTS)
    unskilled = orow.get_research_duration_seconds(row, activity, *levels, unskilled=True)
    if pilot_skills is not None and unskilled is not None:
        return math.ceil(unskilled * research_skill_time_multiplier(activity, pilot_skills)), None, _PRODUCER_STRUCTURE_AND_IMPLANTS
    producer = orow.get_research_duration_seconds(row, activity, *levels)
    if producer is None:
        return None, None, _PRODUCER_STRUCTURE_AND_IMPLANTS
    why = "the pilot's are unknown" if pilot_skills is None else "no unskilled duration published"
    return producer, f"at the producer character's skills: {why}", _PRODUCER_STRUCTURE_AND_IMPLANTS


def _research_timing(
    row: dict[str, Any], activity: str, current_key: str, target_key: str, start: datetime | None,
    note: str, pilot_skills: dict[str, int] | None, *, after_me: bool = False, pilot_id: int | None = None,
) -> dict[str, Any]:
    """The research action's estimated_completion and notes: the duration of
    exactly the levels from the current to the target, at the assigned
    pilot's skills and implants (_research_seconds), from `start` (now, or
    the end of the ME job on the same BPO: one job per blueprint). Unknown
    is said in the note, with no completion."""
    levels = _research_levels(row, activity, current_key, target_key)
    seconds, basis, convention = (
        _research_seconds(row, activity, levels, pilot_skills, pilot_id) if levels is not None
        else (None, None, _PRODUCER_STRUCTURE_AND_IMPLANTS)
    )
    queued = "; starts after the ME research on this BPO" if after_me else ""
    no_slot = "; no research slot taken in this plan" if after_me else ""
    if seconds is None:
        return {"estimated_completion": None, "notes": f"{note}; duration unknown{queued}{no_slot}"}
    note = f"{note}; duration {_format_duration(seconds)}"
    if basis:
        note += f" ({basis})"
    note += f" ({convention}){queued}"
    if start is None:
        return {"estimated_completion": None, "notes": f"{note}, whose duration is unknown{no_slot}"}
    return {"estimated_completion": start + timedelta(seconds=seconds), "notes": note + no_slot}


def _te_research_levels(current_pct: int, target_pct: int) -> tuple[int, int]:
    """(from, to) research level of a TE job between two TE percentages
    (EVE: 2 % per level, 0..20): the level held (te // 2) and the lowest
    level that reaches the target percentage (ceil(te / 2))."""
    return current_pct // 2, -(-target_pct // 2)


def _te_research_note(row: dict[str, Any]) -> str:
    """'TE research: 10% → 20% (level 5 → 10)': TE is a percentage, the
    research job spans levels."""
    try:
        current, target = int(row["te_current"]), int(row["te_research_target"])
    except (KeyError, TypeError, ValueError):
        return f"TE research: {row.get('te_current', '?')} → {row.get('te_research_target', '?')}"
    from_level, to_level = _te_research_levels(current, target)
    return f"TE research: {current}% → {target}% (level {from_level} → {to_level})"


def _research_fee(row: dict[str, Any], activity: str, current_key: str, target_key: str) -> tuple[float | None, str | None]:
    """(fee, None), or (None, why), for the research job from the row's
    current level to its target, via the producer's cumulative fee
    table. ME is stored as the level (0..10). TE is stored as EVE's
    percentage (2 % per level, 0..20): the current level is the one held
    (te // 2), the target the lowest level that reaches the target
    percentage (ceil(te / 2))."""
    try:
        current, target = int(row[current_key]), int(row[target_key])
    except (KeyError, TypeError, ValueError):
        return None, f"the blueprint's current or target {current_key.split('_')[0].upper()} level is unknown"
    if activity == "research_time":
        current, target = _te_research_levels(current, target)
    fee = orow.get_research_fee(row, activity, current, target)
    if fee is not None:
        return fee, None
    if not (0 <= current <= target <= 10):
        return None, f"the research levels {current} -> {target} are outside 0..10"
    return None, orow.get_research_fee_unknown_reason(row, activity)


def _batch_runs(type_id: int, row: dict[str, Any]) -> int:
    """Blueprint runs for one batch; see input_row.require_batch_runs.

    PlannerInputRow already required a positive `manufacturing_job.runs` on
    every top-level overview row, so a missing or non-positive value here means
    a row bypassed that contract. Raise the same error rather than default to
    1: one run on a 20-run job under-buys materials by 20x. Deliberately no
    fallback to `quantity`, which is a units total, not a run count.
    """
    return require_batch_runs(type_id, orow.get_manufacturing_job(row))


def _sub_jobs(type_id: int, row: dict[str, Any]) -> list[dict[str, Any]]:
    """The sub-build's jobs, ChainPlanner's `sub_job_batches`, or [] with a
    WARNING when the row has none.

    Without the job list the split over slots is unknown; one action on one
    slot for the whole batch was the slot overcommit. No action means the
    shopping list subtracts nothing from the parents' purchase, so the
    component is bought instead (the safe direction).
    """
    jobs = row.get("sub_job_batches")
    if not isinstance(jobs, list) or not jobs:
        logger.warning(
            "CharacterAssigner: sub-component type_id=%s has no sub_job_batches "
            "(got %r), so its job split is unknown; not assigning it, the "
            "component is bought instead",
            type_id, jobs,
        )
        return []
    return jobs


def _note_waiting_parents(
    decisions: list[ItemDecision], actions: list[AssignedAction], first_check_seconds: float | None = None,
) -> None:
    """Each manufacture action whose components a sub-build of today makes
    says it starts at the next daily check, after that sub-build, and its
    completion moves that far (`first_check_seconds` from now)."""
    by_type: dict[int, list[str]] = {}
    for action in actions:
        if action.action_type == "sub_manufacture" and not action.for_next_batch:
            by_type.setdefault(int(action.type_id), []).append(f"{action.type_name} ({action.character_name})")
    waits: dict[int, list[str]] = {}
    for decision in decisions:
        if decision.is_sub_component and int(decision.type_id) in by_type:
            for parent in decision.overview_row.get("requested_by_type_ids") or []:
                waits.setdefault(int(parent), []).extend(by_type[int(decision.type_id)])
    for action in actions:
        if action.action_type == "manufacture" and int(action.type_id) in waits:
            subs = ", ".join(dict.fromkeys(waits[int(action.type_id)]))
            action.notes = f"{action.notes}; starts at the next daily check, after the sub-build of {subs}"
            if action.estimated_completion is not None and first_check_seconds:
                action.estimated_completion += timedelta(seconds=first_check_seconds)


def _on_bpc_note(job: dict[str, Any]) -> str:
    """Names the BPC a sub job runs on (ChainPlanner), else nothing."""
    item_id = job.get("blueprint_item_id")
    return f"; on BPC item {item_id}" if item_id is not None else ""


def _sub_manufacture_notes(
    row: dict[str, Any], job: dict[str, Any], index: int, job_count: int
) -> str:
    """The sub-manufacture action's note, naming the job when the runs were
    split over several jobs at the blueprint's max runs per job
    (ChainPlanner._sub_batch), and the spare units when the job makes more
    than it counts toward the need."""
    notes = (
        f"Sub-manufacture: cheaper to build than buy "
        f"(market: {(row.get('market_buy_cost') or 0)/1e6:.1f}M ISK)"
    )
    if job_count > 1:
        notes += (
            f"; job {index + 1} of {job_count} "
            f"(at most {row['sub_max_runs_per_job']} runs per job)"
        )
    if job["output"] > job["quantity"]:
        notes += f"; outputs {job['output']}, {job['quantity']} needed"
    return notes


def _science_cost_cause(action: AssignedAction) -> str:
    """Why a science job's cost is unknown: the fee's recorded reason, else an
    invent action's own cause (an input without a price)."""
    cause = action.estimated_job_fee_unknown_reason if action.estimated_job_fee_isk is None else None
    if cause is None and action.action_type == "invent":
        cause = next((part for part in (action.invention_chance_reason or "").split("; ")
                      if "cost" in part and "unknown" in part), None)
    return cause or "fee or inputs unpriced"


def science_cost(action: AssignedAction) -> float | None:
    """What a research / copy job takes from the wallet: its fee; an invent
    job its fee plus its inputs (estimated_cost_isk). None when a part is unknown."""
    fee = action.estimated_job_fee_isk
    if fee is None or action.action_type != "invent":
        return fee
    return None if action.estimated_cost_isk is None else fee + action.estimated_cost_isk


_BPO_SOURCE = "owned_blueprint_original"


def _with_extras(top_level: list[ItemDecision], slots: int, job_runs: Any, job_value: Any):
    """(decision, extra) in job_value order (_resource_value): every first job, and
    each product's possible extra jobs (market_room_runs / its runs - 1, at
    most the free slots) at their own value (job_value(decision, earlier jobs):
    the buy orders fill the first jobs), after the first jobs of that value.
    An extra job beats a weaker product's first job; whether it gets a
    blueprint, a slot and the wallet is _parallel_step's to say."""
    entries: list[tuple[float, int, int, ItemDecision, bool]] = []
    for index, decision in enumerate(top_level):
        runs = job_runs(decision)
        value = job_value(decision)
        entries.append((-value, 0, index, decision, False))
        room = getattr(decision, "market_room_runs", None)
        if runs and room is not None and value > 0:
            for prior in range(1, 1 + min(slots, max(0, int(room) // int(runs) - 1))):
                entries.append((-job_value(decision, prior), 1, index, decision, True))
    entries.sort(key=lambda e: e[:3])
    return [(e[3], e[4]) for e in entries]


def _research_first_changes_batch(row: dict[str, Any]) -> bool:
    """Whether research first changes what the row builds (a part, a variant,
    nothing). Not mode other_bpo: the row builds as usual from another BPO
    (e.g. while its own BPO is copied)."""
    first = row.get("research_first")
    return isinstance(first, dict) and first.get("mode") != "other_bpo"


def _day_size_skip(decision: ItemDecision, with_subs: set[int]) -> str | None:
    """Why a top-level row keeps the producer's batch size (not day-sized), or None."""
    row = decision.overview_row
    segments = research_first.job_segments(row) or []
    batch = orow.get_manufacturing_job(row).get("runs")
    seconds = orow.get_elapsed_time_seconds(row)
    if decision.decision != "build":
        return f"decision {decision.decision}"
    if getattr(decision, "market_room_runs", None) is None:
        return "market room unknown"
    if int(decision.type_id) in with_subs:
        return "has components"
    if _research_first_changes_batch(row):
        return f"research first ({row['research_first'].get('mode')})"
    if len(segments) != 1:
        return f"{len(segments)} job segments"
    if segments[0].get("source") != _BPO_SOURCE:
        return f"source {segments[0].get('source')}"
    if not isinstance(batch, int) or isinstance(batch, bool) or batch <= 0:
        return "batch runs unknown"
    if not seconds or seconds <= 0:
        return "job time unknown"
    return None


def _day_sized_batch(decision: ItemDecision, with_subs: set[int], deadlines: list[float]) -> int | None:
    """The runs of a top-level build on one owned BPO sized to end before a
    daily check (day_sized_runs), or None: kept as the producer sized it
    (_day_size_skip says why)."""
    if _day_size_skip(decision, with_subs) is not None:
        return None
    batch = orow.get_manufacturing_job(decision.overview_row)["runs"]
    return day_sized_runs(
        seconds_per_run=orow.get_elapsed_time_seconds(decision.overview_row) / batch,
        room_runs=int(decision.market_room_runs), deadlines=deadlines)


def _job_capital(decision: ItemDecision, runs: int | None) -> float:
    """What the row's job ties up (its batch cost at `runs`); 0 when unknown."""
    fraction, cost = _batch_fraction(decision, runs), orow.get_total_cost(decision.overview_row)
    return 0.0 if fraction is None or cost is None else cost * fraction


def _job_cash(
    decision: ItemDecision, runs: int | None, stock: dict[int, int], value_of: Callable[[int, float], float | None],
    *, prior_runs: int = 0,
) -> float:
    """What the job takes from the wallet: its build cost less the market value
    of the batch materials the corp stock covers (a static snapshot: the charge
    still draws stock in order), at least its job fees. A covered material
    without a price, or unknown materials: the whole build cost (_job_capital).
    An extra job after `prior_runs` runs of earlier jobs gets the stock they leave."""
    capital = _job_capital(decision, runs)
    row = decision.overview_row
    fraction, materials = _batch_fraction(decision, runs), orow.get_batch_materials(row)
    cost, material_cost = orow.get_total_cost(row), orow.get_material_cost_total(row)
    if fraction is None or materials is None or cost is None or material_cost is None:
        return capital
    covered, prior = 0.0, (_batch_fraction(decision, prior_runs) or 0.0)
    for type_id, quantity in materials.items():
        held = min(max(stock.get(type_id, 0) - quantity * prior, 0.0), quantity * fraction)
        if held <= 0:
            continue
        value = value_of(type_id, held)
        if value is None:
            return capital
        covered += value
    return max(capital - covered, max(cost - material_cost, 0.0) * fraction)


def _cash_of(budget: WalletBudget | None, stock: dict[int, int] | None, material_books: dict[int, Any] | None):
    """The ranking's cash share (_job_cash) on the corp stock, or None without a
    budget (then the capital share is 0 anyway)."""
    if budget is None:
        return None
    return lambda decision, runs, prior_runs=0: _job_cash(
        decision, runs, stock or {}, lambda t, q: book_cost(material_books or {}, t, q),
        prior_runs=prior_runs)


def _sell_days(decision: ItemDecision, runs: int | None, *, prior_runs: int = 0) -> float:
    """Days until a job of `runs` is sold to its sell order: the decision's
    expected days for its market-capped batch, plus the extra sell-order units
    (exit_at) over the sell rate; at least 1. A row the buy orders take part
    of: the sell-order units of this job's slice (after `prior_runs` runs of
    earlier jobs) behind the pipeline, 0 when the buy orders take it all."""
    days = float(getattr(decision, "expected_days_to_sell", None) or 0.0)
    velocity = float(getattr(decision, "effective_velocity", None) or 0.0)
    row = decision.overview_row
    batch = orow.get_manufacturing_job(row).get("runs")
    cap = getattr(decision, "market_cap_runs", None) or batch
    split, pipeline = getattr(decision, "exit_split", None), getattr(decision, "pipeline_units", None)
    if (runs and split is not None and split.buy_units and pipeline is not None and velocity > 0
            and (after := exit_at(decision, row, prior_runs + runs)) is not None):
        sell = after[1] - exit_at(decision, row, prior_runs)[1]
        return max(1.0, (pipeline + sell) / velocity if sell > 0 else 0.0)
    if runs and isinstance(batch, int) and batch > 0 and cap and velocity > 0:
        at, at_cap = exit_at(decision, row, runs), exit_at(decision, row, cap)
        days += (at[1] - at_cap[1]) / velocity
    return max(1.0, days)


def _resource_value(
    decision: ItemDecision, runs: int | None, slots: int, budget: float | None, max_sell_days: float,
    *, prior_runs: int = 0, cash: Callable[..., float] | None = None,
) -> float:
    """The job's profit (profit_at, weighed by its learned accuracy) per share
    of the two limits it uses: its slot-days of the free slots, plus its
    capital x days to sell of budget x max days to sell (0 without a budget:
    then only the slots count, profit per slot-day). A parallel job after
    `prior_runs` runs of earlier jobs gets the profit those runs leave it
    (the buy orders fill the earlier jobs first). `cash`: the capital it takes
    from the wallet (_job_cash), else its whole build cost. 0 when unknown."""
    fraction = _batch_fraction(decision, runs)
    seconds = orow.get_elapsed_time_seconds(decision.overview_row)
    if fraction is None or not seconds or seconds <= 0:
        return 0.0
    # What past plans of this product realized against their prediction.
    learned = float(getattr(decision, "accuracy_ema", 1.0) or 1.0)
    split = getattr(decision, "exit_split", None)
    if prior_runs and split is not None and split.buy_units:
        profit = (profit_at(decision, prior_runs + runs) or 0.0) - (profit_at(decision, prior_runs) or 0.0)
    else:  # linear: an extra job is worth the first one exactly
        profit = profit_at(decision, runs) or 0.0
    profit *= learned
    slot_share = max(1, math.ceil(seconds * fraction / DAY_SECONDS)) / max(1, slots)
    capital_share = 0.0
    if budget and budget > 0 and max_sell_days > 0:
        capital = cash(decision, runs, prior_runs) if cash is not None else _job_capital(decision, runs)
        capital_share = capital * _sell_days(decision, runs, prior_runs=prior_runs) / (
            budget * max_sell_days)
    return profit / (slot_share + capital_share)


def _take_buy_exit(decision: ItemDecision, action: AssignedAction, row: dict[str, Any]) -> None:
    """Take the job's units from the plan's buy ledger at its final runs (once
    per emitted manufacture, first jobs before parallel ones): the split goes
    on the action and its note, and a row priced on a buy part gets its profit
    re-split at these runs (`row`: the batch the job builds from; another row
    than the decision's, e.g. a research-first variant, gates the buy levels
    on its own unit cost). The wallet charge is left as it is."""
    split, take = getattr(decision, "exit_split", None), getattr(decision, "exit_take", None)
    action.buy_exit_units = action.buy_exit_floor_price = None
    batch, cost = orow.get_manufacturing_job(row).get("runs"), orow.get_total_cost(row)
    if take is None or action.quantity is None:
        if split is not None and split.unknown_reason:
            # No take: the split could not be priced (sell price or batch cost), which says nothing of the book.
            action.notes = f"{action.notes}; buy split unknown: {split.unknown_reason.removeprefix('buy book unknown: ')}"
        return
    if row is decision.overview_row:
        took = take(int(action.quantity))
    else:  # None: the unknown-cost path (no buy part, with its reason)
        quantity = orow.get_product_quantity(row)
        took = take(int(action.quantity), unit_cost=cost / quantity if cost is not None and quantity > 0 else None)
    if took.unknown_reason:
        action.notes = f"{action.notes}; buy book unknown: {took.unknown_reason.removeprefix('buy book unknown: ')}"
    else:
        action.buy_exit_units, action.buy_exit_floor_price = took.buy_units, took.floor_price
    if took.buy_units:
        action.notes = (f"{action.notes}; sell {took.buy_units} to buy orders down to {took.floor_price:,.2f} ISK; "
                        f"list {took.sell_units} at the advised price")
    sell_unit_net = getattr(decision, "sell_unit_net", None)
    if ((took.buy_units or (split is not None and split.buy_units)) and action.estimated_profit_isk is not None
            and sell_unit_net is not None and cost is not None and isinstance(batch, int) and batch > 0):
        action.estimated_profit_isk = (took.buy_net + took.sell_units * sell_unit_net
                                       - cost * int(action.runs or 0) / batch)


def _regated_out(decision: ItemDecision, runs: int, min_margin_pct: float) -> bool:
    """A parallel job of `runs` on what the buy book has left: True when its own
    blended margin is under the minimum or it earns nothing. A row with no buy
    part is linear (an extra job is the first one again): never."""
    split = getattr(decision, "exit_split", None)
    cost = orow.get_total_cost(decision.overview_row)
    fraction = _batch_fraction(decision, runs)
    at = exit_at(decision, decision.overview_row, runs)
    if split is None or not split.buy_units or at is None or cost is None or fraction is None:
        return False
    proceeds = at[0] + cost * fraction
    return at[0] <= 0 or proceeds <= 0 or at[0] / proceeds * 100 < min_margin_pct


def cut_batch(action: AssignedAction, runs: int, batch_runs: int) -> None:
    """Cut a manufacture action from `batch_runs` to `runs`: its units and
    materials (rounded up) and its ISK figures scale with the runs; None
    (unknown) stays None."""
    action.runs = runs
    if action.quantity is not None:
        action.quantity = -(-action.quantity * runs // batch_runs)
    if action.materials is not None:
        action.materials = {t: -(-q * runs // batch_runs) for t, q in action.materials.items()}
    for name in ("estimated_cost_isk", "estimated_build_cost_isk", "estimated_profit_isk", "estimated_job_fee_isk"):
        value = getattr(action, name)
        if value is not None:
            setattr(action, name, value * runs / batch_runs)


class _BuildCharger:
    """Charges each top-level manufacture to the wallet at its turn
    (capital-return order). The charge is the install fee plus the inputs to
    buy after the corp stock left by higher rows (StockLedger); a component
    a sub decision builds costs its install fee plus its inputs (bought with
    the parent's, on the shared book) for the units its jobs cover, booked at the parent's turn on slots reserved there, so the
    sub pass cannot spend later what was not charged. Runs are cut to the
    market cap and to what the wallet allows.

    Sub cost is not linear in units (whole runs, ME rounded per job), so a
    sub is charged in whole runs, its spare output kept for the next parent,
    plus one unit of each of its inputs per reserved job: a re-sized sub never
    costs more than was charged for it."""

    def __init__(
        self, assigner: CharacterAssigner, budget: WalletBudget, ledger: StockLedger,
        material_books: dict[int, Any], blueprint_data: Any, subs: list[ItemDecision],
        char_slots: dict[int, dict[str, Any]], characters: list[dict[str, Any]], skill_gate: _SkillGate,
    ) -> None:
        self._assigner, self._budget, self._ledger = assigner, budget, ledger
        self._blueprint_data, self._subs = blueprint_data, subs
        #: The run's one shared sell book: every purchase takes from it when the wallet is charged.
        self.books = MaterialBookLedger(material_books)
        #: {id(action): ({type_id: ISK}, {type_id: units})} an ahead or stock job took, for its refund.
        self.taken: dict[int, tuple[dict[int, float], dict[int, float]]] = {}
        self._invention_index: tuple[dict[int, int], dict[int, int]] | None = None
        self._char_slots, self._characters, self._skill_gate = char_slots, characters, skill_gate
        self._product_to_blueprint: dict[int, int] | None = None
        #: {sub type_id: pilot per reserved job} and the units those jobs
        #: still cover for the parents (consumed parent by parent, like the
        #: shopping list's sub_built).
        self.reserved: dict[int, list[int]] = {}
        self.covered: dict[int, int] = {}
        #: {sub type_id: units of the runs already paid that no parent took yet}.
        self.spare: dict[int, int] = {}
        #: {sub type_id: {input: one unit per reserved job}}, bought with its first paid run.
        self.rounding: dict[int, dict[int, int]] = {}
        #: {parent type_id: runs built / batch runs} for the sub re-size.
        self.scale: dict[int, float] = {}
        #: {pilot: why a science job of theirs was dropped} (free_slots_after's reason).
        self.science_dropped: dict[int, str] = {}
        #: Every science job dropped today, for the plan summary.
        self.science_drops: list[dict[str, Any]] = []
        #: A build was dropped or cut for money (free_slots_after's manufacturing reason).
        self.wallet_limited = False
        #: {parent type_id} whose job was dropped for money (wallet, wallet
        #: charge unknown, sliver, product cap): no idle research on its BPO.
        self.money_dropped: set[int] = set()
        #: The most one product's jobs (first and extra) may take from the
        #: wallet (planner_max_product_capital_pct of the budget); None: no cap.
        self.product_cap: float | None = None
        #: ChainPlan.swap_to_fitting_bpc, or None (a hand-built plan): no swap.
        self.swap_bpc: Any = None
        #: planner_max_days_to_sell, for the market cut note.
        self.max_sell_days: float = float(schema_default("daily_planner", "planner_max_days_to_sell"))
        #: {parent type_id: ISK its jobs took so far}.
        self.product_spent: dict[int, float] = {}

    def _buy_cost(self, type_id: int, quantity: int, commit: bool = False) -> float | None:
        """ISK of `quantity` on the shared book: a take on commit, else a peek."""
        quote = (self.books.take if commit else self.books.peek)(type_id, quantity)
        return None if quote.unit_price is None else quote.unit_price * quantity

    def book_purchase(self, materials: dict[int, int], *, commit: bool) -> float | None:
        """ISK of `materials` after the corp stock left, bought on the shared book."""
        return self._ledger.purchase_cost(materials, self._buy_cost, commit=commit)

    def take_for(self, action: AssignedAction, materials: dict[int, int]) -> None:
        """Buy an ahead or stock job's `materials` (book_purchase), kept for give_back."""
        spent, bought = dict(self.books.spent), dict(self.books.bought)
        held = {t: self._ledger.available(t) for t in materials}
        self.book_purchase(materials, commit=True)
        self.taken[id(action)] = (
            {t: v - spent.get(t, 0.0) for t, v in self.books.spent.items()},
            {t: v - bought.get(t, 0) for t, v in self.books.bought.items()},
            {t: held[t] - self._ledger.available(t) for t in materials},
        )

    def give_back(self, action: AssignedAction) -> None:
        """Take a dropped ahead or stock job's purchase out of the spend and its stock back.
        shortcut: its book levels stay walked, so later takes pay deeper (never less); restore them if it matters."""
        spent, bought, drawn = self.taken.pop(id(action), ({}, {}, {}))
        for type_id, isk in spent.items():
            self.books.spent[type_id] -= isk
        for type_id, units in bought.items():
            self.books.bought[type_id] -= units
        self._ledger.give_back(drawn)

    def _invent_inputs(self, action: AssignedAction) -> dict[int, int] | None:
        """{type_id: units} an invent action buys (the shopping list's
        invention_input_needs), or None: not an invent job, or unknown."""
        if action.action_type != "invent" or not isinstance(self._blueprint_data, dict):
            return None
        if self._invention_index is None:
            self._invention_index = (build_product_to_blueprint_index(self._blueprint_data),
                                     build_invention_source_index(self._blueprint_data))
        needs: dict[int, int] = {}
        for type_id, _name, units in invention_input_needs(action, self._blueprint_data, *self._invention_index):
            needs[type_id] = needs.get(type_id, 0) + units
        return needs or None

    def science_cost(self, action: AssignedAction) -> float | None:
        """science_cost, but an invent job with known inputs pays its fee plus
        those inputs after the corp stock, walked on the shared book."""
        inputs = self._invent_inputs(action)
        if inputs is None:
            return science_cost(action)
        bought = self._ledger.purchase_cost(inputs, self._buy_cost, commit=False)
        fee = action.estimated_job_fee_isk
        return None if fee is None or bought is None else fee + bought

    def trial(self) -> "_BuildCharger":
        """This charger on a copy of the stock and the book: purchases through it change neither."""
        twin = copy.copy(self)
        twin._ledger, twin.books = self._ledger.copy(), self.books.copy()
        return twin

    def trial_science_cost(self, action: AssignedAction) -> float | None:
        """science_cost, then buy the inputs: on a trial(), each later job prices after the earlier ones' draws."""
        cost = self.science_cost(action)
        if cost is not None:
            self.take_science(action)
        return cost

    def take_science(self, action: AssignedAction) -> None:
        """Buy what science_cost charged: an invent job's inputs."""
        inputs = self._invent_inputs(action)
        if inputs is not None:
            self._ledger.purchase_cost(inputs, self._buy_cost, commit=True)

    def _materials(self, action: AssignedAction) -> dict[int, int] | None:
        if action.materials is None and self._product_to_blueprint is None:
            self._product_to_blueprint = build_product_to_blueprint_index(self._blueprint_data)
        return action_material_needs(action, self._blueprint_data, self._product_to_blueprint or {})

    def _reserve_subs(self, parent_type_id: int) -> list[int]:
        """Reserve the slots of the not yet reserved subs this parent requests;
        their type_ids. A job without a pilot ends the reservation (its units
        and the later jobs' are bought), as in the sub pass."""
        fresh: list[int] = []
        for sub in self._subs:
            sub_type_id, row = int(sub.type_id), sub.overview_row
            if sub_type_id in self.reserved or parent_type_id not in {
                int(p) for p in row.get("requested_by_type_ids") or []
            }:
                continue
            qualified, blocked = self._skill_gate.check(orow.get_blueprint_type_id(row), "manufacturing")
            pilots: list[int] = []
            units = jobs_covered = 0
            # No pilot has the skills: nothing reserved, the units are bought.
            for job in (row.get("sub_job_batches") or []) if blocked is None else []:
                after = job.get("after_job")
                if not (isinstance(after, int) and 1 <= after <= jobs_covered):
                    char_id, _name = self._assigner._best_mfg_char(
                        self._char_slots, self._characters, qualified=qualified,
                    )
                    if char_id is None:
                        break
                    self._assigner._take_slot(self._char_slots, char_id, "sub_manufacture")
                    pilots.append(char_id)
                jobs_covered += 1
                units += int(job["quantity"])
            self.reserved[sub_type_id], self.covered[sub_type_id] = pilots, units
            self.spare[sub_type_id] = 0
            self.rounding[sub_type_id] = {
                int(t): jobs_covered for t in row.get("sub_batch_materials") or {} if jobs_covered}
            row["reserved_sub_pilots"] = list(pilots)
            fresh.append(sub_type_id)
        return fresh

    def _release(self, sub_type_ids: list[int]) -> None:
        for sub_type_id in sub_type_ids:
            for char_id in self.reserved.pop(sub_type_id):
                self._assigner._release_slot(self._char_slots, char_id, "sub_manufacture")
            self.covered.pop(sub_type_id)
            self.spare.pop(sub_type_id)
            self.rounding.pop(sub_type_id)
        for sub in self._subs:
            if int(sub.type_id) in sub_type_ids:
                sub.overview_row.pop("reserved_sub_pilots", None)

    def carry_reservations(self, subs: list[ItemDecision]) -> None:
        """After a re-size: the new sub decisions keep their type's
        reservation (matched by type_id; the sub pass frees the jobs it no
        longer has); a type no longer sub-built frees its slots."""
        kept = {int(d.type_id) for d in subs}
        self._release([t for t in self.reserved if t not in kept])
        for sub in subs:
            if int(sub.type_id) in self.reserved:
                sub.overview_row["reserved_sub_pilots"] = list(self.reserved[int(sub.type_id)])

    def charge(
        self, decision: ItemDecision, action: AssignedAction, batch_runs: int, *, extra: bool = False,
        whole_bpc: bool = True, require_whole: bool = False,
    ) -> bool:
        """Cut `action` to the runs the wallet allows and charge it; False
        (nothing charged, reason on the decision) when not even 1 run fits.
        `extra`: a parallel job; its cut never re-sizes the parent's
        components (they were sized for the first job)."""
        parent_type_id = int(decision.type_id)
        fresh = self._reserve_subs(parent_type_id)
        # {sub type_id: (cost of one run, units one run outputs)}.
        # {sub type_id: (install fee of one run, units one run outputs, its inputs a run)}.
        sub_runs = {
            int(sub.type_id): (
                sub.overview_row["sub_install_fee"] / sub.overview_row["sub_runs"],
                job["output"] / job["runs"],
                {int(t): q / sub.overview_row["sub_runs"]
                 for t, q in (sub.overview_row.get("sub_batch_materials") or {}).items()},
            )
            for sub in self._subs
            if int(sub.type_id) in self.covered
            and parent_type_id in {int(p) for p in sub.overview_row.get("requested_by_type_ids") or []}
            for job in sub.overview_row["sub_job_batches"][:1]
        }
        base, fee = self._materials(action), action.estimated_job_fee_isk

        def cost_of(runs: int, commit: bool = False) -> float | None:
            if base is None or fee is None:
                return None
            # shortcut: a cut parent scales its full batch (up to 1 unit over per material), upgrade with per-run bases.
            materials = {t: -(-q * runs // batch_runs) for t, q in base.items()}
            built = 0.0
            for sub_type_id, (run_fee, out_per_run, inputs) in sub_runs.items():
                # What ChainPlanner's re-size builds for this parent: its gross
                # request scaled with the same float ceil (_sub_decisions), net
                # of the corp stock still free (_resolve_sub_manufacture).
                requested = base.get(sub_type_id, 0)
                if runs < batch_runs:
                    requested = math.ceil(requested * (runs / batch_runs))
                gap = max(requested - self._ledger.available(sub_type_id), 0)
                take = min(gap, self.covered[sub_type_id])
                # The stock draw uses the same figure, so later parents see
                # the stock the re-size assumed is left.
                if sub_type_id in materials:
                    materials[sub_type_id] = requested - take
                if not take:
                    continue
                new_runs = math.ceil(max(take - self.spare[sub_type_id], 0) / out_per_run)
                if new_runs:
                    built += new_runs * run_fee
                    # The sub's inputs (and its rounding units) are bought with the parent's, after the
                    # corp stock: one walk of the shared book per type, so a peek equals the take.
                    for input_type_id, per_run in inputs.items():
                        materials[input_type_id] = materials.get(input_type_id, 0) + math.ceil(new_runs * per_run)
                    for input_type_id, units in self.rounding[sub_type_id].items():
                        materials[input_type_id] = materials.get(input_type_id, 0) + units
                if commit:
                    self.covered[sub_type_id] -= take
                    paid = self.spare[sub_type_id] + math.floor(new_runs * out_per_run)
                    self.spare[sub_type_id] = max(paid - take, 0)
                    if new_runs:
                        self.rounding[sub_type_id] = {}  # bought once, with the sub's first paid run
            bought = self._ledger.purchase_cost(materials, self._buy_cost, commit=commit)
            return None if bought is None else fee * runs / batch_runs + built + bought

        budget = self._budget
        target = min(batch_runs, decision.market_cap_runs or batch_runs)
        # The cap counts the whole batch's build cost (stock materials too, not
        # only what is bought): Squall, plan 40, took 1.08B of a 683M cap.
        build_per_run = (action.estimated_build_cost_isk / batch_runs
                         if action.estimated_build_cost_isk and batch_runs else None)
        capped, runs_cap = False, target
        if self.product_cap is not None:
            cap_left = max(self.product_cap - self.product_spent.get(parent_type_id, 0.0), 0.0)
            if build_per_run:
                runs_cap = min(target, math.floor(cap_left / build_per_run))
                capped = runs_cap < target
        limit = budget.available
        if self.product_cap is not None and not build_per_run:   # build cost unknown: cap the charge
            capped = cap_left < limit
            limit = min(limit, cap_left)
        runs = 0 if budget.blocked_reason or runs_cap <= 0 else max_affordable_runs(cost_of, runs_cap, limit)
        cut_to = runs
        # whole_bpc False: the job builds from another row than the decision's (research-first fallback to the BPO).
        whole = self._whole_bpc(decision, action, runs, batch_runs) if whole_bpc and not extra else None
        if whole is not None:   # cut on its own BPC it would leave a remnant: one that fits, used whole
            runs = int(whole["runs"])
            action.blueprint_item_id = whole["item_id"]
        # A sliver of its batch (under a quarter of its runs) holds a slot for
        # little: dropped. A 1-run batch (a 1-run BPC) and a whole BPC are never a sliver.
        sliver = whole is None and 0 < runs and runs * 4 < target
        # A parallel job on a BPC: used whole or not at all (a cut leaves a remnant).
        partial = require_whole and 0 < runs < batch_runs
        if runs == 0 or sliver or partial:
            # Priced before the release: cost_of reads the reservations it frees (KeyError otherwise).
            one_run = cost_of(1)
            self._release(fresh)
            if budget.blocked_reason:
                why = budget.blocked_reason
            elif partial:
                why = f"only {runs} of the BPC's {batch_runs} runs fit: a parallel job uses its BPC whole"
            elif sliver:
                why = (f"only {runs} of {target} runs fit ({'product capital cap' if capped else 'wallet'}): "
                       f"under a quarter of the batch, not worth a slot")
                if not capped:
                    self.wallet_limited = True
            elif capped and (runs_cap <= 0 or (one_run is not None and one_run <= budget.available)):
                why = f"product capital cap ({self.product_cap:,.0f} ISK a product)"
            elif one_run is None:
                why = f"wallet charge unknown ({self._unknown_input(base, fee, action)})"
            else:
                why = f"wallet ({budget.available:,.0f} ISK left, 1 run needs {one_run:,.0f})"
                self.wallet_limited = True
            logger.info("CharacterAssigner: type_id=%s not built today: %s", decision.type_id, why)
            _append_reason(decision, f"not built today: {why}")
            if not partial:   # a parallel job's BPC remnant is no money drop
                self.money_dropped.add(parent_type_id)
            return False
        next_cost = cost_of(cut_to + 1) if cut_to < target else None
        at_cut = cost_of(cut_to) if next_cost is not None else None
        # The limit that set the runs that fit (cut_to).
        if cut_to == target:
            why = f"market ({target} runs sell within {self.max_sell_days:g} days)"
        elif capped and (cut_to == runs_cap if build_per_run
                         else next_cost is not None and next_cost <= budget.available):
            why = f"product capital cap ({self.product_cap:,.0f} ISK a product)"
        elif next_cost is None or at_cut is None:
            why = f"wallet charge unknown ({self._unknown_input(base, fee, action)})"
        else:
            why = f"wallet ({budget.available - at_cut:,.0f} ISK left, the next run needs {next_cost - at_cut:,.0f})"
            # Cut for money (the free-slot reason), not for an unknown charge or a cap.
            self.wallet_limited = True
        cost = cost_of(runs, commit=True)
        if runs < batch_runs:
            cut_batch(action, runs, batch_runs)
            if not extra:
                self.scale[parent_type_id] = runs / batch_runs
            if whole is not None:
                action.notes = (f"{action.notes}; built on BPC item {whole['item_id']} with "
                                f"{_count(runs, 'run', 'runs')} (uses it whole) instead of cutting from "
                                f"{batch_runs} to {_count(cut_to, 'run', 'runs')}")
            else:
                action.notes = f"{action.notes}; cut from {batch_runs} to {_count(runs, 'run', 'runs')}: {why}"
        # cost_of(runs) never exceeds what max_affordable_runs found, unless the whole-BPC swap broke that.
        if not budget.charge(cost):
            raise RuntimeError(f"CharacterAssigner: type_id={decision.type_id}: the charge of {cost} ISK for "
                               f"{runs} runs does not fit the {budget.available:,.0f} ISK left")
        self.product_spent[parent_type_id] = self.product_spent.get(parent_type_id, 0.0) + (
            build_per_run * runs if build_per_run else (cost or 0.0))
        return True

    def runs_within_budget(self, decision: ItemDecision, first: AssignedAction, first_runs: int) -> int | None:
        """Runs of one more job the wallet and the product cap still pay at
        the first job's build cost a run (it counts stock materials too, so
        never more than the charge allows), or None when that cost is unknown."""
        if not first.estimated_build_cost_isk or not first_runs:
            return None
        limit = self._budget.available
        if self.product_cap is not None:
            limit = min(limit, max(self.product_cap - self.product_spent.get(int(decision.type_id), 0.0), 0.0))
        return max(0, math.floor(limit / (first.estimated_build_cost_isk / first_runs)))

    def _whole_bpc(self, decision: ItemDecision, action: AssignedAction, runs: int,
                   batch_runs: int) -> dict[str, Any] | None:
        """The free BPC a batch cut to `runs` uses whole instead (swap_bpc), or
        None: only a batch that is one job on one owned BPC of all its runs."""
        if self.swap_bpc is None or not 0 < runs < batch_runs:
            return None
        segments = research_first.job_segments(decision.overview_row) or []
        if len(segments) != 1:
            return None
        segment = segments[0]
        me = segment.get("blueprint_material_efficiency")
        if (segment.get("source") != research_first.OWNED_BPC_SOURCE or me is None
                or int(segment.get("runs") or 0) != batch_runs):
            return None
        # A whole BPC well under the runs that fit gives up output: cut instead (Ice Harvester I: 14 of 50).
        return self.swap_bpc(decision, runs, int(me), int(action.character_id),
                             min_runs=math.ceil(runs * WHOLE_BPC_MIN_SHARE))

    def charge_science(self, decision: ItemDecision, action: AssignedAction) -> bool:
        """Charge a research / copy / invent action (science_cost) to the
        science pot, then the wallet; False (nothing charged, reason on the
        decision) when it does not fit or its cost is unknown."""
        cost = self.science_cost(action)
        if self._budget.charge_science(cost):
            self.take_science(action)
            return True
        if cost is None:
            why = f"{action.action_type} cost unknown ({_science_cost_cause(action)})"
            self.science_dropped.setdefault(int(action.character_id), f"no science today: {why}")
        else:
            why = "wallet"
            self.science_dropped.setdefault(int(action.character_id), self._budget.blocked_reason or "wallet")
        logger.info("CharacterAssigner: type_id=%s: no %s today: %s", decision.type_id, action.action_type, why)
        _append_reason(decision, f"no science today: {why}")
        # Persisted in the plan summary (science_dropped_jobs): which job, and why.
        self.science_drops.append({"type_id": int(decision.type_id), "type_name": getattr(decision, "type_name", None),
                                   "action": action.action_type, "character_id": action.character_id, "why": why})
        return False

    def _unknown_input(self, base: dict[int, int] | None, fee: float | None, action: AssignedAction) -> str:
        if fee is None:
            return f"install fee unknown: {action.estimated_job_fee_unknown_reason or 'no reason recorded'}"
        if base is None:
            return "batch materials unknown"
        unpriced = sorted(t for t in base if self.books.peek(t, 1).unit_price is None)
        return f"no market price for type_id(s) {unpriced}"
