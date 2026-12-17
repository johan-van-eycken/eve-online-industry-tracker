"""Typed intermediate structures shared across Daily Planner pipeline phases."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from eve_online_industry_tracker.application.daily_planner.buy_exit import ExitSplit


@dataclass
class PipelineState:
    """Phase 2 output — pipeline state for one item."""
    type_id: int
    effective_velocity: float          # units/day; the analyzer's 0.01 floor when velocity_unknown_reason is set
    total_pipeline_days: float         # (stock + in-mfg + on-market) / velocity
    competition_index: float | None    # None in Phase A (no MIJ data yet)
    competitor_units: int              # raw competitor units from market_depth_cache
    bpc_runs_available: int            # runs available in corp BPC stock
    momentum_signal: float             # price_trend_7d - price_trend_30d/4
    days_of_supply_current: float      # from IndustryService overview row
    price_trend_7d_pct: float          # from overview row (may be renamed from price_trend_pct)
    price_trend_30d_pct: float | None  # None if not enough history
    has_active_manufacturing_jobs: bool  # any in-flight mfg jobs for this type_id
    # None when effective_velocity is a real signal (own sales, or the
    # producer's days of supply). Otherwise names why there was none, and
    # effective_velocity is only the analyzer's 0.01 floor.
    velocity_unknown_reason: str | None = None


@dataclass
class ScoredItem:
    """Phase 3 output — scored item with all multipliers applied."""
    type_id: int
    adjusted_score: float
    absolute_profit_per_batch: float
    market_timing_factor: float
    pipeline_saturation: float
    accuracy_ema: float
    velocity_multiplier: float
    cost_multiplier: float
    competition_factor: float
    mineral_squeeze_penalty: float
    confidence_tier_bonus: float
    isk_per_hour: float                # base isk/hour before multipliers
    margin_pct: float
    # None when scoreable. Otherwise names the missing input(s) that forced
    # adjusted_score / absolute_profit_per_batch to a placeholder 0.0 -- e.g.
    # "no cost basis (material cost and profit unavailable)" or "no isk/hour
    # (missing cost basis or job time)". Additive field with a safe default
    # so existing construction sites keep working.
    unscoreable_reason: str | None = None
    # The batch over buy orders and a sell order (ledger peek; None: no buy book was passed).
    # absolute_profit_per_batch and margin_pct are the blend of both parts when it has buy units.
    exit_split: ExitSplit | None = None
    # units -> ExitSplit at that many units (BuyBookLedger.peek, cost, tax and margin bound); None: no split.
    exit_peek: Any = field(default=None, repr=False, compare=False)
    # The same, BuyBookLedger.take: the job's units are gone for later jobs (CharacterAssigner, once per job).
    exit_take: Any = field(default=None, repr=False, compare=False)
    # A unit's sell-order proceeds net of sales tax and broker fee.
    sell_unit_net: float | None = None


@dataclass
class ItemDecision:
    """Phase 4 output — decision for one item."""
    type_id: int
    type_name: str
    decision: str            # 'build' | 'watch' | 'pause' | 'skip'
    decision_reason: str
    adjusted_score: float
    absolute_profit_per_batch: float
    isk_per_hour: float
    margin_pct: float
    days_of_supply_current: float
    effective_velocity: float
    meta_group_id: int | None
    pipeline_stage: str      # 'manufacturing' | 'invention' | 'copying' | 'researching' | 'watching' | 'unscoreable' | 'blocked' (not built this plan)
    # BPO analysis fields (populated in Phase 5)
    bpo_investment_recommended: bool | None = None
    bpo_market_price: float | None = None
    break_even_days: float | None = None
    projected_annual_savings: float | None = None
    # None when the BPO analysis ran (or was never attempted). Otherwise names
    # the missing input that made it skip -- e.g. "no unit price for material
    # type_id=34" -- and the BPO fields above stay None (unknown), same
    # convention as ScoredItem.unscoreable_reason.
    bpo_analysis_skip_reason: str | None = None
    # Copied from PipelineState.velocity_unknown_reason (see there).
    velocity_unknown_reason: str | None = None
    # isk_per_hour / profit are upper bounds (job fees
    # unknown, orow.get_profit_upper_bound_reason); persisted so feedback
    # does not learn accuracy from them.
    profit_is_upper_bound: bool = False
    # Realized / predicted ISK/h learned from past plans (FeedbackProcessor),
    # clamped; weighs the profit in the slot order. 1.0 = no history.
    accuracy_ema: float = 1.0
    # Phase 4 build rules (set on a build; on a skip/watch only what was computed
    # before the rule fired): days to sell the capped batch's sell-order units plus
    # the pipeline (0 when the buy orders take it all), its profit/cost per day of
    # build and sell time, and how many runs the market absorbs.
    expected_days_to_sell: float | None = None
    capital_return_per_day: float | None = None
    market_cap_runs: int | None = None
    # The runs the market absorbs within max days, not capped at one batch:
    # room for parallel jobs of the same product (CharacterAssigner).
    market_room_runs: int | None = None
    # Units already on the market ahead of this batch (pipeline days x velocity).
    pipeline_units: float | None = None
    # PipelineState.momentum_signal, persisted for the Build Plan table.
    # None: not analysed (a sub-component).
    momentum_signal: float | None = None
    # Copied from ScoredItem (see there); profit_at() reads them.
    exit_split: ExitSplit | None = None
    exit_peek: Any = field(default=None, repr=False, compare=False)
    exit_take: Any = field(default=None, repr=False, compare=False)
    sell_unit_net: float | None = None
    # Chain context flag — True for sub-components added in Phase 5 Pass 2
    is_sub_component: bool = False
    # overview row snapshot for downstream phases
    overview_row: dict[str, Any] = field(default_factory=dict)


@dataclass
class AssignedAction:
    """Phase 6 output — a single action assigned to a character (or corp-level)."""
    type_id: int
    type_name: str
    action_type: str         # matches DailyActionLogModel.action_type values
    character_id: int | None
    character_name: str | None
    quantity: int | None
    runs: int | None
    estimated_cost_isk: float | None
    estimated_profit_isk: float | None
    estimated_completion: datetime | None
    notes: str | None
    shopping_category: str | None = None  # for buy_materials rows
    # manufacture: {material type_id: units for the whole batch} from the
    # producer (runs and ME/structure already applied). sub_manufacture: the
    # same shape from ChainPlanner, at the owned BPO's ME in the parent's
    # structure (structure bonus, plus a rig bonus only where the rig covers
    # the component's group). None = unknown, and the shopping list falls back
    # to SDE per-run quantities x runs.
    materials: dict[int, int] | None = None
    # manufacture only: materials + job costs for the whole batch (producer's
    # manufacturing_job.total_cost), the basis FeedbackProcessor compares
    # against a sale's realized industry-build unit cost. None = unknown.
    estimated_build_cost_isk: float | None = None
    # invent only: the decryptor the producer chose (one per attempt), or None
    # (manufacturing_job.invention_decryptor, see overview_row.get_invention_decryptor).
    decryptor_type_id: int | None = None
    decryptor_type_name: str | None = None
    # invent only: the success chance of the pilot this action
    # is assigned to (admin floor and cap applied), the producer's best
    # inventor's for comparison, and the expected (fractional) attempts. runs
    # holds the whole attempts the shopping list buys inputs for. A reason is
    # set when the assigned pilot's chance could not be computed and the
    # best-inventor figures were kept. None = unknown.
    invention_probability: float | None = None
    invention_best_probability: float | None = None
    invention_expected_attempts: float | None = None
    invention_chance_reason: str | None = None
    # Every job action (Capital Reserved): the estimated install fee
    # of the job(s) this action launches, from the producer's fee estimates.
    # None = unknown (the producer could not price it), never 0.
    estimated_job_fee_isk: float | None = None
    # Why the fee is unknown (a missing index, an unpriced material, an
    # unknown facility tax ...). None with an unknown fee = no recorded
    # cause: an old product overview, which a refresh fixes.
    estimated_job_fee_unknown_reason: str | None = None
    # te_research only: queued behind the ME research
    # on the same BPO (one job per blueprint), so it cannot start today.
    queued_after_me: bool = False
    # sub_manufacture only: built ahead for the parent's next batch, so the
    # shopping list does not subtract it from today's parent purchase.
    for_next_batch: bool = False
    # sub_manufacture only: one batch of a regular product's components kept
    # in corp stock (for_next_batch too); its inputs shop as component_stock.
    for_stock: bool = False
    # invent only: the T1 BPC this invention job runs on (one job
    # per BPC, at most its runs); None when the row does not name it.
    blueprint_item_id: int | None = None
    # Job actions: the materials this job is short of after corp stock
    # (ShoppingListBuilder), i.e. the buy lines it waits on. () = none.
    short_type_ids: tuple[int, ...] = ()
    # manufacture only: the units this job sells into Jita buy orders (taken
    # from the plan's buy ledger at its final runs) and the lowest price it
    # sells at. 0: a known book with no buy part; None: the split is unknown
    # (its reason in the notes) or there is none (no buy ledger).
    buy_exit_units: int | None = None
    buy_exit_floor_price: float | None = None


@dataclass
class ShoppingItem:
    """Phase 7 output — one shopping list line item."""
    type_id: int
    type_name: str
    quantity: int
    shopping_category: str   # 'current_job' | 'component_stock' | 'invention_input'
    # None = no price (unknown, never 0): the line is still bought, and
    # Capital Reserved reads "unknown".
    estimated_unit_price: float | None
    estimated_total: float | None
    notes: str | None = None


@dataclass
class ChainPlan:
    """Phase 5 output — chain plan including all sub-components."""
    decisions: list[ItemDecision]   # top-level + sub-component decisions
    bpo_opportunities: list[dict[str, Any]] = field(default_factory=list)
    sub_manufacture_actions: list[AssignedAction] = field(default_factory=list)
    #: Re-plans the sub-components when research-first parents fall back to
    #: their kept BPO row (no free research slot):
    #: called with those parents' type_ids, returns the new sub-component
    #: decisions. None for a hand-built plan (the plan's sizes then stand).
    resize_sub_components: Any = field(default=None, repr=False, compare=False)
    #: The parents with sub-manufacture requests (their batch's or their
    #: research-first fallback's): the ones a re-size can drop.
    sub_request_parent_type_ids: frozenset[int] = field(default_factory=frozenset)
    #: The plan's decisions for a new set of sub-component decisions, one
    #: ItemDecision per type_id. None: top-level + subs as they are.
    rebuild_decisions: Any = field(default=None, repr=False, compare=False)
    #: Releases the blueprints the assigner found
    #: unused and re-plans the rows not built for them (ChainPlanner's
    #: _replan). None for a hand-built plan: nothing is re-planned.
    replan_released: Any = field(default=None, repr=False, compare=False)
    #: Puts a re-planned row that still got no action back as it was.
    undo_replan: Any = field(default=None, repr=False, compare=False)
    #: Books a free blueprint for a parallel job of a top-level row:
    #: (decision, runs, material efficiency) -> {"item_id", "owner_character_id"}
    #: of a blueprint of the row's type with that ME and at least those runs,
    #: or None. None for a hand-built plan: no parallel jobs.
    claim_parallel_blueprint: Any = field(default=None, repr=False, compare=False)
    #: (decision, max_runs, ME, pilot id) -> the free BPC a cut batch uses
    #: whole instead ({item_id, owner_character_id, runs}), or None.
    swap_to_fitting_bpc: Any = field(default=None, repr=False, compare=False)
    #: (parents built today, component types sub-built today) -> sub-component
    #: decisions for the parents' next batch, net of the stock today leaves.
    #: None for a hand-built plan: nothing is built ahead.
    plan_ahead_sub_builds: Any = field(default=None, repr=False, compare=False)
    #: (regular product type_ids, {type_id: units today's manufactures take},
    #: component types sub-built today or ahead) -> sub-component decisions for
    #: one batch of the regular products' components in corp stock.
    #: None for a hand-built plan: no component stock.
    plan_stock_sub_builds: Any = field(default=None, repr=False, compare=False)
    #: (ahead or stock sub decision, BPC item_id) -> whether the ledger booked
    #: that BPC for its job (False: someone else holds it). None for a
    #: hand-built plan: nothing is booked.
    claim_sub_blueprint: Any = field(default=None, repr=False, compare=False)
