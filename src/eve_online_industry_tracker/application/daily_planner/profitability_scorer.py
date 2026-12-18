"""ProfitabilityScorer — Phase 3: apply all scoring multipliers.

In Phase A, competition_index=None → competition_factor=1.0, mineral_squeeze_penalty=1.0.
"""
from __future__ import annotations

import logging
from functools import partial
from typing import Any

from eve_online_industry_tracker.application import market_fees
from eve_online_industry_tracker.application.daily_planner.buy_exit import (
    BuyBookLedger,
    ExitSplit,
    planner_margin_ok,
)
from eve_online_industry_tracker.application.daily_planner.input_row import PlannerInputRow
from eve_online_industry_tracker.application.daily_planner.learning_weights import read_weight
from eve_online_industry_tracker.application.daily_planner.models import PipelineState, ScoredItem
from eve_online_industry_tracker.application.industry import overview_row as orow
from eve_online_industry_tracker.application.market_pricing.price_policy import product_sell_price
from eve_online_industry_tracker.config.admin_settings import ADMIN_SETTINGS_SCHEMA

logger = logging.getLogger(__name__)


_PLANNER_SETTINGS = ADMIN_SETTINGS_SCHEMA["daily_planner"]["settings"]
#: The schema default of daily_planner/planner_mineral_squeeze_factor, for a caller without settings.
DEFAULT_MINERAL_SQUEEZE_FACTOR: float = float(_PLANNER_SETTINGS["planner_mineral_squeeze_factor"]["default"])
#: The schema defaults of daily_planner/planner_saturation_floor and
#: planner_saturation_full_days, for a caller without settings.
DEFAULT_SATURATION_FLOOR: float = float(_PLANNER_SETTINGS["planner_saturation_floor"]["default"])
DEFAULT_SATURATION_FULL_DAYS: int = int(_PLANNER_SETTINGS["planner_saturation_full_days"]["default"])
DEFAULT_MIN_MARGIN_PCT: float = float(_PLANNER_SETTINGS["planner_min_margin_pct"]["default"])


class ProfitabilityScorer:
    """Phase 3: compute adjusted_score for a single item."""

    def score(
        self,
        pipeline: PipelineState,
        row: PlannerInputRow,
        weights: Any | None,            # PlanLearningWeightsModel | None
        market_depth: Any | None,       # MarketDepthCacheModel | None (for absolute_profit)
        margin_correlation: Any | None, # MarginCorrelationCacheModel | None
        trit_trend_7d: float | None = None,  # Tritanium 7d price trend %
        mineral_squeeze_factor: float = DEFAULT_MINERAL_SQUEEZE_FACTOR,  # daily_planner/planner_mineral_squeeze_factor
        saturation_floor: float = DEFAULT_SATURATION_FLOOR,  # daily_planner/planner_saturation_floor
        saturation_full_days: int = DEFAULT_SATURATION_FULL_DAYS,  # daily_planner/planner_saturation_full_days
        buy_ledger: BuyBookLedger | None = None,  # the plan's buy books; None: sell orders only, as before
        sales_tax: float | None = None,  # the row's sales tax fraction; None: unknown
        min_margin_pct: float = DEFAULT_MIN_MARGIN_PCT,  # daily_planner/planner_min_margin_pct
    ) -> ScoredItem:
        """Apply Phase 3 multipliers and return a ScoredItem. The caller reads
        the mineral squeeze factor and the two saturation settings per compute.
        With a buy ledger the batch is split over the buy orders and a sell
        order (_split_over_exits), and its profit and margin are the blend."""
        type_id = pipeline.type_id

        # ── Base values ───────────────────────────────────────────────────────
        # isk_per_hour and profit_margin_fraction can legitimately be None
        # (PlannerInputRow docs: missing net_proceeds/total_cost/time_seconds
        # upstream). margin_pct is informational only, so a missing fraction
        # becomes 0.0 without affecting scoreability. isk_per_hour instead
        # feeds directly into adjusted_score below, so its absence is one of
        # the two conditions that make an item unscoreable -- see reasons.
        unscoreable_reasons: list[str] = []

        if row.isk_per_hour is None:
            isk_per_hour = 0.0
            unscoreable_reasons.append("no isk/hour (missing cost basis or job time)")
        else:
            isk_per_hour = row.isk_per_hour

        # A depth row without a recent trade (the collector's vwap_5d is None
        # after 30 days without one): a stale price, never built on.
        if market_depth is not None and _depth_price(market_depth, "vwap_5d") is None:
            unscoreable_reasons.append("no trades at the hub in the last 30 days (price unknown)")
        margin_fraction = _margin_at_sale_price(row, _sell_price(market_depth))
        margin_pct = (margin_fraction if margin_fraction is not None else 0.0) * 100.0

        # ── Self-learning multipliers ─────────────────────────────────────────
        accuracy_ema = read_weight(weights, "accuracy_ema")
        velocity_multiplier = read_weight(weights, "velocity_multiplier")
        cost_multiplier = read_weight(weights, "cost_multiplier")
        confidence_tier = str(getattr(weights, "confidence_tier", "low")) if weights else "low"

        confidence_tier_bonus = {"low": 1.0, "medium": 1.05, "high": 1.15}.get(confidence_tier, 1.0)

        # ── Market timing factor ──────────────────────────────────────────────
        # price_trend_7d_pct is 0.0 both when the 7d trend is genuinely flat
        # and when it was absent/None on the source row (overview_row.py's
        # get_price_trend_7d_pct treats both as 0.0 by design). That
        # conflates "no history" with "flat", but it is harmless here: at
        # price_trend_7d == 0.0, base_factor below evaluates to 1.0 -- neutral,
        # neither a bonus nor a penalty -- so an unknown trend scores exactly
        # like a flat one instead of skewing the plan either way.
        price_trend_7d = pipeline.price_trend_7d_pct
        momentum_signal = pipeline.momentum_signal

        base_factor = max(0.5, min(1.0, 1.0 + (price_trend_7d + 5.0) * 0.05))

        if momentum_signal < -3.0:
            momentum_adj = max(0.8, 1.0 + momentum_signal / 30.0)
            market_timing_factor = base_factor * momentum_adj
        else:
            market_timing_factor = base_factor

        # ── Pipeline saturation ───────────────────────────────────────────────
        # max(floor, 1 - (days_of_supply - 3) / (full_days - 3)), the floor and
        # full_days admin settings (defaults 0.25 and 30; the user's ruling of
        # 2026-10-21 softened max(0, 1 - (days_of_supply - 3) / 11), which hit 0
        # at 14 days). days_of_supply is the hub's sell liquidity / the whole
        # region's daily volume (PipelineAnalyzer), so it is the market's
        # supply, not only ours. Defaults: 1.11 at 0 days, 1.0 at 3, 0.59 at
        # 14, the floor from 23.25 days on.
        days_supply = pipeline.days_of_supply_current
        pipeline_saturation = max(
            float(saturation_floor), 1.0 - (days_supply - 3.0) / (float(saturation_full_days) - 3.0),
        )

        # ── Competition factor ────────────────────────────────────────────────
        ci = pipeline.competition_index
        if ci is None:
            # Phase A: no MIJ data
            competition_factor = 1.0
        elif ci < 1.0:
            competition_factor = 1.00
        elif ci < 2.0:
            competition_factor = 0.90
        elif ci < 4.0:
            competition_factor = 0.75
        else:
            competition_factor = 0.60

        # ── Mineral squeeze penalty ───────────────────────────────────────────
        # Only applies when: item is squeeze-sensitive AND Tritanium's 7d trend > +5%.
        # Without confirmed rising Tritanium prices the penalty must not fire.
        mineral_squeeze_penalty = 1.0
        if margin_correlation is not None:
            is_sensitive = getattr(margin_correlation, "is_squeeze_sensitive", False) or False
            if is_sensitive and trit_trend_7d is not None and trit_trend_7d > 5.0:
                mineral_squeeze_penalty = float(mineral_squeeze_factor)

        # ── Adjusted score ────────────────────────────────────────────────────
        # isk_per_hour is already 0.0 above when unscoreable, which naturally
        # zeroes adjusted_score without any special-casing here.
        adjusted_score = (
            isk_per_hour
            * accuracy_ema
            * velocity_multiplier
            * cost_multiplier
            * market_timing_factor
            * pipeline_saturation
            * competition_factor
            * mineral_squeeze_penalty
            * confidence_tier_bonus
        )

        # ── Absolute profit per batch ─────────────────────────────────────────
        absolute_profit_per_batch, cost_basis_reason = _compute_absolute_profit(row, market_depth)
        if cost_basis_reason is not None:
            unscoreable_reasons.append(cost_basis_reason)
        split: dict[str, Any] = {}
        if buy_ledger is not None:
            split = _split_over_exits(row, market_depth, buy_ledger, sales_tax, min_margin_pct)
            absolute_profit_per_batch = split.pop("profit", absolute_profit_per_batch)
            margin_pct = split.pop("margin_pct", margin_pct)

        return ScoredItem(
            type_id=type_id,
            adjusted_score=adjusted_score,
            absolute_profit_per_batch=absolute_profit_per_batch,
            market_timing_factor=market_timing_factor,
            pipeline_saturation=pipeline_saturation,
            accuracy_ema=accuracy_ema,
            velocity_multiplier=velocity_multiplier,
            cost_multiplier=cost_multiplier,
            competition_factor=competition_factor,
            mineral_squeeze_penalty=mineral_squeeze_penalty,
            confidence_tier_bonus=confidence_tier_bonus,
            isk_per_hour=isk_per_hour,
            margin_pct=margin_pct,
            unscoreable_reason="; ".join(unscoreable_reasons) or None,
            **split,
        )


def _compute_absolute_profit(
    row: PlannerInputRow, market_depth: Any | None
) -> tuple[float, str | None]:
    """The batch's profit at the sell price (_sell_price): its proceeds net of
    sales tax and broker fee less its whole cost, when the row carries them;
    else (sell price − material cost per unit) × units per batch.

    `row.quantity` is already the batch's unit total (units per run × runs,
    see PlannerInputRow), and material_cost_per_unit is the batch material
    cost divided by that same total. Multiplying by `row.runs` as well would
    count the runs twice.

    Falls back to the producer's own profit_amount when no market depth is
    available, or when material_cost_per_unit is itself unknown (it is
    legitimately None whenever IndustryService could not price materials
    yet -- see PlannerInputRow's docstring). Only when profit_amount is ALSO
    None is there truly no cost basis to score from; that is reported as an
    unscoreable reason rather than silently returning 0.0 as if the item
    were unprofitable.
    """
    sell_price = _sell_price(market_depth)
    raw = row.raw if isinstance(row.raw, dict) else {}
    gross = orow._as_optional_float(raw.get("gross_sale_value"))
    net = orow._as_optional_float(raw.get("net_proceeds"))
    total_cost = orow.get_total_cost(raw)
    if sell_price is not None and gross and gross > 0 and net and net > 0 and total_cost is not None:
        # Net of sales tax and broker fee (the row's own net share), less the
        # whole batch cost (materials and job fees): sell price minus material
        # cost alone made R-O Trigger Neurolink Conduit 3.5M a unit, ~2.2M net (plan 40).
        return sell_price * row.quantity * net / gross - total_cost, None
    if sell_price is not None and row.material_cost_per_unit is not None:
        return (sell_price - row.material_cost_per_unit) * row.quantity, None
    if row.profit_amount is not None:
        return row.profit_amount, None
    return 0.0, "no cost basis (material cost and profit unavailable)"


def _split_over_exits(
    row: PlannerInputRow, market_depth: Any | None, ledger: BuyBookLedger, sales_tax: float | None,
    min_margin_pct: float,
) -> dict[str, Any]:
    """The batch split over the buy orders (ledger peek, no broker fee) and a
    sell order for the rest at _compute_absolute_profit's net price: the
    ScoredItem's exit fields, plus the blended "profit" and "margin_pct" when
    the buy orders take units. Without them the row keeps today's figures. A
    row _compute_absolute_profit does not price on its net share and whole
    cost gets no buy part, with the reason."""
    sell_price = _sell_price(market_depth)
    raw = row.raw if isinstance(row.raw, dict) else {}
    gross = orow._as_optional_float(raw.get("gross_sale_value"))
    net = orow._as_optional_float(raw.get("net_proceeds"))
    total_cost = orow.get_total_cost(raw)
    if sell_price is None or not gross or gross <= 0 or not net or net <= 0 or total_cost is None or row.quantity <= 0:
        return {"exit_split": ExitSplit(0, 0.0, 0.0, None, row.quantity, "sell price or batch cost unknown")}
    sell_unit_net = sell_price * net / gross
    bound = {"unit_cost": total_cost / row.quantity, "sales_tax": sales_tax, "keep": planner_margin_ok(min_margin_pct)}
    peek = partial(ledger.peek, row.type_id, **bound)
    split = peek(row.quantity)
    out: dict[str, Any] = {"exit_split": split, "exit_peek": peek, "exit_take": partial(ledger.take, row.type_id, **bound),
                           "sell_unit_net": sell_unit_net}
    if split.buy_units:
        proceeds = split.buy_net + split.sell_units * sell_unit_net
        out["profit"] = proceeds - total_cost
        out["margin_pct"] = market_fees.margin(proceeds, total_cost) * 100.0
    return out


def _margin_at_sale_price(row: PlannerInputRow, sell_price: float | None) -> float | None:
    """The row's margin with its proceeds re-priced at `sell_price` (the
    lower of the recent trades and the cheapest order, see _sell_price),
    costs and fee share unchanged.

    The overview prices the product at the cheapest sell order, which a thin
    market can put far above what the item trades at. The row's own margin
    stays when either price is unknown.
    """
    raw = row.raw if isinstance(row.raw, dict) else {}
    listed = orow._as_optional_float(raw.get("market_unit_price"))
    net = orow._as_optional_float(raw.get("net_proceeds"))
    if sell_price is None or not listed or listed <= 0 or not net or net <= 0 or row.profit_amount is None:
        return row.profit_margin_fraction
    total_cost = net - row.profit_amount
    net_at_sale = net * sell_price / listed
    return (net_at_sale - total_cost) / net_at_sale


def _depth_price(market_depth: Any | None, key: str) -> float | None:
    if market_depth is None:
        return None
    raw = market_depth.get(key) if isinstance(market_depth, dict) else getattr(market_depth, key, None)
    try:
        value = float(raw) if raw is not None else None
    except (TypeError, ValueError):
        return None
    return value if value is not None and value > 0 else None


def _sell_price(market_depth: Any | None) -> float | None:
    """What a batch sells at: product_sell_price of the recent trade price
    (vwap_5d) and the cheapest Jita 4-4 competitor ask (spot_sell_price). The
    trade average alone missed a market undercut below our cost (Mobile Large
    Warp Disruptor I, 2026-11-23)."""
    return product_sell_price(_depth_price(market_depth, "vwap_5d"), _depth_price(market_depth, "spot_sell_price"))[0]
