"""Split a batch over market buy orders and a sell order (pure, no I/O)."""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass


@dataclass(frozen=True)
class ExitSplit:
    buy_units: int
    buy_gross: float
    buy_net: float
    floor_price: float | None
    sell_units: int
    unknown_reason: str | None


def planner_margin_ok(min_margin_pct: float) -> Callable[[float, float], bool]:
    """Margin on net proceeds, in percent."""
    return lambda net, cost: net > 0 and (net - cost) / net * 100 >= min_margin_pct


def advice_margin_ok(
    min_target_fraction: float, sales_tax: float, broker_fee: float
) -> Callable[[float, float], bool]:
    """Margin on gross price, like PricingSuggestionService._calc_min_target_price."""

    def keep(net: float, cost: float) -> bool:
        gross = net / (1.0 - sales_tax)
        return gross > 0 and (gross * (1.0 - sales_tax - broker_fee) - cost) / gross >= min_target_fraction

    return keep


def split_exits(
    units: int,
    unit_cost: float | None,
    buy_levels: list[tuple] | None,
    *,
    sales_tax: float | None,
    keep: Callable[[float, float], bool],
    unknown_reason: str | None = None,
) -> ExitSplit:
    if buy_levels is None or unit_cost is None or sales_tax is None:
        reason = unknown_reason or (
            "cost unknown" if unit_cost is None else "sales tax unknown" if sales_tax is None else None
        )
        return ExitSplit(0, 0.0, 0.0, None, units, reason)
    left, gross, floor = units, 0.0, None
    for level in buy_levels:
        if left <= 0 or not keep(level[0] * (1.0 - sales_tax), unit_cost):
            break  # prices only fall from here
        min_volume = level[2] if len(level) > 2 else 1
        if min_volume > left:
            continue
        take = min(level[1], left)
        gross += take * level[0]
        floor = level[0]
        left -= take
    return ExitSplit(units - left, gross, gross * (1.0 - sales_tax), floor, left, None)
