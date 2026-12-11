"""Split a batch over market buy orders and a sell order, and share the buy books out once per plan
(pure, no I/O)."""
from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass

logger = logging.getLogger(__name__)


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
    takes = _walk(units, unit_cost, buy_levels, sales_tax, keep)
    gross = sum(take * buy_levels[i][0] for i, take in takes)
    floor = buy_levels[takes[-1][0]][0] if takes else None
    taken = sum(take for _, take in takes)
    return ExitSplit(taken, gross, gross * (1.0 - sales_tax), floor, units - taken, None)


def _walk(units: int, unit_cost: float, buy_levels: list[tuple], sales_tax: float,
          keep: Callable[[float, float], bool]) -> list[tuple[int, int]]:
    """[(level index, units taken there)], best level first."""
    left, takes = units, []
    for i, level in enumerate(buy_levels):
        if left <= 0 or not keep(level[0] * (1.0 - sales_tax), unit_cost):
            break  # prices only fall from here
        min_volume = level[2] if len(level) > 2 else 1
        if min_volume > left or level[1] <= 0:
            continue
        take = min(level[1], left)
        takes.append((i, take))
        left -= take
    return takes


class BuyBookLedger:
    """The plan's buy books, shared out once: sale stock, then the first job, then parallel jobs take() from
    them in that order. books: {type_id: levels best first, (price, volume, min_volume)}, [] = known, no
    buyers; unknown: {type_id: why its book is unknown}. A type in neither was not fetched."""

    def __init__(self, books: dict[int, list[tuple]], unknown: dict[int, str]) -> None:
        self.books = {int(t): [tuple(lv) for lv in levels] for t, levels in books.items()}
        self.unknown = dict(unknown)
        #: {type_id: best buy price as read}, before any take; a type with no buyers is left out.
        self.best_price = {t: levels[0][0] for t, levels in self.books.items() if levels}

    def peek(self, type_id: int, units: int, unit_cost: float | None, *, sales_tax: float | None,
             keep: Callable[[float, float], bool]) -> ExitSplit:
        reason = None if type_id in self.books else self.unknown.get(type_id, "buy book not fetched")
        return split_exits(units, unit_cost, self.books.get(type_id), sales_tax=sales_tax, keep=keep,
                           unknown_reason=reason)

    def take(self, type_id: int, units: int, unit_cost: float | None, *, sales_tax: float | None,
             keep: Callable[[float, float], bool]) -> ExitSplit:
        """peek(), and the buy units it returns are gone for every later take."""
        split = self.peek(type_id, units, unit_cost, sales_tax=sales_tax, keep=keep)
        if split.buy_units:
            levels = self.books[type_id]
            for i, take in _walk(units, unit_cost, levels, sales_tax, keep):
                levels[i] = (levels[i][0], levels[i][1] - take, *levels[i][2:])
            self.books[type_id] = [lv for lv in levels if lv[1] > 0]
        return split


def _claim_all(net: float, cost: float) -> bool:
    return True


def draw_sale_stock(ledger: BuyBookLedger, lines: list, sales_tax_by_type: dict[int, float], *,
                    min_target_fraction: float) -> None:
    """The sale stock's first claim on each book, at the Market Orders advice's margin (no broker fee to a
    buy order). A line with an unknown cost or sales tax claims the book for all its units, whatever the
    price (conservative: those units may well be sold there)."""
    for line in lines:
        tax = sales_tax_by_type.get(line.type_id)
        if line.unit_cost is None or tax is None:
            logger.info(
                "Sale stock: %d unit(s) of type %s (%s) claim the buy book regardless of margin: %s",
                line.units, line.type_id, line.owner_kind,
                line.cost_source if line.unit_cost is None else "sales tax unknown",
            )
            ledger.take(line.type_id, line.units, 0.0, sales_tax=tax or 0.0, keep=_claim_all)
        else:
            ledger.take(line.type_id, line.units, line.unit_cost, sales_tax=tax,
                        keep=advice_margin_ok(min_target_fraction, tax, 0.0))
