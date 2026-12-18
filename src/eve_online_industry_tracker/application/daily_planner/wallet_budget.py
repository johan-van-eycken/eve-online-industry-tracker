"""Wallet budget and stock ledger for the daily planner."""
from __future__ import annotations

from typing import Callable


class WalletBudget:
    def __init__(self, *, balance: float | None, reserve_pct: float, blocked_reason: str | None = None):
        self._charged = 0.0
        self._pot = 0.0
        self._spendable = max(balance * (1 - reserve_pct / 100), 0.0) if balance is not None else 0.0
        if balance is None:
            computed = "corp wallet unknown"
        elif self._spendable <= 0:
            computed = f"no budget: corp wallet {balance:,.0f} ISK, {reserve_pct:g}% reserve"
        else:
            computed = None
        self._blocked_reason = blocked_reason or computed

    @property
    def blocked_reason(self) -> str | None:
        return self._blocked_reason

    @property
    def available(self) -> float:
        return max(self._spendable - self._charged - self._pot, 0.0)

    @property
    def spendable(self) -> float:
        """balance x (1 - reserve_pct/100); 0 when blocked."""
        return 0.0 if self._blocked_reason else self._spendable

    @property
    def spent(self) -> float:
        return self._charged

    def charge(self, amount: float | None) -> bool:
        if amount is None or amount < 0 or self._blocked_reason or amount > self.available:
            return False
        self._charged += amount
        return True

    def refund(self, amount: float) -> None:
        """Give back a charge whose job was dropped."""
        self._charged = max(self._charged - amount, 0.0)

    def set_aside(self, amount: float) -> float:
        if self._blocked_reason or amount <= 0:
            return 0.0
        moved = min(amount, self.available)
        self._pot += moved
        return moved

    def charge_science(self, amount: float | None) -> bool:
        if amount is None or amount < 0 or self._blocked_reason or amount > self._pot + self.available:
            return False
        from_pot = min(amount, self._pot)
        self._pot -= from_pot
        self._charged += amount
        return True


class StockLedger:
    def __init__(self, stock: dict[int, int]):
        self._stock = dict(stock)

    def available(self, type_id: int) -> int:
        return max(self._stock.get(type_id, 0), 0)

    def copy(self) -> "StockLedger":
        return StockLedger(self._stock)

    def give_back(self, drawn: dict[int, int]) -> None:
        """Return units a dropped job drew."""
        for type_id, units in drawn.items():
            self._stock[type_id] = self._stock.get(type_id, 0) + units

    def purchase_cost(
        self,
        materials: dict[int, int],
        buy_cost: Callable[[int, int, bool], float | None],
        *,
        commit: bool,
    ) -> float | None:
        """ISK of the units the stock does not cover: buy_cost(type_id, gap,
        commit). None when one is unknown; then nothing is bought or drawn.
        commit: draw the stock and buy (buy_cost takes from the shared book)."""
        gaps = {t: q - min(self.available(t), q) for t, q in materials.items()}
        # Peek every gap first, so an unknown price commits nothing.
        costs = [buy_cost(t, gap, False) for t, gap in gaps.items() if gap > 0]
        if None in costs:
            return None
        if not commit:
            return sum(costs)
        for type_id, qty in materials.items():
            self._stock[type_id] = self._stock.get(type_id, 0) - (qty - gaps[type_id])
        return sum(buy_cost(t, gap, True) or 0.0 for t, gap in gaps.items() if gap > 0)


def max_affordable_runs(cost_of: Callable[[int], float | None], max_runs: int, available: float) -> int:
    lo, hi = 0, max_runs
    while lo < hi:
        mid = (lo + hi + 1) // 2
        cost = cost_of(mid)
        if cost is not None and cost <= available:
            lo = mid
        else:
            hi = mid - 1
    return lo
