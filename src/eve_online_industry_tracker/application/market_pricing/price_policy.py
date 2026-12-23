"""One price rule per purpose. Pure: no I/O, no service imports."""
from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Iterable, Literal, Mapping

from eve_online_industry_tracker.application.market_pricing.order_values import readable_number

CcpPurpose = Literal["eiv", "valuation"]

# EIV is CCP's adjusted price only; a valuation prefers the traded average.
_FIELDS: dict[str, tuple[str, ...]] = {
    "eiv": ("adjusted_price",),
    "valuation": ("average_price", "adjusted_price"),
}


def ccp_value(row: Mapping[str, Any] | None, purpose: CcpPurpose) -> float | None:
    """The ESI /markets/prices value of `row` for `purpose`. A valuation counts
    only values > 0; an EIV also takes 0, as ESI reports 0.0 for some inputs
    (e.g. Zero-Point Condensate) and the game's job cost counts them as 0."""
    if not isinstance(row, Mapping):
        return None
    for field in _FIELDS[purpose]:
        value = readable_number(row.get(field))
        if value is not None and (value > 0 or (purpose == "eiv" and value == 0)):
            return float(value)
    return None


def ccp_value_map(rows: Iterable[Mapping[str, Any]] | None, purpose: CcpPurpose) -> dict[int, float]:
    """{type_id: ccp_value} for the rows that have a type id and a value."""
    out: dict[int, float] = {}
    for row in rows or []:
        if not isinstance(row, Mapping):
            continue
        type_id = readable_number(row.get("type_id"))
        value = ccp_value(row, purpose)
        if type_id and type_id > 0 and value is not None:
            out[int(type_id)] = value
    return out


@dataclass(frozen=True)
class SellBook:
    """The Jita 4-4 sell levels (price, units), cheapest first, without our own orders."""
    levels: tuple[tuple[float, int], ...]
    vwap: float | None
    fetched_at: float | None
    unknown_reason: str | None


@dataclass(frozen=True)
class MaterialQuote:
    unit_price: float | None
    source: str
    covered: float  # units walked from the book; the rest is priced at vwap or the last ask
    note: str | None


# Drops only clear troll asks; the Market Orders sigma filter is for product competition, not buying.
OUTLIER_FACTOR = 3.0


def _walkable(book: SellBook, price: float) -> bool:
    return book.vwap is None or price <= OUTLIER_FACTOR * book.vwap


def _deepest_ask(book: SellBook) -> float | None:
    asks = [price for price, _ in book.levels if _walkable(book, price)]
    return max(asks) if asks else None


def material_buy_price(quantity: float, book: SellBook | None, deepest_ask: float | None = None) -> MaterialQuote:
    """The unit price of buying `quantity` from the sell book: the listed units
    are walked, every unit the book lacks costs the vwap, else the last walked
    ask (`deepest_ask` when the book was consumed). Each extra unit costs a positive price, so cost never falls as the
    quantity rises (the planner's budget binary search relies on that). A
    quantity of 0 is quoted at the first unit's price, walking nothing."""
    book = book or SellBook((), None, None, None)
    need = float(quantity) if quantity > 0 else 1.0
    isk = covered = 0.0
    last_ask: float | None = None
    for price, units in book.levels:
        if not _walkable(book, price):
            continue
        if covered >= need:
            break
        step = min(float(units), need - covered)
        isk += price * step
        covered += step
        last_ask = price
    walked = covered if quantity > 0 else 0.0
    if covered >= need:
        return MaterialQuote(isk / need, "jita_4_4_book", walked, None)
    reason_note = f"order book unavailable: {book.unknown_reason}" if book.unknown_reason else None
    if book.vwap is None and deepest_ask is not None:
        last_ask = deepest_ask
    fill = book.vwap if book.vwap is not None else last_ask
    if fill is None:
        return MaterialQuote(None, "unknown", 0.0,
                             reason_note or "no Jita 4-4 sell orders and no trade in 30 days")
    if last_ask is None:
        source = "vwap_fallback"
    else:
        source = "jita_4_4_book+vwap" if book.vwap is not None else "jita_4_4_book+last_ask"
    note = reason_note or f"Jita 4-4 book holds {covered:g} of {need:g}"
    return MaterialQuote((isk + (need - covered) * fill) / need, source, walked, note)


class MaterialBookLedger:
    """Shared sell books: each take continues where the previous one stopped."""

    def __init__(self, books: Mapping[int, SellBook]):
        self._books = {int(type_id): book for type_id, book in books.items()}
        # Remembered before takes consume levels, so an emptied book still prices at its last ask.
        self._deepest = {type_id: _deepest_ask(book) for type_id, book in self._books.items()}
        self.spent: dict[int, float] = {}
        self.bought: dict[int, float] = {}  # int while the takes are int

    def copy(self) -> "MaterialBookLedger":
        """An independent ledger in the same state; the books are immutable, so the dicts are copied only."""
        twin = MaterialBookLedger({})
        twin._books, twin._deepest = dict(self._books), dict(self._deepest)
        twin.spent, twin.bought = dict(self.spent), dict(self.bought)
        return twin

    def peek(self, type_id: int, quantity: float) -> MaterialQuote:
        return material_buy_price(quantity, self._books.get(int(type_id)), self._deepest.get(int(type_id)))

    def take(self, type_id: int, quantity: float) -> MaterialQuote:
        """Quote `quantity` and consume only its walked units; units priced at vwap or the last ask consume nothing."""
        type_id = int(type_id)
        quote = self.peek(type_id, quantity)
        book = self._books.get(type_id)
        if book is not None and quote.covered > 0:
            left = quote.covered
            levels: list[tuple[float, int]] = []
            for price, units in book.levels:
                if left > 0 and _walkable(book, price):
                    used = min(float(units), left)
                    left -= used
                    units = units - used
                if units > 0:
                    levels.append((price, units))
            self._books[type_id] = replace(book, levels=tuple(levels))
        if quote.unit_price is not None and quantity > 0:
            self.spent[type_id] = self.spent.get(type_id, 0.0) + quote.unit_price * float(quantity)
            self.bought[type_id] = self.bought.get(type_id, 0) + quantity
        return quote


def product_sell_price(vwap: float | None, spot: float | None) -> tuple[float | None, str | None]:
    """What a product sells at: the lower known price of the recent trades (vwap)
    and the cheapest competitor ask at Jita 4-4 (spot), with which one it was."""
    known = [(price, source) for price, source in ((vwap, "vwap"), (spot, "spot"))
             if price is not None and price > 0]
    return min(known, key=lambda c: c[0]) if known else (None, None)
