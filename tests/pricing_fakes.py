"""Sell books for planner fixtures whose depth does not matter."""
from __future__ import annotations

from typing import Any, Mapping

from eve_online_industry_tracker.application.market_pricing.price_policy import SellBook


def flat_book(price: float, *, vwap: float | None = None) -> SellBook:
    """One level of 10**9 units: a walk equals the old price x quantity."""
    return SellBook(((float(price), 10**9),), vwap, None, None)


def flat_books(prices: Mapping[int, Any]) -> dict[int, SellBook]:
    """{type_id: flat_book} from an old price map ({type_id: price} or
    {type_id: {"vwap_5d": ..., "spot_sell_price": ...}} or depth rows with
    those attributes): vwap_5d, else spot; a type without a price > 0 gets no book."""
    out: dict[int, SellBook] = {}
    for type_id, entry in (prices or {}).items():
        if not isinstance(entry, (int, float)):
            get = entry.get if isinstance(entry, Mapping) else lambda k, e=entry: getattr(e, k, None)
            entry = next((get(k) for k in ("vwap_5d", "spot_sell_price")
                          if get(k) is not None and float(get(k)) > 0), None)
        if entry is not None and float(entry) > 0:
            out[int(type_id)] = flat_book(float(entry))
    return out
