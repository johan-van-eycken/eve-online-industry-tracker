"""One price rule per purpose. Pure: no I/O, no service imports."""
from __future__ import annotations

from typing import Any, Iterable, Literal, Mapping

from eve_online_industry_tracker.application.market_pricing.order_values import readable_number

CcpPurpose = Literal["eiv", "valuation"]

# EIV is CCP's adjusted price only; a valuation prefers the traded average.
_FIELDS: dict[str, tuple[str, ...]] = {
    "eiv": ("adjusted_price",),
    "valuation": ("average_price", "adjusted_price"),
}


def ccp_value(row: Mapping[str, Any] | None, purpose: CcpPurpose) -> float | None:
    """The ESI /markets/prices value of `row` for `purpose`; only values > 0 count."""
    if not isinstance(row, Mapping):
        return None
    for field in _FIELDS[purpose]:
        value = readable_number(row.get(field))
        if value is not None and value > 0:
            return value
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
