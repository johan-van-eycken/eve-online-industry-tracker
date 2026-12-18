"""Every (order, issued) we see (MarketOrderIssueModel), recorded in the order
refreshes' transaction next to the daily snapshots. Insert-or-ignore: the first
record of an issued is kept, its volume the nearest to the broker fee paid then."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Iterable

from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from eve_online_industry_tracker.infrastructure.models import MarketOrderIssueModel


def record(session: Any, orders: Iterable[dict[str, Any]], *, owner_kind: str, owner_id: int) -> None:
    now = datetime.now(timezone.utc)
    rows = [
        {"order_id": int(o["order_id"]), "issued": o["issued"], "owner_kind": owner_kind, "owner_id": int(owner_id),
         "type_id": int(o["type_id"]), "location_id": o.get("location_id"), "is_buy_order": bool(o.get("is_buy_order")),
         "price": o.get("price"), "volume_total": o.get("volume_total"), "volume_remain": o.get("volume_remain"),
         "captured_at": now}
        for o in orders
        if o.get("order_id") is not None and o.get("type_id") is not None and o.get("issued")
    ]
    if not rows:
        return
    insert = sqlite_insert(MarketOrderIssueModel).values(rows)
    if owner_kind == "corporation":
        # A corp order a pilot's refresh saw first stays its row but becomes the corporation's.
        statement = insert.on_conflict_do_update(
            index_elements=["order_id", "issued"],
            set_={"owner_kind": insert.excluded.owner_kind, "owner_id": insert.excluded.owner_id})
    else:
        statement = insert.on_conflict_do_nothing(index_elements=["order_id", "issued"])
    session.execute(statement)
