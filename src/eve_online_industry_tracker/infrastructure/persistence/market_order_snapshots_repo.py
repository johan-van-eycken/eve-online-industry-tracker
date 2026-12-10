"""Daily snapshots of our open market orders (MarketOrderSnapshotModel).

Called from the order refreshes, in their transaction: each refresh upserts
one row per order for today (UTC), so a day keeps its last price and remaining
volume. A corp order a pilot also sees (is_corporation) is the corporation's:
the pilot's refresh never takes its row over. An order that is gone the next
day was filled, cancelled or expired (the wallet transactions tell which)."""
from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any, Iterable

from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from eve_online_industry_tracker.infrastructure.models import MarketOrderSnapshotModel

_DAY_STATE = ("price", "volume_total", "volume_remain", "issued", "duration", "captured_at")


def record(session: Any, orders: Iterable[dict[str, Any]], *, owner_kind: str, owner_id: int,
           today: date | None = None) -> None:
    day = (today or datetime.now(timezone.utc).date()).isoformat()
    now = datetime.now(timezone.utc)
    rows = [
        {"snapshot_date": day, "order_id": int(o["order_id"]), "owner_kind": owner_kind, "owner_id": int(owner_id),
         "type_id": int(o["type_id"]), "location_id": o.get("location_id"), "region_id": o.get("region_id"),
         "is_buy_order": o.get("is_buy_order"), "price": o.get("price"), "volume_total": o.get("volume_total"),
         "volume_remain": o.get("volume_remain"), "issued": o.get("issued"), "duration": o.get("duration"),
         "captured_at": now}
        for o in orders
        if o.get("order_id") is not None and o.get("type_id") is not None
    ]
    if not rows:
        return
    insert = sqlite_insert(MarketOrderSnapshotModel).values(rows)
    if owner_kind == "corporation":
        statement = insert.on_conflict_do_update(
            index_elements=["order_id", "snapshot_date"],
            set_={**{c: insert.excluded[c] for c in _DAY_STATE},
                  "owner_kind": insert.excluded.owner_kind, "owner_id": insert.excluded.owner_id},
        )
    else:
        statement = insert.on_conflict_do_update(
            index_elements=["order_id", "snapshot_date"],
            set_={c: insert.excluded[c] for c in _DAY_STATE},
            where=MarketOrderSnapshotModel.owner_kind == "character",
        )
    session.execute(statement)
