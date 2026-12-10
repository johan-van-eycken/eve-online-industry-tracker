"""Daily snapshots of the Jita 4-4 buy book (MarketBuyBookSnapshotModel).

Written when the daily plan reads the buy books and when Market Orders reads a
cached one: one row per type per UTC day, the day's last read wins, so the
book's stability can be measured before batches may grow on it."""
from __future__ import annotations

import logging
from datetime import date, datetime, timezone
from typing import Any, Callable

from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import SQLAlchemyError

from eve_online_industry_tracker.infrastructure.models import MarketBuyBookSnapshotModel

logger = logging.getLogger(__name__)

_DAY_STATE = ("levels", "total_volume", "best_price", "captured_at")


def record(session: Any, books: dict[int, list[Any]], *, depth: int, today: date | None = None) -> None:
    """books: {type_id: levels best first, each (price, volume[, min_volume])}. total_volume counts every level
    given, the stored levels are the first `depth`."""
    day = (today or datetime.now(timezone.utc).date()).isoformat()
    now = datetime.now(timezone.utc)
    rows = [
        {"snapshot_date": day, "type_id": int(type_id), "levels": [list(lv) for lv in levels[:depth]],
         "total_volume": int(sum(lv[1] for lv in levels)), "best_price": float(levels[0][0]) if levels else None,
         "captured_at": now}
        for type_id, levels in books.items()
    ]
    if not rows:
        return
    insert = sqlite_insert(MarketBuyBookSnapshotModel).values(rows)
    session.execute(insert.on_conflict_do_update(
        index_elements=["type_id", "snapshot_date"], set_={c: insert.excluded[c] for c in _DAY_STATE},
    ))


def save(open_session: Callable[[], Any], books: dict[int, list[Any]], *, depth: int) -> None:
    """record() in its own session and commit; a failed write is logged, never raised (the snapshot is a
    history, not an input of the caller)."""
    if not books:
        return
    session = open_session()
    try:
        record(session, books, depth=depth)
        session.commit()
    except SQLAlchemyError:
        session.rollback()
        logger.warning("Buy book snapshot of %d type(s) not written", len(books), exc_info=True)
    finally:
        session.close()
