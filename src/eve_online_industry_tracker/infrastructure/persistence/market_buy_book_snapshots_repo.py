"""Daily snapshots of the Jita 4-4 buy book (MarketBuyBookSnapshotModel).

One row per type per UTC day, so the book's stability can be measured before
batches may grow on it. The daily plan's read (a fresh ESI book) wins over
every earlier read of the day; Market Orders' read (the cached view, up to an
hour old) only fills a day that has no row yet. A row's levels are the first
`depth`, its total_volume and best_price are of those levels, whoever wrote it."""
from __future__ import annotations

import logging
from datetime import date, datetime, timezone
from typing import Any, Callable

from sqlalchemy import func, select
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import SQLAlchemyError

from eve_online_industry_tracker.infrastructure.models import MarketBuyBookSnapshotModel

logger = logging.getLogger(__name__)

_DAY_STATE = ("levels", "total_volume", "best_price", "captured_at")


def record(session: Any, books: dict[int, list[Any]], *, depth: int, today: date | None = None,
           only_if_new: bool = False) -> None:
    """books: {type_id: levels best first, each (price, volume[, min_volume])}, our own orders already left
    out. only_if_new: leave a row the day already has alone (insert-or-ignore)."""
    day = (today or datetime.now(timezone.utc).date()).isoformat()
    now = datetime.now(timezone.utc)
    rows = [
        {"snapshot_date": day, "type_id": int(type_id), "levels": [list(lv) for lv in kept],
         "total_volume": int(sum(lv[1] for lv in kept)), "best_price": float(kept[0][0]) if kept else None,
         "captured_at": now}
        for type_id, kept in ((t, levels[:depth]) for t, levels in books.items())
    ]
    if not rows:
        return
    insert = sqlite_insert(MarketBuyBookSnapshotModel).values(rows)
    keys = ["type_id", "snapshot_date"]
    session.execute(
        insert.on_conflict_do_nothing(index_elements=keys) if only_if_new
        else insert.on_conflict_do_update(index_elements=keys, set_={c: insert.excluded[c] for c in _DAY_STATE})
    )


def save(open_session: Callable[[], Any], books: dict[int, list[Any]], *, depth: int,
         only_if_new: bool = False) -> None:
    """record() in its own session and commit; a failed write is logged, never raised (the snapshot is a
    history, not an input of the caller)."""
    if not books:
        return
    session = open_session()
    try:
        record(session, books, depth=depth, only_if_new=only_if_new)
        session.commit()
    except SQLAlchemyError:
        session.rollback()
        logger.warning("Buy book snapshot of %d type(s) not written", len(books), exc_info=True)
    finally:
        session.close()


def latest_best_prices(session: Any, type_ids: list[int]) -> dict[int, float]:
    """{type_id: best price of its latest snapshot day}; a type without a row, or whose latest book had no
    buyers, is left out (unknown)."""
    if not type_ids:
        return {}
    m = MarketBuyBookSnapshotModel
    latest = (select(m.type_id, func.max(m.snapshot_date).label("day"))
              .where(m.type_id.in_([int(t) for t in type_ids])).group_by(m.type_id).subquery())
    rows = session.execute(
        select(m.type_id, m.best_price).join(latest, (m.type_id == latest.c.type_id) & (m.snapshot_date == latest.c.day))
    ).all()
    return {int(t): float(p) for t, p in rows if p is not None}
