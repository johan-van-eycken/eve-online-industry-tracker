"""Stock ready to sell: assets inside the named containers (corp and pilot)
plus manufacturing jobs whose output is on its way into them. Read-only."""
from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone

from sqlalchemy import func, or_
from sqlalchemy.orm import Session

from eve_online_industry_tracker.application.characters.cost_basis import cost_basis
from eve_online_industry_tracker.infrastructure.models import (
    CharacterAssetHistoryModel, CharacterAssetsModel, CharacterIndustryJobsModel,
    CorporationAssetHistoryModel, CorporationAssetsModel, CorporationIndustryJobsModel,
)
from eve_online_industry_tracker.domain.eve_constants import BLUEPRINT_CATEGORY_ID
from eve_online_industry_tracker.domain.industry_activities import ACTIVITY_MANUFACTURING

logger = logging.getLogger(__name__)

IN_MARKET = "in Market"
TO_DELIVER = "to deliver"


@dataclass(frozen=True)
class StockLine:
    type_id: int
    type_name: str | None
    owner_kind: str  # "corporation" | "character"
    owner_id: int
    units: int
    unit_cost: float | None
    cost_source: str  # where the cost came from, or "unknown: <reason>"
    delivered_at: datetime | None
    status: str  # IN_MARKET | TO_DELIVER


def container_names(raw: str) -> list[str]:
    return [name for name in (part.strip() for part in raw.split(",")) if name]


def _parse(text: str | None) -> datetime | None:
    """ESI and our own stamps mix '+00:00' and 'Z'; a naive one is UTC."""
    if not text:
        return None
    moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)


# (owner_kind, owner id column name, assets, history, jobs)
_OWNERS = (
    ("corporation", "corporation_id", CorporationAssetsModel, CorporationAssetHistoryModel,
     CorporationIndustryJobsModel),
    ("character", "character_id", CharacterAssetsModel, CharacterAssetHistoryModel, CharacterIndustryJobsModel),
)


def sale_stock(
    app_session: Session, names: list[str], *, now: datetime,
    units_per_run: Callable[[int], int | None] | None = None,
    fifo: Callable[[str, int], Mapping[int, tuple[float | None, str]]] | None = None,
) -> list[StockLine]:
    """Newest first. units_per_run(product_type_id) is the SDE fallback for a job without output_quantity;
    without it such a job is skipped (logged). Stock in the containers costs the cost_basis chain, fifo(owner
    kind, owner id) its ledger step (next_fifo_unit_costs); without fifo the chain starts at the assets.
    One chain lookup per (owner, type)."""
    # The planner's utc_now() is naive UTC; every stamp below is parsed aware.
    now = now if now.tzinfo else now.replace(tzinfo=timezone.utc)
    lines: list[StockLine] = []
    costs: dict[tuple[str, int, int], tuple[float | None, str]] = {}

    def chain_cost(kind: str, owner_id: int, type_id: int) -> tuple[float | None, str]:
        if (kind, owner_id, type_id) not in costs:
            cost, acquisition, step, detail = cost_basis(
                app_session=app_session, owner_kind=kind, owner_id=owner_id, type_id=type_id,
                fifo=fifo(kind, owner_id) if fifo is not None else {})
            if cost is None:
                why = detail if fifo is not None else "no asset, asset history or related-owner cost"
                source = f"unknown: no cost basis ({why})"
            else:
                source = (f"related_owner: {detail}" if step == "related_owner"
                          else step if step == "ledger_fifo" else acquisition or step)
            costs[(kind, owner_id, type_id)] = (cost, source)
        return costs[(kind, owner_id, type_id)]

    for kind, owner_col, assets, history, jobs in _OWNERS:
        owner_of = lambda model, col=owner_col: getattr(model, col)  # noqa: E731
        container_ids = {
            row.item_id for row in app_session.query(assets).filter(
                assets.is_container.is_(True), assets.container_name.in_(names or [None]))
        }
        if not container_ids:
            continue
        type_names: dict[int, str | None] = {}
        seen_jobs: set[int] = set()  # jobs whose output already sits in the container: never also "to deliver"
        for row in app_session.query(assets).filter(
                assets.location_id.in_(container_ids),
                or_(assets.type_category_id.is_(None), assets.type_category_id != BLUEPRINT_CATEGORY_ID)):
            type_names[row.type_id] = row.type_name
            if row.acquisition_reference_type == "industry_job" and row.acquisition_reference_id is not None:
                seen_jobs.add(int(row.acquisition_reference_id))
            owner_id = getattr(row, owner_col)
            cost, source = chain_cost(kind, int(owner_id), int(row.type_id))
            lines.append(StockLine(row.type_id, row.type_name, kind, owner_id, int(row.quantity),
                                   cost, source, _parse(row.acquisition_date), IN_MARKET))

        container_jobs = app_session.query(jobs).filter(
            jobs.activity_id == ACTIVITY_MANUFACTURING, jobs.output_location_id.in_(container_ids)).all()
        delivered_owners = {getattr(job, owner_col) for job in container_jobs
                            if job.status == "delivered" and job.job_id not in seen_jobs}
        snapshots: dict[int, datetime] = {}
        # Only asset refreshes are snapshots: the jobs refresh writes "historical_backfill" rows stamped with
        # a job's completion time, which says nothing about the assets. Read only when a delivered job needs it:
        # the history is ~1.8M rows. The max of the text is the latest moment: every stamp is ISO UTC.
        if delivered_owners:
            for owner_id, observed in app_session.query(owner_of(history), func.max(history.observed_at)).filter(
                    history.snapshot_source == "asset_refresh", owner_of(history).in_(delivered_owners)
            ).group_by(owner_of(history)):
                moment = _parse(observed)
                if moment:
                    snapshots[owner_id] = moment
        for job in container_jobs:
            owner_id = getattr(job, owner_col)
            if job.job_id in seen_jobs:
                continue
            if job.status == "delivered":
                at = _parse(job.completed_date)
                if at is None or (owner_id in snapshots and at <= snapshots[owner_id]):
                    continue
            elif job.status in ("active", "ready"):
                at = _parse(job.end_date)
                if at is None or at > now:
                    continue
            else:
                continue
            units = job.output_quantity
            if units is None and units_per_run is not None and job.runs:
                per_run = units_per_run(job.product_type_id)
                units = per_run * job.runs if per_run else None
            if units is None:
                logger.warning("Job %s has no output quantity and no SDE units per run: left out of the sale stock",
                               job.job_id)
                continue
            if job.unit_build_cost is not None:
                cost, source = float(job.unit_build_cost), "job_unit_build_cost"
            else:
                cost, source = None, "unknown: job has no unit_build_cost"
            lines.append(StockLine(job.product_type_id, type_names.get(job.product_type_id), kind, owner_id,
                                   int(units), cost, source, at, TO_DELIVER))
    return sorted(lines, key=lambda l: l.delivered_at or datetime.min.replace(tzinfo=timezone.utc), reverse=True)
