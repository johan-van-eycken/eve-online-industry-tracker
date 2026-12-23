"""Component stock: the components the corp's running manufacturing jobs add
to stock, and in what order the leftover manufacturing slots build one batch
of a regular product's components (design section 4)."""
from __future__ import annotations

from typing import Any, Iterable

from eve_online_industry_tracker.application.daily_planner.blueprint_stock import _DONE_STATUSES
from eve_online_industry_tracker.application.daily_planner.item_decision_engine import DAY_SECONDS
from eve_online_industry_tracker.application.daily_planner.models import ItemDecision
from eve_online_industry_tracker.application.daily_planner.values import attr as _job_attr
from eve_online_industry_tracker.domain.industry_activities import ACTIVITY_MANUFACTURING


def running_output(industry_jobs: Iterable[Any], blueprint_data: dict[int, dict]) -> dict[int, int]:
    """{product type_id: units} the corp's running manufacturing jobs deliver:
    runs x the blueprint's output per run. A pilot's job (no corporation_id)
    delivers to the pilot, not to corp stock."""
    out: dict[int, int] = {}
    for job in industry_jobs or ():
        if _job_attr(job, "corporation_id") is None:
            continue
        if str(_job_attr(job, "status") or "").lower() in _DONE_STATUSES:
            continue
        if int(_job_attr(job, "activity_id") or 0) != ACTIVITY_MANUFACTURING:
            continue
        products = ((blueprint_data.get(int(_job_attr(job, "blueprint_type_id") or 0)) or {})
                    .get("manufacturing") or {}).get("products") or []
        product = int(_job_attr(job, "product_type_id") or 0) or next(
            (int(p.get("type_id") or 0) for p in products if isinstance(p, dict)), 0)
        per_run = next((int(p.get("quantity") or 0) for p in products
                        if isinstance(p, dict) and int(p.get("type_id") or 0) == product), 0)
        units = int(_job_attr(job, "runs") or 0) * per_run
        if product > 0 and units > 0:
            out[product] = out.get(product, 0) + units
    return out


def rank_stock_builds(subs: list[ItemDecision]) -> list[ItemDecision]:
    """Best saving per slot-day first; unknown build time last (stable)."""
    def _key(sub: ItemDecision) -> tuple[int, float]:
        row = sub.overview_row
        seconds = row.get("sub_seconds_per_run")
        if not seconds or not row.get("sub_runs"):
            return 1, 0.0
        saving = (row.get("market_buy_cost") or 0) - (row.get("sub_manufacture_cost") or 0) - (
            row.get("sub_install_fee") or 0)
        return 0, -saving / (row["sub_runs"] * seconds / DAY_SECONDS)
    return sorted(subs, key=_key)
