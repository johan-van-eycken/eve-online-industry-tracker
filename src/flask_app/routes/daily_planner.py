from __future__ import annotations

from flask import Blueprint, request

from flask_app.bootstrap import require_ready
from flask_app.deps import get_state
from flask_app.http import error, ok
from eve_online_industry_tracker.application.market_analysis.pricing_suggestion_service import PricingSuggestionService
from eve_online_industry_tracker.infrastructure.session_provider import StateSessionProvider


daily_planner_bp = Blueprint("daily_planner", __name__)


@daily_planner_bp.post("/planner/compute")
def compute():
    require_ready(get_state())
    get_state().daily_planner_service.compute_plan_async()
    return ok(data={"status": "started"})


@daily_planner_bp.get("/planner/status")
def status():
    require_ready(get_state())
    return ok(data=get_state().daily_planner_service.get_compute_status())


@daily_planner_bp.get("/planner/plan")
def plan():
    # Freshness is recomputed on every call but not persisted here — a GET
    # must not have a write side effect (see DailyPlannerService.get_active_plan).
    require_ready(get_state())
    return ok(data=get_state().daily_planner_service.get_active_plan())


@daily_planner_bp.post("/planner/action/done")
def mark_done():
    require_ready(get_state())
    payload = request.get_json(silent=True) or {}
    action_id = payload.get("action_id")
    if isinstance(action_id, str) and action_id.strip().isdigit():
        action_id = int(action_id)
    if not isinstance(action_id, int) or isinstance(action_id, bool) or action_id <= 0:
        return error(message="action_id must be a positive integer", status_code=400)
    service = get_state().daily_planner_service
    if service.get_action(action_id) is None:
        return error(message="Action not found", status_code=404)
    try:
        service.mark_action_done(action_id)
    except ValueError as e:  # feedback already processed, as the PATCH route
        return error(message=str(e), status_code=409)
    return ok(data={"status": "done"})


@daily_planner_bp.patch("/planner/action/<int:action_id>")
def set_action_status(action_id: int):
    # Body: {"status": "pending" | "skipped"}
    # Allowed transitions: done→pending, pending→skipped, skipped→pending.
    # Returns 409 if feedback already processed (repo raises ValueError).
    require_ready(get_state())
    payload = request.get_json(silent=True) or {}
    new_status = payload.get("status")
    if new_status not in ("pending", "skipped"):
        return error(message="status must be 'pending' or 'skipped'", status_code=400)

    # Validate the state-machine transition before writing
    current = get_state().daily_planner_service.get_action(action_id)
    if current is None:
        return error(message="Action not found", status_code=404)
    current_status = str(current.get("status") or "")
    allowed = {
        "pending": {"skipped"},
        "skipped": {"pending"},
        "done": {"pending"},
    }
    if new_status not in allowed.get(current_status, set()):
        return error(
            message=f"Transition {current_status!r} → {new_status!r} is not allowed",
            status_code=422,
        )

    try:
        get_state().daily_planner_service.set_action_status(action_id, new_status)
    except ValueError as e:
        return error(message=str(e), status_code=409)
    return ok(data={"status": new_status})


@daily_planner_bp.get("/planner/analytics")
def analytics():
    require_ready(get_state())
    return ok(data=get_state().daily_planner_service.get_analytics())


@daily_planner_bp.route("/planner/market_intel/status", methods=["GET"])
def market_intel_status():
    state = get_state()
    mij = getattr(state, "_market_intelligence_job", None)
    # In the API envelope: the planner page reads data (the raw status had no "status": "success",
    # so the page always saw an empty status).
    if mij is None:
        return ok(data={"running": False, "not_started": True, "last_completed_at": None, "last_error": None})
    return ok(data=mij.get_status())


@daily_planner_bp.get("/planner/debug/overview-fixture")
def debug_overview_fixture():
    """Dump a sanitised sample of the live overview cache for test fixtures.

    Disabled unless EVE_ENABLE_DEBUG_FIXTURE=1. Rows are sanitised inside this
    process, so raw corporation data never crosses the response boundary.
    """
    import os

    from eve_online_industry_tracker.application.daily_planner.fixture_export import (
        sanitise_overview_rows,
    )
    from eve_online_industry_tracker.application.industry.service import IndustryService

    if os.environ.get("EVE_ENABLE_DEBUG_FIXTURE") != "1":
        return error(message="debug fixture export disabled", status_code=404)

    require_ready(get_state())
    rows = IndustryService(state=get_state()).get_cached_overview_rows()
    if not rows:
        return error(
            message="no cached overview — refresh the product overview first",
            status_code=409,
        )

    raw_limit = request.args.get("limit", "20")
    try:
        limit = int(raw_limit)
    except (TypeError, ValueError):
        return error(message=f"limit must be an integer, got {raw_limit!r}", status_code=400)
    limit = max(1, min(limit, 500))
    return ok(data=sanitise_overview_rows(rows[:limit]))


@daily_planner_bp.get("/planner/ready_to_sell")
def ready_to_sell_route():
    """Read-only: per type of stock in the sale containers, the units the Jita buy orders take now and the
    advised sell order for the rest."""
    from datetime import datetime, timezone

    from eve_online_industry_tracker.application.daily_planner.admin_setting import planner_setting
    from eve_online_industry_tracker.application.daily_planner.ready_to_sell import ready_to_sell
    from eve_online_industry_tracker.infrastructure.models import Types

    state = get_state()
    require_ready(state)
    pricing = PricingSuggestionService(state=state)
    provider = StateSessionProvider(state=state)

    def resolve_names(type_ids: list[int]) -> dict[int, str]:
        session = provider.sde_session()
        try:
            return {t.id: (t.name or {}).get("en") or f"type {t.id}"
                    for t in session.query(Types).filter(Types.id.in_(type_ids))}
        finally:
            session.close()

    director = state.char_manager.get_corp_director() or state.char_manager.get_main_character()
    session = provider.app_session()
    try:
        data = ready_to_sell(
            session, pricing, str(planner_setting(state.admin_settings, "sale_stock_containers")),
            now=datetime.now(timezone.utc), state=state,
            fallback_character_id=director.character_id if director else None, resolve_names=resolve_names)
    finally:
        session.close()
    return ok(data=data)
