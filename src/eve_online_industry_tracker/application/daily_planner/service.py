"""DailyPlannerService — orchestrator for all nine computation phases.

Background thread pattern mirrors IndustryService (threading.Thread + daemon=True).
Does NOT use AppState; uses a simple Lock + instance attributes for status tracking.
"""
from __future__ import annotations

import hashlib
import json
import logging
import math
import re
import threading
import time
from collections.abc import Callable, Iterable
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy.exc import SQLAlchemyError

from eve_online_industry_tracker.application.corporations.corporation_manager import CorporationRefreshError
from eve_online_industry_tracker.application.corporations.wallet_age import wallet_age_hours, wallet_stale_reason
from eve_online_industry_tracker.application.daily_planner.wallet_budget import WalletBudget
from eve_online_industry_tracker.infrastructure.esi_client import ESI_REQUEST_ERRORS
from eve_online_industry_tracker.application.daily_planner.values import attr as _get_attr, utc_now as _now
from eve_online_industry_tracker.application.daily_planner.admin_setting import planner_setting as _adm
from eve_online_industry_tracker.application.daily_planner.action_plan_builder import ActionPlanBuilder
from eve_online_industry_tracker.application.daily_planner.buy_exit import BuyBookLedger, draw_sale_stock
from eve_online_industry_tracker.application.daily_planner.sale_stock import container_names, sale_stock
from eve_online_industry_tracker.application.daily_planner.chain_planner import NOT_BUILT_STAGE, ChainPlanner
from eve_online_industry_tracker.application.daily_planner.character_assigner import (
    CharacterAssigner,
    _SkillGate,
    sole_blueprint_owners,
)
from eve_online_industry_tracker.application.daily_planner.blueprint_ledger import owner_character_id
from eve_online_industry_tracker.application.daily_planner.feedback_processor import FeedbackProcessor
from eve_online_industry_tracker.application.daily_planner.input_row import (
    PlannerInputError,
    PlannerInputRow,
    dedupe_by_type_id,
)
from eve_online_industry_tracker.application.daily_planner.item_decision_engine import ItemDecisionEngine, check_deadlines
from eve_online_industry_tracker.application.daily_planner.material_reprice import reprice_at_planner_prices
from eve_online_industry_tracker.application.daily_planner.war_cutoff import WarGate, sub_waits, war_exposure
from eve_online_industry_tracker.application.daily_planner.learning_weights import (
    read_weight,
    weight_warnings_once_per_compute,
)
from eve_online_industry_tracker.application.daily_planner.pipeline_analyzer import PipelineAnalyzer
from eve_online_industry_tracker.application.daily_planner.profitability_scorer import ProfitabilityScorer
from eve_online_industry_tracker.application.daily_planner.shopping_list_builder import (
    ShoppingListBuilder,
    build_corp_stock_map,
)
from eve_online_industry_tracker.application.industry import overview_row as orow
from eve_online_industry_tracker.application.industry.type_metadata import TypeMetadataResolver
from eve_online_industry_tracker.application.market_analysis.pricing_suggestion_service import (
    PricingSuggestionService, min_target_margin,
)
from eve_online_industry_tracker.application.market_pricing.order_values import readable_int, readable_number
from eve_online_industry_tracker.infrastructure.persistence import market_buy_book_snapshots_repo
from eve_online_industry_tracker.infrastructure.models import (
    BuildPlanItemModel,
    BuildPlanModel,
)
from eve_online_industry_tracker.domain.eve_constants import JITA_4_4_STATION_ID, JITA_REGION_ID, MARKET_HUBS, TRITANIUM_TYPE_ID

logger = logging.getLogger(__name__)


#: The effect of a failed modifier read on the score, in its reason text.
_SCORED_WITHOUT_IT = "scored without it"


def _db_read_unavailable(label: str, exc: BaseException, effect: str) -> str:
    """The reason a read that failed with a DB error records, e.g.
    "margin correlation unavailable (DB error: OperationalError): scored
    without it". A read that succeeded with no rows records nothing."""
    return f"{label} unavailable (DB error: {type(exc).__name__}): {effect}"


def _warn_read_failed(reader: str, exc: BaseException) -> None:
    logger.warning(
        "DailyPlannerService: %s read failed (%s); marked unavailable",
        reader, type(exc).__name__, exc_info=True,
    )


def _unavailable_input_notes(
    type_id: int, unavailable: dict[str, str], margin_correlations: dict[int, Any],
) -> list[str]:
    """The unavailable-input reasons that apply to one scored row.

    A failed margin-correlation read affects every row (no row's squeeze
    sensitivity is known, so the Tritanium trend is unknown to all of them
    too). A failed trend read with the correlations read affects only the
    squeeze-sensitive rows: no other row reads the trend.
    """
    notes: list[str] = []
    margin = unavailable.get("margin_correlation")
    trend = unavailable.get("tritanium_trend")
    if margin:
        notes.append(margin)
    if trend and (
        margin or getattr(margin_correlations.get(type_id), "is_squeeze_sensitive", False)
    ):
        notes.append(trend)
    return notes


def _market_depth_stale_note(entry: Any) -> str | None:
    """The decision-reason note of a stale market depth row (the collector
    kept the previous snapshot and marked it with stale_reason), or None for
    a fresh row or no row."""
    if entry is None:
        return None
    reason = _get_attr(entry, "stale_reason")
    if not reason:
        return None
    snapshot_at = _get_attr(entry, "snapshot_at")
    since = f" since {snapshot_at}" if snapshot_at else ""
    return f"market depth stale{since} ({reason}): scored with the previous snapshot"


def _market_depth_stale_inputs(market_depth: dict[int, Any]) -> dict[str, str]:
    """The plan-level unavailable input for the stale market depth rows,
    {} when every row is fresh."""
    stale = {
        int(type_id): str(_get_attr(entry, "stale_reason"))
        for type_id, entry in sorted((market_depth or {}).items())
        if entry is not None and _get_attr(entry, "stale_reason")
    }
    if not stale:
        return {}
    listed = "; ".join(f"type_id {type_id}: {reason}" for type_id, reason in stale.items())
    return {
        "market_depth_stale": (
            f"market depth stale for {len(stale)} type(s) ({listed}): scored with the previous snapshot"
        ),
    }


def _plan_unavailable_inputs(plan: Any) -> dict[str, str]:
    """The unavailable inputs Phase 9 recorded in plan_summary_json, {} when none."""
    raw = getattr(plan, "plan_summary_json", None)
    if not raw:
        return {}
    try:
        summary = json.loads(raw)
    except (TypeError, ValueError):
        logger.warning(
            "DailyPlannerService: plan %s has an unreadable plan_summary_json",
            getattr(plan, "id", "?"), exc_info=True,
        )
        return {"plan_summary": "plan summary unreadable: its unavailable inputs are unknown"}
    found = summary.get("unavailable_inputs") if isinstance(summary, dict) else None
    return dict(found) if isinstance(found, dict) else {}


def _spot_sell_price(entry: Any) -> float | None:
    """Extract the spot sell price from a market-depth entry, or None."""
    if entry is None:
        return None
    price = _get_attr(entry, "spot_sell_price")
    if price is None:
        return None
    try:
        return float(price)
    except (TypeError, ValueError):
        return None


def _snapshot_price(value: Any) -> float | None:
    try:
        price = None if value is None else float(value)
    except (TypeError, ValueError):
        return None
    return price if price is not None and price > 0 else None


def compute_freshness_stats(
    plan_items: list[Any],
    market_depth: dict[int, Any],
    drift_threshold_pct: float,
    buy_prices: dict[int, float] | None = None,
) -> tuple[float, int, int]:
    """Compute freshness plus the counts behind it: (score, comparable, total).

    `total` is the number of plan items given; `comparable` is how many of
    them had both a snapshot and a current price and so actually
    contributed to `score`. Items with no snapshot or no current price are
    excluded from `comparable` — unknown is not the same as stale.

    `score` is 1.0 whenever `comparable` is 0, so a plan is never marked
    stale purely for lack of data. That means a 1.0 score is ambiguous by
    itself: it means either "checked and nothing drifted" or "nothing was
    checkable at all" (e.g. every item's snapshot write silently broke).
    `comparable` is what tells those two apart — callers that care should
    surface it next to the score rather than trusting 1.0 alone.

    `buy_prices` ({type_id: latest best Jita buy price}) also compares each
    item's `snapshot_buy_price`, with the same threshold: an item is
    comparable when either price is known on both sides, and stale when
    either drifted.

    A move of the best buy price marks a plan stale from the next UTC day's
    first buy-book read or a recompute, not within the plan's own day: the
    Market Orders reads are insert-or-ignore, so the day's snapshot row is the
    plan's own read.
    """
    threshold = abs(float(drift_threshold_pct)) / 100.0
    total = len(plan_items)
    comparable = 0
    drifted = 0
    buy_prices = buy_prices or {}

    for item in plan_items:
        type_id = int(_get_attr(item, "type_id") or 0)
        entry = market_depth.get(type_id)
        pairs = [
            (_snapshot_price(_get_attr(item, "snapshot_sell_price")), None if entry is None else _spot_sell_price(entry)),
            (_snapshot_price(_get_attr(item, "snapshot_buy_price")), buy_prices.get(type_id)),
        ]
        known = [(then, now) for then, now in pairs if then is not None and now is not None]
        if not known:
            continue
        comparable += 1
        if any(abs(now - then) / then > threshold for then, now in known):
            drifted += 1

    if comparable == 0:
        return 1.0, comparable, total
    return 1.0 - (drifted / comparable), comparable, total


def compute_freshness_score(
    plan_items: list[Any],
    market_depth: dict[int, Any],
    drift_threshold_pct: float,
) -> float:
    """Fraction of plan items whose sell price has not drifted past the threshold.

    Each item stores the sell price it was planned against
    (`snapshot_sell_price`); freshness compares that with the current price.
    Items with no snapshot or no current price are excluded from the
    denominator — unknown is not the same as stale.

    Returns 1.0 when nothing is comparable, so a plan is never marked stale
    purely for lack of data. See `compute_freshness_stats` for a version
    that also exposes the comparable/total counts behind this score.
    """
    score, _comparable, _total = compute_freshness_stats(
        plan_items, market_depth, drift_threshold_pct
    )
    return score


#: Job statuses ESI reports for a *finished* job -- excluded from "active" job
#: queries so delivered/cancelled/reverted jobs stop being counted as in-progress.
#: A deny-list (rather than mirroring industry/service.py's allow-list of
#: ("active", "ready")) because ESI's job status enum is closed and small
#: (active, cancelled, delivered, paused, ready, reverted); enumerating the three
#: terminal ones and excluding them also keeps "paused" jobs -- which still hold a
#: manufacturing slot -- counted as active, unlike an allow-list of ("active", "ready").
_TERMINAL_JOB_STATUSES = ("delivered", "cancelled", "reverted")


def _no_sde_session() -> None:
    """Fallback sde_session provider for a session_provider that has no sde_session().

    Used only so DailyPlannerService.__init__ never raises AttributeError while
    building its TypeMetadataResolver — stub collaborators in tests may not
    implement sde_session(). It intentionally returns None rather than a lambda,
    matching TypeMetadataResolver's own SessionProvider protocol.
    """
    return None


COMPUTE_PHASES = 9  # the "(phase N)" labels of _run_phases


class _ComputeStep:
    """Names the input or phase a compute failure came from, for the status banner.

    __exit__ only records the label (innermost wins) and returns False, so the
    exception propagates unchanged to _run_compute. There is no except clause,
    which keeps the fail-loud guard's single allowed broad handler where it is.
    """

    def __init__(self, service: "DailyPlannerService", label: str) -> None:
        self._service = service
        self._label = label

    def __enter__(self) -> "_ComputeStep":
        self._service._enter_step(self._label)
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        if exc_type is not None and self._service._failed_step is None:
            self._service._failed_step = self._label
        return False


class DailyPlannerService:
    """Orchestrate plan computation (Phases 1–9) in a background thread."""

    def __init__(
        self,
        industry_service: Any,
        corporations_service: Any,
        characters_service: Any,
        sales_history_service: Any,
        market_pricing_service: Any,
        repo: Any,
        admin_settings: Any,
        session_provider: Any,
        state: Any = None,
    ) -> None:
        self._industry = industry_service
        self._corporations = corporations_service
        self._characters = characters_service
        self._sales_history = sales_history_service
        self._market_pricing = market_pricing_service
        self._repo = repo
        self._admin = admin_settings
        self._session_provider = session_provider
        self._state = state  # the app state: the sale stock's Market Orders cost chain reads its ESI and settings

        # Thread-safe status tracking (no AppState dependency)
        self._lock = threading.Lock()
        self._status: str = "idle"   # "idle" | "running" | "done" | "failed"
        self._error: str | None = None
        self._failed_step: str | None = None
        # The status poll's progress: the step running now, its phase (1-9) and when the compute started.
        self._step: str | None = None
        self._phase: int = 0
        self._started_at: float | None = None
        self._finished_at: float | None = None

        # Sub-components
        self._feedback_processor = FeedbackProcessor(
            repo=repo,
            admin_settings=admin_settings,
            session_provider=session_provider,
        )
        self._pipeline_analyzer = PipelineAnalyzer()
        self._profitability_scorer = ProfitabilityScorer()
        self._decision_engine = ItemDecisionEngine()
        self._chain_planner = ChainPlanner(
            industry_service=industry_service,
            session_provider=session_provider,
            admin_settings=admin_settings,
        )
        self._character_assigner = CharacterAssigner()
        self._shopping_list_builder = ShoppingListBuilder()
        self._action_plan_builder = ActionPlanBuilder()

        # Blueprint-ness comes from the SDE category (see type_metadata.py), so
        # indexing corp assets into BPOs/BPCs needs an SDE-backed resolver. Some
        # tests construct this service with stub collaborators whose session
        # providers don't implement sde_session() — guard against that so
        # construction never raises; a missing sde_session() just means the
        # resolver has no SDE data to look up.
        sde_session_provider = getattr(session_provider, "sde_session", None)
        if not callable(sde_session_provider):
            sde_session_provider = _no_sde_session
        self._meta_resolver = TypeMetadataResolver(
            sde_session_provider=sde_session_provider,
        )

    # ──────────────────────────────────────────────────────────────────────────
    # Public API
    # ──────────────────────────────────────────────────────────────────────────

    def compute_plan_async(self) -> None:
        """Spawn background thread to compute the plan. No-ops if already running."""
        with self._lock:
            if self._status == "running":
                logger.info("DailyPlannerService: compute already running, ignoring request")
                return
            self._status = "running"
            self._error = None

        thread = threading.Thread(
            target=self._run_compute,
            daemon=True,
            name="daily-planner-compute",
        )
        thread.start()

    def get_compute_status(self) -> dict[str, Any]:
        """Return current computation status, with the step running now (the
        innermost _ComputeStep), its phase of COMPUTE_PHASES and the seconds
        since the compute started (its total once it has ended)."""
        with self._lock:
            elapsed = None
            if self._started_at is not None:
                elapsed = (self._finished_at or time.monotonic()) - self._started_at
            return {"status": self._status, "error": self._error, "step": self._step,
                    "phase": self._phase, "phases": COMPUTE_PHASES, "elapsed_seconds": elapsed}

    def _enter_step(self, label: str) -> None:
        # No lock: two plain attribute writes, and the poll may read the previous step for a moment.
        phase = re.search(r"\(phase (\d+)\)", label)
        self._step = label
        if phase:
            self._phase = int(phase.group(1))

    def get_active_plan(self) -> dict[str, Any]:
        """Fetch the active plan and compute freshness_score for the response.

        Freshness is computed fresh on every call but not persisted here — a
        GET must not have a write side effect. The persisted freshness_score
        is only ever updated by the recompute pipeline (`_phase_9_persist`).
        """
        plan = self._repo.get_active_plan()
        if plan is None:
            return {"plan": None, "items": [], "actions": [], "unavailable_inputs": {}}

        items = self._repo.get_plan_items(int(plan.id))
        actions = self._repo.get_actions(int(plan.id))

        freshness, comparable_items, total_items = self._compute_freshness_score(plan, items)
        # Confidence and samples are live: they grow as batches sell, after the plan was made.
        try:
            weights = self._repo.get_weights([int(i.type_id) for i in items])
        except SQLAlchemyError as exc:
            _warn_read_failed("get_active_plan/weights", exc)
            weights = {}

        return {
            "plan": _model_to_dict(plan),
            "items": [_with_weights(_model_to_dict(i), weights.get(int(i.type_id))) for i in items],
            "actions": [_model_to_dict(a) for a in actions],
            "freshness_score": freshness,
            # A 1.0 freshness_score alone can't distinguish "checked and
            # nothing drifted" from "nothing was comparable" (e.g. every
            # item's snapshot_sell_price is NULL). These two counts make
            # that visible in the response instead of only in a log line.
            "freshness_comparable_items": comparable_items,
            "freshness_total_items": total_items,
            # Scoring inputs whose read failed this compute, {input:
            # reason}. Empty when every read succeeded (even with no rows).
            "unavailable_inputs": _plan_unavailable_inputs(plan),
        }

    def mark_action_done(self, action_id: int) -> None:
        self._repo.mark_action_done(action_id)

    def get_action(self, action_id: int) -> dict[str, Any] | None:
        row = self._repo.get_action(action_id)
        return _model_to_dict(row) if row is not None else None

    def set_action_status(self, action_id: int, status: str) -> None:
        self._repo.set_action_status(action_id, status)

    def _mineral_squeeze_factor(self) -> float:
        """daily_planner/planner_mineral_squeeze_factor, read per compute."""
        return float(_adm(self._admin, "planner_mineral_squeeze_factor"))

    def _saturation_settings(self) -> dict[str, Any]:
        """daily_planner/planner_saturation_floor and planner_saturation_full_days,
        read per compute, as ProfitabilityScorer.score's keywords."""
        return {
            "saturation_floor": float(
                _adm(self._admin, "planner_saturation_floor")
            ),
            "saturation_full_days": int(
                _adm(self._admin, "planner_saturation_full_days")
            ),
        }

    def get_analytics(self) -> dict[str, Any]:
        """Fetch self-learning accuracy stats for all tracked type_ids."""
        plan = self._repo.get_active_plan()
        if plan is None:
            return {"items": [], "plan_history": [], "unavailable": {}}

        items = self._repo.get_plan_items(int(plan.id))
        type_ids = [int(i.type_id) for i in items]
        batch_window = int(_adm(self._admin, "planner_analytics_batch_window"))
        weights = self._repo.get_weights(type_ids)
        invention_rates = self._repo.get_invention_success_rates(type_ids)

        # A read that fails is named here, so the tab does not show
        # "no data yet" for a DB error. An empty successful read adds nothing.
        unavailable: dict[str, str] = {}

        # Competition data
        try:
            hub = str(_adm(self._admin, "planner_market_hub"))
            market_depth = self._repo.get_market_depth(type_ids, hub)
        except SQLAlchemyError as exc:
            _warn_read_failed("get_analytics/market_depth", exc)
            unavailable["market_depth"] = _db_read_unavailable(
                "market depth", exc, "competition data not shown",
            )
            market_depth = {}

        # Margin correlation data
        try:
            from eve_online_industry_tracker.infrastructure.models import MarginCorrelationCacheModel  # noqa: PLC0415
            mc_session = self._session_provider.app_session()
            try:
                margin_rows = mc_session.query(MarginCorrelationCacheModel).filter(
                    MarginCorrelationCacheModel.type_id.in_(type_ids)
                ).all()
                margin_by_type = {int(r.type_id): r for r in margin_rows}
            finally:
                mc_session.close()
        except SQLAlchemyError as exc:
            _warn_read_failed("get_analytics/margin_correlation", exc)
            unavailable["margin_correlation"] = _db_read_unavailable(
                "margin correlation", exc, "correlation data not shown",
            )
            margin_by_type: dict[int, Any] = {}

        # Invention details from raw SQL
        try:
            from sqlalchemy import text  # noqa: PLC0415
            inv_session = self._session_provider.app_session()
            try:
                inv_placeholders = ",".join(str(t) for t in type_ids) or "0"
                inv_rows = inv_session.execute(text(
                    f"SELECT type_id, "
                    f"CAST(SUM(CASE WHEN was_success THEN 1 ELSE 0 END) AS REAL) / COUNT(*) AS actual_rate, "
                    f"COUNT(*) AS attempts, "
                    f"AVG(theoretical_success_pct) AS theoretical_rate "
                    f"FROM invention_outcome_log "
                    f"WHERE type_id IN ({inv_placeholders}) GROUP BY type_id"
                )).fetchall()
            finally:
                inv_session.close()
            inv_details = {
                int(r[0]): {
                    "actual_rate": float(r[1]),
                    "attempts": int(r[2]),
                    "theoretical_rate": float(r[3] or 0.0),
                }
                for r in inv_rows
            }
        except SQLAlchemyError as exc:
            _warn_read_failed("get_analytics/invention_details", exc)
            unavailable["invention_details"] = _db_read_unavailable(
                "invention details", exc, "invention data not shown",
            )
            inv_details: dict[int, Any] = {}

        result = []
        for item in items:
            tid = int(item.type_id)
            w = weights.get(tid)
            outcomes = self._repo.get_outcomes(tid, limit=batch_window)
            md = market_depth.get(tid)
            mc = margin_by_type.get(tid)
            result.append({
                "type_id": tid,
                "type_name": item.type_name,
                "decision": item.decision,
                "accuracy_ema": read_weight(w, "accuracy_ema"),
                "velocity_multiplier": read_weight(w, "velocity_multiplier"),
                "cost_multiplier": read_weight(w, "cost_multiplier"),
                "sample_count": int(getattr(w, "sample_count", 0)) if w else 0,
                "confidence_tier": str(getattr(w, "confidence_tier", "low")) if w else "low",
                "invention_success_rate": invention_rates.get(tid),
                "recent_outcomes": [_model_to_dict(o) for o in outcomes],
                # Competition data
                # None stays None (unknown: no velocity to divide by), not 0.0.
                "competition_index": (
                    float(md.competition_index) if md and md.competition_index is not None else None
                ),
                "competitor_units": int(getattr(md, "competitor_units", 0) or 0) if md else None,
                "market_snapshot_at": str(getattr(md, "snapshot_at", None) or "") if md else None,
                # Set when the collector kept the previous snapshot: why it was not refreshed.
                "market_stale_reason": (getattr(md, "stale_reason", None) or None) if md else None,
                # Margin correlation data
                "pearson_correlation": (
                    float(getattr(mc, "pearson_correlation", None))
                    if (mc and mc.pearson_correlation is not None)
                    else None
                ),
                "is_squeeze_sensitive": bool(getattr(mc, "is_squeeze_sensitive", False)) if mc else False,
                "correlation_data_points": int(getattr(mc, "data_points", 0) or 0) if mc else 0,
                # Invention details
                "invention_details": inv_details.get(tid),
            })

        # Plan history (last N days, default 90) -- cutoff must be a datetime,
        # not an ISO string: BuildPlanModel.created_at is a DateTime column,
        # and SQLite silently rejects (rather than coerces) a string compared
        # against it, so a bare `except` around this used to hide a permanently
        # empty plan_history. Let a genuinely broken query raise instead.
        history_days = int(_adm(self._admin, "planner_history_days"))
        cutoff = _now() - timedelta(days=history_days)
        ph_session = self._session_provider.app_session()
        try:
            plan_history_rows = (
                ph_session.query(BuildPlanModel)
                .filter(BuildPlanModel.created_at >= cutoff)
                .order_by(BuildPlanModel.created_at.desc())
                .limit(history_days)
                .all()
            )
        finally:
            ph_session.close()
        plan_history = [
            {
                "id": int(p.id),
                "created_at": p.created_at.isoformat() if p.created_at else None,
                "status": str(p.status),
                # None stays None (unknown); `or 1.0` showed it, and a real
                # 0.0, as fully fresh.
                "freshness_score": (
                    float(p.freshness_score) if p.freshness_score is not None else None
                ),
            }
            for p in plan_history_rows
        ]

        return {"items": result, "plan_history": plan_history, "unavailable": unavailable}

    # ──────────────────────────────────────────────────────────────────────────
    # Private: computation phases
    # ──────────────────────────────────────────────────────────────────────────

    def _run_compute(self) -> None:
        """Main compute pipeline — runs in background thread. One compute is
        one scope for the learned-weight warnings (FU-04)."""
        with weight_warnings_once_per_compute():
            self._run_compute_pipeline()

    def _run_compute_pipeline(self) -> None:
        logger.info("DailyPlannerService: starting plan computation")
        self._failed_step = None
        with self._lock:
            self._step, self._phase, self._started_at, self._finished_at = None, 0, time.monotonic(), None
        try:
            self._run_phases()
        finally:
            with self._lock:
                self._finished_at = time.monotonic()

    def _run_phases(self) -> None:
        try:
            with _ComputeStep(self, "collecting data (phase 1)"):
                phase1_data = self._phase_1_collect()

            if not phase1_data["overview_rows"]:
                logger.error(
                    "DailyPlannerService: aborting — no product overview rows available. "
                    "Open the Industry Builder and refresh the overview first, then recompute."
                )
                with self._lock:
                    self._status = "failed"
                    self._error = (
                        "No product overview available. Open Industry Builder → refresh the "
                        "product overview, then recompute the daily plan."
                    )
                return

            with _ComputeStep(self, "analysing pipelines (phase 2)"):
                pipeline_states = self._phase_2_pipeline(phase1_data)
            with _ComputeStep(self, "scoring profitability (phase 3)"):
                scored_items = self._phase_3_score(pipeline_states, phase1_data)
            with _ComputeStep(self, "deciding items (phase 4)"):
                top_level_decisions = self._phase_4_decide(scored_items, pipeline_states, phase1_data)
            with _ComputeStep(self, "checking pilot skills (phase 4)"):
                self._phase_4_skill_gate(top_level_decisions, phase1_data)
            with _ComputeStep(self, "checking the corp's wars (phase 4)"):
                self._phase_4_war_gate(top_level_decisions, phase1_data)
            with _ComputeStep(self, "planning chains (phase 5)"):
                chain_plan = self._phase_5_chain(top_level_decisions, phase1_data)
            with _ComputeStep(self, "assigning characters (phase 6)"):
                assigned_actions = self._phase_6_assign(chain_plan, phase1_data)
            with _ComputeStep(self, "building the shopping list (phase 7)"):
                shopping_items = self._phase_7_shopping(assigned_actions, phase1_data)
            with _ComputeStep(self, "building the action list (phase 8)"):
                action_log_rows = self._phase_8_actions(assigned_actions, shopping_items, phase1_data, chain_plan)
            with _ComputeStep(self, "saving the plan (phase 9)"):
                self._phase_9_persist(
                    phase1_data=phase1_data,
                    chain_plan=chain_plan,
                    action_log_rows=action_log_rows,
                )

            with self._lock:
                self._status = "done"
            logger.info("DailyPlannerService: plan computation complete")

        except PlannerInputError as exc:
            # A contract violation must abort the whole computation, not be
            # swallowed into a generic failure message: naming the offending
            # field and type_id here is what lets someone fix the producer
            # (or the contract) instead of guessing which row broke. It is
            # caught before the broad handler below so the user sees this
            # specific message in the status bar's red banner.
            logger.error(
                "DailyPlannerService: overview row contract violation on %s (type_id=%s): %s",
                exc.field, exc.type_id, exc.detail,
            )
            with self._lock:
                self._status = "failed"
                self._error = _contract_violation_message(exc)
        except Exception as exc:
            logger.exception(
                "DailyPlannerService: plan computation failed while %s", self._failed_step or "?"
            )
            with self._lock:
                self._status = "failed"
                self._error = (
                    f"Plan computation failed while {self._failed_step}: {exc}"
                    if self._failed_step else str(exc)
                )

    def _phase_1_collect(self) -> dict[str, Any]:
        """Phase 1: collect all data needed for plan computation."""
        logger.info("DailyPlannerService: Phase 1 — data collection")

        # Feedback processing first (before new scoring begins)
        with _ComputeStep(self, "processing feedback on done actions"):
            feedback_count = self._feedback_processor.process_pending_feedback()
        if feedback_count > 0:
            logger.info("DailyPlannerService: processed %d feedback actions", feedback_count)

        # A refresh failure must not fail the compute: the stored balance is
        # used and its age decides (WalletBudget blocks a stale one).
        with _ComputeStep(self, "refreshing the corp wallet"):
            try:
                self._corporations.refresh_wallet_balances()
            except (CorporationRefreshError, *ESI_REQUEST_ERRORS) as exc:
                logger.warning("DailyPlannerService: corp wallet refresh failed, using the stored balance: %s", exc)
        # Startup reads wars once; a plan made later must not trust that read (a war declared since, a
        # structure now reinforced). refresh_wars never raises; refresh_structures may: the stored state is used.
        with _ComputeStep(self, "refreshing wars and structures"):
            try:
                self._corporations.refresh_war_state()
            except (CorporationRefreshError, *ESI_REQUEST_ERRORS) as exc:
                logger.warning("DailyPlannerService: war/structure refresh failed, using the stored state: %s", exc)
        with _ComputeStep(self, "reading the corp wallet"):
            corp_wallet, corp_wallet_refreshed_at = self._get_corp_wallet()
        reserve_pct = float(_adm(self._admin, "planner_wallet_reserve_pct"))
        wallet_budget = WalletBudget(
            balance=corp_wallet,
            reserve_pct=reserve_pct,
            blocked_reason=(
                wallet_stale_reason(
                    corp_wallet_refreshed_at, datetime.now(timezone.utc),
                    float(_adm(self._admin, "wallet_max_age_hours")),
                ) if corp_wallet is not None else None
            ),
        )

        # IndustryService overview rows, validated and cut to one row per
        # product (the producer emits one per blueprint variant). From here
        # on overview_rows holds only the kept rows, so every later phase and
        # every per-type query sees the same single row per type_id.
        with _ComputeStep(self, "reading the product overview"):
            all_overview_rows = self._get_overview_rows()
            input_rows = self._build_input_rows(all_overview_rows)
        overview_rows = [r.raw for r in input_rows]
        # The variants dedupe_by_type_id dropped, by type_id: research first
        # (ChainPlanner) builds from an owned-BPC variant while the BPO is in
        # the lab. Raw rows, read only for that.
        variant_rows_by_type_id = _dropped_variants(all_overview_rows, overview_rows)

        with _ComputeStep(self, "reading industry jobs"):
            industry_jobs = self._get_industry_jobs()
        with _ComputeStep(self, "reading corp assets"):
            corp_assets = self._get_corp_assets()
        with _ComputeStep(self, "reading stock at the market hub"):
            hub_stock_assets = self._get_hub_stock_assets()
        # Material stock (blueprints excluded), shared by chain planning and
        # the shopping list.
        with _ComputeStep(self, "indexing corp material stock"):
            corp_material_stock = build_corp_stock_map(corp_assets, self._meta_resolver)
        with _ComputeStep(self, "reading corp market orders"):
            corp_orders = self._get_corp_orders()

        type_ids = [r.type_id for r in input_rows]
        with _ComputeStep(self, "reading learning weights"):
            weights = self._repo.get_weights(type_ids) if type_ids else {}
        with _ComputeStep(self, "reading sell history"):
            sell_velocities, sell_velocity_unavailable = self._get_sell_velocities(type_ids)

        # Market depth cache (from pre-populated tables written by MarketIntelligenceJob)
        hub = str(_adm(self._admin, "planner_market_hub"))
        with _ComputeStep(self, "reading market depth"):
            market_depth = self._repo.get_market_depth(type_ids, hub) if type_ids else {}

        margin_correlations, margin_unavailable = self._get_margin_correlations(type_ids)

        min_attempts = int(_adm(self._admin, "planner_invention_min_attempts"))
        with _ComputeStep(self, "reading invention success rates"):
            invention_rates = (
                self._repo.get_invention_success_rates(type_ids, min_attempts) if type_ids else {}
            )

        # Tritanium 7d price trend (for squeeze penalty gate)
        trit_trend_7d, trend_unavailable = self._get_trit_trend_7d()
        # Scoring modifiers whose read failed. Recorded on the plan
        # (Phase 9) and on the affected rows' reason (Phase 4).
        unavailable_inputs = {
            name: reason
            for name, reason in (
                ("margin_correlation", margin_unavailable),
                ("tritanium_trend", trend_unavailable),
            )
            if reason
        }
        # A stale market depth row is still scored (the previous snapshot is
        # the best there is), but named on the plan and on its row (Phase 4).
        unavailable_inputs.update(_market_depth_stale_inputs(market_depth))

        with _ComputeStep(self, "indexing corp blueprints"):
            corp_index = self._index_blueprint_assets(corp_assets)
        # The pilots' own blueprints, from the producer's
        # source (owned_blueprints_scope "all_characters", its default). The
        # ledger binds each to its owner (its character_id): only that pilot
        # can install a job from it.
        with _ComputeStep(self, "reading character blueprints"):
            character_blueprints = self._get_character_blueprint_assets()
        with _ComputeStep(self, "indexing character blueprints"):
            character_index = (
                index_blueprint_assets(character_blueprints, self._meta_resolver) if character_blueprints else ({}, {})
            )
        bpo_assets_by_type_id, bpc_assets_by_type_id = merge_blueprint_indexes(corp_index, character_index)
        # Blueprints installed in an active job: chain planning neither
        # researches nor builds from them.
        busy_item_ids = busy_blueprint_item_ids(industry_jobs)
        if busy_item_ids:
            owned = {
                int(_get_attr(a, "item_id") or 0)
                for assets in (*bpo_assets_by_type_id.values(), *bpc_assets_by_type_id.values())
                for a in assets
            }
            still_listed = sorted(busy_item_ids & owned)
            if still_listed:
                logger.info(
                    "DailyPlannerService: %d blueprint(s) in active industry jobs are still in the "
                    "corp asset snapshot (item_ids %s): not researched or built from in this plan",
                    len(still_listed), still_listed,
                )

        # Blueprint data (SDE) — loaded for chain planning. Owned BPOs are
        # included because sub-manufacture only ever builds from an owned BPO,
        # and those blueprints are usually not themselves overview rows.
        with _ComputeStep(self, "reading blueprint data from the SDE"):
            blueprint_data = self._get_blueprint_data(
                overview_rows, extra_blueprint_type_ids=bpo_assets_by_type_id.keys()
            )

        # The Jita 4-4 sell book of every type the plan can buy (materials,
        # components, datacores, decryptors): the ONE material price source of
        # phase 5 (build vs buy), 6 (the wallet charge walks one shared copy)
        # and 7 (shopping list). market_depth_cache stays the raw depth rows
        # for scoring, velocity, the BPO price, the snapshot hash and freshness.
        with _ComputeStep(self, "reading material sell books"):
            buyable = self._buyable_type_ids(overview_rows, blueprint_data)
            material_books = self._market_pricing.sell_books(sorted(buyable)) if buyable else {}
        # A check: the overview walks the same books per row, so the change is near 0
        # (these are fresher). The variant rows are the same dicts, so they are re-priced too.
        with _ComputeStep(self, "re-pricing materials at the planner's prices"):
            reprice_at_planner_prices(all_overview_rows, material_books, can_sub_build=self._corp_bpo_free(
                bpo_assets_by_type_id, busy_item_ids, top_level_type_ids=set(type_ids),
                bpc_assets_by_type_id=bpc_assets_by_type_id, blueprint_data=blueprint_data))
            input_rows = [PlannerInputRow.from_overview(row, meta_groups=self._meta_resolver) for row in overview_rows]

        buy_ledger, sales_tax_by_type = self._collect_buy_exit(input_rows, sell_velocities)

        return {
            "corp_wallet": corp_wallet,
            "corp_wallet_refreshed_at": corp_wallet_refreshed_at,
            "wallet_budget": wallet_budget,
            "overview_rows": overview_rows,
            "input_rows": input_rows,
            "variant_rows_by_type_id": variant_rows_by_type_id,
            "industry_jobs": industry_jobs,
            "busy_blueprint_item_ids": busy_item_ids,
            # BPO or BPC, per busy item, from the asset history (a job's own
            # flag is often NULL; chain planning adds the current snapshot).
            "blueprint_copy_flags": self._blueprint_copy_flags(busy_item_ids) if busy_item_ids else {},
            "corp_assets": corp_assets,
            "hub_stock_assets": hub_stock_assets,
            "corp_material_stock": corp_material_stock,
            "corp_orders": corp_orders,
            "weights": weights,
            "sell_velocities": sell_velocities,
            "sell_velocity_unavailable": sell_velocity_unavailable,
            "market_depth_cache": market_depth,
            "material_books": material_books,
            "margin_correlations": margin_correlations,
            "invention_success_rates": invention_rates,
            "trit_trend_7d": trit_trend_7d,
            "unavailable_inputs": unavailable_inputs,
            "blueprint_data": blueprint_data,
            "bpo_assets_by_type_id": bpo_assets_by_type_id,
            "bpc_assets_by_type_id": bpc_assets_by_type_id,
            "hub": hub,
            # The Jita 4-4 buy books, the sale stock's claim already drawn.
            "buy_ledger": buy_ledger,
            "sales_tax_by_type": sales_tax_by_type,
        }

    def _collect_buy_exit(
        self, input_rows: list[Any], sell_velocities: dict[int, float],
    ) -> tuple[BuyBookLedger, dict[int, float]]:
        """(the plan's buy-book ledger with the sale stock's claim drawn, sales tax per product type).

        Books are fetched for the products the plan can price (a known margin and a known sell rate: own
        sales or region volume, PipelineAnalyzer's velocity signals) and the sale-stock types, in one call;
        the day's snapshot of them is written on the side."""
        sales_tax_by_type = _sales_tax_by_type(r.raw for r in input_rows)
        with _ComputeStep(self, "reading sale stock"):
            stock = self._get_sale_stock()
        candidates = [
            r.type_id for r in input_rows
            if r.profit_margin_fraction is not None
            and (sell_velocities.get(r.type_id, 0.0) > 0
                 or (readable_number(r.raw.get("region_daily_volume_7d_avg")) or 0) > 0)
        ]
        with _ComputeStep(self, "reading the Jita buy books"):
            books, unknown = self._get_buy_books(list(dict.fromkeys([*candidates, *(s.type_id for s in stock)])))
        if books:
            market_buy_book_snapshots_repo.save(
                self._session_provider.app_session, books, depth=self._market_pricing.orderbook_depth(),
            )
        ledger = BuyBookLedger(books, unknown)
        draw_sale_stock(ledger, stock, sales_tax_by_type,
                        min_margin_pct=min_target_margin(getattr(self._market_pricing, "_state", None)) * 100)
        return ledger, sales_tax_by_type

    def _get_sale_stock(self) -> list[Any]:
        """No error handler: without the sale stock the jobs would be handed its share of the buy books.
        Its cost is the Market Orders chain: the same ledger FIFO, read once per owner."""
        session = self._session_provider.app_session()
        pricing = PricingSuggestionService(state=self._state, sessions=self._session_provider)
        try:
            names = container_names(str(_adm(self._admin, "sale_stock_containers")))
            return sale_stock(session, names, now=_now(), fifo=pricing._fifo_unit_costs)
        finally:
            session.close()

    def _get_buy_books(self, type_ids: list[int]) -> tuple[dict[int, list[tuple[float, int, int]]], dict[int, str]]:
        """({type: Jita 4-4 buy levels best first, (price, volume, min_volume), our own buy orders left out;
        [] = no buyers}, {type: why its book is unknown}). Buy orders elsewhere in Jita whose range reaches
        4-4 are left out on purpose (conservative)."""
        if not type_ids:
            return {}, {}
        if getattr(getattr(self._market_pricing, "_state", None), "esi_service", None) is None:
            return {}, {t: "ESI unavailable" for t in type_ids}
        raw = self._market_pricing._fetch_order_book(type_ids=type_ids, region_id=JITA_REGION_ID, side="buy")
        failed = self._market_pricing._order_book_unavailable_reasons(
            type_ids=type_ids, region_id=JITA_REGION_ID, side="buy", books=raw,
        )
        own = self._own_buy_order_ids()
        books: dict[int, list[tuple[float, int, int]]] = {}
        for type_id in type_ids:
            if type_id in failed:
                continue
            levels = []
            for order in reversed(raw.get(type_id) or []):  # ESI sorts ascending
                price, volume = readable_number(order.get("price")), readable_int(order.get("volume_remain"))
                if (readable_int(order.get("location_id")) != JITA_4_4_STATION_ID or order.get("order_id") in own
                        or price is None or price <= 0 or not volume or volume <= 0):
                    continue
                levels.append((price, volume, readable_int(order.get("min_volume")) or 1))
            books[type_id] = levels
        return books, {t: f"buy book unknown: {reason}" for t, reason in failed.items()}

    def _own_buy_order_ids(self) -> set[int]:
        from eve_online_industry_tracker.infrastructure.models import (
            CharacterMarketOrdersModel,
            CorporationMarketOrdersModel,
        )
        session = self._session_provider.app_session()
        try:
            return {
                int(order_id)
                for model in (CorporationMarketOrdersModel, CharacterMarketOrdersModel)
                for (order_id,) in session.query(model.order_id).filter(model.is_buy_order == True)  # noqa: E712
            }
        finally:
            session.close()

    def _build_input_rows(self, overview_rows: list[dict[str, Any]]) -> list[PlannerInputRow]:
        """Validate every overview row against the planner's input contract,
        then keep one row per product.

        Prefetches type metadata in one SDE query, then converts. A contract
        violation propagates: a plan built from the rows that happened to parse
        would silently omit whatever failed, which is the exact failure mode
        this contract exists to end. Every row is validated, including the
        variants dedupe_by_type_id then drops (logged at WARNING there).
        """
        type_ids = [int(r.get("type_id") or 0) for r in overview_rows if isinstance(r, dict)]
        self._meta_resolver.prefetch(list(dict.fromkeys(tid for tid in type_ids if tid > 0)))
        return dedupe_by_type_id([
            PlannerInputRow.from_overview(row, meta_groups=self._meta_resolver)
            for row in overview_rows
        ])

    def _phase_2_pipeline(self, phase1: dict[str, Any]) -> list[Any]:
        logger.info("DailyPlannerService: Phase 2 — pipeline analysis")
        return self._pipeline_analyzer.analyze(
            input_rows=phase1["input_rows"],
            industry_jobs=phase1["industry_jobs"],
            corp_assets=phase1["corp_assets"],
            stock_assets=phase1.get("hub_stock_assets"),
            market_depth_cache=phase1["market_depth_cache"],
            weights=phase1["weights"],
            sell_velocities=phase1["sell_velocities"],
            sell_velocity_unavailable=phase1["sell_velocity_unavailable"],
            meta_resolver=self._meta_resolver,
            max_market_share_pct=float(_adm(self._admin, "planner_max_market_share_pct")),
        )

    def _phase_3_score(
        self,
        pipeline_states: list[Any],
        phase1: dict[str, Any],
    ) -> list[Any]:
        logger.info("DailyPlannerService: Phase 3 — profitability scoring")
        input_by_type = {r.type_id: r for r in phase1["input_rows"]}
        trit_trend_7d: float | None = phase1.get("trit_trend_7d")
        squeeze_factor = self._mineral_squeeze_factor()
        saturation = self._saturation_settings()
        buy_ledger = phase1.get("buy_ledger")
        sales_tax_by_type: dict[int, float] = phase1.get("sales_tax_by_type") or {}
        min_margin_pct = float(_adm(self._admin, "planner_min_margin_pct"))
        scored = []
        for ps in pipeline_states:
            row = input_by_type.get(ps.type_id)
            if row is None:
                # Believed unreachable: analyze() derives every
                # PipelineState.type_id from an input row in input_by_type, so
                # there is no pipeline state whose type_id isn't a key here.
                # Left in deliberately as a defensive guard against a future
                # change to analyze() breaking that invariant silently.
                continue
            weights = phase1["weights"].get(ps.type_id)
            market_depth = phase1["market_depth_cache"].get(ps.type_id)
            margin_corr = phase1["margin_correlations"].get(ps.type_id)
            try:
                scored_item = self._profitability_scorer.score(
                    pipeline=ps,
                    row=row,
                    weights=weights,
                    market_depth=market_depth,
                    margin_correlation=margin_corr,
                    trit_trend_7d=trit_trend_7d,
                    mineral_squeeze_factor=squeeze_factor,
                    **saturation,
                    buy_ledger=buy_ledger,
                    sales_tax=sales_tax_by_type.get(ps.type_id),
                    min_margin_pct=min_margin_pct,
                )
                scored.append(scored_item)
            except (TypeError, ValueError):
                # float() of a malformed weight or setting; per-item isolation.
                logger.exception("DailyPlannerService: Phase 3 error for type_id=%s", ps.type_id)
        return scored

    def _phase_4_decide(
        self,
        scored_items: list[Any],
        pipeline_states: list[Any],
        phase1: dict[str, Any],
    ) -> list[Any]:
        logger.info("DailyPlannerService: Phase 4 — item decisions (Pass 1)")
        pipeline_by_type = {ps.type_id: ps for ps in pipeline_states}
        overview_by_type = {int(r["type_id"]): r for r in phase1["overview_rows"] if r.get("type_id")}
        input_by_type = {r.type_id: r for r in phase1["input_rows"]}
        unavailable: dict[str, str] = phase1.get("unavailable_inputs") or {}
        margin_correlations: dict[int, Any] = phase1.get("margin_correlations") or {}
        market_depth_cache: dict[int, Any] = phase1.get("market_depth_cache") or {}
        decisions = []
        for scored in scored_items:
            ps = pipeline_by_type.get(scored.type_id)
            if ps is None:
                continue
            row = overview_by_type.get(scored.type_id, {})
            input_row = input_by_type.get(scored.type_id)
            try:
                decision = self._decision_engine.decide(
                    scored=scored,
                    pipeline=ps,
                    overview_row=row,
                    admin_settings=self._admin,
                    # The overview row never carries a numeric meta group id
                    # (only meta_group_name); the resolved SDE value lives on
                    # the validated input row instead.
                    meta_group_id=input_row.meta_group_id if input_row is not None else None,
                    margin_known=input_row is None or input_row.profit_margin_fraction is not None,
                )
                notes = _unavailable_input_notes(scored.type_id, unavailable, margin_correlations)
                stale_note = _market_depth_stale_note(market_depth_cache.get(scored.type_id))
                if stale_note:
                    notes.append(stale_note)
                if notes:
                    decision.decision_reason = "; ".join(
                        part for part in (decision.decision_reason, *notes) if part
                    )
                decisions.append(decision)
            except (TypeError, ValueError):
                # float() of a malformed setting; per-item isolation.
                logger.exception("DailyPlannerService: Phase 4 error for type_id=%s", scored.type_id)
        return decisions

    def _phase_4_skill_gate(self, decisions: list[Any], phase1: dict[str, Any]) -> None:
        """Never plan what cannot be executed: a build row whose blueprint no
        industry pilot has the manufacturing (or reaction) skills for, per the
        SDE, is a skip, its reason naming the missing skills with the best
        pilot's level ("not built: no pilot has the skills: ..."). Free slots
        play no part here. So it does not count as a build, and chain
        planning neither sub-builds, researches, invents nor buys for it.
        When the only free blueprints of its type are pilots' own (owner-bound
        in the ledger) only those owners count: "not built: owner X
        lacks the skills: ...". CharacterAssigner applies the same rule
        (_SkillGate) to every job it assigns. A row the overview's industry
        profile cannot host (orow.get_facility_gate_reason: a capital hull
        without its shipyard) is skipped the same way, before the skills."""
        assigner = self._character_assigner
        gate = _SkillGate(phase1["blueprint_data"], assigner._compute_available_slots(
            assigner._get_characters(self._characters), [], _now(),
        ))
        bpos, bpcs = phase1["bpo_assets_by_type_id"], phase1["bpc_assets_by_type_id"]
        busy = {int(i) for i in phase1.get("busy_blueprint_item_ids") or ()}
        for decision in decisions:
            if decision.decision != "build":
                continue
            facility_blocked = orow.get_facility_gate_reason(decision.overview_row)
            if facility_blocked is not None:
                logger.info("DailyPlannerService: type_id=%s not built: %s", decision.type_id, facility_blocked)
                decision.decision = "skip"
                decision.pipeline_stage = NOT_BUILT_STAGE
                decision.decision_reason = f"{decision.decision_reason}; not built: {facility_blocked}"
                continue
            blueprint_type_id = orow.get_blueprint_type_id(decision.overview_row)
            owners = sole_blueprint_owners(blueprint_type_id, bpos, bpcs, busy)
            _qualified, blocked = gate.for_owners(blueprint_type_id, "manufacturing", owners or [])
            if blocked is None:
                continue
            logger.info("DailyPlannerService: type_id=%s not built: %s", decision.type_id, blocked)
            decision.decision = "skip"
            decision.pipeline_stage = NOT_BUILT_STAGE
            decision.decision_reason = f"{decision.decision_reason}; not built: {blocked}"

    def _phase_4_war_gate(self, decisions: list[Any], phase1: dict[str, Any], now: datetime | None = None) -> None:
        """A build whose batch, started now in its profile's highsec corp structure, would end after that
        structure's war cutoff (war live + planner_war_grace_hours; never, when it is not shield_vulnerable)
        is skipped with the war reason. An unknown war status never blocks: it is a warning in the plan
        summary. phase1 gets "war_gate" (WarGate, for the assigner's later jobs) and "war_summary"."""
        now = now or datetime.now(timezone.utc)
        # The in-memory corp list (as _get_corp_id reads it); a failure fails the compute loudly.
        corporations = self._corporations.list_corporations() or []
        exposed, summary = war_exposure(
            [c for c in corporations if isinstance(c, dict)],
            grace_hours=float(_adm(self._admin, "planner_war_grace_hours")), now=now)
        rows = [*(r for r in phase1.get("overview_rows") or [] if isinstance(r, dict)),
                *(d.overview_row for d in decisions)]
        gate = phase1["war_gate"] = WarGate(exposed, rows, now)
        phase1["war_summary"] = summary
        for decision in decisions:
            if decision.decision != "build":
                continue
            reason = gate.manufacture(decision.type_id, decision.overview_row)
            if reason is None:
                continue
            logger.info("DailyPlannerService: type_id=%s not built: %s", decision.type_id, reason)
            decision.decision = "skip"
            decision.pipeline_stage = NOT_BUILT_STAGE
            decision.decision_reason = f"{decision.decision_reason}; not built: {reason}"

    def _war_sub_waits(self, chain_plan: Any, phase1: dict[str, Any]) -> None:
        """After chain planning: a parent with sub-builds today starts once they end, at the earliest at the
        next daily check (_note_waiting_parents), so the war gate counts that wait before its batch."""
        gate = phase1.get("war_gate")
        if gate is None or not gate.exposed:
            return
        waits = sub_waits(chain_plan.decisions, lambda t: ChainPlanner._component_seconds_per_run(t, phase1))
        deadlines = check_deadlines(_now(), int(_adm(self._admin, "planner_daily_check_hour")),
                                    int(_adm(self._admin, "planner_max_job_days")))
        first_check = deadlines[0] if deadlines else 0.0
        gate.waits = {p: None if w is None else max(w, first_check) for p, w in waits.items()}

    def _phase_5_chain(
        self,
        top_level_decisions: list[Any],
        phase1: dict[str, Any],
    ) -> Any:
        logger.info("DailyPlannerService: Phase 5 — chain planning (Pass 2)")
        order_key = self._character_assigner.plan_order_key(
            characters_service=self._characters, industry_jobs=phase1["industry_jobs"],
            budget=phase1["wallet_budget"], admin_settings=self._admin,
            corp_material_stock=phase1["corp_material_stock"],
            material_books=phase1.get("material_books", {}),
        )
        return self._chain_planner.plan_chain(
            top_level_decisions=top_level_decisions,
            phase1_data=phase1,
            order_key=order_key,
        )

    def _phase_6_assign(
        self,
        chain_plan: Any,
        phase1: dict[str, Any],
    ) -> list[Any]:
        logger.info("DailyPlannerService: Phase 6 — character assignment")
        self._war_sub_waits(chain_plan, phase1)
        return self._character_assigner.assign(
            chain_plan=chain_plan,
            industry_jobs=phase1["industry_jobs"],
            characters_service=self._characters,
            admin_settings=self._admin,
            # Every purchase takes from one shared copy; the invent action prices inputs on it.
            material_books=phase1.get("material_books", {}),
            # The SDE skills each job's activity requires: a job goes only to
            # a pilot who has them.
            blueprint_data=phase1["blueprint_data"],
            budget=phase1["wallet_budget"],
            corp_material_stock=phase1["corp_material_stock"],
            # Leftover research slots keep a minimum blueprint stock.
            blueprint_stock={
                "bpo_assets_by_type_id": phase1["bpo_assets_by_type_id"],
                "bpc_assets_by_type_id": phase1["bpc_assets_by_type_id"],
                "busy_blueprint_item_ids": phase1.get("busy_blueprint_item_ids") or set(),
                "min_bpc": int(_adm(self._admin, "planner_min_bpc_stock")),
                "min_invented": int(_adm(self._admin, "planner_min_invented_bpc_stock")),
                "idle_copy_target": int(_adm(self._admin, "planner_idle_copy_target")),
            },
            # Leftover manufacturing slots keep one batch of their components in stock.
            regular_products=self._regular_products(),
            war_gate=phase1.get("war_gate"),
        )

    def _regular_products(self) -> set[int]:
        """The products with a top-level build in at least min_plans of the
        last window_plans plans; empty when min_plans is 0 (or unset)."""
        min_plans = int(_adm(self._admin, "planner_component_stock_min_plans") or 0)
        if min_plans <= 0:
            return set()
        window = int(_adm(self._admin, "planner_component_stock_window_plans") or 0)
        return {t for t, n in self._repo.manufacture_plan_counts(window).items() if n >= min_plans}

    def _phase_7_shopping(
        self,
        assigned_actions: list[Any],
        phase1: dict[str, Any],
    ) -> list[Any]:
        logger.info("DailyPlannerService: Phase 7 — shopping list")
        return self._shopping_list_builder.build(
            assigned_actions=assigned_actions,
            corp_assets=phase1["corp_assets"],
            # Phase 1's sell books, the same source phase 5 priced build vs buy with.
            material_books=phase1.get("material_books", {}),
            admin_settings=self._admin,
            blueprint_data=phase1["blueprint_data"],
            meta_resolver=self._meta_resolver,
            # What the wallet charge bought: the lines cost its spend.
            ledger=getattr(self._character_assigner, "material_ledger", None),
        )

    def _phase_8_actions(
        self,
        assigned_actions: list[Any],
        shopping_items: list[Any],
        phase1: dict[str, Any],
        chain_plan: Any = None,
    ) -> list[Any]:
        logger.info("DailyPlannerService: Phase 8 — action list")
        bpo_opportunities = getattr(chain_plan, "bpo_opportunities", None) if chain_plan is not None else None
        # DELIVER rows need the pilot name for installer_id and the item name
        # for product_type_id -- neither is a real column on either job ORM
        # model. Resolve both here rather than have ActionPlanBuilder reach
        # for characters_service itself: the name map mirrors what Phase 6's
        # CharacterAssigner already resolves for char_slots.
        character_name_map = self._character_assigner.get_character_name_map(self._characters)
        # plan_id is set in Phase 9 (not known yet); use 0 as placeholder
        return self._action_plan_builder.build(
            plan_id=0,
            assigned_actions=assigned_actions,
            shopping_items=shopping_items,
            industry_jobs=phase1["industry_jobs"],
            admin_settings=self._admin,
            bpo_opportunities=bpo_opportunities,
            character_name_map=character_name_map,
            meta_resolver=self._meta_resolver,
        )

    def _phase_9_persist(
        self,
        phase1_data: dict[str, Any],
        chain_plan: Any,
        action_log_rows: list[Any],
    ) -> None:
        logger.info("DailyPlannerService: Phase 9 — persistence")

        # Compute market snapshot hash
        market_depth_cache = phase1_data["market_depth_cache"]
        overview_rows = phase1_data["overview_rows"]
        snapshot_hash = self._compute_snapshot_hash(overview_rows, market_depth_cache)

        # Corp wallet: None means unknown (see _get_corp_wallet) and must reach
        # the DB as NULL. corp_wallet_snapshot is nullable for exactly this.
        _raw_corp_wallet = phase1_data.get("corp_wallet")
        corp_wallet = None if _raw_corp_wallet is None else float(_raw_corp_wallet)

        unavailable_inputs = phase1_data.get("unavailable_inputs") or {}
        now = _now()
        summary: dict[str, Any] = {}
        if unavailable_inputs:
            summary["unavailable_inputs"] = unavailable_inputs
        summary.update(phase1_data.get("war_summary") or {})
        if "war" in summary and phase1_data.get("war_gate") is not None:
            summary["war"]["held_back"] = len(phase1_data["war_gate"].held)
        budget = phase1_data.get("wallet_budget")
        if budget is not None:
            refreshed_at = phase1_data.get("corp_wallet_refreshed_at")
            summary["wallet"] = {
                "balance": corp_wallet,
                "refreshed_at": refreshed_at,
                "age_hours": wallet_age_hours(refreshed_at, datetime.now(timezone.utc)),
                "reserve_pct": float(_adm(self._admin, "planner_wallet_reserve_pct")),
                "budget": budget.spendable,
                "spent": budget.spent,
                "blocked_reason": budget.blocked_reason,
            }
            summary["free_slots"] = {
                slot["character_name"]: {
                    k: slot[k] for k in ("manufacturing", "science", "manufacturing_reason", "science_reason")
                }
                for slot in self._character_assigner.free_slots_after.values()
            }
            summary["slot_order"] = getattr(self._character_assigner, "slot_order", None)
            summary["science_dropped_jobs"] = getattr(self._character_assigner, "science_drops", None)
        plan = BuildPlanModel(
            created_at=now,
            updated_at=now,
            status="active",
            corp_wallet_snapshot=corp_wallet,
            market_snapshot_hash=snapshot_hash,
            # The scoring inputs whose read failed, NULL when none did.
            plan_summary_json=json.dumps(summary, sort_keys=True) if summary else None,
        )
        # Plan items (each stamped with the snapshot price it was planned
        # against, from the same market_depth_cache as the hash above), built
        # before the write: freshness is computed from these in-memory
        # objects, as a committed and closed ORM object is detached.
        ledger = phase1_data.get("buy_ledger")
        plan_items = self._build_plan_items(
            0, chain_plan.decisions, market_depth_cache, ledger.best_price if ledger is not None else None)
        drift_threshold_pct = float(_adm(self._admin, "planner_price_drift_threshold_pct"))
        # The only place freshness_score is written: a plain GET of the
        # active plan (get_active_plan) must never have a write side effect.
        plan.freshness_score = compute_freshness_score(plan_items, market_depth_cache, drift_threshold_pct)

        # One transaction: the old plan is archived only together with the new
        # plan, its items and its actions; a failed write keeps the old plan active.
        self._repo.publish_plan(plan, plan_items, action_log_rows)

        # Cleanup old action log rows
        cutoff_days = int(_adm(self._admin, "planner_history_days"))
        deleted = self._repo.purge_old_action_log_rows(cutoff_days)
        if deleted > 0:
            logger.info("DailyPlannerService: purged %d old action log rows", deleted)

    # ──────────────────────────────────────────────────────────────────────────
    # Helper methods
    # ──────────────────────────────────────────────────────────────────────────

    def _get_corp_wallet(self) -> tuple[float | None, str | None]:
        """(master wallet (division 1) balance, ISO time it was last read), the
        balance None when it is unknown; the time None when never read (also
        for a corporation without director access).

        Unknown covers: listing corporations failed, there is no corporation,
        and the corporation has no parseable division-1 balance (see
        _select_division_one_balance). A real 0 ISK balance and "we could not
        read the wallet" must stay distinguishable, so nothing here returns 0.0
        unless the balance itself is 0.
        """
        try:
            corps = self._corporations.list_corporations()
        except (KeyError, TypeError, ValueError):
            logger.exception("DailyPlannerService: failed to list corporations; corp wallet unknown")
            return None, None

        if not corps:
            logger.warning("DailyPlannerService: no corporation listed; corp wallet unknown")
            return None, None
        corp = corps[0] if isinstance(corps, list) else corps
        wallets = corp.get("wallets") if isinstance(corp, dict) else getattr(corp, "wallets", None)
        balance = _select_division_one_balance(wallets)
        if balance is None:
            logger.warning(
                "DailyPlannerService: no parseable division-1 wallet balance "
                "(absent, undecodable or malformed); corp wallet unknown, not zero"
            )
        refreshed_at = corp.get("wallets_refreshed_at") if isinstance(corp, dict) else getattr(corp, "wallets_refreshed_at", None)
        return balance, refreshed_at

    def _get_overview_rows(self) -> list[dict[str, Any]]:
        """Get IndustryService overview rows from cache.

        Returns an empty list when no cached overview is available — callers
        must treat this as a soft abort and surface a user-visible message.
        Reading the cache does no I/O; an exception here is a bug and fails
        the compute with its own message instead of posing as "no overview".
        """
        result = self._industry.get_cached_overview_rows()
        if isinstance(result, list):
            return result
        # None → not yet computed
        logger.warning(
            "DailyPlannerService: no cached product overview available — "
            "open the Industry Builder and refresh the product overview first"
        )
        return []

    def _known_owner_ids(self) -> tuple[list[int], list[int]]:
        """(the known pilots' character ids, their corporation ids): the
        producer's owner rule (IndustryService._resolve_scope_owner_ids). Rows
        of a pilot or corporation the app no longer knows are not planned from."""
        characters = self._character_assigner._get_characters(self._characters)
        character_ids = sorted({int(c["character_id"]) for c in characters if c.get("character_id")})
        corporation_ids = sorted({int(c["corporation_id"]) for c in characters if c.get("corporation_id")})
        return character_ids, corporation_ids

    def _get_industry_jobs(self) -> list[Any]:
        """Active corp + character industry jobs of the known owners
        (_known_owner_ids) -- delivered/cancelled/reverted jobs are not active.

        Slot capacity in EVE is per character, so a personally-installed job
        (CharacterIndustryJobsModel) occupies one of that pilot's slots exactly
        like a corp job they installed (CorporationIndustryJobsModel, keyed by
        installer_id) -- querying only the corp table under-counts used slots
        and lets the planner assign work EVE will then refuse to start.

        Mirrors IndustryService.industry_active_jobs() (industry/service.py
        ~7876-7891), which combines both tables for the same reason, but
        deliberately diverges from its filter: that method uses
        status == "active", while this keeps the deny-list
        (_TERMINAL_JOB_STATUSES) on both queries -- a "paused" job still holds
        a slot, and the deny-list (unlike an allow-list of "active") keeps it
        counted as active.

        No error handler: an empty list would mean "every slot is free and
        nothing to deliver", so a failed query must fail the compute instead.
        """
        character_ids, corporation_ids = self._known_owner_ids()
        session = self._session_provider.app_session()
        try:
            from eve_online_industry_tracker.infrastructure.models import (
                CharacterIndustryJobsModel,
                CorporationIndustryJobsModel,
            )

            corp_jobs = (
                session.query(CorporationIndustryJobsModel)
                .filter(
                    CorporationIndustryJobsModel.corporation_id.in_(corporation_ids),
                    CorporationIndustryJobsModel.status.notin_(_TERMINAL_JOB_STATUSES)
                    | CorporationIndustryJobsModel.status.is_(None),
                )
                .all()
            )
            char_jobs = (
                session.query(CharacterIndustryJobsModel)
                .filter(
                    CharacterIndustryJobsModel.character_id.in_(character_ids),
                    CharacterIndustryJobsModel.status.notin_(_TERMINAL_JOB_STATUSES)
                    | CharacterIndustryJobsModel.status.is_(None),
                )
                .all()
            )
            return list(char_jobs) + list(corp_jobs)
        finally:
            session.close()

    def _get_corp_assets(self) -> list[Any]:
        """The assets of the known pilots' corporations (_known_owner_ids).

        No error handler: an empty list would mean "the corp owns no BPOs and
        no stock", and the plan would tell the user to buy both. A failed
        query must fail the compute (see _get_industry_jobs).
        """
        _, corporation_ids = self._known_owner_ids()
        session = self._session_provider.app_session()
        try:
            from eve_online_industry_tracker.infrastructure.models import CorporationAssetsModel
            return session.query(CorporationAssetsModel).filter(
                CorporationAssetsModel.corporation_id.in_(corporation_ids)
            ).all()
        finally:
            session.close()

    def _get_hub_stock_assets(self) -> list[Any]:
        """The known pilots' and their corporations' assets at the market
        hub's station: the stock waiting to be listed. Stock in the
        production structure is input for its jobs (delivered output moves
        to the hub), so it is not counted as unsold product.

        No error handler (like _get_corp_assets): a failed query must fail
        the compute, not read as "no stock"."""
        character_ids, corporation_ids = self._known_owner_ids()
        hub = str(_adm(self._admin, "planner_market_hub"))
        station_id = MARKET_HUBS[hub]["station_id"]
        session = self._session_provider.app_session()
        try:
            from eve_online_industry_tracker.infrastructure.models import CharacterAssetsModel, CorporationAssetsModel
            corp = session.query(CorporationAssetsModel).filter(
                CorporationAssetsModel.corporation_id.in_(corporation_ids),
                CorporationAssetsModel.top_location_id == station_id,
            ).all()
            chars = session.query(CharacterAssetsModel).filter(
                CharacterAssetsModel.character_id.in_(character_ids),
                CharacterAssetsModel.top_location_id == station_id,
            ).all()
            return [*corp, *chars]
        finally:
            session.close()

    def _get_character_blueprint_assets(self) -> list[Any]:
        """The known pilots' blueprint assets (_known_owner_ids): the
        producer's owned-blueprint source for its default scope.

        No error handler (like _get_corp_assets): an empty list would plan a
        row the producer priced from a pilot's blueprint as not built, or
        tell the user to buy a blueprint a pilot owns."""
        character_ids, _ = self._known_owner_ids()
        session = self._session_provider.app_session()
        try:
            from eve_online_industry_tracker.infrastructure.persistence import blueprints_repo
            return list(blueprints_repo.get_character_blueprint_assets_for_ids(session, character_ids))
        finally:
            session.close()

    def _get_corp_orders(self) -> list[Any]:
        """The known pilots' corporations' sell orders (_known_owner_ids).

        No error handler: an empty list would read as "nothing on the market"
        and skew days-of-supply, so a failed query fails the compute.
        """
        _, corporation_ids = self._known_owner_ids()
        session = self._session_provider.app_session()
        try:
            from eve_online_industry_tracker.infrastructure.models import CorporationMarketOrdersModel
            return session.query(CorporationMarketOrdersModel).filter(
                CorporationMarketOrdersModel.corporation_id.in_(corporation_ids),
                CorporationMarketOrdersModel.is_buy_order == False,  # noqa: E712
            ).all()
        finally:
            session.close()

    def _get_sell_velocities(self, type_ids: list[int]) -> tuple[dict[int, float], dict[int, str]]:
        """(units sold per day over 30 days, reason per type_id with no reading).

        A type id in the second map has no sell-history reading: there is no
        corporation to query for, or its query failed. That is not "sold
        nothing". PipelineAnalyzer records the reason on the item when it has
        no other velocity signal, instead of reading 0.0 as a measurement.
        """
        velocities: dict[int, float] = {}
        try:
            corp_id = self._get_corp_id()
        except (KeyError, TypeError, ValueError):
            # Same failure set _get_corp_wallet tolerates from list_corporations.
            logger.exception("DailyPlannerService: failed to resolve the corporation id")
            return velocities, {t: "corporation id unavailable" for t in type_ids}
        if corp_id <= 0:
            logger.warning("DailyPlannerService: no corporation, so no sell velocities")
            return velocities, {t: "no corporation to read sell history for" for t in type_ids}

        unavailable: dict[int, str] = {}
        for type_id in type_ids:
            try:
                txs = self._sales_history.get_sold_history(
                    character_id=0,
                    corporation_id=corp_id,
                    type_id=type_id,
                    days=30,
                )
                total_sold = sum(int(tx.get("quantity") or 0) for tx in txs)
            except (SQLAlchemyError, TypeError, ValueError) as exc:
                logger.warning(
                    "DailyPlannerService: sell history unavailable for type_id=%s",
                    type_id, exc_info=True,
                )
                unavailable[type_id] = f"sell history query failed ({type(exc).__name__})"
                continue
            velocities[type_id] = total_sold / 30.0
        return velocities, unavailable

    def _get_corp_id(self) -> int:
        """Corporation id of the first listed corporation, or 0 when there is none.

        Reads dict- and object-shaped entries alike; the old one-liner's
        operator precedence returned 0 for every object-shaped corporation.
        """
        corps = self._corporations.list_corporations()
        if not corps:
            return 0
        corp = corps[0] if isinstance(corps, list) else corps
        raw = corp.get("corporation_id") if isinstance(corp, dict) else getattr(corp, "corporation_id", None)
        return int(raw or 0)

    def _get_margin_correlations(self, type_ids: list[int]) -> tuple[dict[int, Any], str | None]:
        """(margin correlation cache entries by type_id, unavailable reason).

        The reason is None when the read succeeded, also with no rows. A DB
        error returns ({}, reason): the plan scores without the mineral-squeeze
        penalty and says so.
        """
        if not type_ids:
            return {}, None
        try:
            session = self._session_provider.app_session()
            try:
                from eve_online_industry_tracker.infrastructure.models import MarginCorrelationCacheModel
                rows = session.query(MarginCorrelationCacheModel).filter(
                    MarginCorrelationCacheModel.type_id.in_(type_ids)
                ).all()
                return {int(r.type_id): r for r in rows}, None
            finally:
                session.close()
        except SQLAlchemyError as exc:
            _warn_read_failed("_get_margin_correlations", exc)
            return {}, _db_read_unavailable("margin correlation", exc, _SCORED_WITHOUT_IT)

    def _get_trit_trend_7d(self) -> tuple[float | None, str | None]:
        """(Tritanium 7-day price trend %, unavailable reason), from market
        history (type_id=34, Jita region).

        Too little history is a successful read: (None, None), as before. A
        DB error is (None, reason).
        """
        try:
            from eve_online_industry_tracker.infrastructure.models import MarketHistoryModel
            session = self._session_provider.app_session()
            try:
                cutoff = (_now() - timedelta(days=14)).date().isoformat()
                rows = session.query(MarketHistoryModel).filter(
                    MarketHistoryModel.type_id == TRITANIUM_TYPE_ID,
                    MarketHistoryModel.region_id == JITA_REGION_ID,
                    MarketHistoryModel.date >= cutoff,
                ).order_by(MarketHistoryModel.date.desc()).limit(14).all()
            finally:
                session.close()
            prices = [float(r.close) for r in rows if r.close and float(r.close) > 0]
            if len(prices) < 8:
                return None, None
            recent_avg = sum(prices[:7]) / 7.0
            older_avg = sum(prices[7:]) / len(prices[7:])
            if older_avg <= 0:
                return None, None
            return (recent_avg - older_avg) / older_avg * 100.0, None
        except SQLAlchemyError as exc:
            _warn_read_failed("_get_trit_trend_7d", exc)
            return None, _db_read_unavailable("Tritanium 7-day price trend", exc, _SCORED_WITHOUT_IT)

    def _get_blueprint_data(
        self,
        overview_rows: list[dict[str, Any]],
        extra_blueprint_type_ids: Iterable[int] = (),
    ) -> dict[int, dict[str, Any]]:
        """Load blueprint SDE data for the overview rows' blueprints plus any extras.

        The row's blueprint type id is nested under
        manufacturing_job.blueprint_sde, so it is read through the shared
        accessor -- a top-level read found nothing and left this map empty.

        Also loads the T1 source blueprint of every invented (T2) blueprint in
        the set: the invention activity, and so the datacores, lives on the
        source, and the corp may invent from a BPC without owning that BPO.
        """
        from eve_online_industry_tracker.infrastructure.sde import blueprints as sde_blueprints
        bp_type_ids = {
            orow.get_blueprint_type_id(r) or 0 for r in overview_rows if isinstance(r, dict)
        }
        bp_type_ids.update(int(t or 0) for t in extra_blueprint_type_ids)
        bp_type_ids.discard(0)
        if not bp_type_ids:
            return {}
        # No outer error handler: empty blueprint data silently drops every
        # chain, research job and material from the plan, so a failed SDE
        # load fails the compute. Only the T1-source sub-lookup degrades.
        sde_session = self._session_provider.sde_session()
        try:
            try:
                sources = sde_blueprints.get_invention_source_blueprint_ids(
                    sde_session, bp_type_ids
                )
            except SQLAlchemyError:
                # A strict sub-feature: degrade to the blueprints we were asked
                # for; the shopping list then warns per invent action that
                # lacks its source.
                logger.warning(
                    "DailyPlannerService: T1 source blueprint lookup failed; "
                    "invention inputs for unowned T1 sources will be missing",
                    exc_info=True,
                )
                sources = {}
            bp_type_ids.update(sources.values())
            return sde_blueprints.get_blueprint_manufacturing_data(sde_session, "en", list(bp_type_ids))
        finally:
            sde_session.close()

    @staticmethod
    def _buyable_type_ids(
        overview_rows: list[dict[str, Any]],
        blueprint_data: dict[int, dict[str, Any]],
    ) -> set[int]:
        """Every type the shopping list can buy:

        - the SDE manufacturing materials of every blueprint in
          blueprint_data (the overview blueprints and the owned BPOs, so
          sub_manufacture is covered);
        - the SDE invention materials there, each row's chosen decryptor
          (manufacturing_job.invention_decryptor) and every row's expected
          invention inputs (manufacturing_job.expected_invention_materials);
        - each overview row's producer batch materials (the manufacture
          action's materials)."""
        type_ids: set[int] = set()
        for data in blueprint_data.values():
            for activity in ("manufacturing", "invention"):
                job = data.get(activity) if isinstance(data, dict) else None
                for mat in (job.get("materials") or []) if isinstance(job, dict) else []:
                    if isinstance(mat, dict) and int(mat.get("type_id") or 0) > 0:
                        type_ids.add(int(mat["type_id"]))
        for row in overview_rows:
            if not isinstance(row, dict):
                continue
            decryptor = orow.get_invention_decryptor(row)
            if decryptor is not None:
                type_ids.add(decryptor[0])
            # Every invention input the row's invent action buys (datacores,
            # decryptor): a source blueprint whose BPO is not owned is not in blueprint_data.
            # Nested sub-builds' inputs and the later-batch plan's too: material_reprice re-prices them all.
            mj = orow.get_manufacturing_job(row)
            plan = orow.get_invention_bpc_plan(row) or {}
            for lines in (mj.get("expected_invention_materials"), plan.get("per_attempt_materials")):
                for line in (lines.values() if isinstance(lines, dict) else []):
                    if isinstance(line, dict) and int(line.get("type_id") or 0) > 0:
                        type_ids.add(int(line["type_id"]))
            type_ids.update((orow.get_batch_materials(row) or {}).keys())
            # A sub-build's leaf materials: its blueprint need not be owned, so blueprint_data may lack it.
            for child in (mj.get("recursive_activity_breakdown") or {}).values():
                for leaf in (child.get("leaf_materials") or []) if isinstance(child, dict) else []:
                    if isinstance(leaf, dict) and int(leaf.get("type_id") or 0) > 0:
                        type_ids.add(int(leaf["type_id"]))
        return type_ids

    @staticmethod
    def _corp_bpo_free(
        bpo_assets_by_type_id: dict[int, list], busy_item_ids: set[int], *, top_level_type_ids: set[int],
        bpc_assets_by_type_id: dict[int, list] | None = None, blueprint_data: dict[int, Any] | None = None,
    ) -> Callable[[int, int, int], bool]:
        """Whether the planner can sub-build `quantity` of a component on a blueprint: a corp BPO of it in
        no running job, else free corp BPCs whose runs x output per run cover the quantity (ChainPlanner
        sub-builds only on corp blueprints, BPOs first; an unknown output per run counts as no cover), and
        the component is no overview row of its own (ChainPlanner never sub-builds a top-level build;
        today's builds are not known yet, so any row counts). A blueprint claimed later today for research,
        a copy or invention is not known yet either."""
        def _free(assets: list) -> list:
            return [a for a in assets or [] if owner_character_id(a) is None
                    and int(_get_attr(a, "item_id") or 0) not in busy_item_ids]

        def free(blueprint_type_id: int, component_type_id: int, quantity: int) -> bool:
            if int(component_type_id) in top_level_type_ids:
                return False
            if _free(bpo_assets_by_type_id.get(int(blueprint_type_id))):
                return True
            products = (((blueprint_data or {}).get(int(blueprint_type_id)) or {}).get("manufacturing") or {}).get("products")
            per_run = next((int(p.get("quantity") or 0) for p in products or []
                            if isinstance(p, dict) and int(p.get("type_id") or 0) == int(component_type_id)), 0)
            runs = sum(int(_get_attr(a, "blueprint_runs") or 0)
                       for a in _free((bpc_assets_by_type_id or {}).get(int(blueprint_type_id))))
            return per_run > 0 and runs * per_run >= int(quantity)
        return free

    def _blueprint_copy_flags(self, item_ids: set[int]) -> dict[int, bool]:
        """{item_id: is_blueprint_copy} from the character and corporation
        asset history, for the items whose flag is known. No error handler:
        a failed read fails the compute (fail loud)."""
        from eve_online_industry_tracker.infrastructure.models import (  # noqa: PLC0415
            CharacterAssetHistoryModel,
            CorporationAssetHistoryModel,
        )

        ids = sorted({int(i) for i in item_ids})
        out: dict[int, bool] = {}
        session = self._session_provider.app_session()
        try:
            for model in (CorporationAssetHistoryModel, CharacterAssetHistoryModel):
                rows = (
                    session.query(model.item_id, model.is_blueprint_copy)
                    .filter(model.item_id.in_(ids), model.is_blueprint_copy.isnot(None))
                    .all()
                )
                for item, is_copy in rows:
                    out.setdefault(int(item), bool(is_copy))
        finally:
            session.close()
        return out

    def _index_blueprint_assets(
        self, corp_assets: list[Any]
    ) -> tuple[dict[int, list[Any]], dict[int, list[Any]]]:
        """Separate corp assets into BPO and BPC indexes."""
        return index_blueprint_assets(corp_assets, self._meta_resolver)

    def _build_plan_items(
        self,
        plan_id: int,
        decisions: list[Any],
        market_depth_cache: dict[int, Any] | None = None,
        buy_best_prices: dict[int, float] | None = None,
    ) -> list[BuildPlanItemModel]:
        """Convert ItemDecision list to BuildPlanItemModel list.

        `snapshot_sell_price` is taken from the same market-depth entry that
        `_compute_snapshot_hash` reads (`spot_sell_price`), so the whole-plan
        hash and each item's per-item price describe the same observation.
        `snapshot_buy_price` is the best buy price the plan read
        (BuyBookLedger.best_price), None without a book or buyers.
        """
        market_depth_cache = market_depth_cache or {}
        buy_best_prices = buy_best_prices or {}
        items = []
        for d in decisions:
            items.append(BuildPlanItemModel(
                plan_id=plan_id,
                type_id=d.type_id,
                type_name=d.type_name,
                meta_group_id=d.meta_group_id,
                decision=d.decision,
                decision_reason=d.decision_reason,
                target_batches=None,
                priority_score=d.adjusted_score,
                isk_per_hour=d.isk_per_hour,
                margin_pct=d.margin_pct,
                days_of_supply_current=d.days_of_supply_current,
                pipeline_stage=d.pipeline_stage,
                bpo_investment_recommended=d.bpo_investment_recommended,
                bpo_market_price=d.bpo_market_price,
                break_even_days=d.break_even_days,
                projected_annual_savings=d.projected_annual_savings,
                bpo_analysis_skip_reason=d.bpo_analysis_skip_reason,
                # NULL, not the analyzer's 0.01 floor, when there was no signal:
                # market_depth_collector and feedback_processor read this column
                # and treat any number as a measured sell rate.
                effective_velocity=(
                    None if d.velocity_unknown_reason is not None else d.effective_velocity
                ),
                snapshot_sell_price=_spot_sell_price(market_depth_cache.get(d.type_id)),
                snapshot_buy_price=buy_best_prices.get(d.type_id),
                isk_per_hour_is_upper_bound=bool(getattr(d, "profit_is_upper_bound", False)),
                momentum_signal=d.momentum_signal,
            ))
        return items


    def _compute_freshness_score(
        self, plan: Any, plan_items: list[Any] | None = None
    ) -> tuple[float, int, int]:
        """Compare current spot prices to each item's snapshot price.

        Delegates the actual comparison to the pure `compute_freshness_stats`
        function; this method only wires up the repo-backed inputs (plan
        items and the current market depth) that function needs.

        Returns `(score, comparable, total)`. A 1.0 score by itself does not
        say whether nothing drifted or nothing was comparable (e.g. every
        item's `snapshot_sell_price` write silently broke) -- `comparable`
        is what tells those apart, so callers should surface it alongside
        the score rather than trusting 1.0 on its own.
        """
        snapshot_hash = getattr(plan, "market_snapshot_hash", None)
        if snapshot_hash is None:
            return 1.0, 0, len(plan_items) if plan_items is not None else 0

        try:
            if plan_items is None:
                plan_items = self._repo.get_plan_items(int(plan.id))
            if not plan_items:
                return 1.0, 0, 0

            hub = str(_adm(self._admin, "planner_market_hub"))
            type_ids = [int(i.type_id) for i in plan_items]
            market_depth = self._repo.get_market_depth(type_ids, hub)
            drift_threshold_pct = float(_adm(self._admin, "planner_price_drift_threshold_pct"))
            buy_prices = self._latest_buy_prices(
                [int(i.type_id) for i in plan_items if _get_attr(i, "snapshot_buy_price") is not None])

            return compute_freshness_stats(plan_items, market_depth, drift_threshold_pct, buy_prices)
        except (KeyError, TypeError, ValueError, AttributeError):
            logger.exception("DailyPlannerService: failed to compute freshness score")
            return 1.0, 0, len(plan_items) if plan_items is not None else 0

    def _latest_buy_prices(self, type_ids: list[int]) -> dict[int, float]:
        """The latest buy-book snapshot's best price per type; {} (not comparable) when the read fails."""
        if not type_ids:
            return {}
        session = self._session_provider.app_session()
        try:
            return market_buy_book_snapshots_repo.latest_best_prices(session, type_ids)
        except SQLAlchemyError as exc:
            _warn_read_failed("freshness/buy_book_snapshots", exc)
            return {}
        finally:
            session.close()

    def _compute_snapshot_hash(
        self,
        overview_rows: list[dict[str, Any]],
        market_depth_cache: dict[int, Any],
    ) -> str:
        """Compute SHA-256 hash of spot prices for staleness detection."""
        # Collect (type_id, spot_sell_price) pairs for build items
        pairs: list[tuple[int, float]] = []
        for row in overview_rows:
            type_id = int(row.get("type_id") or 0)
            if type_id <= 0:
                continue
            entry = market_depth_cache.get(type_id)
            if entry is None:
                continue
            price = _get_attr(entry, "spot_sell_price")
            if price is None:
                continue
            pairs.append((type_id, float(price)))

        # Sort by type_id ascending
        pairs.sort(key=lambda x: x[0])
        serialized = ",".join(f"{tid}:{price:.2f}" for tid, price in pairs)
        return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def _contract_violation_message(exc: PlannerInputError) -> str:
    """User-facing text for a PlannerInputError, shown in the status bar."""
    item = f"type_id={exc.type_id}" if exc.type_id is not None else "an unidentified item"
    return (
        f"Product overview row for {item} has an invalid '{exc.field}' ({exc.detail}). "
        "The planner cannot build a plan from incomplete market data — "
        "refresh the product overview and recompute."
    )


def _with_weights(item: dict[str, Any], w: Any) -> dict[str, Any]:
    """The plan item with its learning confidence tier and sample count (low / 0 without history)."""
    item["confidence_tier"] = str(w.confidence_tier) if w is not None else "low"
    item["sample_count"] = int(w.sample_count) if w is not None else 0
    return item


def _model_to_dict(model: Any) -> dict[str, Any]:
    """Convert SQLAlchemy model to plain dict."""
    if model is None:
        return {}
    result = {}
    for col in model.__table__.columns:
        val = getattr(model, col.name, None)
        if isinstance(val, datetime):
            val = val.isoformat()
        result[col.name] = val
    return result


def _asset_attr_bool(asset: Any, attr: str) -> bool:
    v = _get_attr(asset, attr)
    return bool(v) if v is not None else False


def busy_blueprint_item_ids(industry_jobs: list[Any]) -> set[int]:
    """The blueprint item_ids installed in these (active) industry jobs.

    EVE runs one job per blueprint. An installed blueprint normally drops
    out of the ESI assets, but the asset snapshot is cached longer than the
    jobs and can still list it, so the planner excludes these explicitly.
    """
    out: set[int] = set()
    for job in industry_jobs or []:
        value = job.get("blueprint_item_id") if isinstance(job, dict) else getattr(job, "blueprint_item_id", None)
        try:
            item_id = int(value) if value is not None else 0
        except (TypeError, ValueError):
            continue
        if item_id > 0:
            out.add(item_id)
    return out


def merge_blueprint_indexes(
    corp_index: tuple[dict[int, list[Any]], dict[int, list[Any]]],
    character_index: tuple[dict[int, list[Any]], dict[int, list[Any]]],
) -> tuple[dict[int, list[Any]], dict[int, list[Any]]]:
    """One (BPOs, BPCs) index, keyed by blueprint type_id: the corp's
    assets, then the pilots'.

    One item_id in both (a blueprint moved between
    a pilot's and the corp hangar while one snapshot is stale) is one
    blueprint: the pilot's entry is kept, as it is owner-bound (only that
    pilot can install it: the conservative reading), and a WARNING names
    the items. Without the dedupe the ledger would book it twice."""
    character_items = {
        int(_get_attr(a, "item_id") or 0)
        for index in character_index for assets in (index or {}).values() for a in assets
    }
    character_items.discard(0)
    dropped: set[int] = set()
    bpos: dict[int, list[Any]] = {}
    bpcs: dict[int, list[Any]] = {}
    for (index_bpos, index_bpcs), is_corp in ((corp_index, True), (character_index, False)):
        for target, source in ((bpos, index_bpos), (bpcs, index_bpcs)):
            for type_id, assets in (source or {}).items():
                for asset in assets:
                    item = int(_get_attr(asset, "item_id") or 0)
                    if is_corp and item in character_items:
                        dropped.add(item)
                        continue
                    target.setdefault(type_id, []).append(asset)
    if dropped:
        logger.warning(
            "DailyPlannerService: blueprint item(s) %s are in both the corp and a pilot's assets "
            "(a stale snapshot); planned once, as the pilot's (owner-bound)",
            ", ".join(str(i) for i in sorted(dropped)),
        )
    return bpos, bpcs


def index_blueprint_assets(
    corp_assets: list[Any], meta_resolver: Any
) -> tuple[dict[int, list[Any]], dict[int, list[Any]]]:
    """Split blueprint assets into (BPOs, BPCs), both keyed by blueprint type_id.

    Blueprint-ness comes from the SDE category — no asset column says it. A BPC
    is a blueprint with is_blueprint_copy=True; anything else blueprint-shaped is
    a BPO.
    """
    bpos: dict[int, list[Any]] = {}
    bpcs: dict[int, list[Any]] = {}

    # Pre-warm the resolver's cache with every distinct asset type_id in one batched
    # SDE query. Without this, TypeMetadataResolver._entry() self-heals a cache miss by
    # calling prefetch() for a single id, so is_blueprint() inside the per-asset loop
    # below would otherwise open one SDE session (with its metaGroups table reflection)
    # per distinct type_id -- hundreds of sessions for a live corp_assets table of thousands of rows in
    # this app's own database. prefetch() is idempotent (skips ids already cached or
    # already marked missing), so this is safe even if a caller already warmed it.
    type_ids = {int(_get_attr(a, "type_id") or 0) for a in corp_assets}
    meta_resolver.prefetch({t for t in type_ids if t > 0})

    for asset in corp_assets:
        type_id = int(_get_attr(asset, "type_id") or 0)
        if type_id <= 0 or not meta_resolver.is_blueprint(type_id):
            continue
        target = bpcs if _asset_attr_bool(asset, "is_blueprint_copy") else bpos
        target.setdefault(type_id, []).append(asset)
    return bpos, bpcs


#: Bound on repeated JSON decoding in _select_division_one_balance. Existing
#: `corporations.wallets`/`standings` rows are double-JSON-encoded (a
#: pre-fix bug in corporation.py's save path stored `json.dumps(...)` into a
#: column SQLAlchemy's JSON type already serializes), so a single decode can
#: still leave a str. A handful of iterations comfortably covers that and any
#: one-off re-encoding, without risking an infinite loop on adversarial input.
_MAX_WALLET_DECODE_ITERATIONS = 5


def _select_division_one_balance(wallets: Any) -> float | None:
    """Master wallet (division 1) balance from either ESI shape.

    `wallets` may arrive already decoded (list/dict), singly JSON-encoded
    (a str), or -- for existing double-encoded `corporations.wallets` rows --
    a JSON string of a JSON string. Decode repeatedly while the value is
    still a str, bounded by _MAX_WALLET_DECODE_ITERATIONS, so this is correct
    for both already-stored double-encoded rows and newly written
    single-encoded ones.

    Returns `None` whenever there is no parseable division-1 balance: the
    payload does not decode, decodes to neither a list nor a dict, has no
    division-1 entry, or has one whose balance `_parse_isk` cannot read.
    An entry whose `division` is not an integer is skipped, not raised.
    Only a balance that parses (including a real `"0"`) is a number.
    """
    import json as _json

    for _ in range(_MAX_WALLET_DECODE_ITERATIONS):
        if not isinstance(wallets, str):
            break
        try:
            wallets = _json.loads(wallets)
        except ValueError:
            return None

    if isinstance(wallets, list):
        for entry in wallets:
            if not isinstance(entry, dict):
                continue
            try:
                division = int(entry.get("division") or 0)
            except (TypeError, ValueError):
                continue
            if division == 1:
                return _parse_isk(entry.get("balance"))
    elif isinstance(wallets, dict):
        raw = wallets.get("1", wallets.get(1))
        if raw is not None:
            return _parse_isk(raw)
    return None


def _parse_isk(raw: Any) -> float | None:
    """Parse an ESI-shaped ISK balance (possibly a comma-grouped string).

    Returns `None` when `raw` cannot be parsed as a number, so a malformed
    balance is distinguishable from a genuine `0.0` balance -- unlike a
    plain `float(...) or 0.0` coercion, which would make the two look
    identical to every caller. `float()` also accepts "nan" and "inf";
    those are not balances either, so a non-finite result is `None` too.
    """
    try:
        value = float(str(raw).replace(",", ""))
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) else None


def _sales_tax_by_type(rows: Iterable[dict[str, Any]]) -> dict[int, float]:
    """{type: the overview row's own sales tax fraction}; a row without a readable gross and tax has none."""
    out: dict[int, float] = {}
    for row in rows:
        gross, tax = readable_number(row.get("gross_sale_value")), readable_number(row.get("sales_tax_amount"))
        if gross and gross > 0 and tax is not None and tax >= 0:
            out[int(row["type_id"])] = tax / gross
    return out


def _dropped_variants(
    all_rows: list[Any], kept_rows: list[dict[str, Any]],
) -> dict[int, list[dict[str, Any]]]:
    """{type_id: [overview rows of that product dedupe_by_type_id dropped]}:
    every dict row of a kept product that is not the kept row itself."""
    kept = {id(r) for r in kept_rows}
    kept_types = {int(r.get("type_id") or 0) for r in kept_rows if isinstance(r, dict)}
    out: dict[int, list[dict[str, Any]]] = {}
    for row in all_rows or []:
        if not isinstance(row, dict) or id(row) in kept:
            continue
        try:
            type_id = int(row.get("type_id") or 0)
        except (TypeError, ValueError):
            continue
        if type_id in kept_types:
            out.setdefault(type_id, []).append(row)
    return out
