from __future__ import annotations

import logging
import threading

from flask_app.deps import get_state
from flask_app.state import AppState
from flask_app.background_jobs import register_thread, stop_background_jobs
from flask_app.settings import (
    public_structures_startup_scan_batch_size,
    public_structures_startup_scan_enabled,
    public_structures_esi_request_timeout_seconds,
    public_structures_startup_scan_max_workers,
    public_structures_startup_scan_pause_seconds,
    public_structures_startup_scan_scan_cap,
    public_structures_startup_scan_time_budget_seconds,
)

# App initialization imports
from utils.app_init import (
    load_config,
    init_db_managers,
    init_char_manager,
    init_corp_manager,
    _user_friendly_error,
)

from eve_online_industry_tracker.application.characters.asset_provenance import set_realized_invention_inputs_provider
from eve_online_industry_tracker.application.characters.character_manager import CharacterRefreshError
from eve_online_industry_tracker.application.corporations.corporation_manager import CorporationRefreshError
from eve_online_industry_tracker.application.industry.job_manager import IndustryJobManager
from eve_online_industry_tracker.application.industry.service import IndustryService
from eve_online_industry_tracker.infrastructure.esi_client import ESIClient
from eve_online_industry_tracker.infrastructure.esi_service import ESIService
from eve_online_industry_tracker.config.admin_settings import AdminSettingsManager

from eve_online_industry_tracker.infrastructure.public_structures_cache_service import trigger_global_public_structures_scan


def _register_thread(app_state: AppState, name: str, thread: threading.Thread) -> None:
    register_thread(app_state, name, thread)


def check_sde_industry_data(state) -> None:
    """Check the SDE for what the app reads (types.packagedVolume, CCP's
    industry tables, compressibleTypes and typeDogma for the ore calculator,
    industryActivities for the activity names) and configure the loaders of
    the cached SDE data (infrastructure.sde.industry, .ore, .activities),
    then load them.

    An SDE imported without them is not fatal for startup (characters and
    assets still load), but every problem is logged as an ERROR and kept in
    state.sde_warnings, which /health lists and re-checks (the warning goes
    once a live re-import makes the data load), each naming the re-import.
    The calculations that need the missing data raise until then."""
    from eve_online_industry_tracker.infrastructure.sde import activities as sde_activities
    from eve_online_industry_tracker.infrastructure.sde import industry as sde_industry
    from eve_online_industry_tracker.infrastructure.sde import ore as sde_ore

    def loader(load):
        def run():
            session = state.db_sde.Session()
            try:
                return load(session)
            finally:
                session.close()
        return run

    sde_industry.configure_industry_data_loader(loader(sde_industry.load_industry_data))
    sde_ore.configure_ore_data_loader(loader(sde_ore.load_ore_data))
    sde_activities.configure_industry_activities_loader(loader(sde_activities.load_industry_activities))
    session = state.db_sde.Session()
    try:
        problems = sde_industry.sde_schema_problems(session)
        for problem in problems:
            logging.error("SDE check: %s", problem)
        # Loads every dataset whose tables are there; a failure is logged as an ERROR.
        problems = sde_industry.sde_health_problems(session)
    finally:
        session.close()
    state.sde_warnings = list(problems)


def initialize_application(app_state: AppState | None = None, *, refresh_metadata: bool = True) -> None:
    """Perform heavy initialization.

    Runs DB + ESI refreshes, then wires up adapters.
    """
    state = app_state or get_state()
    try:
        if getattr(state, "shutdown_event", None) is not None and state.shutdown_event.is_set():
            state.init_state = "Shutdown"
            return

        state.init_state = "Starting Initialization"

        logging.info("Loading config...")
        state.init_state = "Loading Config"
        state.cfg_manager = load_config()

        logging.info("Loading admin settings...")
        from config.paths import admin_settings_path
        state.admin_settings = AdminSettingsManager(admin_settings_path())
        # The admin ESI settings apply from the first ESI request (the startup
        # refresh below), not only after it: the error limiter is a
        # module-level singleton, and a service kept from an earlier
        # initialisation is re-wired too.
        from eve_online_industry_tracker.infrastructure.esi_client import _ESI_ERROR_LIMITER
        _ESI_ERROR_LIMITER._admin_settings = state.admin_settings
        if getattr(state, "esi_service", None) is not None:
            state.esi_service._admin_settings = state.admin_settings

        if getattr(state, "shutdown_event", None) is not None and state.shutdown_event.is_set():
            state.init_state = "Shutdown"
            return

        logging.info("Initializing databases...")
        state.init_state = "Initializing Databases"
        state.db_oauth, state.db_app, state.db_sde = init_db_managers(
            state.cfg_manager,
            refresh_metadata=refresh_metadata,
        )
        check_sde_industry_data(state)

        if getattr(state, "shutdown_event", None) is not None and state.shutdown_event.is_set():
            state.init_state = "Shutdown"
            return

        logging.info("Initializing characters...")
        state.init_state = "Initializing Characters"
        state.char_manager = init_char_manager(
            state.cfg_manager, state.db_oauth, state.db_app, state.db_sde,
            admin_settings=state.admin_settings,
        )
        # A configured character that could not be initialised is named, not only logged.
        state.init_warnings.extend(
            f"Character initialisation failed: {message}" for message in getattr(state.char_manager, "init_errors", None) or []
        )
        from eve_online_industry_tracker.application.characters import roster_seed
        state.init_warnings.extend(
            f"{name} was not in secret.json but has a login; delete it in Admin → Manage Characters if unwanted"
            for name in roster_seed.LAST_SEED_UNCONFIGURED
        )
        # The realized invention estimate (job cost snapshots, refreshed below)
        # sizes inventions with the producer's inputs.
        set_realized_invention_inputs_provider(lambda: IndustryService(state=state).realized_invention_inputs())
        try:
            state.char_manager.refresh_all()
        except CharacterRefreshError as e:
            # Every character was refreshed but these; one line each.
            for name, message in e.errors.items():
                state.init_warnings.append(f"Character refresh failed for {name}: {message}")
            logging.warning("Character refresh failed for %d character(s); startup continues: %s",
                            len(e.errors), ", ".join(e.errors))
        except Exception as e:
            state.init_warnings.append(f"Character refresh failed: {e}")
            friendly = _user_friendly_error(e)
            if friendly:
                logging.warning("Character refresh warning (startup continues):\n  %s", friendly.replace("\n", "\n  "))
            else:
                logging.warning("Character refresh failed; continuing startup: %s", e, exc_info=True)

        if getattr(state, "shutdown_event", None) is not None and state.shutdown_event.is_set():
            state.init_state = "Shutdown"
            return

        logging.info("Initializing corporations...")
        state.init_state = "Initializing Corporations"
        state.corp_manager = init_corp_manager(
            state.cfg_manager,
            state.db_oauth,
            state.db_app,
            state.db_sde,
            state.char_manager,
        )
        # A director's corporation that could not be initialised is named, not only logged.
        state.init_warnings.extend(
            f"Corporation initialisation failed: {message}" for message in getattr(state.corp_manager, "init_errors", None) or []
        )
        try:
            state.corp_manager.refresh_all()
        except CorporationRefreshError as e:
            # Every corporation was refreshed but these; one line each.
            for name, message in e.errors.items():
                state.init_warnings.append(f"Corporation refresh failed for {name}: {message}")
            logging.warning("Corporation refresh failed for %d corporation(s); startup continues: %s",
                            len(e.errors), ", ".join(e.errors))
        except Exception as e:
            state.init_warnings.append(f"Corporation refresh failed: {e}")
            friendly = _user_friendly_error(e)
            if friendly:
                logging.warning("Corporation refresh warning (startup continues):\n  %s", friendly.replace("\n", "\n  "))
            else:
                logging.warning("Corporation refresh failed; continuing startup: %s", e, exc_info=True)

        if getattr(state, "shutdown_event", None) is not None and state.shutdown_event.is_set():
            state.init_state = "Shutdown"
            return

        logging.info("Initializing data adapters...")
        state.init_state = "Initializing Data Adapters"
        main_character = state.char_manager.get_main_character()
        # No main character: a public client, and no background job (they all need a login).
        client = main_character.esi_client if main_character else ESIClient(
            state.cfg_manager, state.db_oauth, "", False, False, load_tokens=False)
        state.esi_service = ESIService(client, admin_settings=state.admin_settings)

        state.industry_job_manager = IndustryJobManager(state=state)
        if main_character is not None:
            state.industry_job_manager.start()
        # Adapters no longer keep module-level globals; they read from state + request-scoped sessions.

        # Start background global scan to populate public_structures. This is best-effort and
        # bounded by conservative limits so it doesn't block readiness.
        if main_character is not None and public_structures_startup_scan_enabled():
            trigger_global_public_structures_scan(
                state=state,
                scan_cap=public_structures_startup_scan_scan_cap(),
                max_workers=public_structures_startup_scan_max_workers(),
                time_budget_seconds=float(public_structures_startup_scan_time_budget_seconds()),
                batch_size=public_structures_startup_scan_batch_size(),
                pause_seconds=float(public_structures_startup_scan_pause_seconds()),
                request_timeout_seconds=float(public_structures_esi_request_timeout_seconds()),
            )

        # Instantiate DailyPlannerService and attach to state
        from eve_online_industry_tracker.application.daily_planner.service import DailyPlannerService
        from eve_online_industry_tracker.infrastructure.persistence.daily_planner_repo import DailyPlannerRepository
        from eve_online_industry_tracker.application.industry.service import IndustryService as _IndustryService
        from eve_online_industry_tracker.application.corporations.service import CorporationsService as _CorporationsService
        from eve_online_industry_tracker.application.characters.service import CharactersService as _CharactersService
        from eve_online_industry_tracker.application.industry.sales_history_service import SalesHistoryService as _SalesHistoryService
        from eve_online_industry_tracker.application.market_pricing.service import MarketPricingService as _MarketPricingService
        from eve_online_industry_tracker.infrastructure.session_provider import StateSessionProvider

        _session_provider = StateSessionProvider(state=state)
        state.daily_planner_service = DailyPlannerService(
            industry_service=_IndustryService(state=state),
            corporations_service=_CorporationsService(state=state),
            characters_service=_CharactersService(state=state),
            sales_history_service=_SalesHistoryService(state=state),
            market_pricing_service=_MarketPricingService(state=state),
            repo=DailyPlannerRepository(session_provider=_session_provider),
            admin_settings=state.admin_settings,
            session_provider=_session_provider,
            state=state,
        )

        # Start MarketIntelligenceJob daemon thread
        from eve_online_industry_tracker.application.market_intelligence.job import MarketIntelligenceJob
        _mij = MarketIntelligenceJob(state=state)
        if main_character is not None:
            _mij.start()
        state._market_intelligence_job = _mij

        chars_initialized = len(state.char_manager._character_list)
        corps_initialized = len(state.corp_manager._corporation_ids)
        logging.info("All done. Characters: %s, Corporations: %s", chars_initialized, corps_initialized)

        state.init_state = "Ready"
        state.init_error = None
    except Exception as e:
        state.init_error = str(e)
        friendly = _user_friendly_error(e)
        if friendly:
            logging.error(
                "Initialization failed at '%s':\n  %s",
                state.init_state,
                friendly.replace("\n", "\n  "),
            )
        else:
            logging.error("Failed to initialize application: %s", e, exc_info=True)
        state.init_state = f"Initialization Failed at step: {state.init_state}"


def start_background_initialization(app_state: AppState | None = None, *, refresh_metadata: bool = True) -> None:
    """Start initialization in a background thread (idempotent)."""
    state = app_state or get_state()
    if getattr(state, "shutdown_event", None) is not None and state.shutdown_event.is_set():
        return

    with state.init_lock:
        if state.init_started:
            return
        state.init_started = True

    t = threading.Thread(
        target=initialize_application,
        kwargs={"app_state": state, "refresh_metadata": refresh_metadata},
        daemon=True,
        name="app-initializer",
    )
    _register_thread(state, "app-initializer", t)
    t.start()


def require_ready(app_state: AppState | None = None) -> None:
    s = app_state or get_state()
    if s.init_state != "Ready":
        raise RuntimeError(f"Application not ready: {s.init_state}")


def require_sde_ready(app_state: AppState | None = None) -> None:
    s = app_state or get_state()
    if getattr(s, "db_sde", None) is None:
        raise RuntimeError("SDE DB not initialized")
