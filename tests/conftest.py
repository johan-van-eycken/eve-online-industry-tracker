from __future__ import annotations

import os
import sys

import pytest
from sqlalchemy import Column, Integer, JSON, MetaData, String, Table, create_engine
from sqlalchemy.orm import Session, sessionmaker

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

from eve_online_industry_tracker.infrastructure.models import BaseApp, BaseSde  # noqa: E402
from eve_online_industry_tracker.infrastructure.persistence.daily_planner_repo import (  # noqa: E402
    DailyPlannerRepository,
)
from sde_industry_fakes import (  # noqa: E402
    LOCAL_SDE, LOCAL_SDE_MISSING, OVERVIEW_FIXTURE, OVERVIEW_FIXTURE_MISSING,
)

# The git-ignored local data some tests read: marker -> (path, skip reason).
_LOCAL_DATA = {
    "needs_local_sde": (LOCAL_SDE, LOCAL_SDE_MISSING),
    "needs_overview_fixture": (OVERVIEW_FIXTURE, OVERVIEW_FIXTURE_MISSING),
}


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item):
    for marker, (path, reason) in _LOCAL_DATA.items():
        if item.get_closest_marker(marker) and not os.path.exists(path):
            pytest.skip(reason)


@pytest.fixture(autouse=True)
def restore_product_prices():
    """industry_service_fakes._build_service stubs MarketPricingService.product_prices on the class."""
    from eve_online_industry_tracker.application.market_pricing.service import MarketPricingService
    original = MarketPricingService.product_prices
    yield
    MarketPricingService.product_prices = original


@pytest.fixture(autouse=True)
def fake_sde_industry_data():
    """The SDE data the app reads through a process-wide cache, installed for
    every test from the small fake tables in tests/sde_industry_fakes.py:
    the industry tables (rig target filters, assembly lines;
    infrastructure.sde.industry), the ore compression and reprocessing skills
    (infrastructure.sde.ore) and the industry activities
    (infrastructure.sde.activities). A test that needs them missing calls
    industry.reset_industry_data(), ore.reset_ore_data() or
    activities.reset_industry_activities()."""
    from sde_industry_fakes import fake_industry_activities, fake_industry_data, fake_ore_data

    from eve_online_industry_tracker.infrastructure.sde import activities, industry, ore

    data = fake_industry_data()
    industry.install_industry_data(data)
    ore.install_ore_data(fake_ore_data())
    activities.install_industry_activities(fake_industry_activities())
    try:
        yield data
    finally:
        industry.reset_industry_data()
        ore.reset_ore_data()
        activities.reset_industry_activities()


@pytest.fixture()
def app_engine():
    engine = create_engine("sqlite://", future=True)
    BaseApp.metadata.create_all(engine)
    try:
        yield engine
    finally:
        engine.dispose()


@pytest.fixture()
def app_session(app_engine) -> Session:
    factory = sessionmaker(bind=app_engine, future=True)
    session = factory()
    try:
        yield session
    finally:
        session.close()


@pytest.fixture()
def sde_engine():
    """A separate in-memory engine with the SDE schema (empty tables).

    TypeMetadataResolver.prefetch() runs real ORM queries (session.query(Types),
    a Table("metaGroups", ..., autoload_with=bind) reflection, etc.) against
    whatever session sde_session() hands back. Reusing app_engine would make
    those queries raise "no such table" -- prefetch() has no swallowing
    try/except, so that propagates and breaks any test that calls
    _build_input_rows(). Creating the real (if empty) SDE schema instead lets
    prefetch's queries succeed and simply find nothing, which the contract
    already treats as legitimate optional data (meta_group_id/category_id ->
    None, is_blueprint() -> False).

    `metaGroups` is deliberately NOT part of BaseSde.metadata: get_type_data
    (infrastructure/sde/types.py) reaches it via raw reflection --
    `Table("metaGroups", MetaData(), autoload_with=bind)` -- not an ORM model,
    so `BaseSde.metadata.create_all()` never creates it. That is harmless only
    while `Types` is empty: `get_type_data` guards the reflection behind
    `if meta_group_ids:`, so no query ever touches `metaGroups` with zero
    `Types` rows. The first caller that inserts a real `Types` row with a
    non-null `metaGroupID` (a legitimate use of this same fixture -- see
    test_type_metadata.py's real-schema test) hits the reflection and would
    get `NoSuchTableError: metaGroups` with no swallowing try/except to hide
    it. Create the table explicitly, with exactly the columns get_type_data
    selects (id, color, name, iconID), so that path works too.
    """
    engine = create_engine("sqlite://", future=True)
    BaseSde.metadata.create_all(engine)
    meta = MetaData()
    Table(
        "metaGroups",
        meta,
        Column("id", Integer, primary_key=True),
        Column("color", String, nullable=True),
        Column("name", JSON, nullable=True),
        Column("iconID", Integer, nullable=True),
    )
    meta.create_all(engine)
    try:
        yield engine
    finally:
        engine.dispose()


class _EngineSessionProvider:
    """Session provider that mirrors production's StateSessionProvider.

    Each app_session()/sde_session() call returns a fresh Session bound to
    the relevant shared in-memory engine, and close() is real. sqlite://
    in-memory engines use SingletonThreadPool, so every session shares the
    one underlying connection and sees the same schema and committed data --
    there is no need to keep a single Session alive across calls to get that.
    """

    def __init__(self, engine, sde_engine=None) -> None:
        self._factory = sessionmaker(bind=engine, future=True)
        self._sde_factory = sessionmaker(bind=sde_engine, future=True) if sde_engine is not None else None
        self._opened: list[Session] = []

    def app_session(self) -> Session:
        return self._track(self._factory())

    def sde_session(self) -> Session:
        if self._sde_factory is None:
            raise RuntimeError("session_provider has no sde_engine configured")
        return self._track(self._sde_factory())

    def _track(self, session: Session) -> Session:
        self._opened.append(session)
        return session

    def close_all(self) -> None:
        """Close what a test left open, before its engines are disposed."""
        for session in self._opened:
            session.close()


@pytest.fixture()
def session_provider(app_engine, sde_engine):
    provider = _EngineSessionProvider(app_engine, sde_engine)
    yield provider
    provider.close_all()


@pytest.fixture()
def planner_repo(session_provider) -> DailyPlannerRepository:
    return DailyPlannerRepository(session_provider=session_provider)
