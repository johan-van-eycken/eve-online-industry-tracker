"""refresh_structures drops stored structures ESI no longer returns (destroyed or unanchored)."""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import scoped_session, sessionmaker

from eve_online_industry_tracker.application.corporations.corporation import Corporation
from eve_online_industry_tracker.infrastructure.models import CorporationStructuresModel


@pytest.fixture
def session():
    engine = create_engine("sqlite://")
    CorporationStructuresModel.__table__.create(engine)
    s = scoped_session(sessionmaker(bind=engine))
    yield s
    s.remove()


def _corp(session, esi_result):
    corp = Corporation.__new__(Corporation)
    corp.corporation_id = 1
    corp.corporation_name = "Our Corp"
    corp._db_app = SimpleNamespace(session=session)
    corp._default_esi_character = SimpleNamespace(_esi_client=SimpleNamespace(esi_get=lambda *a, **k: esi_result))
    return corp


def _stored(session, structure_id, corporation_id=1):
    session.add(CorporationStructuresModel(corporation_id=corporation_id, structure_id=structure_id,
                                           structure_name=f"S{structure_id}", state="armor_reinforce"))
    session.commit()


def test_a_structure_esi_no_longer_returns_is_removed(session):
    _stored(session, 10)
    _stored(session, 20, corporation_id=2)  # another corp's structure stays
    _corp(session, []).refresh_structures()
    assert [s.structure_id for s in session.query(CorporationStructuresModel).all()] == [20]


def test_a_failed_read_keeps_the_stored_structures(session):
    _stored(session, 10)
    with pytest.raises(Exception):
        _corp(session, None).refresh_structures()
    assert [s.structure_id for s in session.query(CorporationStructuresModel).all()] == [10]
