"""Industry profiles are shared by every character, with one default for all
(the audit of 2026-11-24 had one default per character), and an overview's
decryptor choices land in its own cache dict (12)."""
from __future__ import annotations

from types import SimpleNamespace

from eve_online_industry_tracker.application.industry.service import IndustryService
from eve_online_industry_tracker.infrastructure.models import IndustryProfilesModel
from eve_online_industry_tracker.infrastructure.persistence import industry_profiles_repo as repo

from industry_service_fakes import _profile_service


def _defaults(app_session) -> set[int]:
    return {p.id for p in app_session.query(IndustryProfilesModel).filter(IndustryProfilesModel.is_default)}


def test_creating_a_default_profile_clears_the_old_default_of_every_character(app_session):
    first = repo.create(app_session, {"character_id": 7, "profile_name": "Raitaru", "is_default": True})
    other = repo.create(app_session, {"character_id": 8, "profile_name": "Other", "is_default": True})
    assert _defaults(app_session) == {other}
    assert first not in _defaults(app_session)


def test_updating_a_profile_to_default_clears_the_default_of_every_character(app_session):
    first = repo.create(app_session, {"character_id": 7, "profile_name": "Raitaru", "is_default": True})
    other = repo.create(app_session, {"character_id": 8, "profile_name": "Ono", "is_default": False})
    repo.update(app_session, other, {"is_default": True})
    assert _defaults(app_session) == {other}


def test_every_character_lists_every_profile(app_session):
    raitaru = repo.create(app_session, {"character_id": 7, "profile_name": "Raitaru"})
    ono = repo.create(app_session, {"character_id": 8, "profile_name": "Ono"})
    assert [p.id for p in repo.list_all(app_session)] == [raitaru, ono]


def test_a_character_resolves_a_profile_another_character_created(app_session):
    svc, profile_id = _profile_service(app_session)  # created by character 90000001
    payload = svc._resolve_industry_profile_context(character_id=12345, industry_profile_id=profile_id)
    assert payload["id"] == profile_id


def test_a_character_without_own_profiles_gets_the_shared_default(app_session):
    svc, profile_id = _profile_service(app_session)  # the default, created by character 90000001
    payload = svc._resolve_industry_profile_context(character_id=12345, industry_profile_id=None)
    assert payload["id"] == profile_id


def test_the_profile_list_is_the_same_for_every_character(app_session):
    svc, profile_id = _profile_service(app_session)
    assert [p["id"] for p in svc.industry_profiles(character_id=12345)] == [profile_id]


def test_decryptor_choices_go_into_the_runs_own_cache_dict():
    state = SimpleNamespace(_overview_result_cache={"hash": "newer run"})
    service = IndustryService(state=state, sessions=None)
    mine = {"hash": "this run"}
    service.publish_decryptor_choices({}, cache=mine)
    assert "decryptor_by_blueprint_type_id" in mine
    assert "decryptor_by_blueprint_type_id" not in state._overview_result_cache
