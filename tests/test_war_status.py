"""War status from ESI notifications: parsing, active/pending wars, and an unknown status on a missing scope. Fake ids."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from eve_online_industry_tracker.application.corporations.corporation import Corporation
from eve_online_industry_tracker.application.corporations.war_status import (
    active_wars,
    parse_structure_alerts,
    parse_war_ids,
    war_live_at,
)
from eve_online_industry_tracker.infrastructure.esi_client import EsiRequestError
from eve_online_industry_tracker.infrastructure.models import CorporationModel, CorporationWarModel

NOW = datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc)
CORP, ALLIANCE = 98000001, 99000001


def _iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _war(war_id=1, *, aggressor_corp=98000002, defender_corp=CORP, defender_alliance=None, started=NOW - timedelta(hours=2), finished=None):
    return {
        "war_id": war_id,
        "aggressor_corporation_id": aggressor_corp, "aggressor_alliance_id": None, "aggressor_name": "Black Flag",
        "defender_corporation_id": defender_corp, "defender_alliance_id": defender_alliance, "defender_name": "Us",
        "declared": _iso(NOW - timedelta(hours=26)), "started": _iso(started) if started else None,
        "finished": _iso(finished) if finished else None, "allies_json": [],
    }


def test_war_ids_are_parsed_from_war_notifications_only() -> None:
    notifications = [
        {"notification_id": 1, "type": "CorpWarDeclaredV2Msg", "text": "againstID: 98000001\ndeclaredByID: 98000002\nwarID: 777\n"},
        {"notification_id": 2, "type": "WarAdopted", "text": "warId: 778\n"},
        {"notification_id": 3, "type": "StructureUnderAttack", "text": "structureID: 1035000000001\nwarID: 999\n"},
        {"notification_id": 4, "type": "CorpWarDeclaredMsg", "text": "not: [valid yaml"},
        {"notification_id": 5, "type": "WarDeclared", "text": None},
    ]
    assert parse_war_ids(notifications) == {777, 778}


def test_a_finished_war_is_not_active() -> None:
    wars = [_war(finished=NOW - timedelta(hours=1))]
    assert active_wars(wars, corporation_id=CORP, alliance_id=None, now=NOW) == []
    assert war_live_at(wars, corporation_id=CORP, alliance_id=None, now=NOW) is None


def test_a_war_against_the_alliance_counts() -> None:
    wars = [_war(defender_corp=None, defender_alliance=ALLIANCE)]
    [war] = active_wars(wars, corporation_id=CORP, alliance_id=ALLIANCE, now=NOW)
    assert war["role"] == "defender"
    assert war["opponent_name"] == "Black Flag"
    assert war["pending"] is False
    assert active_wars(wars, corporation_id=CORP, alliance_id=None, now=NOW) == []


def test_a_war_whose_start_is_in_the_future_is_pending() -> None:
    wars = [_war(started=NOW + timedelta(hours=16)), _war(2, started=NOW + timedelta(hours=30))]
    result = active_wars(wars, corporation_id=CORP, alliance_id=None, now=NOW)
    assert [w["pending"] for w in result] == [True, True]
    assert war_live_at(wars, corporation_id=CORP, alliance_id=None, now=NOW) == NOW + timedelta(hours=16)


def test_structure_alerts_are_parsed_with_their_structure_id() -> None:
    notifications = [
        {"notification_id": 10, "type": "StructureLostShields", "timestamp": "2026-12-21T10:00:00Z",
         "text": "structureID: 1035000000001\nsolarsystemID: 30000142\n"},
        {"notification_id": 11, "type": "StructureFuelAlert", "timestamp": "2026-12-21T11:00:00Z",
         "text": "structureId: 1035000000002\n"},
        {"notification_id": 12, "type": "CorpWarDeclaredV2Msg", "timestamp": "2026-12-21T11:00:00Z", "text": "warID: 1\n"},
    ]
    alerts = parse_structure_alerts(notifications)
    assert [(a["notification_id"], a["structure_id"], a["type"]) for a in alerts] == [
        (10, 1035000000001, "StructureLostShields"),
        (11, 1035000000002, "StructureFuelAlert"),
    ]
    assert alerts[0]["text"]["solarsystemID"] == 30000142


class _ForbiddenEsi:
    def __init__(self, raises: bool) -> None:
        self.raises = raises

    def esi_get(self, endpoint, **kwargs):
        if self.raises:
            raise EsiRequestError(f"ESI GET 403: {endpoint}")
        return None  # what the real client returns on a 403


@pytest.mark.parametrize("raises", [True, False])
def test_missing_notifications_scope_gives_an_unknown_reason_not_no_war(app_session, raises) -> None:
    app_session.add(CorporationModel(corporation_id=CORP, corporation_name="Us"))
    app_session.commit()
    corp = object.__new__(Corporation)
    corp.corporation_id, corp.corporation_name, corp.alliance_id = CORP, "Us", None
    corp.war_status_unknown_reason, corp.wars_refreshed_at = None, None
    corp._db_app = SimpleNamespace(session=app_session)
    corp._default_esi_character = SimpleNamespace(character_id=1, character_name="Director", _esi_client=_ForbiddenEsi(raises))

    corp.refresh_wars()  # never raises

    assert corp.war_status_unknown_reason
    assert "esi-characters.read_notifications.v1" in corp.war_status_unknown_reason or "403" in corp.war_status_unknown_reason
    stored = app_session.query(CorporationModel).filter_by(corporation_id=CORP).one()
    assert stored.war_status_unknown_reason == corp.war_status_unknown_reason
    assert app_session.query(CorporationWarModel).count() == 0


class _WarEsi:
    """Notifications name war 777 (ours, against the alliance) and 778 (finished); 779 fails."""

    def __init__(self) -> None:
        self.calls = []

    def esi_get(self, endpoint, **kwargs):
        self.calls.append(endpoint)
        if endpoint.endswith("/notifications"):
            return [
                {"notification_id": 1, "type": "AllWarDeclaredMsg", "timestamp": "2026-12-21T04:00:00Z", "text": "warID: 777\n"},
                {"notification_id": 2, "type": "WarRetractedByConcord", "timestamp": "2026-12-20T04:00:00Z", "text": "warID: 778\n"},
                {"notification_id": 3, "type": "CorpWarDeclaredV2Msg", "timestamp": "2026-12-20T04:00:00Z", "text": "warID: 779\n"},
                {"notification_id": 4, "type": "StructureUnderAttack", "timestamp": "2026-12-21T05:00:00Z", "text": "structureID: 1035000000001\n"},
            ]
        if endpoint == "/wars/777":
            return {"id": 777, "declared": "2026-12-21T04:00:00Z", "started": "2026-12-22T04:00:00Z", "mutual": False,
                    "open_for_allies": True, "aggressor": {"corporation_id": 98000002, "isk_destroyed": 0.0},
                    "defender": {"alliance_id": ALLIANCE, "isk_destroyed": 0.0}, "allies": []}
        if endpoint == "/wars/778":
            return {"id": 778, "declared": "2026-11-01T00:00:00Z", "started": "2026-11-02T00:00:00Z",
                    "finished": "2026-12-01T00:00:00Z", "aggressor": {"corporation_id": 98000003}, "defender": {"corporation_id": CORP}}
        raise EsiRequestError(f"ESI GET 500: {endpoint}")


def test_refresh_wars_stores_wars_alerts_and_names_a_war_it_could_not_read(app_session) -> None:
    app_session.add(CorporationModel(corporation_id=CORP, corporation_name="Us"))
    app_session.commit()
    corp = object.__new__(Corporation)
    corp.corporation_id, corp.corporation_name, corp.alliance_id = CORP, "Us", ALLIANCE
    corp._db_app = SimpleNamespace(session=app_session)
    names = {98000002: "Black Flag", ALLIANCE: "Our Alliance", 98000003: "Old Foe", CORP: "Us"}
    corp._default_esi_character = SimpleNamespace(
        character_id=1, character_name="Director", _esi_client=_WarEsi(),
        esi_service=SimpleNamespace(resolve_universe_names=lambda ids: {i: names[i] for i in ids}),
    )

    corp.refresh_wars()
    corp.refresh_wars()  # idempotent: no duplicate wars or alerts

    wars = corp._stored_wars()
    assert sorted((w["war_id"], w["role"], w["aggressor_name"], w["defender_name"]) for w in wars) == [
        (777, "defender", "Black Flag", "Our Alliance"), (778, "defender", "Old Foe", "Us"),
    ]
    [active] = active_wars(wars, corporation_id=CORP, alliance_id=ALLIANCE, now=NOW)
    assert (active["war_id"], active["pending"]) == (777, True)
    assert corp.war_status_unknown_reason == "war(s) 779 could not be read"
    assert [(a["structure_id"], a["type"]) for a in corp._recent_structure_alerts()] == [(1035000000001, "StructureUnderAttack")]
