"""War status from ESI notifications: parsing, active/pending wars, and an unknown status on a missing scope. Fake ids."""
import sqlite3
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy.exc import OperationalError

from eve_online_industry_tracker.application.corporations.corporation import Corporation
from eve_online_industry_tracker.application.corporations.war_status import (
    active_wars,
    parse_structure_alerts,
    synthetic_war_id,
    war_live_at,
    wars_from_notifications,
    wars_without_end_reason,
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


def _filetime(dt: datetime) -> int:
    return int((dt.timestamp() + 11644473600) * 10_000_000)


def _declared(ts: datetime, *, against=ALLIANCE, by=98000002, extra="delayHours: 24\n", kind="CorpWarDeclaredV2", nid=1):
    """Real-shaped: ESI war notifications carry no war id."""
    return {"notification_id": nid, "type": kind, "timestamp": _iso(ts),
            "text": f"againstID: {against}\ncost: 100000000\ndeclaredByID: {by}\n{extra}hostileState: 0\n"}


def test_a_declaration_against_the_alliance_builds_a_pending_war() -> None:
    wars, ends, unreadable = wars_from_notifications([_declared(NOW - timedelta(hours=8))], alliance_id=ALLIANCE)
    assert (ends, unreadable) == ([], set())
    [war] = wars
    assert war["war_id"] < 0  # synthetic until matched to a real /wars id
    assert (war["aggressor_corporation_id"], war["defender_alliance_id"]) == (98000002, ALLIANCE)
    [active] = active_wars(wars, corporation_id=CORP, alliance_id=ALLIANCE, now=NOW)
    assert (active["role"], active["pending"], active["live_at"]) == ("defender", True, NOW + timedelta(hours=16))


def test_time_started_is_read_as_a_filetime() -> None:
    started = NOW + timedelta(hours=3)
    wars, _, _ = wars_from_notifications(
        [_declared(NOW - timedelta(hours=21), extra=f"timeStarted: {_filetime(started)}\n")], alliance_id=ALLIANCE)
    assert war_live_at(wars, corporation_id=CORP, alliance_id=ALLIANCE, now=NOW) == started


def test_a_retraction_by_concord_ends_the_war() -> None:
    ended = NOW - timedelta(hours=1)
    notifications = [
        _declared(NOW - timedelta(days=3)),
        {"notification_id": 2, "type": "WarRetractedByConcord", "timestamp": _iso(NOW - timedelta(hours=2)),
         "text": f"againstID: {ALLIANCE}\ndeclaredByID: 98000002\nendDate: {_filetime(ended)}\n"},
    ]
    wars, ends, _ = wars_from_notifications(notifications, alliance_id=ALLIANCE)
    assert wars[0]["finished"] == _iso(ended)
    assert active_wars(wars, corporation_id=CORP, alliance_id=ALLIANCE, now=NOW) == []


def test_an_unreadable_war_notification_is_reported() -> None:
    notifications = [
        {"notification_id": 1, "type": "CorpWarDeclaredMsg", "timestamp": _iso(NOW), "text": "not: [valid yaml"},
        {"notification_id": 2, "type": "WarDeclared", "timestamp": _iso(NOW), "text": "cost: 0\n"},
        {"notification_id": 3, "type": "StructureUnderAttack", "timestamp": _iso(NOW), "text": "structureID: 1\n"},
    ]
    wars, _, unreadable = wars_from_notifications(notifications, alliance_id=None)
    assert (wars, unreadable) == ([], {"CorpWarDeclaredMsg", "WarDeclared"})


def test_an_ally_fights_the_aggressor() -> None:
    wars = [{**_war(defender_corp=98000005), "allies_json": [{"corporation_id": CORP}]}]
    [war] = active_wars(wars, corporation_id=CORP, alliance_id=None, now=NOW)
    assert (war["role"], war["opponent_name"]) == ("ally", "Black Flag")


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
        {"notification_id": 12, "type": "CorpWarDeclaredV2Msg", "timestamp": "2026-12-21T11:00:00Z", "text": "againstID: 98000001\ndeclaredByID: 98000002\n"},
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


def _corp(app_session, esi, names) -> Corporation:
    app_session.add(CorporationModel(corporation_id=CORP, corporation_name="Us"))
    app_session.commit()
    corp = object.__new__(Corporation)
    corp.corporation_id, corp.corporation_name, corp.alliance_id = CORP, "Us", ALLIANCE
    corp._db_app = SimpleNamespace(session=app_session)
    corp._default_esi_character = SimpleNamespace(
        character_id=1, character_name="Director", _esi_client=esi,
        esi_service=SimpleNamespace(resolve_universe_names=lambda ids: {i: names[i] for i in ids if i in names}),
    )
    return corp


class _WarEsi:
    """Real-shaped notifications: a declaration against the alliance (no war id) and a structure alert.
    /wars/ lists 150 newer wars of others before ours (id 500); details count against the cap."""

    def __init__(self, notifications, our_war_id=500, others=150) -> None:
        self.notifications = notifications
        self.our_war_id, self.others = our_war_id, others
        self.detail_calls = []

    def esi_get(self, endpoint, **kwargs):
        if endpoint.endswith("/notifications"):
            return self.notifications
        if endpoint == "/wars":
            return [self.our_war_id + self.others - i for i in range(self.others)] + [self.our_war_id]
        war_id = int(endpoint.rsplit("/", 1)[1])
        self.detail_calls.append(war_id)
        if war_id == self.our_war_id:
            return {"id": war_id, "declared": _iso(NOW - timedelta(hours=8)), "started": _iso(NOW + timedelta(hours=16)),
                    "mutual": False, "open_for_allies": True, "allies": [{"corporation_id": 98000009}],
                    "aggressor": {"corporation_id": 98000002, "isk_destroyed": 1.5e9},
                    "defender": {"alliance_id": ALLIANCE, "isk_destroyed": 0.0}}
        return {"id": war_id, "declared": _iso(NOW - timedelta(days=1)), "started": _iso(NOW),
                "aggressor": {"corporation_id": 98000100 + war_id}, "defender": {"corporation_id": 98000200 + war_id}}


NAMES = {98000002: "Black Flag", ALLIANCE: "Our Alliance", CORP: "Us"}
ALERT = {"notification_id": 9, "type": "StructureUnderAttack", "timestamp": _iso(NOW), "text": "structureID: 1035000000001\n"}


def test_refresh_wars_builds_the_war_from_the_notification_when_no_war_id_matches_within_the_cap(app_session) -> None:
    esi = _WarEsi([_declared(NOW - timedelta(hours=8)), ALERT], others=150)
    corp = _corp(app_session, esi, NAMES)

    corp.refresh_wars()

    assert len(esi.detail_calls) == 100  # the cap
    [war] = corp._stored_wars()
    assert (war["war_id"] < 0, war["role"], war["aggressor_name"], war["defender_name"]) == (True, "defender", "Black Flag", "Our Alliance")
    [active] = active_wars([war], corporation_id=CORP, alliance_id=ALLIANCE, now=NOW)
    assert active["pending"] is True
    assert corp.war_status_unknown_reason is None  # a notification-built war is known, not unknown
    assert [(a["structure_id"], a["type"]) for a in corp._recent_structure_alerts()] == [(1035000000001, "StructureUnderAttack")]


def test_refresh_wars_retries_a_transient_sqlite_lock_when_saving_alerts(app_session, monkeypatch) -> None:
    corp = _corp(app_session, _WarEsi([ALERT]), NAMES)
    execute = app_session.execute
    attempts = 0

    def execute_with_transient_lock(statement, *args, **kwargs):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            error = sqlite3.OperationalError("database is locked")
            error.sqlite_errorcode = sqlite3.SQLITE_BUSY
            raise OperationalError("INSERT", {}, error)
        result = execute(statement, *args, **kwargs)
        monkeypatch.setattr(app_session, "execute", execute)
        return result

    monkeypatch.setattr(app_session, "execute", execute_with_transient_lock)

    corp.refresh_wars()

    assert attempts == 2
    assert [(a["structure_id"], a["type"]) for a in corp._recent_structure_alerts()] == [
        (1035000000001, "StructureUnderAttack")
    ]
    assert corp.war_status_unknown_reason is None


def test_refresh_wars_matches_the_real_war_id_and_then_reads_it_by_id(app_session) -> None:
    esi = _WarEsi([_declared(NOW - timedelta(hours=8)), ALERT], others=20)
    corp = _corp(app_session, esi, NAMES)

    corp.refresh_wars()
    [war] = corp._stored_wars()
    assert (war["war_id"], war["aggressor_isk_destroyed"], war["allies_json"]) == (500, 1.5e9, [{"corporation_id": 98000009}])
    assert war["defender_name"] == "Our Alliance"

    esi.detail_calls.clear()
    corp.refresh_wars()  # idempotent: the notification does not bring back a synthetic copy
    assert esi.detail_calls == [500]
    assert [w["war_id"] for w in corp._stored_wars()] == [500]
    assert corp.war_status_unknown_reason is None
    assert corp.wars_refreshed_at.tzinfo is not None


def test_an_unreadable_war_notification_makes_the_status_unknown(app_session) -> None:
    bad = {"notification_id": 1, "type": "CorpWarDeclaredV2", "timestamp": _iso(NOW), "text": "cost: 0\n"}
    corp = _corp(app_session, _WarEsi([bad]), NAMES)

    corp.refresh_wars()

    assert corp.war_status_unknown_reason == "war notification(s) could not be read: CorpWarDeclaredV2"


@pytest.mark.parametrize("kind", ["CorpWarRetractedMsg", "AllWarRetractedMsg", "CorpWarInvalidatedMsg", "AllWarInvalidatedMsg", "WarRetracted"])
def test_retracted_and_invalidated_notifications_end_the_war(kind) -> None:
    ended = NOW - timedelta(hours=1)
    notifications = [
        _declared(NOW - timedelta(days=3)),
        {"notification_id": 2, "type": kind, "timestamp": _iso(ended), "text": f"againstID: {ALLIANCE}\ndeclaredByID: 98000002\n"},
    ]
    wars, _, unreadable = wars_from_notifications(notifications, alliance_id=ALLIANCE)
    assert (wars[0]["finished"], unreadable) == (_iso(ended), set())


@pytest.mark.parametrize("kind", ["CorpWarDeclaredV2", "AllianceWarDeclaredV2", "WarAdopted ", "CorpWarDeclaredV2Msg"])
def test_the_real_declaration_type_names_build_a_war(kind) -> None:
    wars, _, unreadable = wars_from_notifications([_declared(NOW - timedelta(hours=8), kind=kind)], alliance_id=ALLIANCE)
    assert (len(wars), unreadable) == (1, set())


def test_two_declarations_of_one_war_give_one_war(app_session) -> None:
    notifications = [
        _declared(NOW - timedelta(hours=8), kind="WarDeclared", nid=1),
        _declared(NOW - timedelta(hours=8) + timedelta(minutes=2), kind="AllWarDeclaredMsg", nid=2),
    ]
    built, _, _ = wars_from_notifications(notifications, alliance_id=ALLIANCE)
    assert len(built) == 1

    esi = _WarEsi(notifications, others=20)
    corp = _corp(app_session, esi, NAMES)
    # A leftover synthetic copy from an earlier refresh (other notification order).
    app_session.add(CorporationWarModel(corporation_id=CORP, war_id=-7, aggressor_corporation_id=98000002,
                                        defender_alliance_id=ALLIANCE, declared=_iso(NOW - timedelta(hours=8)),
                                        started=_iso(NOW + timedelta(hours=16)), role="defender"))
    app_session.commit()

    corp.refresh_wars()
    corp.refresh_wars()

    assert [w["war_id"] for w in corp._stored_wars()] == [500]


def test_a_retract_and_re_declare_within_a_day_keeps_the_new_war(app_session) -> None:
    retract_ends = NOW + timedelta(hours=15)  # a retraction takes effect later
    notifications = [
        _declared(NOW - timedelta(hours=10), nid=1),
        {"notification_id": 2, "type": "CorpWarRetractedMsg", "timestamp": _iso(NOW - timedelta(hours=9)),
         "text": f"againstID: {ALLIANCE}\ndeclaredByID: 98000002\nendDate: {_filetime(retract_ends)}\n"},
        _declared(NOW - timedelta(hours=8), nid=3),
    ]
    wars, _, _ = wars_from_notifications(notifications, alliance_id=ALLIANCE)
    assert sorted((w["declared"], w["finished"]) for w in wars) == [
        (_iso(NOW - timedelta(hours=10)), _iso(retract_ends)), (_iso(NOW - timedelta(hours=8)), None)]
    later = NOW + timedelta(hours=16)
    [live] = active_wars(wars, corporation_id=CORP, alliance_id=ALLIANCE, now=later)
    assert live["declared"] == _iso(NOW - timedelta(hours=8))

    corp = _corp(app_session, _WarEsi(notifications, others=150), NAMES)  # no /wars match within the cap
    corp.refresh_wars()
    corp.refresh_wars()
    stored = corp._stored_wars()
    assert len(stored) == 2
    assert [w["declared"] for w in active_wars(stored, corporation_id=CORP, alliance_id=ALLIANCE, now=later)] == [
        _iso(NOW - timedelta(hours=8))]


# The real war notifications of our director (Euronext Brussels), warHQ lines dropped. 99002974 declared on our
# corp, our alliance 99014504 adopted the war, Concord retracted it against the alliance; later we left the alliance.
EUBXL, OLD_ALLIANCE = 98745576, 99014504
REAL = [{"notification_id": nid, "type": kind, "timestamp": ts, "text": text} for nid, kind, ts, text in [
    (2164233579, "CorpBecameWarEligible", "2025-05-08T12:35:00Z", "{}\n"),
    (2178141045, "WarDeclared", "2025-05-31T20:51:00Z", "againstID: 98745576\ncost: 100000000\ndeclaredByID: 99010015\ndelayHours: 24\nhostileState: false\ntimeStarted: 133932846000000000\n"),
    (2181768668, "WarInvalid", "2025-06-06T19:53:00Z", "againstID: 98745576\ndeclaredByID: 99010015\nendDate: 133937995800000000\n"),
    (2181768665, "CorpNoLongerWarEligible", "2025-06-06T19:53:00Z", "{}\n"),
    (2185033032, "CorpBecameWarEligible", "2025-06-12T13:07:00Z", "{}\n"),
    (2260242036, "WarDeclared", "2025-11-04T21:15:00Z", "againstID: 98745576\ncost: 100000000\ndeclaredByID: 99002974\ndelayHours: 24\nhostileState: false\ntimeStarted: 134068508400000000\n"),
    (2260991680, "WarAdopted ", "2025-11-06T12:11:00Z", "againstID: 98745576\nallianceID: 99014504\ndeclaredByID: 99002974\n"),
    (2260991679, "WarAdopted ", "2025-11-06T12:11:00Z", "againstID: 98745576\nallianceID: 99014504\ndeclaredByID: 99002974\n"),
    (2263380382, "WarInherited", "2025-11-10T14:37:00Z", "againstID: 99014504\nallianceID: 99002974\ndeclaredByID: 99002974\nopponentID: 99014504\nquitterID: 98536913\n"),
    (2264126950, "WarRetractedByConcord", "2025-11-11T22:08:00Z", "againstID: 99014504\ndeclaredByID: 99002974\nendDate: 134074588800000000\n"),
    (2264858438, "WarDeclared", "2025-11-13T07:39:00Z", "againstID: 99014504\ncost: 100000000\ndeclaredByID: 99010320\ndelayHours: 24\nhostileState: false\ntimeStarted: 134075794800000000\n"),
    (2265153910, "WarInherited", "2025-11-13T19:36:00Z", "againstID: 99014504\nallianceID: 99014504\ndeclaredByID: 99010320\nopponentID: 99010320\nquitterID: 98745576\n"),
    (2265231650, "WarInvalid", "2025-11-13T23:14:00Z", "againstID: 98745576\ndeclaredByID: 99010320\nendDate: 134076658800000000\n"),
    (2265231648, "CorpNoLongerWarEligible", "2025-11-13T23:14:00Z", "{}\n"),
    (2268914340, "CorpBecameWarEligible", "2025-11-19T21:31:00Z", "{}\n"),
    (2412196388, "WarDeclared", "2026-07-02T11:13:00Z", "againstID: 98745576\ncost: 100000000\ndeclaredByID: 99013481\ndelayHours: 24\nhostileState: false\ntimeStarted: 134275507200000000\n"),
    (2413930175, "WarHQRemovedFromSpace", "2026-07-05T10:06:00Z", "againstID: 98745576\ndeclaredByID: 99013481\ntimeDeclared: 134274643200000000\n"),
    (2506135803, "WarDeclared", "2026-12-21T01:45:00Z", "againstID: 98745576\ncost: 500000000\ndeclaredByID: 99010015\ndelayHours: 24\nhostileState: false\ntimeStarted: 134423774400000000\n"),
]]
RETRACTED_END = "2025-11-12T22:08:00Z"  # endDate of the WarRetractedByConcord


def test_the_real_notifications_leave_only_the_current_war_active(caplog) -> None:
    caplog.set_level("INFO")
    wars, _, unreadable = wars_from_notifications(REAL, corporation_id=EUBXL, alliance_id=None)

    [active] = active_wars(wars, corporation_id=EUBXL, alliance_id=None, now=NOW)
    assert (active["aggressor_corporation_id"], active["declared"], active["live_at"]) == (
        99010015, "2026-12-21T01:45:00Z", datetime(2026, 12, 22, 1, 44, tzinfo=timezone.utc))
    assert [w["finished"] for w in wars if w["aggressor_corporation_id"] == 99002974] == [RETRACTED_END]
    assert unreadable == set()
    assert wars_without_end_reason(wars, NOW) is None
    assert "unknown war notification" not in caplog.text


def test_war_adopted_after_a_declaration_is_the_same_war() -> None:
    adopted = [n for n in REAL if n["notification_id"] in (2260242036, 2260991680, 2260991679)]
    [war] = wars_from_notifications(adopted, corporation_id=EUBXL, alliance_id=None)[0]
    assert war["declared"] == "2025-11-04T21:15:00Z"
    alone = [n for n in REAL if n["notification_id"] == 2260991680]
    assert len(wars_from_notifications(alone, corporation_id=EUBXL, alliance_id=None)[0]) == 1


@pytest.mark.parametrize("against, ended", [(OLD_ALLIANCE, True), (99099999, False)])
def test_an_end_against_a_former_alliance_ends_the_war(against, ended) -> None:
    notifications = [n for n in REAL if n["notification_id"] in (2260242036, 2260991680)] + [
        {"notification_id": 1, "type": "WarRetractedByConcord", "timestamp": "2025-11-11T22:08:00Z",
         "text": f"againstID: {against}\ndeclaredByID: 99002974\nendDate: 134074588800000000\n"}]
    [war] = wars_from_notifications(notifications, corporation_id=EUBXL, alliance_id=None)[0]
    assert war["finished"] == (RETRACTED_END if ended else None)


@pytest.mark.parametrize("days, aged_out", [(31, True), (29, False)])
def test_a_built_war_without_an_end_ages_out(days, aged_out) -> None:
    war = {**_war(-5, started=NOW - timedelta(days=days - 1)), "declared": _iso(NOW - timedelta(days=days))}
    assert (active_wars([war], corporation_id=CORP, alliance_id=None, now=NOW) == []) is aged_out
    reason = wars_without_end_reason([war], NOW)
    if aged_out:
        assert reason == f"war with Black Flag declared {(NOW - timedelta(days=days)).date().isoformat()} has no end notification; check in-game"
    else:
        assert reason is None
    real = {**war, "war_id": 5}  # a real war follows its ESI finished
    assert len(active_wars([real], corporation_id=CORP, alliance_id=None, now=NOW)) == 1


def test_an_unknown_war_notification_type_is_logged(caplog) -> None:
    caplog.set_level("INFO")
    wars_from_notifications([{"notification_id": 1, "type": "WarSomethingNew", "timestamp": _iso(NOW), "text": "{}\n"}],
                            corporation_id=CORP, alliance_id=None)
    assert "WarSomethingNew" in caplog.text


def _eubxl(app_session, esi) -> Corporation:
    app_session.add(CorporationModel(corporation_id=EUBXL, corporation_name="Euronext Brussels"))
    app_session.commit()
    corp = object.__new__(Corporation)
    corp.corporation_id, corp.corporation_name, corp.alliance_id = EUBXL, "Euronext Brussels", None
    corp._db_app = SimpleNamespace(session=app_session)
    corp._default_esi_character = SimpleNamespace(
        character_id=1, character_name="Director", _esi_client=esi,
        esi_service=SimpleNamespace(resolve_universe_names=lambda ids: {i: f"name {i}" for i in ids}))
    return corp


def test_refresh_finishes_the_stored_rows_of_a_war_fought_through_a_former_alliance(app_session) -> None:
    # The rows the first live read stored: the declaration and the adoption as two open wars.
    for declared in ("2025-11-04T21:15:00Z", "2025-11-06T12:11:00Z"):
        app_session.add(CorporationWarModel(corporation_id=EUBXL, war_id=synthetic_war_id(99002974, EUBXL, declared),
                                            aggressor_corporation_id=99002974, defender_corporation_id=EUBXL,
                                            declared=declared, started=declared, role="defender"))
    app_session.commit()
    past = [n for n in REAL if n["notification_id"] != 2506135803]  # the current war would age out on the wall clock
    corp = _eubxl(app_session, _WarEsi(past, others=20))

    corp.refresh_wars()

    stored = corp._stored_wars()
    assert {w["finished"] for w in stored if w["aggressor_corporation_id"] == 99002974} == {RETRACTED_END}
    assert active_wars(stored, corporation_id=EUBXL, alliance_id=None, now=NOW) == []
    assert corp.war_status_unknown_reason is None


def test_refresh_reports_a_built_war_without_an_end_as_unknown(app_session) -> None:
    declared = datetime.now(timezone.utc) - timedelta(days=31)
    notification = {"notification_id": 1, "type": "WarDeclared", "timestamp": _iso(declared),
                    "text": f"againstID: {EUBXL}\ndeclaredByID: 99002974\ndelayHours: 24\n"}
    corp = _eubxl(app_session, _WarEsi([notification], others=150))

    corp.refresh_wars()

    assert corp.war_status_unknown_reason == (
        f"war with name 99002974 declared {declared.date().isoformat()} has no end notification; check in-game")
