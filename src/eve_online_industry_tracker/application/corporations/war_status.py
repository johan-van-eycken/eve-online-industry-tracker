"""War and structure-alert facts from ESI notifications. Pure: no ESI, no DB.

A war dict has the CorporationWarModel columns (ESI datetimes as ISO strings, allies_json a list of
{corporation_id, alliance_id}). Times are UTC.
"""
from __future__ import annotations

import json
import logging
import zlib
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Optional

import yaml

# ESI war notifications carry no war id: only the pair (declaredByID aggressor, againstID defender),
# each a corporation or an alliance id. Both the current names and the older *Msg spellings are listed.
WAR_DECLARED_TYPES = frozenset({
    "CorpWarDeclaredV2", "AllianceWarDeclaredV2",
    "CorpWarDeclaredV2Msg", "CorpWarDeclaredMsg", "AllWarDeclaredMsg", "WarDeclared", "WarAdopted", "WarInherited",
})
WAR_ENDED_TYPES = frozenset({
    "WarRetractedByConcord", "WarInvalid", "MutualWarExpired", "WarConcordInvalidates", "WarHQRemovedFromSpace",
    "WarEndedHqSecurityDrop", "CorpWarSurrenderMsg", "AllWarSurrenderMsg",
    "CorpWarRetractedMsg", "AllWarRetractedMsg", "CorpWarInvalidatedMsg", "AllWarInvalidatedMsg", "WarRetracted",
})
# A war carried on by someone else (an alliance that adopts it, a corp that leaves the alliance): the same war as
# an open declaration of that aggressor against our side, a new one only without such a declaration.
WAR_CONTINUED_TYPES = frozenset({"WarAdopted", "WarInherited"})
# Offers, declined allies and war eligibility end or start nothing; they never make the status unknown.
WAR_INFO_TYPES = frozenset({"WarSurrenderOfferMsg", "WarAllyOfferDeclinedMsg", "CorpBecameWarEligible", "CorpNoLongerWarEligible"})
WAR_NOTIFICATION_TYPES = WAR_DECLARED_TYPES | WAR_ENDED_TYPES | WAR_INFO_TYPES
STRUCTURE_NOTIFICATION_TYPES = frozenset({
    "StructureUnderAttack", "StructureLostShields", "StructureLostArmor", "StructureDestroyed",
    "StructureWentLowPower", "StructureWentHighPower", "StructureServicesOffline", "StructureFuelAlert",
    "StructureAnchoring", "StructureUnanchoring",
})


def _text(notification: dict) -> dict:
    """The notification's YAML text as a JSON-safe dict; {} when it is empty or unreadable."""
    try:
        data = yaml.safe_load(notification.get("text") or "")
    except yaml.YAMLError:
        return {}
    if not isinstance(data, dict):
        return {}
    return json.loads(json.dumps(data, default=str))  # YAML dates become strings


def _first_int(data: dict, *keys: str) -> Optional[int]:
    for key in keys:
        value = data.get(key)
        if isinstance(value, int) and not isinstance(value, bool):
            return value
    return None


SAME_WAR_DECLARED_WITHIN = timedelta(days=1)
WAR_WITHOUT_END_MAX_AGE = timedelta(days=30)  # a notification-built war this old without an end is unknown, not active
WAR_STATUS_MAX_AGE = timedelta(hours=12)  # an older war read is unknown: a declaration goes live after 24h


def war_status_unknown(corp_row: dict, now: datetime) -> Optional[str]:
    """Why the corp's war status is unknown (the stored reason, and 'war status <N>h old' once the last read is
    older than WAR_STATUS_MAX_AGE); None when it is known."""
    reasons = [corp_row.get("war_status_unknown_reason")]
    checked = parse_esi_datetime(corp_row.get("wars_refreshed_at"))
    if checked is not None and now - checked > WAR_STATUS_MAX_AGE:
        reasons.append(f"war status {int((now - checked).total_seconds() // 3600)}h old")
    return "; ".join(str(r) for r in reasons if r) or None


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def filetime_to_datetime(value: Any) -> Optional[datetime]:
    """A Windows FILETIME (100 ns since 1601) as an aware UTC datetime; None when it is not one."""
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        return None
    try:
        return datetime.fromtimestamp(value / 10_000_000 - 11644473600, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


def synthetic_war_id(aggressor_id: int, defender_id: int, declared: str) -> int:
    """A stable negative war_id for a war known only from its notification, until it is matched to /wars."""
    return -(zlib.crc32(f"{aggressor_id}:{defender_id}:{declared}".encode()) + 1)


def _pair(war: dict, side: str) -> set:
    return {war.get(f"{side}_corporation_id"), war.get(f"{side}_alliance_id")} - {None}


def _ends_of(war: dict, ends: Iterable[dict]) -> list[dict]:
    """An end names one defender; defender_ids widens one against our side to all of it (corp, alliance, former alliances)."""
    return [e for e in ends if e["aggressor_id"] in _pair(war, "aggressor")
            and _pair(war, "defender") & set(e.get("defender_ids") or [e["defender_id"]])]


def _notified(end: dict) -> Optional[datetime]:
    return parse_esi_datetime(end.get("notified_at") or end["ended_at"])


def same_war(a: dict, b: dict, ends: Iterable[dict] = ()) -> bool:
    """The same aggressor and defender (corp or alliance id), declared within a day of each other, with no
    end notification of that pair between the two declarations (a retract and re-declare is a new war)."""
    if not (_pair(a, "aggressor") & _pair(b, "aggressor") and _pair(a, "defender") & _pair(b, "defender")):
        return False
    da, db = parse_esi_datetime(a.get("declared")), parse_esi_datetime(b.get("declared"))
    if da is None or db is None:
        return True
    lo, hi = sorted((da, db))
    return hi - lo <= SAME_WAR_DECLARED_WITHIN and not any(lo <= _notified(e) <= hi for e in _ends_of(a, ends))


def war_end(war: dict, ends: Iterable[dict]) -> Optional[str]:
    """The earliest end (ISO) of the war's pair notified after its declaration; None when nothing ended it.
    The notification time counts, not endDate: a retraction ends later, after a re-declaration perhaps."""
    declared = parse_esi_datetime(war.get("declared"))
    at = [e["ended_at"] for e in _ends_of(war, ends) if declared is None or _notified(e) >= declared]
    return min(at, default=None)


def _open_at(war: dict, ends: Iterable[dict], at: str) -> bool:
    """No end of the war notified between its declaration and `at`."""
    lo, hi = parse_esi_datetime(war.get("declared")), parse_esi_datetime(at)
    return not any((lo is None or lo <= _notified(e)) and (hi is None or _notified(e) <= hi) for e in _ends_of(war, ends))


def _former_alliances(notifications: Iterable[dict], corporation_id: Optional[int]) -> set[int]:
    """Alliances the corp was in per its notifications: one that adopted a war against it, one it left (quitterID)."""
    found = set()
    for n in notifications:
        kind, text = (n.get("type") or "").strip(), None
        if kind == "WarAdopted" and _first_int(text := _text(n), "againstID") == corporation_id:
            found.add(_first_int(text, "allianceID"))
        elif kind == "WarInherited" and _first_int(text := _text(n), "quitterID") == corporation_id:
            found.add(_first_int(text, "againstID"))  # opponentID can be the aggressor
    return found - {None}


def wars_from_notifications(notifications: Iterable[dict], *, alliance_id: Optional[int],
                            corporation_id: Optional[int] = None) -> tuple[list[dict], list[dict], set[str]]:
    """(wars, ends, unreadable types) from the war notifications.
    Our side: corporation_id, alliance_id and the corp's former alliances (_former_alliances).
    wars: CorporationWarModel-shaped dicts with a synthetic_war_id and role; an id of a current or former alliance
    goes in the alliance column, any other id in the corporation column (the opponent may really be an alliance).
    ends: {aggressor_id, defender_id, defender_ids, notified_at, ended_at}, already applied to wars as `finished`;
    an end against our side ends the aggressor's war against any id of our side.
    unreadable: types of declared/ended notifications without a readable pair or timestamp."""
    notifications = list(notifications)
    alliances = _former_alliances(notifications, corporation_id) | ({alliance_id} - {None})
    ours = alliances | ({corporation_id} - {None})
    built: list[dict] = []
    continued: set[int] = set()
    ends: list[dict] = []
    unreadable: set[str] = set()
    for n in notifications:
        kind = (n.get("type") or "").strip()  # ESI sends "WarAdopted " with a trailing space
        if kind not in WAR_DECLARED_TYPES and kind not in WAR_ENDED_TYPES:
            if "War" in kind and kind not in WAR_INFO_TYPES:
                logging.info("unknown war notification type %r ignored", kind)
            continue
        text = _text(n)
        aggressor, defender = _first_int(text, "declaredByID"), _first_int(text, "againstID")
        ts = parse_esi_datetime(n.get("timestamp"))
        if aggressor is None or defender is None or ts is None:
            unreadable.add(kind)
            continue
        if kind in WAR_ENDED_TYPES:
            ends.append({"aggressor_id": aggressor, "defender_id": defender,
                         "defender_ids": sorted(ours) if defender in ours else [defender], "notified_at": _iso(ts),
                         "ended_at": _iso(filetime_to_datetime(text.get("endDate")) or ts)})
            continue
        delay = text.get("delayHours")
        started = filetime_to_datetime(text.get("timeStarted")) or ts + timedelta(
            hours=delay if isinstance(delay, (int, float)) and not isinstance(delay, bool) else 24)
        declared = _iso(ts)

        def side(prefix: str, entity_id: int) -> dict:
            column = "alliance_id" if entity_id in alliances else "corporation_id"
            return {f"{prefix}_corporation_id": None, f"{prefix}_alliance_id": None, f"{prefix}_{column}": entity_id}

        war = {
            "war_id": synthetic_war_id(aggressor, defender, declared), **side("aggressor", aggressor),
            **side("defender", defender), "declared": declared, "started": _iso(started), "finished": None,
            "retracted": None, "mutual": None, "open_for_allies": None, "allies_json": [],
        }
        war["role"] = war_role(war, corporation_id=corporation_id, alliance_id=alliance_id) or (
            "defender" if defender in ours else None)  # a former alliance's war counts until it ends
        built.append(war)
        if kind in WAR_CONTINUED_TYPES:
            continued.add(war["war_id"])
    wars: list[dict] = []
    # Two declarations of one war (e.g. WarDeclared and AllWarDeclaredMsg): keep the earliest. Ends are all
    # read first, so a retraction between them keeps both, whatever the notification order.
    for war in sorted(built, key=lambda w: w["declared"]):
        if not any(same_war(w, war, ends) or (
            war["war_id"] in continued and _pair(w, "aggressor") & _pair(war, "aggressor")
            and _pair(w, "defender") & ours and _pair(war, "defender") & ours and _open_at(w, ends, war["declared"])
        ) for w in wars):
            wars.append(war)
    for war in wars:
        war["finished"] = war_end(war, ends)
    return wars, ends, unreadable


def parse_structure_alerts(notifications: Iterable[dict]) -> list[dict]:
    """{notification_id, structure_id, type, timestamp, text} per structure notification that names its structure."""
    alerts = []
    for n in notifications:
        if n.get("type") not in STRUCTURE_NOTIFICATION_TYPES:
            continue
        text = _text(n)
        structure_id = _first_int(text, "structureID", "structureId")
        if structure_id is None:
            continue
        alerts.append({
            "notification_id": n.get("notification_id"),
            "structure_id": structure_id,
            "type": n.get("type"),
            "timestamp": n.get("timestamp"),
            "text": text,
        })
    return alerts


def parse_esi_datetime(value: Any) -> Optional[datetime]:
    """An ESI ISO datetime ('...Z') as an aware UTC datetime; None when empty or unreadable."""
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str) and value:
        try:
            dt = datetime.fromisoformat(value)
        except ValueError:
            return None
    else:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def war_role(war: dict, *, corporation_id: Optional[int], alliance_id: Optional[int]) -> Optional[str]:
    """'aggressor', 'defender' or 'ally' when the corp or its alliance is in the war, else None."""
    ours = {i for i in (corporation_id, alliance_id) if i}

    def party(side: str) -> bool:
        return bool(ours & {war.get(f"{side}_corporation_id"), war.get(f"{side}_alliance_id")})

    if party("aggressor"):
        return "aggressor"
    if party("defender"):
        return "defender"
    for ally in war.get("allies_json") or []:
        if ours & {ally.get("corporation_id"), ally.get("alliance_id")}:
            return "ally"
    return None


def war_without_end(war: dict, now: datetime) -> bool:
    """A war known only from notifications (no /wars id), with no end, declared over WAR_WITHOUT_END_MAX_AGE ago:
    its end notification was probably missed, so it is not active but unknown."""
    declared = parse_esi_datetime(war.get("declared"))
    return (war.get("war_id") or 0) < 0 and not war.get("finished") and declared is not None \
        and now - declared > WAR_WITHOUT_END_MAX_AGE


def wars_without_end_reason(wars: Iterable[dict], now: datetime) -> Optional[str]:
    """The war_status_unknown_reason part for the wars without an end (war_without_end); None when there are none."""
    return "; ".join(
        f"war with {w.get('aggressor_name') or w.get('aggressor_alliance_id') or w.get('aggressor_corporation_id')} "
        f"declared {parse_esi_datetime(w['declared']).date().isoformat()} has no end notification; check in-game"
        for w in wars if war_without_end(w, now)) or None


def active_wars(wars: Iterable[dict], *, corporation_id: Optional[int], alliance_id: Optional[int], now: datetime) -> list[dict]:
    """The corp's active or pending wars: not finished by now and not war_without_end, with the corp or its alliance
    as a party, or stored with a role (a former alliance's war). Each is the war dict plus role, opponent_name,
    live_at (started; declared, or now, when ESI has none) and pending."""
    result = []
    for war in wars:
        finished = parse_esi_datetime(war.get("finished"))
        if finished is not None and finished <= now or war_without_end(war, now):
            continue
        role = war_role(war, corporation_id=corporation_id, alliance_id=alliance_id) or war.get("role")
        if role is None:
            continue
        live_at = parse_esi_datetime(war.get("started")) or parse_esi_datetime(war.get("declared")) or now
        result.append({
            **war,
            "role": role,
            # allies always join the defender, so an ally fights the aggressor
            "opponent_name": war.get("defender_name") if role == "aggressor" else war.get("aggressor_name"),
            "live_at": live_at,
            "pending": live_at > now,
        })
    return result


def war_live_at(wars: Iterable[dict], *, corporation_id: Optional[int], alliance_id: Optional[int], now: datetime) -> Optional[datetime]:
    """The earliest live_at of the corp's active or pending wars; None when it has none."""
    starts = [w["live_at"] for w in active_wars(wars, corporation_id=corporation_id, alliance_id=alliance_id, now=now)]
    return min(starts, default=None)
