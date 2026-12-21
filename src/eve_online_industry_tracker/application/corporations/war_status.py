"""War and structure-alert facts from ESI notifications. Pure: no ESI, no DB.

A war dict has the CorporationWarModel columns (ESI datetimes as ISO strings, allies_json a list of
{corporation_id, alliance_id}). Times are UTC.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Iterable, Optional

import yaml

WAR_NOTIFICATION_TYPES = frozenset({
    "CorpWarDeclaredV2Msg", "CorpWarDeclaredMsg", "AllWarDeclaredMsg", "WarDeclared", "WarAdopted",
    "WarInherited", "WarRetractedByConcord", "WarInvalid", "MutualWarExpired", "WarSurrenderOfferMsg",
    "CorpWarSurrenderMsg", "AllWarSurrenderMsg", "WarConcordInvalidates", "WarHQRemovedFromSpace",
    "WarEndedHqSecurityDrop", "WarAllyOfferDeclinedMsg",
})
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


def parse_war_ids(notifications: Iterable[dict]) -> set[int]:
    """The war ids named by the war notifications."""
    ids = set()
    for n in notifications:
        if n.get("type") in WAR_NOTIFICATION_TYPES:
            war_id = _first_int(_text(n), "warID", "warId", "war_id")
            if war_id is not None:
                ids.add(war_id)
    return ids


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


def active_wars(wars: Iterable[dict], *, corporation_id: Optional[int], alliance_id: Optional[int], now: datetime) -> list[dict]:
    """The corp's active or pending wars: not finished by now, with the corp or its alliance as a party.
    Each is the war dict plus role, opponent_name, live_at (started; declared, or now, when ESI has none) and pending."""
    result = []
    for war in wars:
        finished = parse_esi_datetime(war.get("finished"))
        if finished is not None and finished <= now:
            continue
        role = war_role(war, corporation_id=corporation_id, alliance_id=alliance_id)
        if role is None:
            continue
        live_at = parse_esi_datetime(war.get("started")) or parse_esi_datetime(war.get("declared")) or now
        result.append({
            **war,
            "role": role,
            "opponent_name": war.get("defender_name") if role == "aggressor" else war.get("aggressor_name"),
            "live_at": live_at,
            "pending": live_at > now,
        })
    return result


def war_live_at(wars: Iterable[dict], *, corporation_id: Optional[int], alliance_id: Optional[int], now: datetime) -> Optional[datetime]:
    """The earliest live_at of the corp's active or pending wars; None when it has none."""
    starts = [w["live_at"] for w in active_wars(wars, corporation_id=corporation_id, alliance_id=alliance_id, now=now)]
    return min(starts, default=None)
