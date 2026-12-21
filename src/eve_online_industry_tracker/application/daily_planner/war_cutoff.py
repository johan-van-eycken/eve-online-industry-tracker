"""War cutoff: no new job that would outlive a war-exposed highsec corp structure. Pure; times aware UTC."""
from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Iterable

from eve_online_industry_tracker.application.corporations.war_status import active_wars
from eve_online_industry_tracker.application.industry import overview_row as orow

HIGHSEC_MIN_SECURITY = 0.45
OPEN_STATES = ("shield_vulnerable", "", None)


def _fmt(dt: datetime) -> str:
    return dt.strftime("%d-%m-%Y %H:%M UTC")


def war_exposure(corporations: Iterable[dict], *, grace_hours: float, now: datetime) -> tuple[dict[int, dict], dict]:
    """({structure_id: {label, live_at, cutoff}}, summary part) over the corps' stored wars and structures.
    cutoff None: the structure is not shield_vulnerable, so nothing new goes there. Only corps with
    structures count (a lightweight corp has none and is always "unknown")."""
    exposed: dict[int, dict] = {}
    summary: dict[str, Any] = {}
    unknown: list[str] = []
    for corp in corporations:
        structures = corp.get("structures") or []
        if not structures:
            continue
        if corp.get("war_status_unknown_reason"):
            unknown.append(str(corp["war_status_unknown_reason"]))
        wars = active_wars(corp.get("wars") or [], corporation_id=corp.get("corporation_id"),
                           alliance_id=corp.get("alliance_id"), now=now)
        if not wars:
            continue
        first = min(wars, key=lambda w: w["live_at"])
        live_at = first["live_at"]
        cutoff = live_at + timedelta(hours=float(grace_hours))
        names = []
        for s in structures:
            security = s.get("system_security")
            if security is not None and security < HIGHSEC_MIN_SECURITY:
                continue  # unknown security counts as highsec: the safe side
            name = s.get("structure_name") or str(s.get("structure_id"))
            names.append(name)
            is_open = s.get("state") in OPEN_STATES
            exposed[int(s["structure_id"])] = {
                "label": name if is_open else f"{name} ({s.get('state')})",
                "live_at": live_at, "cutoff": cutoff if is_open else None,
            }
        # shortcut: the summary names the first corp at war only; upgrade when one plan covers several at-war corps.
        summary.setdefault("war", {
            "corporation": corp.get("corporation_name"), "opponent": first.get("opponent_name"),
            "live_at": live_at.isoformat(), "cutoff": cutoff.isoformat(), "exposed_structures": names, "held_back": 0,
        })
    if unknown:
        summary["war_status_unknown"] = "war status unknown: " + "; ".join(unknown)
    return exposed, summary


def war_hold_reason(exposed: dict[int, dict], row: dict, now: datetime) -> str | None:
    """"war: <structure> exposed from <time>; job would end <time>" when the row's batch, started now in its
    profile's structure, ends after that structure's cutoff; None when it may be planned."""
    profile = orow.get_manufacturing_job(row).get("industry_profile")
    if not isinstance(profile, dict):
        return None
    entry = exposed.get(profile.get("location_id") or profile.get("facility_id"))
    if entry is None:
        return None
    seconds = orow.get_elapsed_time_seconds(row)
    end = None if seconds is None else now + timedelta(seconds=float(seconds))
    if entry["cutoff"] is not None and end is not None and end <= entry["cutoff"]:
        return None
    return (f"war: {entry['label']} exposed from {_fmt(entry['live_at'])}; "
            f"job would end {_fmt(end) if end else 'at an unknown time'}")
