"""War banner, Wars table rows and structure war helpers for the Corporations page. Times are UTC."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Iterable, Optional

import streamlit as st # pyright: ignore[reportMissingImports]

from eve_online_industry_tracker.application.corporations.war_status import (
    active_wars, parse_esi_datetime, war_role, war_status_unknown,
)
from eve_online_industry_tracker.config.admin_settings import ADMIN_SETTINGS_SCHEMA

BLUEPRINT_CATEGORY_ID = 9
DEFAULT_WAR_GRACE_HOURS = 24.0
HIGHSEC_MIN_SECURITY = 0.45
DIRECTOR_FALLBACK = "the corporation's director character"
_STATE_COLOURS = {"green": "#22c55e", "orange": "#f59e0b", "red": "#ef4444", "grey": "#9ca3af"}


def _fmt(dt: Optional[datetime]) -> str:
    return dt.strftime("%d-%m-%Y %H:%M") if dt else "N/A"


def countdown_text(target: Optional[datetime], now: datetime) -> str:
    """'in 16h 5m' until target, 'now' once it has passed, 'N/A' without one."""
    if target is None:
        return "N/A"
    seconds = (target - now).total_seconds()
    if seconds <= 0:
        return "now"
    return f"in {int(seconds // 3600)}h {int(seconds % 3600 // 60)}m"


def structure_state_colour(state: Optional[str]) -> str:
    """green shield_vulnerable, orange *_reinforce, red low_power and *_vulnerable beyond shield, else grey."""
    state = state or ""
    if state == "shield_vulnerable":
        return "green"
    if state.endswith("_reinforce"):
        return "orange"
    if state == "low_power" or state.endswith("_vulnerable"):
        return "red"
    return "grey"


def state_html(state: Optional[str], timer_end: Optional[str], now: datetime) -> str:
    colour = _STATE_COLOURS[structure_state_colour(state)]
    timer = parse_esi_datetime(timer_end)
    suffix = f" ({countdown_text(timer, now)})" if timer else ""
    return f'<span style="color:{colour}; font-weight:bold;">{state or "unknown"}</span>{suffix}'


def fuel_burn_per_hour(blocks: float, fuel_expires: Optional[datetime], now: datetime) -> Optional[float]:
    """Fuel blocks per hour implied by the stock lasting until fuel_expires; None when it cannot be derived."""
    if not blocks or fuel_expires is None or fuel_expires <= now:
        return None
    return blocks / ((fuel_expires - now).total_seconds() / 3600)


def fuel_to_keep(blocks: float, fuel_expires: Optional[datetime], now: datetime, *, until: datetime) -> Optional[float]:
    burn = fuel_burn_per_hour(blocks, fuel_expires, now)
    return None if burn is None else burn * max((until - now).total_seconds() / 3600, 0.0)


def top_assets_by_isk_per_m3(assets: Iterable[dict], limit: int = 10) -> tuple[list[dict], int, float]:
    """(top `limit` non-blueprint assets by ISK per m3 with that figure added, blueprint count, blueprint m3)."""
    ranked: list[dict] = []
    bp_count, bp_m3 = 0, 0.0
    for a in assets:
        qty, volume = float(a.get("quantity") or 0), float(a.get("type_volume") or 0)
        if a.get("type_category_id") == BLUEPRINT_CATEGORY_ID:
            bp_count += int(qty)
            bp_m3 += qty * volume
        elif volume > 0:
            ranked.append({**a, "isk_per_m3": float(a.get("type_average_price") or 0) / volume})
    ranked.sort(key=lambda a: a["isk_per_m3"], reverse=True)
    return ranked[:limit], bp_count, bp_m3


def war_grace_hours(read_setting) -> float:
    """planner_war_grace_hours via `read_setting(category, keys)` (settings_values); 24 while it is not registered."""
    if "planner_war_grace_hours" not in ADMIN_SETTINGS_SCHEMA["daily_planner"]["settings"]:
        return DEFAULT_WAR_GRACE_HOURS
    return read_setting("daily_planner", ("planner_war_grace_hours",))[0]["planner_war_grace_hours"]


def _opponent_role(role: str) -> str:
    # Our role is aggressor: they defend; defender or ally: they are the aggressor.
    return "defender" if role == "aggressor" else "aggressor"


def _active(corp_row: dict, now: datetime) -> list[dict]:
    return active_wars(corp_row.get("wars") or [], corporation_id=corp_row.get("corporation_id"),
                       alliance_id=corp_row.get("alliance_id"), now=now)


def war_banners(corp_row: dict, now: datetime) -> list[tuple[str, str]]:
    """[(streamlit level, text)]: an error per active or pending war, then a warning when the status is unknown.
    Nothing at all means known and not at war."""
    banners: list[tuple[str, str]] = []
    corp_name = corp_row.get("corporation_name") or "this corporation"
    for war in sorted(_active(corp_row, now), key=lambda w: w["live_at"]):
        live = war["live_at"]
        when = f"live from {_fmt(live)} UTC ({countdown_text(live, now)})" if war["pending"] else f"live since {_fmt(live)} UTC"
        banners.append(("error", (
            f"⚔ AT WAR: {war['opponent_name'] or 'unknown'} [{_opponent_role(war['role'])}] vs {corp_name}\n\n"
            f"Declared {_fmt(parse_esi_datetime(war.get('declared')))} · {when}\n\n"
            "Highsec structures and haulers are legal targets from then on.")))
    reason = war_status_unknown(corp_row, now)
    if reason:
        who = corp_row.get("default_character_name") or DIRECTOR_FALLBACK
        banners.append(("warning", f"War status unknown: {reason} — re-login {who} with the notifications scope"))
    return banners


def war_banner_rows(corporations: Iterable[dict]) -> list[dict]:
    """The corps for the top-of-page banners: those whose wars are read (a lightweight corp has no wars_refreshed_at)."""
    return [c for c in corporations if "wars_refreshed_at" in c]


def render_war_banners(corp_row: dict, now: Optional[datetime] = None) -> None:
    for level, text in war_banners(corp_row, now or datetime.now(timezone.utc)):
        getattr(st, level)(text)


def plan_war_banners(summary: dict, now: datetime) -> list[tuple[str, str]]:
    """[(streamlit level, text)] for the daily planner from the plan summary's `war` and `war_status_unknown`."""
    banners: list[tuple[str, str]] = []
    war = summary.get("war")
    if isinstance(war, dict):
        live, cutoff = parse_esi_datetime(war.get("live_at")), parse_esi_datetime(war.get("cutoff"))
        where = ', '.join(war.get('exposed_structures') or []) or 'no highsec structure'
        held = (f"no new jobs in {where} while the war is live" if cutoff is not None and cutoff <= now else
                f"{war.get('held_back', 0)} product(s) held back that would end after {_fmt(cutoff)} UTC in: {where}")
        banners.append(("error", (
            f"⚔ AT WAR: {war.get('opponent') or 'unknown'} vs {war.get('corporation') or 'this corporation'}, "
            f"live from {_fmt(live)} UTC ({countdown_text(live, now)})\n\n{held}")))
    if summary.get("war_status_unknown"):
        banners.append(("warning", str(summary["war_status_unknown"])))
    return banners


def at_war(corp_row: dict, now: datetime) -> bool:
    return bool(_active(corp_row, now))


def exposed_structures_text(corp_row: dict, structures: list[dict], now: datetime) -> Optional[str]:
    """'N structures exposed from <live time>' for the highsec (or unknown security) structures; None when not
    at war or none exposed."""
    wars = _active(corp_row, now)
    # Unknown security counts as highsec, as in the planner's war cutoff: the safe side.
    exposed = [s for s in structures if s.get("system_security") is None or s["system_security"] >= HIGHSEC_MIN_SECURITY]
    if not wars or not exposed:
        return None
    return f"{len(exposed)} structure{'s' if len(exposed) != 1 else ''} exposed from {_fmt(min(w['live_at'] for w in wars))} UTC"


def wars_table_rows(wars: list[dict], corporation_id, alliance_id, now: datetime) -> list[dict]:
    """One row per stored war, ended wars last. Notification-only wars (negative id) have no allies or ISK."""
    live = {w["war_id"]: w for w in active_wars(wars, corporation_id=corporation_id, alliance_id=alliance_id, now=now)}
    rows = []
    for war in wars:
        w = live.get(war["war_id"])
        finished = parse_esi_datetime(war.get("finished"))
        started = parse_esi_datetime(war.get("started"))
        status = "ended" if finished and finished <= now else "pending" if started and started > now else "active"
        role = w["role"] if w else None
        if role is None:
            role = war_role(war, corporation_id=corporation_id, alliance_id=alliance_id) or "defender"
        opponent = war.get("aggressor_name") if role != "aggressor" else war.get("defender_name")
        local = war["war_id"] < 0
        allies = war.get("allies_json") or []
        rows.append({
            "Opponent": opponent or "unknown",
            "Their role": _opponent_role(role),
            "Status": status,
            "Declared": _fmt(parse_esi_datetime(war.get("declared"))),
            "Started": _fmt(parse_esi_datetime(war.get("started"))),
            "Finished": _fmt(parse_esi_datetime(war.get("finished"))) if war.get("finished") else "",
            "Mutual": "" if war.get("mutual") is None else ("yes" if war["mutual"] else "no"),
            "Allies": "" if local else str(len(allies)),
            "ISK destroyed (them / us)": "" if local else _isk_pair(war, role),
        })
    rows.sort(key=lambda r: r["Status"] == "ended")
    return rows


def _isk_pair(war: dict, role: str) -> str:
    agg, dfn = float(war.get("aggressor_isk_destroyed") or 0), float(war.get("defender_isk_destroyed") or 0)
    them, us = (agg, dfn) if role != "aggressor" else (dfn, agg)
    return f"{them:,.0f} / {us:,.0f}"


def pilot_assets_from_response(response) -> tuple[list[dict], Optional[str]]:
    """(pilots' assets, problem): problem is None when every pilot was read, else why the list is corp-only or partly."""
    if not isinstance(response, dict) or response.get("status") != "success":
        message = response.get("message") if isinstance(response, dict) else None
        return [], f"Pilot assets could not be read ({message or 'no answer'}); list is corp-only"
    assets = [a for entry in response.get("data") or [] if isinstance(entry, dict) for a in entry.get("assets") or []]
    if response.get("errors"):
        return assets, "Some pilot assets could not be read; list is partly corp-only"
    return assets, None
