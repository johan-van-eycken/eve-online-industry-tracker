"""War cutoff: no new job that would outlive a war-exposed highsec corp structure. Pure; times aware UTC."""
from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any, Callable, Iterable

from eve_online_industry_tracker.application.corporations.war_status import active_wars, war_status_unknown
from eve_online_industry_tracker.application.industry import overview_row as orow

HIGHSEC_MIN_SECURITY = 0.45
OPEN_STATES = ("shield_vulnerable", "", None)


def _fmt(dt: datetime) -> str:
    return dt.strftime("%d-%m-%Y %H:%M UTC")


def war_exposure(corporations: Iterable[dict], *, grace_hours: float, now: datetime) -> tuple[dict[int, dict], dict]:
    """({structure_id: {label, live_at, cutoff}}, summary part) over the corps' stored wars and structures.
    cutoff None: the structure is not shield_vulnerable, so nothing new goes there."""
    exposed: dict[int, dict] = {}
    summary: dict[str, Any] = {}
    unknown: list[str] = []
    for corp in corporations:
        if "wars_refreshed_at" not in corp:
            continue  # a lightweight (non-director) corp: no structures, its status is always unknown
        reason = war_status_unknown(corp, now)
        if reason:
            unknown.append(reason)
        wars = active_wars(corp.get("wars") or [], corporation_id=corp.get("corporation_id"),
                           alliance_id=corp.get("alliance_id"), now=now)
        if not wars:
            continue
        first = min(wars, key=lambda w: w["live_at"])
        live_at = first["live_at"]
        cutoff = live_at + timedelta(hours=float(grace_hours))
        labels = []
        for s in corp.get("structures") or []:
            security = s.get("system_security")
            if security is not None and security < HIGHSEC_MIN_SECURITY:
                continue  # unknown security counts as highsec: the safe side
            name = s.get("structure_name") or str(s.get("structure_id"))
            is_open = s.get("state") in OPEN_STATES
            labels.append(name if is_open else f"{name} ({s.get('state')})")
            exposed[int(s["structure_id"])] = {
                "label": labels[-1], "live_at": live_at, "cutoff": cutoff if is_open else None,
            }
        # shortcut: the summary names the first corp at war only; upgrade when one plan covers several at-war corps.
        summary.setdefault("war", {
            "corporation": corp.get("corporation_name"), "opponent": first.get("opponent_name"),
            "live_at": live_at.isoformat(), "cutoff": cutoff.isoformat(), "exposed_structures": labels, "held_back": 0,
        })
    if unknown:
        summary["war_status_unknown"] = "war status unknown: " + "; ".join(unknown)
    return exposed, summary


def sub_waits(decisions: Iterable[Any], seconds_per_run: Callable[[int], float | None]) -> dict[int, float | None]:
    """{parent type_id: seconds until today's sub-builds of its components end} (the critical path: the
    longest job chain, a queued job after the one it waits on); None when a component's job time is unknown."""
    waits: dict[int, float | None] = {}
    for sub in decisions:
        if not sub.is_sub_component or sub.decision != "build":
            continue
        row = sub.overview_row
        per_run = seconds_per_run(int(sub.type_id))
        ends: list[float] = []
        for job in row.get("sub_job_batches") or []:
            after = job.get("after_job")
            before = ends[after - 1] if isinstance(after, int) and 1 <= after <= len(ends) else 0.0
            ends.append(before + float(job.get("runs") or 0) * per_run if per_run else float("nan"))
        longest = None if any(e != e for e in ends) else max(ends, default=0.0)
        for parent in row.get("requested_by_type_ids") or []:
            known = waits.get(int(parent), 0.0)
            waits[int(parent)] = None if known is None or longest is None else max(known, longest)
    return waits


class WarGate:
    """Holds back a new job that, started now, would end after the cutoff of the war-exposed structure its
    row's industry profile names. Every hold is kept in `held` ({type_id: reason}) for the plan summary."""

    def __init__(self, exposed: dict[int, dict], rows: Iterable[dict], now: datetime) -> None:
        self.exposed, self.now = exposed, now
        self.held: dict[int, str] = {}
        self.waits: dict[int, float | None] = {}  # sub_waits, set after chain planning
        self._structure: dict[int, Any] = {}
        for row in rows:
            profile = orow.get_manufacturing_job(row).get("industry_profile")
            if isinstance(profile, dict):
                self._structure[int(row.get("type_id") or 0)] = profile.get("location_id") or profile.get("facility_id")

    def reason(self, type_ids: Iterable[int], seconds: float | None) -> str | None:
        """The war reason for a job of `seconds` (None: unknown) in the structure of the rows of `type_ids`."""
        if not self.exposed:
            return None
        known = [self._structure[int(t)] for t in type_ids if int(t) in self._structure]
        # shortcut: a job whose rows name no profile is held by every exposed structure; upgrade when
        # every job carries the structure it is installed in.
        entries = [self.exposed[k] for k in known if k in self.exposed] if known else list(self.exposed.values())
        end = None if seconds is None else self.now + timedelta(seconds=float(seconds))
        for entry in entries:
            if entry["cutoff"] is None or end is None or end > entry["cutoff"]:
                return (f"war: {entry['label']} exposed from {_fmt(entry['live_at'])}; "
                        f"job would end {_fmt(end) if end else 'at an unknown time'}")
        return None

    def hold(self, type_id: int, type_ids: Iterable[int], seconds: float | None) -> str | None:
        """reason(), recorded under type_id when the job is held back."""
        why = self.reason(type_ids, seconds)
        if why is not None:
            self.held.setdefault(int(type_id), why)
        return why

    def manufacture(self, type_id: int, row: dict, seconds: float | None = None) -> str | None:
        """A top-level batch: it starts once today's sub-builds of its components end (self.waits).
        seconds: the job's time at its assigned pilot; None: the row's (builder pilot's) time."""
        elapsed = orow.get_elapsed_time_seconds(row) if seconds is None else seconds
        wait = self.waits.get(int(type_id), 0.0)
        return self.hold(type_id, [type_id], None if elapsed is None or wait is None else wait + elapsed)
