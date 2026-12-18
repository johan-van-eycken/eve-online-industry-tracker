"""The one cost-basis chain of an owner's stock of a type: next ledger lot, the owner's
asset cost, the owner's asset history, a related owner's recorded cost, else unknown
(never the order's own price)."""
from __future__ import annotations

from typing import Any, Collection, Iterable, Literal, Mapping

from eve_online_industry_tracker.application.characters.asset_provenance import COMPLETED_JOB_STATUSES
from eve_online_industry_tracker.infrastructure.models import (
    CharacterAssetHistoryModel,
    CharacterAssetsModel,
    CharacterIndustryJobsModel,
    CharacterModel,
    CharacterWalletTransactionsModel,
    CorporationAssetHistoryModel,
    CorporationAssetsModel,
    CorporationIndustryJobsModel,
    CorporationModel,
    CorporationWalletTransactionsModel,
)

OwnerKind = Literal["character", "corporation"]


def fifo_acquisition_source(detail: str | None) -> str:
    """The acquisition source of a FIFO lot from its label ("fifo: industry job N")."""
    text = str(detail or "")
    if "industry job" in text or "industry_build" in text:
        return "manufactured"
    if "wallet transaction" in text or "market_buy" in text:
        return "bought"
    return text.removeprefix("fifo: ") or "unknown"


def _models(owner_kind: OwnerKind) -> tuple[Any, Any, str]:
    """(assets model, asset history model, owner id column) of an owner kind."""
    if owner_kind == "corporation":
        return CorporationAssetsModel, CorporationAssetHistoryModel, "corporation_id"
    return CharacterAssetsModel, CharacterAssetHistoryModel, "character_id"


def _recorded_source(source: str | None, reference_type: str | None) -> str:
    """The row's own source; a row without one is "manufactured" when an industry job recorded it, else "recorded"."""
    return source or ("manufactured" if reference_type == "industry_job" else "recorded")


def asset_costs(
    *, app_session: Any, owner_kind: OwnerKind, owner_id: int, type_ids: Iterable[int],
    location_flags: Collection[str] | None = None,
) -> dict[int, tuple[float, str | None, str, int | None]]:
    """{type_id: (unit cost, acquisition source, "asset" | "asset_history", costed units)}: per
    type the quantity-weighted cost of the owner's current assets (in location_flags, when given)
    over the units of the rows that carry a cost (costed units), else the owner's latest
    asset-history row with a cost (costed units None: a per-type cost). Types without either
    are left out. One asset query and one history query."""
    assets_model, history_model, owner_col = _models(owner_kind)
    wanted = {int(type_id) for type_id in type_ids}
    if not wanted:
        return {}
    query = app_session.query(assets_model).filter(
        getattr(assets_model, owner_col) == int(owner_id), assets_model.type_id.in_(wanted))
    if location_flags:
        query = query.filter(assets_model.location_flag.in_(list(location_flags)))
    totals: dict[int, list] = {}  # type: [total cost, costed quantity, sources]
    for asset in query.all():
        total = totals.setdefault(int(asset.type_id), [0.0, 0, set()])
        if asset.acquisition_unit_cost and asset.acquisition_unit_cost > 0 and asset.quantity and asset.quantity > 0:
            total[0] += asset.acquisition_unit_cost * asset.quantity
            total[1] += asset.quantity
        if asset.acquisition_source:
            total[2].add(asset.acquisition_source)
    out: dict[int, tuple[float, str | None, str, int | None]] = {}
    for type_id, (total_cost, total_qty, sources) in totals.items():
        if total_qty > 0:
            source = ("manufactured" if "manufactured" in sources
                      else "bought" if "bought" in sources or "market" in sources
                      else sorted(sources)[0] if sources else None)
            out[type_id] = (total_cost / total_qty, source, "asset", total_qty)
    rest = wanted - set(out)
    if rest:
        rows = (
            app_session.query(history_model.type_id, history_model.acquisition_unit_cost,
                              history_model.acquisition_source, history_model.acquisition_reference_type)
            .filter(getattr(history_model, owner_col) == int(owner_id), history_model.type_id.in_(rest),
                    history_model.acquisition_unit_cost.isnot(None), history_model.acquisition_unit_cost > 0)
            .order_by(history_model.observed_at.desc(), history_model.id.desc())
        )
        for type_id, unit_cost, source, reference_type in rows:
            out.setdefault(int(type_id), (float(unit_cost), _recorded_source(source, reference_type), "asset_history", None))
    return out


def asset_cost(
    *, app_session: Any, owner_kind: OwnerKind, owner_id: int, type_id: int,
) -> tuple[float | None, str | None, str | None]:
    """asset_costs of one type without its costed units; (None, None, None) without one."""
    found = asset_costs(app_session=app_session, owner_kind=owner_kind, owner_id=owner_id, type_ids=[type_id])
    return found[int(type_id)][:3] if int(type_id) in found else (None, None, None)


def related_owner_costs(
    *, app_session: Any, owner_kind: OwnerKind, owner_id: int, type_ids: Iterable[int],
) -> dict[int, tuple[float, str, str]]:
    """{type_id: (unit cost, acquisition source, "from <owner> <buy|build|assets|history>")}: the
    most recent recorded unit cost of the type at a related owner: every tracked owner (each
    characters and corporations row), the owner itself left out. A ledger lot source (a market
    buy or a finished build) wins over an asset or asset-history cost. Types without one are left out."""
    wanted = {int(type_id) for type_id in type_ids}
    if not wanted:
        return {}
    names: dict[tuple[str, int], str] = {
        ("character", int(c)): n for c, n in app_session.query(CharacterModel.character_id, CharacterModel.character_name)}
    names.update({("corporation", int(c)): n or f"corporation {int(c)}" for c, n in app_session.query(
        CorporationModel.corporation_id, CorporationModel.corporation_name)})
    names.pop((owner_kind, int(owner_id)), None)
    ids = {kind: [i for k, i in names if k == kind] for kind in ("character", "corporation")}
    if not names:
        return {}

    def pick(candidates) -> dict[int, tuple[float, str, str]]:
        # candidates: (kind, owner id, type id, date, unit cost, acquisition source, label)
        best: dict[int, tuple] = {}
        for kind, owner, type_id, date, cost, source, label in candidates:
            if cost and cost > 0 and (type_id not in best or str(date or "") > best[type_id][0]):
                best[int(type_id)] = (str(date or ""), float(cost), source, f"from {names[(kind, int(owner))]} {label}")
        return {type_id: entry[1:] for type_id, entry in best.items()}

    def ledger_lots():
        for kind, wallet, jobs, col in (
                ("character", CharacterWalletTransactionsModel, CharacterIndustryJobsModel, "character_id"),
                ("corporation", CorporationWalletTransactionsModel, CorporationIndustryJobsModel, "corporation_id")):
            if not ids[kind]:
                continue
            for owner, type_id, date, cost in app_session.query(
                    getattr(wallet, col), wallet.type_id, wallet.date, wallet.unit_price).filter(
                    getattr(wallet, col).in_(ids[kind]), wallet.is_buy.is_(True), wallet.type_id.in_(wanted)):
                yield kind, owner, type_id, date, cost, "bought", "buy"
            for owner, type_id, completed, ended, cost, status in app_session.query(
                    getattr(jobs, col), jobs.product_type_id, jobs.completed_date, jobs.end_date,
                    jobs.unit_build_cost, jobs.status).filter(
                    getattr(jobs, col).in_(ids[kind]), jobs.product_type_id.in_(wanted)):
                if str(status or "").strip().lower() in COMPLETED_JOB_STATUSES:
                    yield kind, owner, type_id, completed or ended, cost, "manufactured", "build"

    def recorded_assets(types):
        for kind in ("character", "corporation"):
            if not ids[kind]:
                continue
            assets_model, history_model, col = _models(kind)
            for model, date_col, label in ((assets_model, assets_model.acquisition_date, "assets"),
                                           (history_model, history_model.observed_at, "history")):
                for owner, type_id, date, cost, source, reference_type in app_session.query(
                        getattr(model, col), model.type_id, date_col, model.acquisition_unit_cost,
                        model.acquisition_source, model.acquisition_reference_type).filter(
                        getattr(model, col).in_(ids[kind]), model.type_id.in_(types),
                        model.acquisition_unit_cost > 0):
                    yield kind, owner, type_id, date, cost, _recorded_source(source, reference_type), label

    out = pick(ledger_lots())
    rest = wanted - set(out)
    if rest:
        out.update(pick(recorded_assets(rest)))
    return out


def cost_basis(
    *, app_session: Any, owner_kind: OwnerKind, owner_id: int, type_id: int,
    fifo: Mapping[int, tuple[float | None, str]],
) -> tuple[float | None, str | None, str | None, str]:
    """(unit cost, acquisition source, cost source, detail); the cost is None when unknown.
    detail is the ledger's label (why it had no lot, when another step answered)."""
    fifo_cost, detail = fifo.get(int(type_id)) or (None, f"fifo: no open lot of type {int(type_id)}")
    if fifo_cost is not None and fifo_cost > 0:
        return float(fifo_cost), fifo_acquisition_source(detail), "ledger_fifo", detail
    cost, source, kind = asset_cost(app_session=app_session, owner_kind=owner_kind, owner_id=int(owner_id), type_id=int(type_id))
    if cost is None:
        related = related_owner_costs(app_session=app_session, owner_kind=owner_kind, owner_id=int(owner_id),
                                      type_ids=[int(type_id)]).get(int(type_id))
        if related is not None:
            return related[0], related[1], "related_owner", related[2]
    return cost, source, kind, detail
