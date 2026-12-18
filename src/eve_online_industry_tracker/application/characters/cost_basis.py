"""The one cost-basis chain of an owner's stock of a type: next ledger lot, the owner's
asset cost, the owner's asset history, else unknown (never the order's own price)."""
from __future__ import annotations

from typing import Any, Literal, Mapping

from eve_online_industry_tracker.infrastructure.models import (
    CharacterAssetHistoryModel,
    CharacterAssetsModel,
    CorporationAssetHistoryModel,
    CorporationAssetsModel,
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


def asset_cost(
    *, app_session: Any, owner_kind: OwnerKind, owner_id: int, type_id: int,
) -> tuple[float | None, str | None, str | None]:
    """(unit cost, acquisition source, "asset" | "asset_history"): the quantity-weighted cost
    of the owner's current assets, else the owner's latest asset-history row with a cost."""
    assets_model, history_model = ((CorporationAssetsModel, CorporationAssetHistoryModel) if owner_kind == "corporation"
                                   else (CharacterAssetsModel, CharacterAssetHistoryModel))
    owner_col = "corporation_id" if owner_kind == "corporation" else "character_id"
    assets = app_session.query(assets_model).filter(
        getattr(assets_model, owner_col) == owner_id, assets_model.type_id == type_id).all()
    total_cost, total_qty, sources = 0.0, 0, set()
    for asset in assets:
        if asset.acquisition_unit_cost and asset.acquisition_unit_cost > 0 and asset.quantity and asset.quantity > 0:
            total_cost += asset.acquisition_unit_cost * asset.quantity
            total_qty += asset.quantity
        if asset.acquisition_source:
            sources.add(asset.acquisition_source)
    if total_qty > 0:
        source = ("manufactured" if "manufactured" in sources
                  else "bought" if "bought" in sources or "market" in sources
                  else sorted(sources)[0] if sources else None)
        return total_cost / total_qty, source, "asset"
    row = (
        app_session.query(history_model)
        .filter(getattr(history_model, owner_col) == owner_id, history_model.type_id == type_id,
                history_model.acquisition_unit_cost.isnot(None), history_model.acquisition_unit_cost > 0)
        .order_by(history_model.observed_at.desc())
        .first()
    )
    if row is not None:
        return float(row.acquisition_unit_cost), row.acquisition_source or "unknown", "asset_history"
    return None, None, None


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
    return cost, source, kind, detail
