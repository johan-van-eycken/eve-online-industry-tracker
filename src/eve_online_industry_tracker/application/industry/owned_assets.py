"""IndustryService: owned blueprints and item inventory per owner scope, live and historical.

A mixin of IndustryService (service.py); it holds no state of its own."""

from __future__ import annotations

import logging
from typing import Any

from sqlalchemy.exc import SQLAlchemyError
from eve_online_industry_tracker.db_models import (
    Blueprints,
    CharacterAssetHistoryModel,
    CharacterAssetsModel,
    CharacterIndustryJobsModel,
    CorporationAssetHistoryModel,
    CorporationAssetsModel,
    CorporationIndustryJobsModel,
)
from eve_online_industry_tracker.application.characters.cost_basis import asset_costs, related_owner_costs
from eve_online_industry_tracker.application.errors import ServiceError
from eve_online_industry_tracker.infrastructure.persistence import blueprints_repo
from eve_online_industry_tracker.application.industry.facilities import _ESI_ERRORS


# The service module's logger: it carries the QuietWarningsFilter (see service.py).
logger = logging.getLogger("eve_online_industry_tracker.application.industry.service")


class OwnedUnitCosts(dict):
    """{type_id: unit cost of the costed units of the owned stock}; known_share[type_id] (below 1)
    is the costed share of the on-hand units of a partly costed type: the rest has no cost.
    related: the types part of whose cost is another owner's (related_owner_costs), a proxy."""

    def __init__(self, costs: dict[int, float] | None = None, known_share: dict[int, float] | None = None,
                 related: set[int] | None = None) -> None:
        super().__init__(costs or {})
        self.known_share = dict(known_share or {})
        self.related = set(related or ())


class OwnedAssetsMixin:
    @staticmethod
    def _as_float(value: Any) -> float | None:
        try:
            if value is None:
                return None
            return float(value)
        except (TypeError, ValueError):
            return None

    @classmethod
    def _owned_take_unit_price(
        cls, owned_costs: dict[int, float], type_id: int, buy_unit_price: float | None, buy_price_source: Any,
    ) -> tuple[float | None, Any, bool]:
        """(unit price of owned stock taken, its price source, part of it has no cost): the costed
        share at its cost, the share without one (OwnedUnitCosts.known_share) at the buy price.
        A partly costed take is "owned_partial_cost" and one costed at another owner's cost
        "owned_related_cost": both estimates, unlike the certain "owned_asset_item_value"."""
        # shortcut: pro-rata and stateless, every take of a partly costed type mixes the same share, whatever
        # was taken before; upgrade by consuming the costed units first when the order of takes matters.
        cost = cls._as_float(owned_costs.get(type_id))
        if cost is None:
            return buy_unit_price, buy_price_source, True
        share = getattr(owned_costs, "known_share", {}).get(type_id, 1.0)
        if share >= 1.0:
            related = type_id in getattr(owned_costs, "related", ())
            return cost, "owned_related_cost" if related else "owned_asset_item_value", False
        if buy_unit_price is None:
            return cost, "owned_partial_cost", True
        return share * cost + (1.0 - share) * float(buy_unit_price), "owned_partial_cost", True

    @staticmethod
    def _optional_int(mapping: Any, key: str) -> int | None:
        """mapping[key] as an int; None when it is absent, None or not a
        number (unknown, never 0)."""
        value = mapping.get(key) if isinstance(mapping, dict) else None
        if value is None or isinstance(value, bool):
            return None
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _compact_owned_blueprint_asset(
        asset: CharacterAssetsModel | CorporationAssetsModel | None,
        *,
        character_name_by_id: dict[int, str] | None = None,
        corporation_name_by_id: dict[int, str] | None = None,
        top_location_name_by_id: dict[int, str] | None = None,
    ) -> dict[str, Any]:
        if asset is None:
            return {}

        payload = {
            "item_id": int(asset.item_id),
            "location_id": int(asset.location_id) if asset.location_id is not None else None,
            "location_type": asset.location_type,
            "location_flag": asset.location_flag,
            "top_location_id": int(asset.top_location_id) if asset.top_location_id is not None else None,
            "top_location_name": (
                (top_location_name_by_id or {}).get(int(asset.top_location_id))
                if asset.top_location_id is not None
                else None
            ),
            "container_name": asset.container_name,
            "ship_name": asset.ship_name,
            "is_singleton": bool(asset.is_singleton),
            "is_blueprint_copy": bool(asset.is_blueprint_copy),
            "runs": int(asset.blueprint_runs) if asset.blueprint_runs is not None else None,
            "material_efficiency": int(asset.blueprint_material_efficiency)
            if asset.blueprint_material_efficiency is not None
            else None,
            "time_efficiency": int(asset.blueprint_time_efficiency)
            if asset.blueprint_time_efficiency is not None
            else None,
            "quantity": int(asset.quantity),
            "acquisition_unit_cost": OwnedAssetsMixin._as_float(getattr(asset, "acquisition_unit_cost", None)),
            "acquisition_total_cost": OwnedAssetsMixin._as_float(getattr(asset, "acquisition_total_cost", None)),
        }
        if isinstance(asset, CharacterAssetsModel):
            character_id = int(asset.character_id)
            payload["character_id"] = character_id
            payload["character_name"] = (character_name_by_id or {}).get(character_id)
            payload["owner_type"] = "character"
        elif isinstance(asset, CorporationAssetsModel):
            corporation_id = int(asset.corporation_id)
            payload["corporation_id"] = corporation_id
            payload["corporation_name"] = (corporation_name_by_id or {}).get(corporation_id)
            payload["owner_type"] = "corporation"
        return payload

    @classmethod
    def _compact_owned_blueprint_assets(
        cls,
        assets: list[CharacterAssetsModel | CorporationAssetsModel] | None,
        *,
        character_name_by_id: dict[int, str] | None = None,
        corporation_name_by_id: dict[int, str] | None = None,
        top_location_name_by_id: dict[int, str] | None = None,
    ) -> dict[str, Any]:
        if not assets:
            return {}
        if len(assets) == 1:
            return cls._compact_owned_blueprint_asset(
                assets[0],
                character_name_by_id=character_name_by_id,
                corporation_name_by_id=corporation_name_by_id,
                top_location_name_by_id=top_location_name_by_id,
            )

        payloads = [
            cls._compact_owned_blueprint_asset(
                asset,
                character_name_by_id=character_name_by_id,
                corporation_name_by_id=corporation_name_by_id,
                top_location_name_by_id=top_location_name_by_id,
            )
            for asset in assets
        ]

        def common_value(field_name: str) -> Any:
            values = [payload.get(field_name) for payload in payloads if payload.get(field_name) not in {None, ""}]
            if not values:
                return None
            first_value = values[0]
            return first_value if all(value == first_value for value in values[1:]) else None

        character_name = common_value("character_name")
        corporation_name = common_value("corporation_name")
        owner_type = common_value("owner_type")
        if not character_name and not corporation_name:
            character_name = f"{len(payloads)} owned BPCs"
            owner_type = "multiple"

        return {
            "item_id": None,
            "item_ids": [payload.get("item_id") for payload in payloads if payload.get("item_id") is not None],
            "owner_type": owner_type,
            "character_id": common_value("character_id"),
            "character_name": character_name,
            "corporation_id": common_value("corporation_id"),
            "corporation_name": corporation_name,
            "location_id": common_value("location_id"),
            "location_type": common_value("location_type"),
            "location_flag": common_value("location_flag"),
            "top_location_id": common_value("top_location_id"),
            "top_location_name": common_value("top_location_name"),
            "container_name": common_value("container_name"),
            "ship_name": common_value("ship_name"),
            "is_singleton": False,
            "is_blueprint_copy": True,
            "runs": sum(max(0, int(payload.get("runs") or 0)) for payload in payloads) or None,
            "material_efficiency": common_value("material_efficiency"),
            "time_efficiency": common_value("time_efficiency"),
            "quantity": len(payloads),
            "acquisition_unit_cost": None,
            "acquisition_total_cost": sum(
                float(payload.get("acquisition_total_cost") or 0.0)
                for payload in payloads
                if payload.get("acquisition_total_cost") is not None
            ) or None,
        }

    @staticmethod
    def _latest_history_rows_by_item(rows: list[Any]) -> list[Any]:
        latest_by_item_id: dict[int, Any] = {}
        for row in sorted(
            rows,
            key=lambda value: (
                str(getattr(value, "observed_at", "") or ""),
                int(getattr(value, "id", 0) or 0),
            ),
            reverse=True,
        ):
            try:
                item_id = int(getattr(row, "item_id", 0) or 0)
            except (TypeError, ValueError):
                item_id = 0
            if item_id <= 0 or item_id in latest_by_item_id:
                continue
            latest_by_item_id[item_id] = row
        return list(latest_by_item_id.values())

    @staticmethod
    def _materialize_historical_blueprint_asset(
        row: CharacterAssetHistoryModel | CorporationAssetHistoryModel,
        *,
        owner_kind: str,
    ) -> CharacterAssetsModel | CorporationAssetsModel | None:
        try:
            item_id = int(getattr(row, "item_id", 0) or 0)
            type_id = int(getattr(row, "type_id", 0) or 0)
        except (TypeError, ValueError):
            return None
        if item_id <= 0 or type_id <= 0:
            return None

        payload = {
            "item_id": item_id,
            "type_id": type_id,
            "type_name": getattr(row, "type_name", None),
            "type_category_name": "Blueprint",
            "location_id": int(getattr(row, "location_id", 0) or 0),
            "location_type": getattr(row, "location_type", None),
            "location_flag": getattr(row, "location_flag", None),
            "top_location_id": int(getattr(row, "location_id", 0) or 0) or None,
            "is_singleton": bool(getattr(row, "is_singleton", True) if getattr(row, "is_singleton", None) is not None else True),
            "is_blueprint_copy": bool(getattr(row, "is_blueprint_copy", False)),
            "blueprint_runs": getattr(row, "blueprint_runs", None),
            "blueprint_time_efficiency": getattr(row, "blueprint_time_efficiency", None),
            "blueprint_material_efficiency": getattr(row, "blueprint_material_efficiency", None),
            "quantity": int(getattr(row, "quantity", 1) or 1),
            "is_container": False,
            "is_asset_safety_wrap": False,
            "is_ship": False,
            "is_office_folder": False,
            "acquisition_source": getattr(row, "acquisition_source", None),
            "acquisition_unit_cost": getattr(row, "acquisition_unit_cost", None),
            "acquisition_total_cost": getattr(row, "acquisition_total_cost", None),
            "acquisition_reference_type": getattr(row, "acquisition_reference_type", None),
            "acquisition_reference_id": getattr(row, "acquisition_reference_id", None),
            "acquisition_date": getattr(row, "acquisition_date", None),
        }

        if owner_kind == "character":
            payload["character_id"] = int(getattr(row, "character_id", 0) or 0)
            return CharacterAssetsModel(**payload)

        payload["corporation_id"] = int(getattr(row, "corporation_id", 0) or 0)
        return CorporationAssetsModel(**payload)

    #: Industry job statuses that no longer hold a blueprint.
    _TERMINAL_JOB_STATUSES = ("delivered", "cancelled", "reverted")

    def _active_job_blueprint_item_ids(self) -> set[int]:
        """The blueprint item_ids installed in active (not delivered,
        cancelled or reverted) character and corporation industry jobs; a
        NULL status counts as active, as in the daily planner's job read
        (NOT IN alone drops NULL rows). No error handler: an empty set would
        plan with busy BPCs' runs."""
        session: Any = self._sessions.app_session()
        try:
            out: set[int] = set()
            for model in (CharacterIndustryJobsModel, CorporationIndustryJobsModel):
                for (item_id,) in (
                    session.query(model.blueprint_item_id)
                    .filter(model.status.notin_(self._TERMINAL_JOB_STATUSES) | model.status.is_(None))
                    .filter(model.blueprint_item_id.isnot(None))
                    .all()
                ):
                    if int(item_id or 0) > 0:
                        out.add(int(item_id))
            return out
        finally:
            session.close()

    def _load_historical_blueprint_assets(
        self,
        *,
        app_session: Any,
        sde_session: Any,
        character_ids: list[int],
        corporation_ids: list[int],
        current_item_ids: set[int],
    ) -> tuple[list[CharacterAssetsModel], list[CorporationAssetsModel]]:
        candidate_character_rows: list[CharacterAssetHistoryModel] = []
        candidate_corporation_rows: list[CorporationAssetHistoryModel] = []

        normalized_character_ids = sorted({int(owner_id) for owner_id in character_ids if int(owner_id) > 0})
        normalized_corporation_ids = sorted({int(owner_id) for owner_id in corporation_ids if int(owner_id) > 0})

        # Only include historical blueprints that are currently locked inside an
        # active industry job.  A blueprint absent from both current assets and
        # any active job has been consumed (1-run BPC) or sold — not available.
        #
        # Track char-job and corp-job item IDs separately.  A blueprint installed
        # in a CORP job can appear in both character_asset_history (previous state)
        # and corporation_asset_history (state while at the corp structure).  Using a
        # single shared set would cause it to be emitted from both history sources,
        # producing a duplicate row in the product overview.
        _active_statuses = {"active", "paused", "ready"}
        in_active_char_job_item_ids: set[int] = set()
        in_active_corp_job_item_ids: set[int] = set()

        if normalized_character_ids:
            for (bp_item_id,) in (
                app_session.query(CharacterIndustryJobsModel.blueprint_item_id)
                .filter(CharacterIndustryJobsModel.character_id.in_(normalized_character_ids))
                .filter(CharacterIndustryJobsModel.status.in_(_active_statuses))
                .filter(CharacterIndustryJobsModel.blueprint_item_id.isnot(None))
                .all()
            ):
                in_active_char_job_item_ids.add(int(bp_item_id))

        if normalized_corporation_ids:
            for (bp_item_id,) in (
                app_session.query(CorporationIndustryJobsModel.blueprint_item_id)
                .filter(CorporationIndustryJobsModel.corporation_id.in_(normalized_corporation_ids))
                .filter(CorporationIndustryJobsModel.status.in_(_active_statuses))
                .filter(CorporationIndustryJobsModel.blueprint_item_id.isnot(None))
                .all()
            ):
                in_active_corp_job_item_ids.add(int(bp_item_id))

        # A blueprint locked in a corp job must NOT also appear as a historical char
        # asset — it would produce a duplicate product row.
        char_eligible_item_ids = in_active_char_job_item_ids - in_active_corp_job_item_ids

        # Only the history of those job blueprints is read: the whole history is millions of rows.
        if char_eligible_item_ids:
            candidate_character_rows = (
                app_session.query(CharacterAssetHistoryModel)
                .filter(CharacterAssetHistoryModel.character_id.in_(normalized_character_ids))
                .filter(CharacterAssetHistoryModel.item_id.in_(sorted(char_eligible_item_ids)))
                .all()
            )
        if in_active_corp_job_item_ids:
            candidate_corporation_rows = (
                app_session.query(CorporationAssetHistoryModel)
                .filter(CorporationAssetHistoryModel.corporation_id.in_(normalized_corporation_ids))
                .filter(CorporationAssetHistoryModel.item_id.in_(sorted(in_active_corp_job_item_ids)))
                .all()
            )

        latest_character_rows = self._latest_history_rows_by_item(candidate_character_rows)
        latest_corporation_rows = self._latest_history_rows_by_item(candidate_corporation_rows)
        candidate_type_ids = sorted(
            {
                int(getattr(row, "type_id", 0) or 0)
                for row in [*latest_character_rows, *latest_corporation_rows]
                if int(getattr(row, "type_id", 0) or 0) > 0
            }
        )
        if not candidate_type_ids:
            return [], []

        blueprint_type_ids = {
            int(blueprint_type_id)
            for (blueprint_type_id,) in (
                sde_session.query(Blueprints.blueprintTypeID)
                .filter(Blueprints.blueprintTypeID.in_(candidate_type_ids))
                .all()
            )
        }
        if not blueprint_type_ids:
            return [], []


        historical_character_assets: list[CharacterAssetsModel] = []
        for row in latest_character_rows:
            item_id = int(getattr(row, "item_id", 0) or 0)
            type_id = int(getattr(row, "type_id", 0) or 0)
            if item_id <= 0 or type_id not in blueprint_type_ids or item_id in current_item_ids:
                continue
            if item_id not in char_eligible_item_ids:
                continue
            asset = self._materialize_historical_blueprint_asset(row, owner_kind="character")
            if isinstance(asset, CharacterAssetsModel):
                historical_character_assets.append(asset)

        historical_corporation_assets: list[CorporationAssetsModel] = []
        for row in latest_corporation_rows:
            item_id = int(getattr(row, "item_id", 0) or 0)
            type_id = int(getattr(row, "type_id", 0) or 0)
            if item_id <= 0 or type_id not in blueprint_type_ids or item_id in current_item_ids:
                continue
            if item_id not in in_active_corp_job_item_ids:
                continue
            asset = self._materialize_historical_blueprint_asset(row, owner_kind="corporation")
            if isinstance(asset, CorporationAssetsModel):
                historical_corporation_assets.append(asset)

        return historical_character_assets, historical_corporation_assets

    def _ledger_market_prices(self) -> list[dict[str, Any]]:
        """The market prices the ledger replay uses (ESI's averages), [] when unavailable."""
        esi_service = getattr(self._state, "esi_service", None)
        if esi_service is None:
            return []
        try:
            prices = esi_service.get_market_prices()
        except _ESI_ERRORS as exc:
            logger.warning("Owned stock cost: market prices unavailable for the ledger FIFO: %s", exc)
            return []
        return prices if isinstance(prices, list) else []

    @staticmethod
    def _owner_fifo_unit_costs(
        *, app_session: Any, sde_session: Any, owner_kind: str, owner_id: int, quantities: dict[int, int],
        market_prices: list[dict[str, Any]], admin_settings: Any,
    ) -> dict[int, tuple[float | None, str, int]]:
        """The ledger FIFO cost of the owner's on-hand units (fifo_unit_costs); {} after a DB error."""
        from eve_online_industry_tracker.application.characters.realized_profit import (
            CharacterRealizedProfitLedgerService,
            CorporationRealizedProfitLedgerService,
        )
        service_class = (CorporationRealizedProfitLedgerService if owner_kind == "corporation"
                         else CharacterRealizedProfitLedgerService)
        try:
            return service_class(app_session=app_session, sde_session=sde_session, market_prices=market_prices,
                                 admin_settings=admin_settings).fifo_unit_costs(owner_id=int(owner_id), quantities=quantities)
        except SQLAlchemyError as exc:
            logger.warning("Owned stock cost: ledger FIFO unavailable for %s %s, using the asset costs: %s",
                           owner_kind, owner_id, exc)
            return {}

    @staticmethod
    def _scope_owner_id(owned_blueprints_scope: str, raw: str | None, kind: str) -> int:
        """The positive {kind} ID of an owned_blueprints_scope part. A missing,
        non-numeric or non-positive ID is the caller's error: a 400 naming
        it, instead of a scope that silently selects no assets."""
        try:
            owner_id = int(str(raw).strip()) if raw is not None else 0
        except ValueError:
            owner_id = 0
        if owner_id <= 0:
            raise ServiceError(
                f"owned_blueprints_scope {owned_blueprints_scope!r}: {raw!r} is not a valid {kind} ID",
                status_code=400,
            )
        return owner_id

    @classmethod
    def _resolve_scope_owner_ids(
        cls, owned_blueprints_scope: str, character_ids: list[int], corporation_ids: list[int],
    ) -> tuple[list[int], list[int]]:
        """(character IDs, corporation IDs) an owned_blueprints_scope selects:
        the one rule for owned blueprints and owned inventory. The "all" scopes
        take the known pilots and their corporations; an unknown scope is a 400."""
        normalized_scope = (owned_blueprints_scope or "all_characters").strip().lower()
        kind, _, rest = normalized_scope.partition(":")
        if kind == "character":
            return [cls._scope_owner_id(owned_blueprints_scope, rest, "character")], []
        if kind == "corporation":
            return [], [cls._scope_owner_id(owned_blueprints_scope, rest, "corporation")]
        if kind == "character_and_corporation":
            parts = normalized_scope.split(":")
            return (
                [cls._scope_owner_id(owned_blueprints_scope, parts[1] if len(parts) > 1 else None, "character")],
                [cls._scope_owner_id(owned_blueprints_scope, parts[2] if len(parts) > 2 else None, "corporation")],
            )
        by_scope = {
            "all_characters": (character_ids, []),
            "character_and_corporations": (character_ids, corporation_ids),
            "all_corporations": ([], corporation_ids),
            "all": (character_ids, corporation_ids),
        }
        if normalized_scope not in by_scope:
            raise ServiceError(f"owned_blueprints_scope {owned_blueprints_scope!r} is not a known scope", status_code=400)
        return list(by_scope[normalized_scope][0]), list(by_scope[normalized_scope][1])

    def _get_owned_blueprint_assets(
        self,
        *,
        owned_blueprints_scope: str,
    ) -> tuple[
        list[CharacterAssetsModel],
        list[CorporationAssetsModel],
        dict[int, str],
        dict[int, str],
        dict[int, str],
    ]:
        session: Any = self._sessions.app_session()
        sde_session: Any = self._sessions.sde_session()
        try:
            characters = self._state.char_manager.get_characters() or []
            character_ids: list[int] = []
            corporation_ids: list[int] = []
            for character in characters:
                if not isinstance(character, dict):
                    continue
                try:
                    character_id = int(character.get("character_id") or 0)
                except (TypeError, ValueError):
                    character_id = 0
                try:
                    corporation_id = int(character.get("corporation_id") or 0)
                except (TypeError, ValueError):
                    corporation_id = 0
                if character_id > 0:
                    character_ids.append(character_id)
                if corporation_id > 0:
                    corporation_ids.append(corporation_id)

            character_name_by_id = blueprints_repo.get_character_name_map(session, character_ids)
            corporation_name_by_id = blueprints_repo.get_corporation_name_map(session, corporation_ids)

            for character in characters:
                if not isinstance(character, dict):
                    continue
                try:
                    character_id = int(character.get("character_id") or 0)
                except (TypeError, ValueError):
                    character_id = 0
                character_name = str(character.get("character_name") or character.get("name") or "").strip()
                if character_id > 0 and character_name:
                    character_name_by_id[character_id] = character_name

            corp_manager = getattr(self._state, "corp_manager", None)
            try:
                corporations = (corp_manager.get_corporations() or []) if corp_manager is not None else []
            except SQLAlchemyError as exc:
                # Cosmetic (the corporation names): the overview refresh must not fail on it.
                logger.warning("Owned assets: the corporation names cannot be read (%s); the blueprints keep their "
                               "corporation IDs", exc)
                corporations = []
            for corporation in corporations:
                if not isinstance(corporation, dict):
                    continue
                try:
                    corporation_id = int(corporation.get("corporation_id") or 0)
                except (TypeError, ValueError):
                    corporation_id = 0
                corporation_name = str(corporation.get("corporation_name") or corporation.get("name") or "").strip()
                if corporation_id > 0 and corporation_name:
                    corporation_name_by_id[corporation_id] = corporation_name

            def resolve_top_location_name_map(
                assets: list[CharacterAssetsModel | CorporationAssetsModel],
            ) -> dict[int, str]:
                if self._state.esi_service is None:
                    return {}
                top_location_ids: set[int] = set()
                for asset in assets:
                    raw_top_location_id = getattr(asset, "top_location_id", None)
                    if raw_top_location_id is None:
                        continue
                    top_location_id = int(raw_top_location_id)
                    if top_location_id > 0:
                        top_location_ids.add(top_location_id)
                out: dict[int, str] = {}
                for top_location_id in sorted(top_location_ids):
                    try:
                        location_info = self._state.esi_service.get_location_info(
                            int(top_location_id),
                            suppress_forbidden_log=True,
                            suppress_not_found_log=True,
                        )
                    except _ESI_ERRORS:
                        continue  # cosmetic: the location keeps its ID
                    if not isinstance(location_info, dict):
                        continue
                    name = location_info.get("name")
                    if isinstance(name, str) and name:
                        out[int(top_location_id)] = name
                return out

            scoped_character_ids, scoped_corporation_ids = self._resolve_scope_owner_ids(
                owned_blueprints_scope, character_ids, corporation_ids,
            )
            character_assets = blueprints_repo.get_character_blueprint_assets_for_ids(session, scoped_character_ids)
            corporation_assets = blueprints_repo.get_corporation_blueprint_assets_for_ids(session, scoped_corporation_ids)
            historical_character_assets, historical_corporation_assets = self._load_historical_blueprint_assets(
                app_session=session,
                sde_session=sde_session,
                character_ids=scoped_character_ids,
                corporation_ids=scoped_corporation_ids,
                current_item_ids={
                    *[int(getattr(asset, "item_id", 0) or 0) for asset in character_assets],
                    *[int(getattr(asset, "item_id", 0) or 0) for asset in corporation_assets],
                },
            )
            character_assets.extend(historical_character_assets)
            corporation_assets.extend(historical_corporation_assets)
            top_location_name_by_id = resolve_top_location_name_map([*character_assets, *corporation_assets])
            return (
                character_assets,
                corporation_assets,
                character_name_by_id,
                corporation_name_by_id,
                top_location_name_by_id,
            )
        finally:
            try:
                session.close()
            except SQLAlchemyError:
                pass
            try:
                sde_session.close()
            except SQLAlchemyError:
                pass

    def _get_owned_item_inventory(
        self,
        *,
        owned_blueprints_scope: str,
        corporation_hangar_flags: list[str] | None = None,
        fifo_cache: dict[tuple, dict] | None = None,
    ) -> tuple[dict[int, int], OwnedUnitCosts]:
        session: Any = self._sessions.app_session()
        sde_session: Any = self._sessions.sde_session()
        try:
            characters = self._state.char_manager.get_characters() or []
            character_ids: list[int] = []
            corporation_ids: list[int] = []
            for character in characters:
                if not isinstance(character, dict):
                    continue
                try:
                    character_id = int(character.get("character_id") or 0)
                except (TypeError, ValueError):
                    character_id = 0
                try:
                    corporation_id = int(character.get("corporation_id") or 0)
                except (TypeError, ValueError):
                    corporation_id = 0
                if character_id > 0:
                    character_ids.append(character_id)
                if corporation_id > 0:
                    corporation_ids.append(corporation_id)

            def query_character_assets(ids: list[int]) -> list[CharacterAssetsModel]:
                normalized_ids = sorted({int(asset_id) for asset_id in ids if int(asset_id) > 0})
                if not normalized_ids:
                    return []
                return (
                    session.query(CharacterAssetsModel)
                    .filter(CharacterAssetsModel.character_id.in_(normalized_ids))
                    .all()
                )

            # Hangar flag filter is solely controlled by the caller via corporation_hangar_flags.
            # None means no filter (return all assets); a non-empty list restricts to those flags.
            _hangar_flags: list[str] | None = corporation_hangar_flags

            def query_corporation_assets(ids: list[int]) -> list[CorporationAssetsModel]:
                normalized_ids = sorted({int(asset_id) for asset_id in ids if int(asset_id) > 0})
                if not normalized_ids:
                    return []
                q = (
                    session.query(CorporationAssetsModel)
                    .filter(CorporationAssetsModel.corporation_id.in_(normalized_ids))
                )
                if _hangar_flags:
                    q = q.filter(CorporationAssetsModel.location_flag.in_(_hangar_flags))
                return q.all()

            scoped_character_ids, scoped_corporation_ids = self._resolve_scope_owner_ids(
                owned_blueprints_scope, character_ids, corporation_ids,
            )
            character_assets = query_character_assets(scoped_character_ids)
            corporation_assets = query_corporation_assets(scoped_corporation_ids)

            # On-hand units per owner (excluding blueprints): each owner's stock costs its own ledger FIFO.
            quantity_by_type_id: dict[int, int] = {}
            on_hand_by_owner: dict[tuple[str, int], dict[int, int]] = {}
            for asset in [*character_assets, *corporation_assets]:
                try:
                    type_id = int(asset.type_id or 0)
                except (TypeError, ValueError):
                    type_id = 0
                if type_id <= 0 or str(getattr(asset, "type_category_name", "") or "") == "Blueprint":
                    continue
                try:
                    quantity = int(getattr(asset, "quantity", 0) or 0)
                except (TypeError, ValueError):
                    quantity = 0
                if quantity <= 0:
                    continue
                quantity_by_type_id[type_id] = int(quantity_by_type_id.get(type_id, 0)) + quantity
                owner = (("corporation", int(asset.corporation_id)) if isinstance(asset, CorporationAssetsModel)
                         else ("character", int(asset.character_id)))
                owner_quantities = on_hand_by_owner.setdefault(owner, {})
                owner_quantities[type_id] = owner_quantities.get(type_id, 0) + quantity

            if not quantity_by_type_id:
                return {}, OwnedUnitCosts()

            # Per owner, the ledger FIFO prices its units; the units it leaves unpriced take the owner's
            # asset cost or asset history, else a related owner's recorded cost, else no cost (the
            # buy price, flagged uses_unknown_owned_cost_basis). Owners are weighted by their units.
            fifo_cache = {} if fifo_cache is None else fifo_cache
            market_prices: list[dict[str, Any]] | None = None
            cost_total: dict[int, float] = {}
            costed_qty: dict[int, int] = {}
            related_types: set[int] = set()

            def add(type_id: int, unit_cost: float, quantity: int) -> None:
                cost_total[type_id] = cost_total.get(type_id, 0.0) + float(unit_cost) * quantity
                costed_qty[type_id] = costed_qty.get(type_id, 0) + quantity

            for (owner_kind, owner_id), owner_quantities in on_hand_by_owner.items():
                # The corp walk skips pilot residuals by the pilots' on-hand stock, read in the walk.
                key = (owner_kind, owner_id, frozenset(owner_quantities.items()))
                if key not in fifo_cache:
                    if market_prices is None:
                        market_prices = self._ledger_market_prices()
                    fifo_cache[key] = self._owner_fifo_unit_costs(
                        app_session=session, sde_session=sde_session, owner_kind=owner_kind, owner_id=owner_id,
                        quantities=owner_quantities, market_prices=market_prices,
                        admin_settings=getattr(self._state, "admin_settings", None))
                fifo = fifo_cache[key]
                unpriced: dict[int, int] = {}
                for type_id, quantity in owner_quantities.items():
                    unit_cost, _label, priced = fifo.get(type_id) or (None, "", 0)
                    if unit_cost is not None and priced > 0:
                        add(type_id, unit_cost, priced)
                    if quantity > priced:
                        unpriced[type_id] = quantity - priced
                if not unpriced:
                    continue
                # The hangar flags filter the corp's current assets only, not its asset history.
                owner_costs: dict[int, tuple] = asset_costs(
                    app_session=session, owner_kind=owner_kind, owner_id=owner_id, type_ids=unpriced,
                    location_flags=corporation_hangar_flags if owner_kind == "corporation" else None)
                missing = [type_id for type_id in unpriced if type_id not in owner_costs]
                related = related_owner_costs(
                    app_session=session, owner_kind=owner_kind, owner_id=owner_id, type_ids=missing) if missing else {}
                for type_id, quantity in unpriced.items():
                    if type_id in owner_costs:
                        # Current assets cost only the units of their rows with a cost; the rest stay unknown.
                        unit_cost, _source, _kind, costed_units = owner_costs[type_id]
                        add(type_id, unit_cost, quantity if costed_units is None else min(quantity, costed_units))
                    elif type_id in related:
                        add(type_id, related[type_id][0], quantity)
                        related_types.add(type_id)
            unit_cost_by_type_id = OwnedUnitCosts(
                {type_id: total / costed_qty[type_id] for type_id, total in cost_total.items()},
                {type_id: qty / quantity_by_type_id[type_id] for type_id, qty in costed_qty.items()
                 if qty < quantity_by_type_id[type_id]},
                related_types)
            return quantity_by_type_id, unit_cost_by_type_id
        finally:
            try:
                session.close()
            except SQLAlchemyError:
                pass
            try:
                sde_session.close()
            except SQLAlchemyError:
                pass
