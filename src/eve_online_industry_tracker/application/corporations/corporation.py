import logging
import json
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Optional, List, Dict, Any

from sqlalchemy.exc import OperationalError, SQLAlchemyError

from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from eve_online_industry_tracker.infrastructure.esi_client import ESI_REQUEST_ERRORS, esi_get_back_to_known, transaction_key

from eve_online_industry_tracker.config.config_manager import ConfigManager
from eve_online_industry_tracker.infrastructure.database_manager import DatabaseManager
from eve_online_industry_tracker.infrastructure.sde.types import asset_volumes
from eve_online_industry_tracker.infrastructure.persistence import market_order_issues_repo, market_order_snapshots_repo
from eve_online_industry_tracker.infrastructure.models import CorporationModel, CorporationStructuresModel \
    , CorporationMemberModel, CorporationAssetsModel
from eve_online_industry_tracker.infrastructure.models import Types, Groups, Categories, Factions, Races, NpcCorporations
from eve_online_industry_tracker.infrastructure.models import CorporationWalletJournalModel, CorporationWalletTransactionsModel, CorporationIndustryJobsModel
from eve_online_industry_tracker.infrastructure.models import CorporationMarketOrdersModel, CorporationWarModel, StructureAlertModel
from eve_online_industry_tracker.application.corporations.war_status import (
    parse_esi_datetime,
    parse_structure_alerts,
    same_war,
    war_end,
    war_role,
    wars_from_notifications,
    wars_without_end_reason,
)
from eve_online_industry_tracker.application.characters.character import Character
from eve_online_industry_tracker.application.characters.character_manager import CharacterManager
from eve_online_industry_tracker.application.characters.asset_provenance import (
    build_market_price_map,
    build_cost_map_for_assets,
    build_invention_cost_per_run_by_blueprint_type,
    RealizedInventionRefresh,
    invention_cost_source_for,
    industry_job_material_type_ids,
    load_owner_invention_evidence,
    resolve_industry_job_cost_snapshot,
    backfill_historical_market_costs,
    add_consumed_input_lots,
    keep_ledger_job_cost,
    subtract_consumed_input_lots,
)
from eve_online_industry_tracker.application.characters.asset_history import (
    backfill_wallet_buy_acquisitions,
    build_historical_input_cost_lookup,
    clear_historical_backfill,
    lookup_historical_blueprint_provenance,
    record_historical_acquisition,
    sync_asset_history,
)
from eve_online_industry_tracker.infrastructure.esi_versions import (
    ESI_CHAR_PUBLIC,
    ESI_CHARACTER_NOTIFICATIONS,
    ESI_WAR,
    ESI_WARS,
    ESI_CORP_PUBLIC,
    ESI_CORP_DIVISIONS,
    ESI_CORP_WALLETS,
    ESI_CORP_WALLETS_JOURNAL,
    ESI_CORP_WALLETS_TRANSACTIONS,
    ESI_CORP_STANDINGS,
    ESI_CORP_STRUCTURES,
    ESI_CORP_MEMBERS,
    ESI_CORP_MEMBERS_TITLES,
    ESI_CORP_TITLES,
    ESI_CORP_ORDERS,
    ESI_CORP_ORDERS_HISTORY,
    ESI_CORP_ASSETS,
    ESI_CORP_ASSETS_NAMES,
    ESI_CORP_BLUEPRINTS,
    ESI_CORP_INDUSTRY_JOBS,
    ESI_MARKETS_PRICES,
    ESI_UNIVERSE_SYSTEMS,
    ESI_UNIVERSE_CONSTELLATIONS,
    ESI_UNIVERSE_REGIONS,
)


def _serialize_rows(rows: list) -> list[dict]:
    """Serialize a list of SQLAlchemy model instances to plain dicts."""
    if not rows:
        return []
    cols = rows[0].__table__.columns.keys()
    return [{col: getattr(row, col) for col in cols} for row in rows]


def _in_query(session, model_class, ids: set, chunk_size: int = 900) -> list:
    """Query model_class for all IDs, batched to stay under SQLite's 999-variable limit."""
    ids_list = list(ids)
    result = []
    for i in range(0, len(ids_list), chunk_size):
        chunk = ids_list[i:i + chunk_size]
        result.extend(session.query(model_class).filter(model_class.id.in_(chunk)).all())
    return result


WAR_REFRESH_MIN_INTERVAL = timedelta(hours=1)  # refresh_war_state at plan time, at most this often
WAR_MATCH_DETAIL_CAP = 100  # /wars/{id} reads per refresh when matching notification-built wars
SQLITE_LOCK_RETRIES = 2


def _war_values(war: Dict[str, Any]) -> Dict[str, Any]:
    """ESI /wars/{id} as CorporationWarModel columns (without names and role)."""
    aggressor, defender = war.get("aggressor") or {}, war.get("defender") or {}
    return dict(
        aggressor_corporation_id=aggressor.get("corporation_id"),
        aggressor_alliance_id=aggressor.get("alliance_id"),
        defender_corporation_id=defender.get("corporation_id"),
        defender_alliance_id=defender.get("alliance_id"),
        declared=war.get("declared"),
        started=war.get("started"),
        finished=war.get("finished"),
        retracted=war.get("retracted"),
        mutual=war.get("mutual"),
        open_for_allies=war.get("open_for_allies"),
        allies_json=war.get("allies") or [],
        aggressor_isk_destroyed=aggressor.get("isk_destroyed"),
        defender_isk_destroyed=defender.get("isk_destroyed"),
    )


def _war_row(row: CorporationWarModel) -> Dict[str, Any]:
    return {c: getattr(row, c) for c in CorporationWarModel.__table__.columns.keys()}


def _still_open(row: CorporationWarModel, now: datetime) -> bool:
    finished = parse_esi_datetime(row.finished)
    return finished is None or finished > now


class Corporation:
    """Ingame entity of a corporation."""

    def __init__(
        self,
        cfgManager: ConfigManager,
        db_app: DatabaseManager,
        db_sde: DatabaseManager,
        corporation_id: int,
        char_manager: CharacterManager
    ) -> None:
        try:
            # Private arguments
            self._cfgManager = cfgManager
            self._cfg = cfgManager.all()
            self._db_app = db_app
            self._db_sde = db_sde
            self._char_manager = char_manager
            self._default_esi_character: Character = self._char_manager.get_corp_director()

            # Default ESI character
            if not self._default_esi_character:
                logging.warning("No CEO character found. Defaulting to main character.")
                self._default_esi_character = self._char_manager.get_main_character()
                if not self._default_esi_character:
                    logging.warning("No main character found. Defaulting to first character in list.")
                    self._default_esi_character = self._char_manager.character_list[0]
            if not self._default_esi_character:
                raise ValueError("No valid character available for corporation operations.")

            # Public arguments
            self.corporation_id = corporation_id
            self.corporation_name: Optional[str] = None
            self.creator_id: Optional[int] = None
            self.ceo_id: Optional[int] = None
            self.ceo_name: Optional[str] = None
            self.date_founded: Optional[datetime] = None
            self.description: Optional[str] = None
            self.home_station_id: Optional[int] = None
            self.member_count: Optional[int] = None
            self.shares: Optional[int] = None
            self.tax_rate: Optional[float] = None
            self.ticker: Optional[str] = None
            self.url: Optional[str] = None
            self.war_eligible: Optional[bool] = None
            self.alliance_id: Optional[int] = None
            self.war_status_unknown_reason: Optional[str] = "wars not checked yet"
            self.wars_refreshed_at: Optional[datetime] = None
            self.image_url: Optional[str] = None
            self.wallets: List[Dict[str, str]] = []
            self.standings: List[Dict[str, str]] = []
            self.wallet_journal: List[Dict[str, Any]] = []
            self.wallet_transactions: List[Dict[str, Any]] = []
            self.structures: List[CorporationStructuresModel] = []
            self.members: List[CorporationMemberModel] = []
            self.assets: List[CorporationAssetsModel] = []
            self.updated_at: Optional[datetime] = None
            self.wallets_refreshed_at: Optional[datetime] = None
            self._load_wallet_state()

            # Intentionally do NOT call refresh methods here.
            # Constructors should be cheap; refresh is handled explicitly by managers/bootstrap.
        except Exception as e:
            error_message = f"Failed to initialize Corporation ID '{corporation_id}'. Error: {str(e)}"
            logging.error(error_message)
            raise Exception(error_message)

    def _load_wallet_state(self) -> None:
        """Stored wallets and their last-read time, so a restart does not forget them."""
        try:
            record = self._db_app.session.query(CorporationModel).filter_by(corporation_id=self.corporation_id).first()
        except Exception as e:  # a missing DB must not stop the constructor
            logging.warning("Could not load stored wallets of corporation %s: %s", self.corporation_id, e)
            return
        if record:
            self.wallets = list(record.wallets or [])
            self.wallets_refreshed_at = record.wallets_refreshed_at
            self.alliance_id = record.alliance_id
            if record.wars_refreshed_at:  # before the first war read the status stays unknown
                self.war_status_unknown_reason = record.war_status_unknown_reason
                self.wars_refreshed_at = record.wars_refreshed_at.replace(tzinfo=timezone.utc)  # SQLite drops the zone

    # -------------------
    # Get Corporation as dict
    # -------------------
    def get_corporation(self) -> Dict[str, Any]:
        """Convert corporation model to Dict, serializing all nested objects."""
        def serialize_model_list(model_list, model_cls):
            if not model_list:
                return []
            # If already dicts, return as is
            if isinstance(model_list[0], dict):
                return model_list
            return [
                {col: getattr(obj, col) for col in model_cls.__table__.columns.keys()}
                for obj in model_list
            ]

        if not self.wallet_journal:
            self.wallet_journal = (
                self._db_app.session.query(CorporationWalletJournalModel)
                .filter_by(corporation_id=self.corporation_id)
                .all()
            )
        if not self.wallet_transactions:
            self.wallet_transactions = (
                self._db_app.session.query(CorporationWalletTransactionsModel)
                .filter_by(corporation_id=self.corporation_id)
                .all()
            )
        if not self.assets:
            self.assets = (
                self._db_app.session.query(CorporationAssetsModel)
                .filter_by(corporation_id=self.corporation_id)
                .all()
            )

        return {
            "corporation_id": self.corporation_id,
            "corporation_name": self.corporation_name,
            "ticker": self.ticker,
            "description": self.description,
            "member_count": self.member_count,
            "creator_id": self.creator_id,
            "ceo_id": self.ceo_id,
            "ceo_name": self.ceo_name,
            "home_station_id": self.home_station_id,
            "shares": self.shares,
            "tax_rate": self.tax_rate,
            "url": self.url,
            "war_eligible": self.war_eligible,
            "alliance_id": self.alliance_id,
            "wars": self._stored_wars(),
            "war_status_unknown_reason": self.war_status_unknown_reason,
            "wars_refreshed_at": self.wars_refreshed_at.isoformat() if self.wars_refreshed_at else None,
            "structure_alerts": self._recent_structure_alerts(),
            "image_url": self.image_url,
            "date_founded": self.date_founded,
            "wallets": self.wallets,
            "standings": self.standings,
            "wallet_journal": serialize_model_list(self.wallet_journal, CorporationWalletJournalModel),
            "wallet_transactions": serialize_model_list(self.wallet_transactions, CorporationWalletTransactionsModel),
            "structures": serialize_model_list(self.structures, CorporationStructuresModel),
            "members": serialize_model_list(self.members, CorporationMemberModel),
            "assets": serialize_model_list(self.assets, CorporationAssetsModel),
            "wallets_refreshed_at": self.wallets_refreshed_at.isoformat() if self.wallets_refreshed_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }

    # -------------------
    # Get Assets
    # -------------------
    def get_assets(self) -> Dict[str, Any]:
        """Return the corporation assets."""
        return {
            "corporation_name": self.corporation_name,
            "corporation_id": self.corporation_id,
            "assets": _serialize_rows(self.assets if self.assets is not None else []),
        }

    # -------------------
    # Get Members
    # -------------------
    def get_members(self) -> Dict[str, Any]:
        """Return the corporation members."""
        return {"corporation_name": self.corporation_name, "corporation_id": self.corporation_id, "members": self.members if self.members is not None else []}

    # -------------------
    # Get Structures
    # -------------------
    def get_structures(self) -> Dict[str, Any]:
        """Return the corporation structures."""
        return {"corporation_name": self.corporation_name, "corporation_id": self.corporation_id, "structures": self.structures if self.structures is not None else []}

    # -------------------
    # Save Corporation
    # -------------------
    def save_corporation(self) -> None:
        """Save the current corporation data to the database."""
        try:
            corporation_record = self._db_app.session.query(CorporationModel).filter_by(corporation_id=self.corporation_id).first()
            if not corporation_record:
                corporation_record = CorporationModel(corporation_id=self.corporation_id)
                self._db_app.session.add(corporation_record)
            for column in CorporationModel.__table__.columns.keys():
                if column == "id":
                    continue
                if hasattr(self, column):
                    value = getattr(self, column)
                    setattr(corporation_record, column, value)
            if hasattr(self, "wallets"):
                corporation_record.wallets = self.wallets
            if hasattr(self, "standings"):
                corporation_record.standings = self.standings
            corporation_record.updated_at = datetime.now(timezone.utc)
            self._db_app.session.commit()
            logging.debug(f"Corporation '{self.corporation_name}' saved to database.")
        except Exception as e:
            error_message = f"Failed to save Corporation '{self.corporation_name}'. Error: {str(e)}"
            logging.error(error_message)
            raise Exception(error_message)

    # -------------------
    # Save Structures
    # -------------------
    def save_corporation_structures(self, corporation_structures: List[CorporationStructuresModel]) -> None:
        """Save the corporation structures to the database."""
        try:
            for structure in corporation_structures:
                existing_structure = self._db_app.session.query(CorporationStructuresModel).filter_by(structure_id=structure.structure_id).first()
                if existing_structure:
                    for column in CorporationStructuresModel.__table__.columns.keys():
                        if column == "id":
                            continue
                        if hasattr(structure, column):
                            value = getattr(structure, column)
                            setattr(existing_structure, column, value)
                    existing_structure.updated_at = datetime.utcnow()
                else:
                    self._db_app.session.add(structure)
            self._db_app.session.commit()
            logging.debug(f"Corporation structures ({len(corporation_structures)}) saved for '{self.corporation_name}'.")
        except Exception as e: 
            error_message = f"Failed to save Corporation structures for '{self.corporation_name}'. Error: {str(e)}"
            logging.error(error_message)
            raise Exception(error_message)

    # -------------------
    # Save Members
    # -------------------
    def save_corporation_members(self, corporation_members: List[CorporationMemberModel]) -> None:
        """Save the corporation members to the database."""
        try:
            for member in corporation_members:
                existing_member = self._db_app.session.query(CorporationMemberModel).filter_by(character_id=member.character_id).first()
                if existing_member:
                    for column in CorporationMemberModel.__table__.columns.keys():
                        if column == "id":
                            continue
                        if hasattr(member, column):
                            value = getattr(member, column)
                            setattr(existing_member, column, value)
                    existing_member.updated_at = datetime.utcnow()
                else:
                    # merge stores a copy: the member in self.members must not expire with the session.
                    self._db_app.session.merge(member)
            self._db_app.session.commit()
            logging.debug(f"Corporation members ({len(corporation_members)}) saved to database.")
        except Exception as e:
            error_message = f"Failed to save Corporation members for '{self.corporation_name}'. Error: {str(e)}"
            logging.error(error_message)
            raise Exception(error_message)

    # -------------------
    # Safe Assets
    # -------------------
    def save_corporation_assets(self, corporation_assets: List[Dict]) -> None:
        """Save the corporation assets to the database."""
        if not corporation_assets:
            logging.debug(f"No corporation assets to save for {self.corporation_name}.")
            return
        max_retries = 3
        for attempt in range(1, max_retries + 1):
            try:
                self.assets = [CorporationAssetsModel(**asset) for asset in corporation_assets]
                sync_asset_history(
                    app_session=self._db_app.session,
                    owner_kind="corporation",
                    owner_id=int(self.corporation_id),
                    asset_rows=corporation_assets,
                )
                self._db_app.session.query(CorporationAssetsModel).filter_by(corporation_id=self.corporation_id).delete()
                self._db_app.session.bulk_save_objects(self.assets)
                self._db_app.session.commit()
                logging.debug(f"Corporation assets saved ({len(self.assets)}) for {self.corporation_name}.")
                return
            except Exception as e:
                self._db_app.session.rollback()
                if "database is locked" in str(e) and attempt < max_retries:
                    wait = attempt * 2
                    logging.warning(
                        "Database locked saving assets for %s, retry %s/%s in %ss",
                        self.corporation_name, attempt, max_retries, wait,
                    )
                    time.sleep(wait)
                    continue
                error_message = f"Failed to save Corporation assets for '{self.corporation_name}'. Error: {str(e)}"
                logging.error(error_message)
                raise Exception(error_message)

    # -------------------
    # Refresh All Data
    # -------------------
    def refresh_all(self) -> None:
        """Refresh all data for the current corporation."""
        try:
            if hasattr(self._default_esi_character, "ensure_esi"):
                self._default_esi_character.ensure_esi()

            # Phase 1: corporation info must run first
            self.refresh_corporation()

            # Phase 2: wallet_journal, wallet_transactions, members, structures, market_orders in parallel
            parallel_methods = [
                self.refresh_wallet_journal,
                self.refresh_wallet_transactions,
                self.refresh_members,
                self.refresh_structures,
                self.refresh_assets,
                self.refresh_market_orders,
                self.refresh_wars,
            ]
            with ThreadPoolExecutor(max_workers=7) as pool:
                futures = [pool.submit(m) for m in parallel_methods]
                for f in as_completed(futures):
                    f.result()

            # Phase 3: industry_jobs runs after wallet_transactions (needs tx data)
            self.refresh_industry_jobs()

            logging.debug(f"All data successfully refreshed for {self.corporation_name}.")
        except Exception as e:
            error_message = f"Failed to refresh all data for '{self.corporation_name}'. Error: {str(e)}"
            logging.error(error_message)
            raise Exception(error_message)

    # -------------------
    # Refresh Corporation
    # -------------------
    def refresh_corporation(self) -> None:
        """Refresh the runtime data of the corporation."""
        try:
            corp_data = self._default_esi_character._esi_client.esi_get(ESI_CORP_PUBLIC.format(corporation_id=self.corporation_id))
            corp_divisions = self._default_esi_character._esi_client.esi_get(ESI_CORP_DIVISIONS.format(corporation_id=self.corporation_id))
            corp_standings = self._default_esi_character._esi_client.esi_get(ESI_CORP_STANDINGS.format(corporation_id=self.corporation_id))
            ceo_character = self._default_esi_character._esi_client.esi_get(ESI_CHAR_PUBLIC.format(character_id=corp_data.get('ceo_id')))
            if isinstance(corp_divisions, str):
                corp_divisions = json.loads(corp_divisions)
            if isinstance(corp_standings, str):
                corp_standings = json.loads(corp_standings)
            faction_data = self._db_sde.load_df("factions", json_columns=["name"])
            npccorp_data = self._db_sde.load_df("npcCorporations", json_columns=["name"])
            def get_name(name, language):
                if isinstance(name, dict):
                    return name.get(language, next(iter(name.values()), "Unknown"))
                return name
            faction_lookup = {row["id"]: get_name(row["name"], self._cfg["app"]["language"]) for _, row in faction_data.iterrows()}
            npccorp_lookup = {row["id"]: get_name(row["name"], self._cfg["app"]["language"]) for _, row in npccorp_data.iterrows()}
            divisions_lookup = {
                d["division"]: (
                    "Master Wallet" if d["division"] == 1 else d.get("name", f"Division {d['division']}")
                )
                for d in corp_divisions.get("wallet", [])
            }
            self.image_url = f"https://images.evetech.net/corporations/{self.corporation_id}/portrait?size=128"
            self.corporation_name = corp_data.get("name")
            self.creator_id = corp_data.get("creator_id")
            self.ceo_id = corp_data.get("ceo_id")
            self.ceo_name = ceo_character.get("name", "Unknown") if ceo_character else "Unknown"
            self.date_founded = corp_data.get("date_founded")
            self.description = corp_data.get("description")
            self.home_station_id = corp_data.get("home_station_id")
            self.member_count = corp_data.get("member_count")
            self.shares = corp_data.get("shares")
            self.tax_rate = corp_data.get("tax_rate")
            self.ticker = corp_data.get("ticker")
            self.url = corp_data.get("url")
            self.war_eligible = corp_data.get("war_eligible")
            self.alliance_id = corp_data.get("alliance_id")
            self.refresh_wallet_balances()
            for w in self.wallets:  # ESI division names win over the stored ones
                w["division_name"] = divisions_lookup.get(int(w["division"]), w["division_name"])
            self.standings = []
            for s in corp_standings:
                entry = {
                    "from_id": str(s.get("from_id")),
                    "from_type": s.get("from_type"),
                    "standing": str(s.get("standing"))
                }
                if s.get("from_type") == "faction":
                    entry["name"] = faction_lookup.get(s.get("from_id"), "Unknown Faction")
                elif s.get("from_type") == "npc_corp":
                    entry["name"] = npccorp_lookup.get(s.get("from_id"), "Unknown Corporation")
                else:
                    entry["name"] = ""
                self.standings.append(entry)
            
            self.save_corporation()
            logging.debug(f"Corporation data successfully updated for {self.corporation_name}.")
        except Exception as e:
            error_message = f"Failed to refresh corporation data for '{self.corporation_name}'. Error: {str(e)}"
            logging.error(error_message)
            raise Exception(error_message)

    def refresh_wallet_balances(self) -> None:
        """Read the division balances (one ESI call) and stamp wallets_refreshed_at. Raises on failure."""
        if hasattr(self._default_esi_character, "ensure_esi"):
            self._default_esi_character.ensure_esi()
        corp_wallets = self._default_esi_character._esi_client.esi_get(
            ESI_CORP_WALLETS.format(corporation_id=self.corporation_id)
        )
        if isinstance(corp_wallets, str):
            corp_wallets = json.loads(corp_wallets)
        names = {str(w.get("division")): w.get("division_name") for w in self.wallets or []}
        self.wallets = [
            {
                "division": str(w.get("division")),
                "division_name": names.get(str(w.get("division")))
                or ("Master Wallet" if w.get("division") == 1 else f"Division {w.get('division')}"),
                "balance": str(w.get("balance")),
            }
            for w in corp_wallets
        ]
        self.wallets_refreshed_at = datetime.now(timezone.utc)
        # Only the wallet columns: save_corporation would blank the profile fields a fresh process has not loaded.
        record = self._db_app.session.query(CorporationModel).filter_by(corporation_id=self.corporation_id).first()
        if record is None:
            self.save_corporation()
            return
        record.wallets = self.wallets
        record.wallets_refreshed_at = self.wallets_refreshed_at
        self._db_app.session.commit()

    # -------------------
    # Refresh Structures
    # -------------------
    def refresh_structures(self) -> None:
        """Refresh the structures of the corporation from ESI."""
        try:
            structures_data = self._default_esi_character._esi_client.esi_get(
                ESI_CORP_STRUCTURES.format(corporation_id=self.corporation_id), paginate=True
            )
            self.structures = []
            for structure in structures_data:
                system_data = self._default_esi_character._esi_client.esi_get(ESI_UNIVERSE_SYSTEMS.format(system_id=structure.get('system_id')))
                constellation_data = self._default_esi_character._esi_client.esi_get(ESI_UNIVERSE_CONSTELLATIONS.format(constellation_id=system_data.get('constellation_id')))
                region_data = self._default_esi_character._esi_client.esi_get(ESI_UNIVERSE_REGIONS.format(region_id=constellation_data.get('region_id')))
                type_data = self._db_sde.session.query(Types).filter_by(id=structure.get("type_id")).first()
                group_data = self._db_sde.session.query(Groups).filter_by(id=type_data.groupID).first()
                category_data = self._db_sde.session.query(Categories).filter_by(id=group_data.categoryID).first()
                self.structures.append(CorporationStructuresModel(
                    corporation_id=structure.get("corporation_id"),
                    structure_id=structure.get("structure_id"),
                    structure_name=structure.get("name", "Unknown"),
                    system_id=structure.get("system_id"),
                    system_name=system_data.get("name", "Unknown"),
                    system_security=system_data.get("security_status"),
                    constellation_id=system_data.get("constellation_id"),
                    constellation_name=constellation_data.get("name", "Unknown"),
                    region_id=constellation_data.get("region_id"),
                    region_name=region_data.get("name", "Unknown"),
                    type_id=structure.get("type_id"),
                    type_name=type_data.name[self._db_sde.language],
                    type_description=type_data.description[self._db_sde.language],
                    group_id=type_data.groupID,
                    group_name=group_data.name[self._db_sde.language],
                    category_id=group_data.categoryID,
                    category_name=category_data.name[self._db_sde.language],
                    state=structure.get("state"),
                    state_timer_end=structure.get("state_timer_end"),
                    state_timer_start=structure.get("state_timer_start"),
                    unachors_at=structure.get("unanchors_at"),
                    fuel_expires=structure.get("fuel_expires"),
                    reinforce_hour=structure.get("reinforce_hour"),
                    next_reinforce_apply=structure.get("next_reinforce_apply"),
                    next_reinforce_hour=structure.get("next_reinforce_hour"),
                    acl_profile_id=structure.get("profile_id"),
                    services=structure.get("services", {})
                ))
            
            self.save_corporation_structures(self.structures)
            # A structure ESI no longer returns was destroyed or unanchored: drop it so no war state or tile lingers.
            gone = self._db_app.session.query(CorporationStructuresModel).filter(
                CorporationStructuresModel.corporation_id == self.corporation_id,
                CorporationStructuresModel.structure_id.notin_([s.structure_id for s in self.structures]),
            )
            if gone.delete(synchronize_session=False):
                self._db_app.session.commit()
            logging.debug(f"Corporation structures successfully updated for {self.corporation_name}.")
        except Exception as e:
            error_message = f"Failed to refresh corporation structures for '{self.corporation_name}'. Error: {str(e)}"
            logging.error(error_message)
            raise Exception(error_message)

    # -------------------
    # Wars and structure alerts
    # -------------------
    def _stored_wars(self) -> List[Dict[str, Any]]:
        rows = self._db_app.session.query(CorporationWarModel).filter_by(corporation_id=self.corporation_id).all()
        return _serialize_rows(rows)

    def _recent_structure_alerts(self, per_structure: int = 20) -> List[Dict[str, Any]]:
        """Newest first, at most per_structure alerts for each structure."""
        rows = (
            self._db_app.session.query(StructureAlertModel)
            .filter_by(corporation_id=self.corporation_id)
            .order_by(StructureAlertModel.timestamp.desc())
            .all()
        )
        counts: Dict[int, int] = {}
        out = []
        for row in rows:
            counts[row.structure_id] = counts.get(row.structure_id, 0) + 1
            if counts[row.structure_id] <= per_structure:
                out.append(row)
        return _serialize_rows(out)

    def refresh_war_state(self) -> None:
        """refresh_wars, then refresh_structures (which raises on failure), unless wars were read less than
        WAR_REFRESH_MIN_INTERVAL ago: a war not matched to its /wars id repeats up to 100 /wars reads."""
        checked = self.wars_refreshed_at
        if checked is not None and datetime.now(timezone.utc) - checked < WAR_REFRESH_MIN_INTERVAL:
            return
        self.refresh_wars()
        self.refresh_structures()

    def refresh_wars(self) -> None:
        """Wars and structure alerts from the default ESI character's notifications.
        Never raises: when the war status cannot be read, war_status_unknown_reason says why."""
        try:
            self._refresh_wars()
        except Exception as e:  # a war read must never fail refresh_all
            logging.error("Failed to refresh wars of '%s': %s", self.corporation_name, e)
            self._rollback_quietly()
            self._save_war_status(f"war refresh failed: {e}")

    def _refresh_wars(self) -> None:
        char = self._default_esi_character
        esi = char._esi_client
        try:
            notifications = esi.esi_get(ESI_CHARACTER_NOTIFICATIONS.format(character_id=char.character_id))
        except ESI_REQUEST_ERRORS as exc:
            self._save_war_status(f"notifications of {char.character_name} could not be read: {exc}")
            return
        if not isinstance(notifications, list):  # the client gives None on a 403 (scope missing)
            self._save_war_status(
                f"no access to the notifications of {char.character_name}: "
                "log in again to grant esi-characters.read_notifications.v1"
            )
            return

        self._save_structure_alerts(parse_structure_alerts(notifications))

        session = self._db_app.session
        ours = dict(corporation_id=self.corporation_id, alliance_id=self.alliance_id)
        built, ends, unreadable = wars_from_notifications(notifications, **ours)
        rows = session.query(CorporationWarModel).filter_by(corporation_id=self.corporation_id).all()
        for war in built:
            role = war["role"]
            if role is None or any(r.war_id > 0 and same_war(_war_row(r), war, ends) for r in rows):
                continue  # not our war, or already matched to its real war id
            row = next((r for r in rows if r.war_id == war["war_id"]), None)
            if row is None:
                row = CorporationWarModel(corporation_id=self.corporation_id, war_id=war["war_id"])
                session.add(row)
                rows.append(row)
            for key, value in war.items():
                setattr(row, key, value)
        for row in rows:  # an end notification can outlive its declaration
            if row.war_id < 0 and not row.finished:
                row.finished = war_end(_war_row(row), ends)
        self._drop_duplicate_wars(rows, ends)

        now = datetime.now(timezone.utc)
        failed = []
        for row in rows:
            if row.war_id < 0 or not _still_open(row, now):
                continue
            try:
                war = esi.esi_get(ESI_WAR.format(war_id=row.war_id))
            except ESI_REQUEST_ERRORS as exc:
                logging.warning("War %s of '%s' could not be read: %s", row.war_id, self.corporation_name, exc)
                war = None
            if isinstance(war, dict):
                self._apply_war(row, war)
            else:
                failed.append(row.war_id)
        self._match_war_ids(esi, rows, now)
        self._drop_duplicate_wars(rows, ends)
        self._name_wars(rows)
        session.commit()

        reasons = []
        if unreadable:
            reasons.append(f"war notification(s) could not be read: {', '.join(sorted(unreadable))}")
        if failed:
            reasons.append(f"war(s) {', '.join(map(str, failed))} could not be read")
        if aged := wars_without_end_reason([_war_row(r) for r in rows], now):
            reasons.append(aged)
        self._save_war_status("; ".join(reasons) or None)

    def _match_war_ids(self, esi, rows: List[CorporationWarModel], now: datetime) -> None:
        """Give open notification-built wars their real /wars id (allies, ISK destroyed, an authoritative end).
        Unmatched they stay as built: still active or pending, not unknown."""
        unmatched = [r for r in rows if r.war_id < 0 and _still_open(r, now)]
        if not unmatched:
            return
        known = {r.war_id for r in rows}
        try:
            war_ids = esi.esi_get(ESI_WARS)
            # shortcut: at most WAR_MATCH_DETAIL_CAP /wars/{id} reads per refresh over the newest ids, so an older
            # war stays notification-built; page with max_war_id or raise the cap when that matters.
            details = 0
            for war_id in sorted(war_ids or [], reverse=True):
                if not unmatched or details >= WAR_MATCH_DETAIL_CAP:
                    break
                if war_id in known:
                    continue
                war = esi.esi_get(ESI_WAR.format(war_id=war_id))
                details += 1
                if not isinstance(war, dict):
                    continue
                row = next((r for r in unmatched if same_war(_war_row(r), _war_values(war))), None)
                if row is not None:
                    row.war_id = war_id
                    self._apply_war(row, war)
                    unmatched.remove(row)
        except ESI_REQUEST_ERRORS as exc:
            logging.warning("Wars of '%s' not matched to /wars ids; they stay notification-built: %s", self.corporation_name, exc)

    def _drop_duplicate_wars(self, rows: List[CorporationWarModel], ends: List[Dict[str, Any]]) -> None:
        """Delete a notification-built row that is the same war as a real row or an earlier built one."""
        self._db_app.session.flush()  # a just-added row must be persisted before it can be deleted
        kept: List[CorporationWarModel] = []
        for row in sorted(rows, key=lambda r: (r.war_id < 0, r.declared or "")):  # real rows first
            if row.war_id < 0 and any(same_war(_war_row(k), _war_row(row), ends) for k in kept):
                self._db_app.session.delete(row)
                rows.remove(row)
            else:
                kept.append(row)

    def _apply_war(self, row: CorporationWarModel, war: Dict[str, Any]) -> None:
        for key, value in _war_values(war).items():
            setattr(row, key, value)
        row.role = war_role(_war_row(row), corporation_id=self.corporation_id, alliance_id=self.alliance_id) or row.role

    def _name_wars(self, rows: List[CorporationWarModel]) -> None:
        """Side names from one /universe/names batch: the alliance name, else the corporation name."""
        ids = sorted({
            getattr(r, f"{side}_{kind}_id") for r in rows for side in ("aggressor", "defender") for kind in ("alliance", "corporation")
        } - {None})
        if not ids:
            return
        names = self._default_esi_character.esi_service.resolve_universe_names(ids)
        for r in rows:
            for side in ("aggressor", "defender"):
                name = names.get(getattr(r, f"{side}_alliance_id")) or names.get(getattr(r, f"{side}_corporation_id"))
                if name:
                    setattr(r, f"{side}_name", name)

    def _save_structure_alerts(self, alerts: List[Dict[str, Any]]) -> None:
        if not alerts:
            return
        stmt = sqlite_insert(StructureAlertModel).values([
            dict(
                notification_id=a["notification_id"],
                corporation_id=self.corporation_id,
                structure_id=a["structure_id"],
                type=a["type"],
                timestamp=a["timestamp"],
                text_json=a["text"],
            )
            for a in alerts if a.get("notification_id") is not None
        ]).on_conflict_do_nothing(index_elements=["notification_id"])
        session = self._db_app.session
        for attempt in range(SQLITE_LOCK_RETRIES):
            try:
                session.execute(stmt)
                session.commit()
                return
            except OperationalError as exc:
                session.rollback()
                error_code = getattr(exc.orig, "sqlite_errorcode", None)
                if (
                    not isinstance(error_code, int)
                    or (error_code & 0xFF) not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                    or attempt == SQLITE_LOCK_RETRIES - 1
                ):
                    raise
                time.sleep(0.1 * (attempt + 1))

    def _save_war_status(self, reason: Optional[str]) -> None:
        """Only the war-status columns, like refresh_wallet_balances: save_corporation would blank other fields."""
        self.war_status_unknown_reason = reason
        self.wars_refreshed_at = datetime.now(timezone.utc)
        try:
            record = self._db_app.session.query(CorporationModel).filter_by(corporation_id=self.corporation_id).first()
            if record is not None:
                record.war_status_unknown_reason = reason
                record.wars_refreshed_at = self.wars_refreshed_at
                self._db_app.session.commit()
        except SQLAlchemyError as e:
            logging.error("Could not store the war status of '%s': %s", self.corporation_name, e)
            self._rollback_quietly()

    def _rollback_quietly(self) -> None:
        try:
            self._db_app.session.rollback()
        except SQLAlchemyError:
            pass

    # -------------------
    # Refresh Members
    # -------------------
    def refresh_members(self) -> None:
        """Refresh the member list of the corporation from ESI."""
        try:
            members = self._default_esi_character._esi_client.esi_get(ESI_CORP_MEMBERS.format(corporation_id=self.corporation_id))
            member_roles = self._default_esi_character._esi_client.esi_get(ESI_CORP_MEMBERS_TITLES.format(corporation_id=self.corporation_id))
            corporation_titles = self._default_esi_character._esi_client.esi_get(ESI_CORP_TITLES.format(corporation_id=self.corporation_id))
            self.members = []
            for character_id in members:
                character = self._char_manager.get_character_by_id(character_id)
                if not character:
                    logging.debug(f"Character ID {character_id} not found in character manager. Skipping.")
                    continue
                titles: List[Dict[str, str]] = []
                member_role_entry = next((role for role in member_roles if role["character_id"] == character_id), None)
                if member_role_entry and "titles" in member_role_entry:
                    for title_id in member_role_entry["titles"]:
                        title = {
                            "title_id": title_id,
                            "title_name": next((corp_title["name"] for corp_title in corporation_titles if corp_title["title_id"] == title_id), "Unknown")
                        }
                        titles.append(title)
                self.members.append(CorporationMemberModel(
                    corporation_id=self.corporation_id,
                    character_id=character_id,
                    character_name=character.character_name,
                    character_wallet_balance=character.wallet_balance,
                    titles=titles
                ))
            self.save_corporation_members(self.members)
            logging.debug(f"Corporation members successfully updated for '{self.corporation_name}'. Total members: {len(self.members)}")
        except Exception as e:
            error_message = f"Failed to refresh corporation members for '{self.corporation_name}'. Error: {str(e)}"
            logging.error(error_message)
            raise Exception(error_message)

    # -------------------
    # Wallet Journal
    # -------------------
    def refresh_wallet_journal(self) -> None:
        """Fetch and store corporation wallet journal entries."""
        try:
            if hasattr(self._default_esi_character, "ensure_esi"):
                self._default_esi_character.ensure_esi()

            corp_wallets = self._default_esi_character._esi_client.esi_get(
                ESI_CORP_WALLETS.format(corporation_id=self.corporation_id)
            )
            if isinstance(corp_wallets, str):
                corp_wallets = json.loads(corp_wallets)
            if not corp_wallets or not isinstance(corp_wallets, list):
                return

            # Per division: a transfer between divisions may carry one journal id on both sides.
            known_ids = {
                (row[0], row[1])
                for row in self._db_app.session.query(
                    CorporationWalletJournalModel.division, CorporationWalletJournalModel.wallet_journal_id,
                ).filter_by(corporation_id=self.corporation_id)
            }
            new_entries: List[Dict[str, Any]] = []
            for wallet in corp_wallets:
                if not isinstance(wallet, dict):
                    continue
                division = wallet.get("division")
                if division is None:
                    continue

                journal_entries = self._default_esi_character._esi_client.esi_get(
                    ESI_CORP_WALLETS_JOURNAL.format(corporation_id=self.corporation_id, division=division),
                    paginate=True,
                )
                if isinstance(journal_entries, str):
                    journal_entries = json.loads(journal_entries)
                if not journal_entries or not isinstance(journal_entries, list):
                    continue

                for entry in journal_entries:
                    if not isinstance(entry, dict):
                        continue
                    journal_id = entry.get("id")
                    if journal_id is None or (division, journal_id) in known_ids:
                        continue
                    entry["division"] = division
                    new_entries.append(entry)

            party_ids: set[int] = set()
            for entry in new_entries:
                for key in ("first_party_id", "second_party_id", "tax_receiver_id"):
                    pid = entry.get(key)
                    if isinstance(pid, int):
                        party_ids.add(pid)
                    elif isinstance(pid, str) and pid.isdigit():
                        party_ids.add(int(pid))

            party_names = self._resolve_client_names(party_ids)

            rows: List[Dict[str, Any]] = []
            for entry in new_entries:
                for key, name_key in [
                    ("first_party_id", "first_party_name"),
                    ("second_party_id", "second_party_name"),
                    ("tax_receiver_id", "tax_receiver_name"),
                ]:
                    pid = entry.get(key)
                    if isinstance(pid, int):
                        entry[name_key] = party_names.get(pid)
                    elif isinstance(pid, str) and pid.isdigit():
                        entry[name_key] = party_names.get(int(pid))
                    else:
                        entry[name_key] = None

                rows.append(
                    {
                        "corporation_id": int(self.corporation_id),
                        "division": entry.get("division"),
                        "wallet_journal_id": entry.get("id"),
                        "amount": entry.get("amount", 0.0),
                        "balance": entry.get("balance", 0.0),
                        "context_id": entry.get("context_id"),
                        "context_id_type": entry.get("context_id_type"),
                        "date": entry.get("date"),
                        "description": entry.get("description"),
                        "reason": entry.get("reason"),
                        "ref_type": entry.get("ref_type"),
                        "tax": entry.get("tax", 0.0),
                        "tax_receiver_id": entry.get("tax_receiver_id"),
                        "tax_receiver_name": entry.get("tax_receiver_name"),
                        "first_party_id": entry.get("first_party_id"),
                        "first_party_name": entry.get("first_party_name"),
                        "second_party_id": entry.get("second_party_id"),
                        "second_party_name": entry.get("second_party_name"),
                    }
                )

            if rows:
                # A row a concurrent refresh stored meanwhile is skipped, not a failed batch.
                # 1000 rows x 18 columns stays under SQLite's bound-variable limit.
                for start in range(0, len(rows), 1000):
                    self._db_app.session.execute(
                        sqlite_insert(CorporationWalletJournalModel).values(rows[start:start + 1000])
                        .on_conflict_do_nothing(index_elements=["corporation_id", "division", "wallet_journal_id"])
                    )
                self._db_app.session.commit()

            self._backfill_wallet_journal_party_names()

            corporation_wallet_journal = (
                self._db_app.session.query(CorporationWalletJournalModel)
                .filter_by(corporation_id=self.corporation_id)
                .all()
            )
            self.wallet_journal = [
                {col: getattr(entry, col) for col in CorporationWalletJournalModel.__table__.columns.keys()}
                for entry in corporation_wallet_journal
            ]
        except Exception as e:
            # The failed flush would leave this thread's session unusable for the next refresh.
            self._db_app.session.rollback()
            logging.warning(
                "Skipping corporation wallet journal refresh for %s (%s): %s",
                self.corporation_name,
                self.corporation_id,
                str(e),
            )
            return

    # -------------------
    # Wallet Transactions
    # -------------------
    def refresh_wallet_transactions(self) -> None:
        """Fetch and store corporation wallet transactions.

        Requires scope: esi-wallet.read_corporation_wallets.v1

        Best-effort: if not authorized, it will keep running with no transactions.
        """
        try:
            if hasattr(self._default_esi_character, "ensure_esi"):
                self._default_esi_character.ensure_esi()

            corp_wallets = self._default_esi_character._esi_client.esi_get(
                ESI_CORP_WALLETS.format(corporation_id=self.corporation_id)
            )
            if isinstance(corp_wallets, str):
                corp_wallets = json.loads(corp_wallets)
            if not corp_wallets or not isinstance(corp_wallets, list):
                return

            new_entries: List[Dict[str, Any]] = []
            # (transaction_id, is_buy) is unique across corporations, so the check is too;
            # the pair, so a self-trade's missing half is still fetched.
            known_ids = {
                transaction_key(row) for row in self._db_app.session.query(
                    CorporationWalletTransactionsModel.transaction_id, CorporationWalletTransactionsModel.is_buy)
            }
            for wallet in corp_wallets:
                if not isinstance(wallet, dict):
                    continue
                division = wallet.get("division")
                if division is None:
                    continue

                for entry in esi_get_back_to_known(
                    self._default_esi_character._esi_client.esi_get,
                    ESI_CORP_WALLETS_TRANSACTIONS.format(corporation_id=self.corporation_id, division=division),
                    known_ids, key=transaction_key,
                ):
                    entry["division"] = division
                    new_entries.append(entry)

            if not new_entries:
                corporation_wallet_transactions = (
                    self._db_app.session.query(CorporationWalletTransactionsModel)
                    .filter_by(corporation_id=self.corporation_id)
                    .all()
                )
                self.wallet_transactions = [
                    {col: getattr(entry, col) for col in CorporationWalletTransactionsModel.__table__.columns.keys()}
                    for entry in corporation_wallet_transactions
                ]
                return

            client_ids: set[int] = set()
            for e in new_entries:
                cid = e.get("client_id")
                if isinstance(cid, int):
                    client_ids.add(cid)
                elif isinstance(cid, str) and cid.isdigit():
                    client_ids.add(int(cid))

            client_names = self._resolve_client_names(client_ids)

            rows: List[Dict[str, Any]] = []
            for entry in new_entries:
                cid = entry.get("client_id")
                if isinstance(cid, int):
                    entry["client_name"] = client_names.get(cid)
                elif isinstance(cid, str) and cid.isdigit():
                    entry["client_name"] = client_names.get(int(cid))
                else:
                    entry["client_name"] = None

                type_id = entry.get("type_id")
                type = self._db_sde.session.query(Types).filter_by(id=type_id).first()
                entry["type_name"] = type.name[self._db_sde.language] if type else None
                group = self._db_sde.session.query(Groups).filter_by(id=type.groupID).first() if type else None
                entry["type_group_id"] = group.id if group else None
                entry["type_group_name"] = group.name[self._db_sde.language] if group else None
                category = self._db_sde.session.query(Categories).filter_by(id=group.categoryID).first() if group else None
                entry["type_category_id"] = category.id if category else None
                entry["type_category_name"] = category.name[self._db_sde.language] if category else None

                qty = entry.get("quantity", 0) or 0
                unit_price = entry.get("unit_price", 0.0) or 0.0
                rows.append(
                    {
                        "corporation_id": int(self.corporation_id),
                        "division": entry.get("division"),
                        "transaction_id": entry.get("transaction_id"),
                        "client_id": entry.get("client_id"),
                        "client_name": entry.get("client_name"),
                        "date": entry.get("date"),
                        "is_buy": entry.get("is_buy"),
                        "location_id": entry.get("location_id"),
                        "quantity": qty,
                        "type_id": entry.get("type_id"),
                        "type_name": entry.get("type_name"),
                        "type_group_id": entry.get("type_group_id"),
                        "type_group_name": entry.get("type_group_name"),
                        "type_category_id": entry.get("type_category_id"),
                        "type_category_name": entry.get("type_category_name"),
                        "unit_price": unit_price,
                        "total_price": float(unit_price) * float(qty),
                    }
                )

            if rows:
                # Idempotent on (transaction_id, is_buy); a self-trade's buy and sell are both kept.
                self._db_app.session.execute(
                    sqlite_insert(CorporationWalletTransactionsModel).values(rows)
                    .on_conflict_do_nothing(index_elements=["transaction_id", "is_buy"])
                )
                self._db_app.session.commit()

            self._backfill_wallet_transaction_client_names()

            corporation_wallet_transactions = (
                self._db_app.session.query(CorporationWalletTransactionsModel)
                .filter_by(corporation_id=self.corporation_id)
                .all()
            )
            self.wallet_transactions = [
                {col: getattr(entry, col) for col in CorporationWalletTransactionsModel.__table__.columns.keys()}
                for entry in corporation_wallet_transactions
            ]
        except Exception as e:
            self._db_app.session.rollback()
            logging.warning(
                "Skipping corporation wallet transactions refresh for %s (%s): %s",
                self.corporation_name,
                self.corporation_id,
                str(e),
            )
            return

    def _resolve_client_names(self, client_ids: set) -> dict:
        ids = [int(cid) for cid in client_ids if cid is not None]
        resolved = self._default_esi_character.esi_service.resolve_universe_names(ids)
        for cid in ids:
            if cid not in resolved and 1000000 <= cid <= 1999999:
                try:
                    npc_corp = self._db_sde.session.query(NpcCorporations).filter_by(id=cid).first()
                    if npc_corp:
                        resolved[cid] = npc_corp.name[self._db_sde.language]
                except (SQLAlchemyError, KeyError, TypeError) as exc:
                    logging.warning("NPC corporation %s: no SDE name either (%s)", cid, exc)
        return resolved

    def _backfill_wallet_transaction_client_names(self) -> None:
        unresolved = (
            self._db_app.session.query(CorporationWalletTransactionsModel)
            .filter(
                CorporationWalletTransactionsModel.corporation_id == self.corporation_id,
                CorporationWalletTransactionsModel.client_id.isnot(None),
                CorporationWalletTransactionsModel.client_name.is_(None),
            )
            .all()
        )
        if not unresolved:
            return
        unique_ids: set[int] = set()
        for row in unresolved:
            cid = row.client_id
            if isinstance(cid, int):
                unique_ids.add(cid)
            elif isinstance(cid, str) and cid.isdigit():
                unique_ids.add(int(cid))
        resolved = self._resolve_client_names(unique_ids)
        updated = 0
        for row in unresolved:
            cid = int(row.client_id) if isinstance(row.client_id, (int, str)) and str(row.client_id).isdigit() else None
            if cid is None:
                continue
            name = resolved.get(cid)
            if name is not None:
                row.client_name = name
                updated += 1
        if updated:
            self._db_app.session.commit()
            logging.debug(
                "Backfilled %d client names for corporation %s (%s)",
                updated,
                self.corporation_name,
                self.corporation_id,
            )

    def _backfill_wallet_journal_party_names(self) -> None:
        _PARTY_PAIRS = [
            ("first_party_id", "first_party_name"),
            ("second_party_id", "second_party_name"),
            ("tax_receiver_id", "tax_receiver_name"),
        ]
        filters = []
        for id_col, name_col in _PARTY_PAIRS:
            id_attr = getattr(CorporationWalletJournalModel, id_col)
            name_attr = getattr(CorporationWalletJournalModel, name_col)
            filters.append((id_attr.isnot(None)) & (name_attr.is_(None)))
        from sqlalchemy import or_
        unresolved = (
            self._db_app.session.query(CorporationWalletJournalModel)
            .filter(
                CorporationWalletJournalModel.corporation_id == self.corporation_id,
                or_(*filters),
            )
            .all()
        )
        if not unresolved:
            return
        unique_ids: set[int] = set()
        for row in unresolved:
            for id_col, name_col in _PARTY_PAIRS:
                pid = getattr(row, id_col, None)
                name = getattr(row, name_col, None)
                if pid is not None and name is None:
                    unique_ids.add(int(pid))
        resolved = self._resolve_client_names(unique_ids)
        updated = 0
        for row in unresolved:
            for id_col, name_col in _PARTY_PAIRS:
                pid = getattr(row, id_col, None)
                if pid is not None and getattr(row, name_col, None) is None:
                    name = resolved.get(int(pid))
                    if name is not None:
                        setattr(row, name_col, name)
                        updated += 1
        if updated:
            self._db_app.session.commit()
            logging.debug(
                "Backfilled %d journal party names for corporation %s (%s)",
                updated,
                self.corporation_name,
                self.corporation_id,
            )

    # -------------------
    # Industry Jobs
    # -------------------
    def refresh_industry_jobs(self) -> None:
        """Fetch and store corporation industry job history for provenance/costing.

        Requires scope: esi-industry.read_corporation_jobs.v1

        Best-effort: if not authorized, it will keep running with no jobs.
        """
        try:
            if hasattr(self._default_esi_character, "ensure_esi"):
                self._default_esi_character.ensure_esi()

            jobs = self._default_esi_character._esi_client.esi_get(
                ESI_CORP_INDUSTRY_JOBS.format(corporation_id=self.corporation_id),
                params={"include_completed": True},
                paginate=True,
            )
            if not jobs or not isinstance(jobs, list):
                return

            market_prices = self._default_esi_character._esi_client.esi_get(ESI_MARKETS_PRICES)
            market_price_map = build_market_price_map(market_prices)
            # The producer's inputs (or why they are missing) read once per
            # refresh and passed to every snapshot, with the SDE memoized.
            invention_refresh = RealizedInventionRefresh.read()
            invention_cost_by_blueprint_type = build_invention_cost_per_run_by_blueprint_type(
                jobs=jobs,
                sde_session=self._db_sde.session,
                market_price_map=market_price_map,
                invention_refresh=invention_refresh,
                # The ME/TE of the corporation's BPCs settles a decryptor tie.
                **load_owner_invention_evidence(
                    self._db_app.session, owner_kind="corporation", owner_id=int(self.corporation_id),
                ),
            )

            clear_historical_backfill(
                app_session=self._db_app.session,
                owner_kind="corporation",
                owner_id=int(self.corporation_id),
            )
            wallet_transactions = (
                self._db_app.session.query(CorporationWalletTransactionsModel)
                .filter_by(corporation_id=int(self.corporation_id))
                .all()
            )
            backfill_wallet_buy_acquisitions(
                app_session=self._db_app.session,
                owner_kind="corporation",
                owner_id=int(self.corporation_id),
                wallet_transactions=wallet_transactions,
            )

            completed_statuses = {"delivered", "ready", "completed"}
            existing_jobs = (
                self._db_app.session.query(CorporationIndustryJobsModel)
                .filter_by(corporation_id=int(self.corporation_id))
                .all()
            )
            fetched_job_ids = {
                int(job.get("job_id"))
                for job in jobs
                if isinstance(job, dict) and job.get("job_id") is not None
            }
            existing_by_id = {int(job.job_id): job for job in existing_jobs}

            historical_job_events: List[tuple[str, int, str, Any]] = []
            for job in existing_jobs:
                job_id = int(getattr(job, "job_id", 0) or 0)
                if job_id <= 0 or job_id in fetched_job_ids:
                    continue
                observed_at = getattr(job, "completed_date", None) or getattr(job, "end_date", None)
                historical_job_events.append((
                    str(getattr(job, "start_date", None) or observed_at or ""),
                    job_id,
                    "existing",
                    job,
                ))
            for job in jobs:
                if not isinstance(job, dict) or job.get("job_id") is None:
                    continue
                observed_at = job.get("completed_date") or job.get("end_date")
                historical_job_events.append((
                    str(job.get("start_date") or observed_at or ""),
                    int(job.get("job_id") or 0),
                    "fetched",
                    job,
                ))

            rows: List[Dict[str, Any]] = []
            # Jobs in start order: each takes its inputs FIFO from what earlier jobs left.
            consumed_inputs: dict[tuple[Any, Any], int] = {}
            for _, _, entry_kind, payload in sorted(historical_job_events, key=lambda entry: (entry[0], entry[1])):
                if entry_kind == "existing":
                    existing_job = payload
                    add_consumed_input_lots(consumed_inputs, getattr(existing_job, "historical_input_costs", None))
                    status = str(getattr(existing_job, "status", "") or "").lower()
                    completed_at = getattr(existing_job, "completed_date", None) or getattr(existing_job, "end_date", None)
                    output_quantity = int(getattr(existing_job, "output_quantity", 0) or 0)
                    unit_cost = getattr(existing_job, "unit_build_cost", None)
                    if (
                        status in completed_statuses
                        and completed_at
                        and output_quantity > 0
                        and unit_cost is not None
                        and float(unit_cost) > 0
                    ):
                        record_historical_acquisition(
                            app_session=self._db_app.session,
                            owner_kind="corporation",
                            owner_id=int(self.corporation_id),
                            observed_at=str(completed_at),
                            type_id=int(getattr(existing_job, "product_type_id", 0) or 0),
                            type_name=None,
                            quantity=output_quantity,
                            acquisition_source="industry_build",
                            acquisition_unit_cost=float(unit_cost),
                            acquisition_total_cost=float(unit_cost) * float(output_quantity),
                            acquisition_reference_type="industry_job",
                            acquisition_reference_id=int(getattr(existing_job, "job_id", 0) or 0),
                        )
                    continue

                j = payload
                job_id = j.get("job_id")
                completed_at = j.get("completed_date") or j.get("end_date")
                blueprint_type_id = int(j.get("blueprint_type_id") or 0)
                blueprint_provenance = lookup_historical_blueprint_provenance(
                    app_session=self._db_app.session,
                    owner_kind="corporation",
                    owner_id=int(self.corporation_id),
                    blueprint_item_id=(int(j.get("blueprint_id")) if j.get("blueprint_id") is not None else None),
                    blueprint_type_id=(blueprint_type_id if blueprint_type_id > 0 else None),
                    as_of=completed_at,
                )
                historical_input_costs = subtract_consumed_input_lots(build_historical_input_cost_lookup(
                    app_session=self._db_app.session,
                    owner_kind="corporation",
                    owner_id=int(self.corporation_id),
                    as_of=j.get("start_date") or completed_at,
                    type_ids=industry_job_material_type_ids(
                        sde_session=self._db_sde.session,
                        blueprint_type_id=blueprint_type_id,
                    ),
                ), consumed_inputs)
                snapshot = resolve_industry_job_cost_snapshot(
                    job=type("IndustryJobPayload", (), j)(),
                    sde_session=self._db_sde.session,
                    market_price_map=market_price_map,
                    **invention_cost_source_for(invention_cost_by_blueprint_type, j.get("blueprint_type_id")),
                    blueprint_provenance=blueprint_provenance,
                    owned_input_unit_cost_by_type_id=historical_input_costs,
                    invention_refresh=invention_refresh,
                )
                add_consumed_input_lots(consumed_inputs, snapshot.get("historical_input_costs"))
                rows.append(
                    {
                        "corporation_id": int(self.corporation_id),
                        "job_id": int(job_id),
                        "status": j.get("status"),
                        "start_date": j.get("start_date"),
                        "end_date": j.get("end_date"),
                        "completed_date": j.get("completed_date"),
                        "activity_id": int(j.get("activity_id") or 0) or None,
                        "blueprint_type_id": j.get("blueprint_type_id"),
                        "product_type_id": j.get("product_type_id"),
                        "runs": j.get("runs"),
                        "successful_runs": j.get("successful_runs"),
                        "installer_id": j.get("installer_id"),
                        "facility_id": j.get("facility_id"),
                        "location_id": j.get("location_id"),
                        "output_location_id": j.get("output_location_id"),
                        "blueprint_item_id": snapshot.get("blueprint_item_id"),
                        "blueprint_is_blueprint_copy": snapshot.get("blueprint_is_blueprint_copy"),
                        "blueprint_runs": snapshot.get("blueprint_runs"),
                        "blueprint_time_efficiency": snapshot.get("blueprint_time_efficiency"),
                        "blueprint_material_efficiency": snapshot.get("blueprint_material_efficiency"),
                        "blueprint_provenance_source": snapshot.get("blueprint_provenance_source"),
                        "blueprint_provenance_ref_id": snapshot.get("blueprint_provenance_ref_id"),
                        "cost": j.get("cost"),
                        "output_quantity": snapshot.get("output_quantity"),
                        "materials_cost": snapshot.get("materials_cost"),
                        "historical_materials_cost": snapshot.get("historical_materials_cost"),
                        "historical_material_cost_source": snapshot.get("historical_material_cost_source"),
                        "historical_material_coverage_fraction": snapshot.get("historical_material_coverage_fraction"),
                        "historical_input_costs": snapshot.get("historical_input_costs"),
                        "materials_cost_lower_bound_reason": snapshot.get("materials_cost_lower_bound_reason"),
                        "copy_cost": snapshot.get("copy_cost"),
                        "invention_cost": snapshot.get("invention_cost"),
                        "invention_cost_unknown_reason": snapshot.get("invention_cost_unknown_reason"),
                        "total_build_cost": snapshot.get("total_cost"),
                        "unit_build_cost": snapshot.get("unit_cost"),
                        "build_cost_source": snapshot.get("source"),
                        "raw": j,
                    }
                )
                # A cost the realized-profit ledger priced from its FIFO replay stays.
                keep_ledger_job_cost(rows[-1], existing_by_id.get(int(job_id)))
                output_quantity = int(snapshot.get("output_quantity") or 0)
                unit_cost = rows[-1]["unit_build_cost"]
                status = str(j.get("status") or "").lower()
                if status in completed_statuses and completed_at and output_quantity > 0 and unit_cost is not None and float(unit_cost) > 0:
                    record_historical_acquisition(
                        app_session=self._db_app.session,
                        owner_kind="corporation",
                        owner_id=int(self.corporation_id),
                        observed_at=str(completed_at),
                        type_id=int(j.get("product_type_id") or 0),
                        type_name=None,
                        quantity=output_quantity,
                        acquisition_source="industry_build",
                        acquisition_unit_cost=float(unit_cost),
                        acquisition_total_cost=float(unit_cost) * float(output_quantity),
                        acquisition_reference_type="industry_job",
                        acquisition_reference_id=int(job_id),
                    )

            if fetched_job_ids:
                (
                    self._db_app.session.query(CorporationIndustryJobsModel)
                    .filter_by(corporation_id=self.corporation_id)
                    .filter(CorporationIndustryJobsModel.job_id.in_(sorted(fetched_job_ids)))
                    .delete(synchronize_session=False)
                )
            self._db_app.session.bulk_save_objects([CorporationIndustryJobsModel(**r) for r in rows])
            self._db_app.session.commit()

            backfill_historical_market_costs(
                app_session=self._db_app.session,
                sde_session=self._db_sde.session,
                esi_service=self._default_esi_character.esi_service,
                job_model=CorporationIndustryJobsModel,
                owner_filter={"corporation_id": int(self.corporation_id)},
            )
        except Exception as e:
            logging.warning(
                "Skipping corporation industry jobs refresh for %s (%s): %s",
                self.corporation_name,
                self.corporation_id,
                str(e),
            )
            return

    # -------------------
    # Get Market Orders
    # -------------------
    def get_market_orders(self) -> Dict[str, Any]:
        """Return the corporation market orders."""
        orders = (
            self._db_app.session.query(CorporationMarketOrdersModel)
            .filter_by(corporation_id=self.corporation_id)
            .all()
        )
        return {
            "corporation_name": self.corporation_name,
            "corporation_id": self.corporation_id,
            "market_orders": _serialize_rows(orders),
        }

    # -------------------
    # Market Orders
    # -------------------
    def refresh_market_orders(self) -> None:
        """Fetch and store corporation market orders from ESI.

        ESI endpoint: GET /corporations/{corporation_id}/orders/
        Required scope: esi-markets.read_corporation_orders.v1

        Best-effort: logs a warning and returns gracefully if not authorised.
        """
        try:
            if hasattr(self._default_esi_character, "ensure_esi"):
                self._default_esi_character.ensure_esi()

            order_list = self._default_esi_character._esi_client.esi_get(
                ESI_CORP_ORDERS.format(corporation_id=self.corporation_id),
                paginate=True,
            )
            if not isinstance(order_list, list):
                return
            closed_orders = self._closed_market_orders()  # before the delete: no ESI call inside the write

            # Cache name lookups to avoid repeated ESI calls.
            location_name_cache: Dict[int, Optional[str]] = {}
            region_name_cache: Dict[int, Optional[str]] = {}

            def resolve_name(location_id: Optional[int], cache: Dict[int, Optional[str]], kind: str) -> Optional[str]:
                if not location_id or not isinstance(location_id, int):
                    return None
                if location_id in cache:
                    return cache[location_id]
                name: Optional[str] = None
                try:
                    info = self._default_esi_character.esi_service.get_location_info(location_id)
                    if isinstance(info, dict) and isinstance(info.get("name"), str) and info.get("name"):
                        name = info["name"]
                except ESI_REQUEST_ERRORS as exc:
                    logging.warning("Corporation market orders: %s %s name unavailable: %s", kind, location_id, exc)
                cache[location_id] = name
                return name

            # Bulk-load SDE type/group/category data for all orders in one pass.
            type_ids = {o.get("type_id") for o in order_list if o.get("type_id")}
            type_data_map = {t.id: t for t in _in_query(self._db_sde.session, Types, type_ids)}
            group_ids = {t.groupID for t in type_data_map.values()}
            group_data_map = {g.id: g for g in _in_query(self._db_sde.session, Groups, group_ids)}
            category_ids = {g.categoryID for g in group_data_map.values()}
            category_data_map = {c.id: c for c in _in_query(self._db_sde.session, Categories, category_ids)}

            orders = []
            for order in order_list:
                type_id = order.get("type_id")
                type_data = type_data_map.get(type_id)
                group_data = group_data_map.get(type_data.groupID) if type_data else None
                category_data = category_data_map.get(group_data.categoryID) if group_data else None

                location_id = order.get("location_id")
                region_id = order.get("region_id")  # ESI orders always carry their region

                orders.append({
                    "corporation_id": self.corporation_id,
                    "order_id": order.get("order_id"),
                    "type_id": type_id,
                    "type_name": type_data.name[self._db_sde.language] if type_data else None,
                    "type_group_id": type_data.groupID if type_data else None,
                    "type_group_name": group_data.name[self._db_sde.language] if group_data else None,
                    "type_category_id": group_data.categoryID if group_data else None,
                    "type_category_name": category_data.name[self._db_sde.language] if category_data else None,
                    "location_id": location_id,
                    "location_name": resolve_name(location_id, location_name_cache, "location"),
                    "region_id": region_id,
                    "region_name": resolve_name(region_id, region_name_cache, "region"),
                    "price": order.get("price", 0.0),
                    "is_buy_order": order.get("is_buy_order", False),
                    "escrow": order.get("escrow", 0.0),
                    "volume_total": order.get("volume_total", 0),
                    "volume_remain": order.get("volume_remain", 0),
                    "duration": order.get("duration", 0),
                    "issued": order.get("issued"),
                    "min_volume": order.get("min_volume", 1),
                    "range": order.get("range"),
                    "updated_at": datetime.now(timezone.utc),
                })

            # Upsert: always delete existing orders for this corp, then insert
            # the fresh snapshot (even if empty — all orders may have been cancelled).
            self._db_app.session.query(CorporationMarketOrdersModel).filter_by(
                corporation_id=self.corporation_id
            ).delete()
            if orders:
                self._db_app.session.bulk_save_objects(
                    [CorporationMarketOrdersModel(**o) for o in orders]
                )
            market_order_snapshots_repo.record(
                self._db_app.session, orders, owner_kind="corporation", owner_id=self.corporation_id)
            market_order_issues_repo.record(
                self._db_app.session, orders + closed_orders,
                owner_kind="corporation", owner_id=self.corporation_id)
            self._db_app.session.commit()

            logging.debug(
                f"Corporation market orders refreshed for {self.corporation_name}. "
                f"Total orders: {len(orders)}"
            )
        except Exception as e:
            logging.warning(
                "Skipping corporation market orders refresh for %s (%s): %s",
                self.corporation_name,
                self.corporation_id,
                str(e),
            )
            return

    def _closed_market_orders(self) -> List[Dict[str, Any]]:
        """Closed and expired corp orders of the last 90 days (their last issued):
        orders placed and filled between two refreshes are only seen here.
        Best-effort: a failure leaves the orders refresh as it is."""
        try:
            history = self._default_esi_character._esi_client.esi_get(
                ESI_CORP_ORDERS_HISTORY.format(corporation_id=self.corporation_id),
                paginate=True,
            )
        except Exception as e:
            logging.warning("Corporation order history unavailable for %s (%s): %s",
                            self.corporation_name, self.corporation_id, e)
            return []
        return history if isinstance(history, list) else []

    # -------------------
    # Refresh Assets
    # -------------------
    def refresh_assets(self) -> None:
        """Refresh the asset list of the corporation from ESI and enrich with SDE and container custom names."""
        try:
            assets = self._default_esi_character._esi_client.esi_get(
                ESI_CORP_ASSETS.format(corporation_id=self.corporation_id),
                paginate=True,
            )
            if isinstance(assets, str):
                assets = json.loads(assets)
            if not assets or not isinstance(assets, list):
                return
            blueprints = self._default_esi_character._esi_client.esi_get(ESI_CORP_BLUEPRINTS.format(corporation_id=self.corporation_id), paginate=True)
            market_prices = self._default_esi_character._esi_client.esi_get(ESI_MARKETS_PRICES)

            type_ids_for_cost: List[int] = []
            qty_by_type: Dict[int, int] = {}
            for a in assets:
                if not isinstance(a, dict):
                    continue
                t = a.get("type_id")
                q = a.get("quantity")
                if isinstance(t, int):
                    type_ids_for_cost.append(t)
                    if isinstance(q, int):
                        qty_by_type[t] = qty_by_type.get(t, 0) + q
                    elif isinstance(q, str) and q.isdigit():
                        qty_by_type[t] = qty_by_type.get(t, 0) + int(q)
                elif isinstance(t, str) and t.isdigit():
                    tid = int(t)
                    type_ids_for_cost.append(tid)
                    if isinstance(q, int):
                        qty_by_type[tid] = qty_by_type.get(tid, 0) + q
                    elif isinstance(q, str) and q.isdigit():
                        qty_by_type[tid] = qty_by_type.get(tid, 0) + int(q)
            cost_map = build_cost_map_for_assets(
                app_session=self._db_app.session,
                sde_session=self._db_sde.session,
                owner_kind="corporation_id",
                owner_id=int(self.corporation_id),
                asset_type_ids=type_ids_for_cost,
                asset_quantities_by_type=qty_by_type,
                wallet_tx_model=CorporationWalletTransactionsModel,
                industry_job_model=CorporationIndustryJobsModel,
                market_prices=market_prices if isinstance(market_prices, list) else [],
            )

            self.asset_list = []
            type_ids = set(asset.get("type_id") for asset in assets)
            type_data_map = {t.id: t for t in self._db_sde.session.query(Types).filter(Types.id.in_(type_ids)).all()}
            group_ids = set(t.groupID for t in type_data_map.values())
            group_data_map = {g.id: g for g in self._db_sde.session.query(Groups).filter(Groups.id.in_(group_ids)).all()}
            category_ids = set(g.categoryID for g in group_data_map.values())
            category_data_map = {c.id: c for c in self._db_sde.session.query(Categories).filter(Categories.id.in_(category_ids)).all()}
            race_ids = set(t.raceID for t in type_data_map.values() if hasattr(t, "raceID") and t.raceID is not None)
            race_data_map = {r.id: r for r in self._db_sde.session.query(Races).filter(Races.id.in_(race_ids)).all()}
            faction_ids = set(t.factionID for t in type_data_map.values() if hasattr(t, "factionID") and t.factionID is not None)
            faction_data_map = {f.id: f for f in self._db_sde.session.query(Factions).filter(Factions.id.in_(faction_ids)).all()}
            blueprint_data_map = {bp["item_id"]: bp for bp in blueprints}
            # First row per type wins, as the per-asset scan did; raw values, 0.0 when absent.
            adjusted_by_type: dict[Any, Any] = {}
            average_by_type: dict[Any, Any] = {}
            for item in market_prices:
                adjusted_by_type.setdefault(item.get("type_id"), item.get("adjusted_price", 0.0))
                average_by_type.setdefault(item.get("type_id"), item.get("average_price", 0.0))
            for asset in assets:
                type_id = asset.get("type_id")
                type_data = type_data_map.get(type_id)
                type_adjusted_price = adjusted_by_type.get(type_id, 0.0)
                type_average_price = average_by_type.get(type_id, 0.0)
                group_data = group_data_map.get(type_data.groupID) if type_data else None
                category_data = category_data_map.get(group_data.categoryID) if group_data else None
                race_data = race_data_map.get(type_data.raceID) if type_data and hasattr(type_data, "raceID") else None
                faction_data = faction_data_map.get(type_data.factionID) if type_data and hasattr(type_data, "factionID") else None
                blueprint_data = blueprint_data_map.get(asset.get("item_id"))

                # --- Calculate actual volume (SDE packagedVolume for a packaged item) ---
                sde_volume, repackaged_volume, actual_volume = asset_volumes(
                    type_data, is_singleton=bool(asset.get("is_singleton", False)))

                asset_entry = {
                    "corporation_id": self.corporation_id,
                    "item_id": asset.get("item_id"),
                    "type_id": type_id,
                    "type_name": getattr(type_data, "name", {}).get(self._db_sde.language, "") if type_data else "",
                    "type_default_volume": sde_volume,
                    "type_repackaged_volume": repackaged_volume,
                    "type_volume": actual_volume,
                    "type_capacity": getattr(type_data, "capacity", None) if type_data else None,
                    "type_description": getattr(type_data, "description", {}).get(self._db_sde.language, "") if type_data and getattr(type_data, "description", None) else "",
                    "container_name": None,
                    "ship_name": None,
                    "type_group_id": getattr(type_data, "groupID", None) if type_data else None,
                    "type_group_name": getattr(group_data, "name", {}).get(self._db_sde.language, "") if group_data else "",
                    "type_category_id": getattr(group_data, "categoryID", None) if group_data else None,
                    "type_category_name": getattr(category_data, "name", {}).get(self._db_sde.language, "") if category_data else "",
                    "type_meta_group_id": getattr(type_data, "metaGroupID", None) if type_data else None,
                    "type_race_id": getattr(type_data, "raceID", None) if type_data else None,
                    "type_race_name": getattr(race_data, "name", {}).get(self._db_sde.language, "") if race_data and getattr(race_data, "name", None) else "",
                    "type_race_description": getattr(race_data, "description", {}).get(self._db_sde.language, "") if race_data and getattr(race_data, "description", None) else "",
                    "type_faction_id": getattr(type_data, "factionID", None) if type_data else None,
                    "type_faction_name": getattr(faction_data, "name", {}).get(self._db_sde.language, "") if faction_data and getattr(faction_data, "name", None) else "",
                    "type_faction_description": getattr(faction_data, "description", {}).get(self._db_sde.language, "") if faction_data and getattr(faction_data, "description", None) else "",
                    "type_faction_short_description": getattr(faction_data, "shortDescription", {}).get(self._db_sde.language, "") if faction_data and getattr(faction_data, "shortDescription", None) else "",
                    "location_id": asset.get("location_id"),
                    "location_type": asset.get("location_type"),
                    "location_flag": asset.get("location_flag"),
                    "top_location_id": None,
                    "is_singleton": asset.get("is_singleton"),
                    "is_blueprint_copy": asset.get("is_blueprint_copy", False),
                    "blueprint_runs": blueprint_data.get("runs") if blueprint_data else None,
                    "blueprint_time_efficiency": blueprint_data.get("time_efficiency") if blueprint_data else None,
                    "blueprint_material_efficiency": blueprint_data.get("material_efficiency") if blueprint_data else None,
                    "quantity": asset.get("quantity", 0),
                    "type_adjusted_price": type_adjusted_price,
                    "type_average_price": type_average_price,
                    "is_container": type_id == 17366 and asset.get("is_singleton", False) == True,
                    "is_asset_safety_wrap": type_id == 60 and asset.get("is_singleton", False) == True,
                    "is_ship": group_data.categoryID == 6 if group_data else False,
                    "is_office_folder": type_id == 27
                }

                # Best-effort provenance + cost basis
                ci = cost_map.get(int(type_id)) if type_id is not None else None
                if ci is not None:
                    unit_cost = ci.unit_cost
                    qty = asset_entry.get("quantity", 0) or 0
                    total_cost = (unit_cost * float(qty)) if (unit_cost is not None and qty is not None) else None
                    asset_entry["acquisition_source"] = ci.source
                    asset_entry["acquisition_unit_cost"] = unit_cost
                    asset_entry["acquisition_total_cost"] = total_cost
                    asset_entry["acquisition_reference_type"] = ci.reference_type
                    asset_entry["acquisition_reference_id"] = ci.reference_id
                    asset_entry["acquisition_date"] = ci.acquisition_date
                    asset_entry["acquisition_updated_at"] = datetime.now(timezone.utc).isoformat()
                self.asset_list.append(asset_entry)
            
            # Fetch custom names for containers (type_id == 17366 and is_singleton == True)
            container_ids = [a["item_id"] for a in self.asset_list if a.get("type_id") == 17366 and a.get("is_singleton") == True]
            container_names = {}
            if container_ids:
                names_response = self._default_esi_character._esi_client.esi_post(
                    ESI_CORP_ASSETS_NAMES.format(corporation_id=self.corporation_id),
                    json=container_ids
                )
                if names_response and isinstance(names_response, list):
                    container_names = {c["item_id"]: c["name"] for c in names_response}
            
            for asset in self.asset_list:
                if asset.get("item_id") in container_names:
                    asset["container_name"] = container_names[asset["item_id"]]
            
            # Fetch custom names for ships (type_category_id == 6 and is_singleton == True)
            ship_ids = [a["item_id"] for a in self.asset_list if a.get("type_category_id") == 6 and a.get("is_singleton") == True]
            ship_names = {}
            if ship_ids:
                names_response = self._default_esi_character._esi_client.esi_post(
                    ESI_CORP_ASSETS_NAMES.format(corporation_id=self.corporation_id),
                    json=ship_ids
                )
                if names_response and isinstance(names_response, list):
                    ship_names = {s["item_id"]: s["name"] for s in names_response}
            
            for asset in self.asset_list:
                if asset.get("item_id") in ship_names:
                    asset["ship_name"] = ship_names[asset["item_id"]]
            
            # Lookup for all containers and ships by item_id
            container_lookup = {a["item_id"]: a for a in self.asset_list if a.get("is_container")}
            ship_lookup = {a["item_id"]: a for a in self.asset_list if a.get("is_ship")}

            for asset in self.asset_list:
                # Assign container_name for non-containers
                if not (asset.get("is_container")) and not (asset.get("is_office_folder")):
                    container = container_lookup.get(asset.get("location_id"))
                    if container:
                        asset["container_name"] = container.get("container_name")
                # Assign ship_name for non-ships (modules, etc.)
                if not (asset.get("is_ship")):
                    ship = ship_lookup.get(asset.get("location_id"))
                    if ship:
                        asset["ship_name"] = ship.get("ship_name")

            # Calculate top_location_id for each asset
            location_flags = ["CorpDeliveries", "OfficeFolder", "AssetSafety","CorpSAG1", "CorpSAG2", "CorpSAG3", "CorpSAG4","CorpSAG5", "CorpSAG6", "CorpSAG7"]
            assetsafety_wrap_ids = {a["item_id"] for a in self.asset_list if a.get("is_asset_safety_wrap")}
            office_folder_ids = {a["item_id"] for a in self.asset_list if a.get("is_office_folder")}
            parent_location_map = {a["item_id"]: a["location_id"] for a in self.asset_list}
            valid_top_location_ids = {a["location_id"] for a in self.asset_list
                if a.get("location_flag") in location_flags
                    and a.get("location_id") not in assetsafety_wrap_ids
                    and a.get("location_id") not in office_folder_ids
            }

            def resolve_top_location_id(item):
                loc_id = item["location_id"]
                while loc_id in parent_location_map:
                    # Stop if we've reached a valid top-level location
                    if loc_id in valid_top_location_ids:
                        break
                    parent_id = parent_location_map[loc_id]
                    if parent_id == loc_id:
                        break
                    loc_id = parent_id
                return loc_id

            # Assign top_location_id for each asset
            for asset in self.asset_list:
                asset["top_location_id"] = resolve_top_location_id(asset)

            self.save_corporation_assets(self.asset_list)
            
            logging.debug(f"Corporation assets successfully updated for {self.corporation_name}. Total assets: {len(self.asset_list)}")

        except Exception as e:
            error_message = f"Failed to refresh corporation assets for '{self.corporation_name}'. Error: {str(e)}"
            logging.error(error_message)
            raise Exception(error_message)