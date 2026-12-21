from typing import Optional, Any
from datetime import datetime
from sqlalchemy.orm import Mapped, declarative_base, mapped_column, synonym # pyright: ignore[reportMissingImports]
from sqlalchemy.sql import func # pyright: ignore[reportMissingImports]
from sqlalchemy import BigInteger, DateTime, Integer, String, Text, Float, Boolean, JSON, UniqueConstraint # pyright: ignore[reportMissingImports]

# Base is the declarative base for SQLAlchamy models
BaseOauth = declarative_base()
BaseApp = declarative_base()
BaseSde = declarative_base()


# --------------------------
# OAuth
# --------------------------
# Define the ESI Cache table
class EsiCache(BaseOauth):
    __tablename__ = "esi_cache"

    endpoint: Mapped[Text] = mapped_column(Text, primary_key=True)
    etag: Mapped[Optional[str]] = mapped_column(Text)
    data: Mapped[str] = mapped_column(Text) # JSON data
    last_updated: Mapped[float] = mapped_column(Float)

# Define the OAuthCharacters table
class OAuthCharacter(BaseOauth):
    __tablename__ = "oauth_characters"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    character_name: Mapped[str] = mapped_column(String, unique=True, nullable=False)
    character_id: Mapped[Optional[int]] = mapped_column(Integer, unique=True, nullable=True)
    refresh_token: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    access_token: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    token_expiry: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    scopes: Mapped[Optional[str]] = mapped_column(Text, nullable=True)  # JSON-formatted string of scopes; NULL: not activated
    is_main: Mapped[bool] = mapped_column(Boolean, default=False)
    is_corp_director: Mapped[bool] = mapped_column(Boolean, default=False, server_default="0", nullable=False)
    industry_enabled: Mapped[bool] = mapped_column(Boolean, default=True, server_default="1", nullable=False)


# --------------------------
# App
# --------------------------
class CharacterModel(BaseApp):
    __tablename__ = "characters"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    character_name: Mapped[str] = mapped_column(String, unique=True, nullable=False)
    character_id: Mapped[int] = mapped_column(Integer, unique=True, nullable=False)
    is_main: Mapped[bool] = mapped_column(Boolean, default=False)
    is_corp_director: Mapped[bool] = mapped_column(Boolean, default=False)
    birthday: Mapped[str] = mapped_column(String, nullable=True)
    gender: Mapped[str] = mapped_column(String, nullable=True)
    bloodline_id: Mapped[int] = mapped_column(Integer, nullable=True)
    bloodline: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    race_id: Mapped[int] = mapped_column(Integer, nullable=True)
    race: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    corporation_id: Mapped[int] = mapped_column(Integer, nullable=True)
    corporation_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    description: Mapped[str] = mapped_column(String, nullable=True)
    security_status: Mapped[float] = mapped_column(Float, default=0.0)
    wallet_balance: Mapped[float] = mapped_column(Float, default=0.0)
    skills: Mapped[str] = mapped_column(Text, nullable=True)
    standings: Mapped[Optional[str]] = mapped_column(Text, nullable=True)  # JSON string
    implants: Mapped[Optional[str]] = mapped_column(Text, nullable=True)  # JSON string of implant typeIDs
    market_fees: Mapped[Optional[str]] = mapped_column(Text, nullable=True)  # JSON string
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())

class CharacterWalletJournalModel(BaseApp):
    __tablename__ = "character_wallet_journal"
    # Per pilot: a transfer between two own pilots is one journal id on both sides.
    __table_args__ = (UniqueConstraint("character_id", "wallet_journal_id", name="uq_character_wallet_journal_owner_id"),)

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    character_id: Mapped[int] = mapped_column(Integer, nullable=False)
    wallet_journal_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    amount: Mapped[float] = mapped_column(Float, nullable=False)
    balance: Mapped[float] = mapped_column(Float, nullable=False)
    context_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    context_id_type: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    date: Mapped[str] = mapped_column(String, nullable=False)
    description: Mapped[str] = mapped_column(String, nullable=True)
    reason: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    ref_type: Mapped[str] = mapped_column(String, nullable=False)
    first_party_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    first_party_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    second_party_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    second_party_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    tax: Mapped[float] = mapped_column(Float, nullable=True)
    tax_receiver_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    tax_receiver_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())

class CharacterWalletTransactionsModel(BaseApp):
    __tablename__ = "character_wallet_transactions"
    # A self-trade (buying from one's own sell order) is one transaction_id
    # ESI returns twice, as the sell and as the buy: both rows are real.
    __table_args__ = (UniqueConstraint("transaction_id", "is_buy", name="uq_character_wallet_transactions_transaction_side"),)

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    character_id: Mapped[int] = mapped_column(Integer, nullable=False)
    transaction_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    client_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    client_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    date: Mapped[str] = mapped_column(String, nullable=True)
    is_buy: Mapped[bool] = mapped_column(Boolean, nullable=True)
    is_personal: Mapped[bool] = mapped_column(Boolean, nullable=True)
    journal_ref_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    location_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    quantity: Mapped[int] = mapped_column(Integer, nullable=True)
    type_id: Mapped[int] = mapped_column(Integer, nullable=True)
    type_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_group_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_group_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_category_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_category_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    unit_price: Mapped[float] = mapped_column(Float, nullable=True)
    total_price: Mapped[float] = mapped_column(Float, nullable=True)


class CorporationWalletJournalModel(BaseApp):
    __tablename__ = "corporation_wallet_journal"
    # Per division: both sides of a transfer between divisions may carry one journal id.
    __table_args__ = (UniqueConstraint(
        "corporation_id", "division", "wallet_journal_id", name="uq_corporation_wallet_journal_owner_id"),)

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    corporation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    division: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    wallet_journal_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    amount: Mapped[float] = mapped_column(Float, nullable=False)
    balance: Mapped[float] = mapped_column(Float, nullable=False)
    context_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    context_id_type: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    date: Mapped[str] = mapped_column(String, nullable=False)
    description: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    reason: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    ref_type: Mapped[str] = mapped_column(String, nullable=False)
    first_party_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    first_party_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    second_party_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    second_party_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    tax: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    tax_receiver_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    tax_receiver_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class CharacterRealizedSalesLedgerModel(BaseApp):
    __tablename__ = "character_realized_sales_ledger"
    __table_args__ = (
        UniqueConstraint("character_id", "transaction_id", name="uq_character_realized_sales_ledger_tx"),
    )

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    character_id: Mapped[int] = mapped_column(Integer, nullable=False)
    transaction_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    journal_ref_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    date: Mapped[Optional[str]] = mapped_column(String, nullable=True)

    type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_group_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_category_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)

    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    unit_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    gross_revenue: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    sales_tax_amount: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    other_fees_amount: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    total_fees_amount: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    net_revenue: Mapped[Optional[float]] = mapped_column(Float, nullable=True)

    allocated_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    realized_profit: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    realized_margin_fraction: Mapped[Optional[float]] = mapped_column(Float, nullable=True)

    priced_quantity: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    unpriced_quantity: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    source_mix: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON, nullable=True)
    allocation_details: Mapped[Optional[list[dict[str, Any]]]] = mapped_column(JSON, nullable=True)

    fee_capture_mode: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    confidence: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    notes: Mapped[Optional[list[str]]] = mapped_column(JSON, nullable=True)
    # The fee estimate's inputs (realized_profit.fee_inputs_fingerprint): a row whose inputs differ
    # from the current ones is stale and rebuilt on read. NULL (a row from before it): stale.
    fee_inputs: Mapped[Optional[str]] = mapped_column(Text, nullable=True)

    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())

class CharacterMarketOrdersModel(BaseApp):
    __tablename__ = "character_market_orders"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    character_id: Mapped[int] = mapped_column(Integer, nullable=False)
    order_id: Mapped[int] = mapped_column(BigInteger, unique=True, nullable=False)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False)
    type_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_group_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_group_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_category_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_category_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    location_id: Mapped[int] = mapped_column(BigInteger, nullable=True)
    location_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    region_id: Mapped[int] = mapped_column(Integer, nullable=True)
    region_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    owner: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    is_corporation: Mapped[bool] = mapped_column(Boolean, nullable=True)
    price: Mapped[float] = mapped_column(Float, nullable=True)
    is_buy_order: Mapped[bool] = mapped_column(Boolean, nullable=True)
    escrow: Mapped[float] = mapped_column(Float, nullable=True)
    volume_total: Mapped[int] = mapped_column(Integer, nullable=True)
    volume_remain: Mapped[int] = mapped_column(Integer, nullable=True)
    duration: Mapped[int] = mapped_column(Integer, nullable=True)
    issued: Mapped[str] = mapped_column(String, nullable=True)
    min_volume: Mapped[int] = mapped_column(Integer, nullable=True)
    range: Mapped[str] = mapped_column(String, nullable=True)

class CorporationMarketOrdersModel(BaseApp):
    __tablename__ = "corporation_market_orders"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    corporation_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    order_id: Mapped[int] = mapped_column(BigInteger, unique=True, nullable=False)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False)
    type_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_group_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_group_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_category_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_category_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    location_id: Mapped[int] = mapped_column(BigInteger, nullable=True)
    location_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    region_id: Mapped[int] = mapped_column(Integer, nullable=True)
    region_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    price: Mapped[float] = mapped_column(Float, nullable=True)
    is_buy_order: Mapped[bool] = mapped_column(Boolean, nullable=True)
    escrow: Mapped[float] = mapped_column(Float, nullable=True)
    volume_total: Mapped[int] = mapped_column(Integer, nullable=True)
    volume_remain: Mapped[int] = mapped_column(Integer, nullable=True)
    duration: Mapped[int] = mapped_column(Integer, nullable=True)
    issued: Mapped[str] = mapped_column(String, nullable=True)
    min_volume: Mapped[int] = mapped_column(Integer, nullable=True)
    range: Mapped[str] = mapped_column(String, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, server_default=func.now(), onupdate=func.now())

class MarketOrderSnapshotModel(BaseApp):
    """One row per open market order per UTC day: the day's last price and
    remaining volume (market_order_snapshots_repo). The stored orders tables
    hold only today's open orders; this keeps how each order sold over time."""
    __tablename__ = "market_order_snapshots"
    __table_args__ = (UniqueConstraint("order_id", "snapshot_date", name="uq_market_order_snapshot_day"),)

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    snapshot_date: Mapped[str] = mapped_column(String, nullable=False, index=True)
    order_id: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)
    owner_kind: Mapped[str] = mapped_column(String, nullable=False)   # "corporation" | "character"
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    location_id: Mapped[int] = mapped_column(BigInteger, nullable=True)
    region_id: Mapped[int] = mapped_column(Integer, nullable=True)
    is_buy_order: Mapped[bool] = mapped_column(Boolean, nullable=True)
    price: Mapped[float] = mapped_column(Float, nullable=True)
    volume_total: Mapped[int] = mapped_column(Integer, nullable=True)
    volume_remain: Mapped[int] = mapped_column(Integer, nullable=True)
    issued: Mapped[str] = mapped_column(String, nullable=True)
    duration: Mapped[int] = mapped_column(Integer, nullable=True)
    captured_at: Mapped[datetime] = mapped_column(DateTime, nullable=False, server_default=func.now(), onupdate=func.now())

class MarketOrderIssueModel(BaseApp):
    """One row per (order, issued) we have seen: the placement and each price
    modification move `issued`, and a broker fee's date equals it. Keeps the
    first record of an issued (market_order_issues_repo), also for orders only
    the corp order history saw."""
    __tablename__ = "market_order_issues"
    __table_args__ = (UniqueConstraint("order_id", "issued", name="uq_market_order_issue"),)

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    order_id: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)
    issued: Mapped[str] = mapped_column(String, nullable=False)
    owner_kind: Mapped[str] = mapped_column(String, nullable=False)   # "corporation" | "character"
    owner_id: Mapped[int] = mapped_column(Integer, nullable=False)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False)
    location_id: Mapped[int] = mapped_column(BigInteger, nullable=True)
    is_buy_order: Mapped[bool] = mapped_column(Boolean, nullable=True)
    price: Mapped[float] = mapped_column(Float, nullable=True)
    volume_total: Mapped[int] = mapped_column(Integer, nullable=True)
    volume_remain: Mapped[int] = mapped_column(Integer, nullable=True)
    captured_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)

class MarketBuyBookSnapshotModel(BaseApp):
    """The Jita 4-4 buy book of one type per UTC day, our own buy orders left
    out: its best levels ([price, volume, min_volume?], best first, cut to the
    order-book depth), and the volume and best price of those levels. The
    plan's read wins, Market Orders' only fills a day without a row
    (market_buy_book_snapshots_repo)."""
    __tablename__ = "market_buy_book_snapshots"
    __table_args__ = (UniqueConstraint("type_id", "snapshot_date", name="uq_market_buy_book_snapshot_day"),)

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    snapshot_date: Mapped[str] = mapped_column(String, nullable=False, index=True)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    levels: Mapped[Any] = mapped_column(JSON, nullable=False)
    total_volume: Mapped[int] = mapped_column(Integer, nullable=False)
    best_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    captured_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)

class CharacterAssetsModel(BaseApp):
    __tablename__ = "character_assets"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    character_id: Mapped[int] = mapped_column(Integer, nullable=False)
    item_id: Mapped[int] = mapped_column(BigInteger, unique=True, nullable=False)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False)
    type_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_default_volume: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    # The SDE's types.packagedVolume (the column keeps its old name: no migration).
    type_repackaged_volume: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    type_volume: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    type_capacity: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    type_description: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    container_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    ship_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_group_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_group_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_category_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_category_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_meta_group_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_race_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_race_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_race_description: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_faction_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_faction_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_faction_description: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_faction_short_description: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    location_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    location_type: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    location_flag: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    top_location_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    is_singleton: Mapped[bool] = mapped_column(Boolean, nullable=False)
    is_blueprint_copy: Mapped[bool] = mapped_column(Boolean, nullable=False)
    blueprint_runs: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    blueprint_time_efficiency: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    blueprint_material_efficiency: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    type_adjusted_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    type_average_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    is_container: Mapped[bool] = mapped_column(Boolean, nullable=False)
    is_asset_safety_wrap: Mapped[bool] = mapped_column(Boolean, nullable=False)
    is_ship: Mapped[bool] = mapped_column(Boolean, nullable=False)
    is_office_folder: Mapped[bool] = mapped_column(Boolean, nullable=False)

    # Best-effort provenance + cost basis (computed from wallet tx / industry jobs)
    acquisition_source: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    acquisition_unit_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    acquisition_total_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    acquisition_reference_type: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    acquisition_reference_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    acquisition_date: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    acquisition_updated_at: Mapped[Optional[str]] = mapped_column(String, nullable=True)


class CharacterAssetHistoryModel(BaseApp):
    __tablename__ = "character_asset_history"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    character_id: Mapped[int] = mapped_column(Integer, nullable=False)
    item_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    observed_at: Mapped[str] = mapped_column(String, nullable=False)
    snapshot_source: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False)
    type_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    location_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    location_type: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    location_flag: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    is_singleton: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    quantity: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    is_blueprint_copy: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    blueprint_runs: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    blueprint_time_efficiency: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    blueprint_material_efficiency: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    acquisition_source: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    acquisition_unit_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    acquisition_total_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    acquisition_reference_type: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    acquisition_reference_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    acquisition_date: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class CharacterAssetEventModel(BaseApp):
    __tablename__ = "character_asset_events"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    character_id: Mapped[int] = mapped_column(Integer, nullable=False)
    item_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    event_time: Mapped[str] = mapped_column(String, nullable=False)
    event_kind: Mapped[str] = mapped_column(String, nullable=False)
    quantity_delta: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    previous_quantity: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    new_quantity: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    reason: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    metadata_json: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())

class CorporationModel(BaseApp):
    __tablename__ = "corporations"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    corporation_id: Mapped[int] = mapped_column(Integer, unique=True, nullable=False)
    corporation_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    ticker: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    description: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    member_count: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    creator_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    ceo_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    ceo_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    home_station_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    shares: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    tax_rate: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    url: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    war_eligible: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    alliance_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    # Why the war status is unknown (missing scope, failed call); None after a good read at wars_refreshed_at.
    war_status_unknown_reason: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    wars_refreshed_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)  # UTC
    wallets: Mapped[Optional[list[dict[str, Any]]]] = mapped_column(JSON, nullable=True)
    standings: Mapped[Optional[list[dict[str, Any]]]] = mapped_column(JSON, nullable=True)
    date_founded: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    wallets_refreshed_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)  # UTC, last successful wallet read
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())

class CorporationAssetsModel(BaseApp):
    __tablename__ = "corporation_assets"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    corporation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    item_id: Mapped[int] = mapped_column(BigInteger, unique=True, nullable=False)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False)
    type_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_default_volume: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    # The SDE's types.packagedVolume (the column keeps its old name: no migration).
    type_repackaged_volume: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    type_volume: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    type_capacity: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    type_description: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    container_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    ship_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_group_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_group_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_category_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_category_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_meta_group_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_race_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_race_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_race_description: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_faction_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_faction_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_faction_description: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_faction_short_description: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    location_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    location_type: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    location_flag: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    top_location_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    is_singleton: Mapped[bool] = mapped_column(Boolean, nullable=False)
    is_blueprint_copy: Mapped[bool] = mapped_column(Boolean, nullable=False)
    blueprint_runs: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    blueprint_time_efficiency: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    blueprint_material_efficiency: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    type_adjusted_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    type_average_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    is_container: Mapped[bool] = mapped_column(Boolean, nullable=True)
    is_asset_safety_wrap: Mapped[bool] = mapped_column(Boolean, nullable=True)
    is_ship: Mapped[bool] = mapped_column(Boolean, nullable=True)
    is_office_folder: Mapped[bool] = mapped_column(Boolean, nullable=True)

    # Best-effort provenance + cost basis (computed from wallet tx / industry jobs)
    acquisition_source: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    acquisition_unit_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    acquisition_total_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    acquisition_reference_type: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    acquisition_reference_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    acquisition_date: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    acquisition_updated_at: Mapped[Optional[str]] = mapped_column(String, nullable=True)


class CorporationAssetHistoryModel(BaseApp):
    __tablename__ = "corporation_asset_history"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    corporation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    item_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    observed_at: Mapped[str] = mapped_column(String, nullable=False)
    snapshot_source: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False)
    type_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    location_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    location_type: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    location_flag: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    is_singleton: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    quantity: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    is_blueprint_copy: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    blueprint_runs: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    blueprint_time_efficiency: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    blueprint_material_efficiency: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    acquisition_source: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    acquisition_unit_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    acquisition_total_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    acquisition_reference_type: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    acquisition_reference_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    acquisition_date: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class CorporationAssetEventModel(BaseApp):
    __tablename__ = "corporation_asset_events"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    corporation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    item_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    event_time: Mapped[str] = mapped_column(String, nullable=False)
    event_kind: Mapped[str] = mapped_column(String, nullable=False)
    quantity_delta: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    previous_quantity: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    new_quantity: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    reason: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    metadata_json: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class CharacterIndustryJobsModel(BaseApp):
    __tablename__ = "character_industry_jobs"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    character_id: Mapped[int] = mapped_column(Integer, nullable=False)
    job_id: Mapped[int] = mapped_column(BigInteger, unique=True, nullable=False)

    status: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    start_date: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    end_date: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    completed_date: Mapped[Optional[str]] = mapped_column(String, nullable=True)

    activity_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True, index=True)
    blueprint_type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    product_type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    runs: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    successful_runs: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)

    installer_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    facility_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    location_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    output_location_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    blueprint_item_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    blueprint_is_blueprint_copy: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    blueprint_runs: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    blueprint_time_efficiency: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    blueprint_material_efficiency: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    blueprint_provenance_source: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    blueprint_provenance_ref_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)

    cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    output_quantity: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    materials_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    historical_materials_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    historical_material_cost_source: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    historical_material_coverage_fraction: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    historical_input_costs: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON, nullable=True)
    copy_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    invention_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    # Why invention_cost is unknown (the realized estimate had no inputs):
    # the build cost is then a lower bound and feedback skips its sales.
    invention_cost_unknown_reason: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    # Why materials_cost is a lower bound (the historical backfill found no
    # market history price for a material): realized profit names it.
    materials_cost_lower_bound_reason: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    total_build_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    unit_build_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    build_cost_source: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    raw: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON, nullable=True)

    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class CorporationIndustryJobsModel(BaseApp):
    __tablename__ = "corporation_industry_jobs"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    corporation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    job_id: Mapped[int] = mapped_column(BigInteger, unique=True, nullable=False)

    status: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    start_date: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    end_date: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    completed_date: Mapped[Optional[str]] = mapped_column(String, nullable=True)

    activity_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True, index=True)
    blueprint_type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    product_type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    runs: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    successful_runs: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)

    installer_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    facility_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    location_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    output_location_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    blueprint_item_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    blueprint_is_blueprint_copy: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    blueprint_runs: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    blueprint_time_efficiency: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    blueprint_material_efficiency: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    blueprint_provenance_source: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    blueprint_provenance_ref_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)

    cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    output_quantity: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    materials_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    historical_materials_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    historical_material_cost_source: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    historical_material_coverage_fraction: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    historical_input_costs: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON, nullable=True)
    copy_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    invention_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    # Why invention_cost is unknown (the realized estimate had no inputs):
    # the build cost is then a lower bound and feedback skips its sales.
    invention_cost_unknown_reason: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    # Why materials_cost is a lower bound (the historical backfill found no
    # market history price for a material): realized profit names it.
    materials_cost_lower_bound_reason: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    total_build_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    unit_build_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    build_cost_source: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    raw: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON, nullable=True)

    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class CorporationWalletTransactionsModel(BaseApp):
    __tablename__ = "corporation_wallet_transactions"
    # A self-trade (buying from one's own sell order) is one transaction_id
    # ESI returns twice, as the sell and as the buy: both rows are real.
    __table_args__ = (UniqueConstraint("transaction_id", "is_buy", name="uq_corporation_wallet_transactions_transaction_side"),)

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    corporation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    division: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)

    transaction_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    client_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    client_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    date: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    is_buy: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    location_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    quantity: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_group_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_group_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_category_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_category_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    unit_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    total_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)

    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class CorporationRealizedSalesLedgerModel(BaseApp):
    __tablename__ = "corporation_realized_sales_ledger"
    __table_args__ = (
        UniqueConstraint("corporation_id", "transaction_id", name="uq_corporation_realized_sales_ledger_tx"),
    )

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    corporation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    transaction_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    journal_ref_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    date: Mapped[Optional[str]] = mapped_column(String, nullable=True)

    type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_group_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_category_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)

    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    unit_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    gross_revenue: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    sales_tax_amount: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    other_fees_amount: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    total_fees_amount: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    net_revenue: Mapped[Optional[float]] = mapped_column(Float, nullable=True)

    allocated_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    realized_profit: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    realized_margin_fraction: Mapped[Optional[float]] = mapped_column(Float, nullable=True)

    priced_quantity: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    unpriced_quantity: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    source_mix: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON, nullable=True)
    allocation_details: Mapped[Optional[list[dict[str, Any]]]] = mapped_column(JSON, nullable=True)

    fee_capture_mode: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    confidence: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    notes: Mapped[Optional[list[str]]] = mapped_column(JSON, nullable=True)

    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())

class CorporationWarModel(BaseApp):
    """A war of the corporation (or its alliance). Datetimes are ESI ISO strings.
    war_id < 0: built from a notification only (synthetic id), until matched to its ESI /wars/{war_id}."""
    __tablename__ = "corporation_wars"
    __table_args__ = (UniqueConstraint("corporation_id", "war_id", name="uq_corporation_wars_corp_war"),)

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    corporation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    war_id: Mapped[int] = mapped_column(Integer, nullable=False)
    aggressor_corporation_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    aggressor_alliance_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    aggressor_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    defender_corporation_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    defender_alliance_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    defender_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    role: Mapped[Optional[str]] = mapped_column(String, nullable=True)  # aggressor, defender or ally
    declared: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    started: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    finished: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    retracted: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    mutual: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    open_for_allies: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    allies_json: Mapped[Optional[list[dict[str, Any]]]] = mapped_column(JSON, nullable=True)
    aggressor_isk_destroyed: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    defender_isk_destroyed: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())

class StructureAlertModel(BaseApp):
    """A structure notification (attack, shield/armor loss, fuel, power) of the corp's default ESI character."""
    __tablename__ = "structure_alerts"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    notification_id: Mapped[int] = mapped_column(BigInteger, unique=True, nullable=False)
    corporation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    structure_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    type: Mapped[str] = mapped_column(String, nullable=False)
    timestamp: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    text_json: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON, nullable=True)

class CorporationStructuresModel(BaseApp):
    __tablename__ = "corporation_structures"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    corporation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    structure_id: Mapped[int] = mapped_column(Integer, unique=True, nullable=False)
    structure_name: Mapped[str] = mapped_column(String, nullable=True)
    system_id: Mapped[int] = mapped_column(Integer, nullable=True)
    system_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    system_security: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    constellation_id: Mapped[int] = mapped_column(Integer, nullable=True)
    constellation_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    region_id: Mapped[int] = mapped_column(Integer, nullable=True)
    region_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_id: Mapped[int] = mapped_column(Integer, nullable=True)
    type_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_description: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    group_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    group_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    category_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    category_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    state: Mapped[str] = mapped_column(String, nullable=True)
    state_timer_end: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    state_timer_start: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    unachors_at: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    fuel_expires: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    reinforce_hour: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    next_reinforce_apply: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    next_reinforce_hour: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    acl_profile_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    services: Mapped[Optional[dict[str, str]]] = mapped_column(JSON, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())

class CorporationMemberModel(BaseApp):
    __tablename__ = "corporation_members"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    corporation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    character_id: Mapped[int] = mapped_column(Integer, nullable=False)
    character_name: Mapped[str] = mapped_column(String, nullable=False)
    character_wallet_balance: Mapped[float] = mapped_column(Float, default=0.0)
    titles: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=True)  # List of titles
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class PublicStructuresModel(BaseApp):
    __tablename__ = "public_structures"

    # Uses the EVE structure_id as the primary key.
    structure_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)

    system_id: Mapped[int] = mapped_column(Integer, index=True, nullable=False)
    owner_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    structure_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    services: Mapped[Optional[list[dict[str, Any]]]] = mapped_column(JSON, nullable=True)

    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class StructureNameCacheModel(BaseApp):
    """Persistent cache of structure names resolved via ESI.

    Populated whenever a structure name is successfully resolved (via
    /universe/structures/{id}/).  Used as a fallback when the character
    no longer has docking access (ESI 403).
    """
    __tablename__ = "structure_name_cache"

    structure_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    name: Mapped[str] = mapped_column(String, nullable=False)
    solar_system_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    owner_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class PublicStructuresScanStateModel(BaseApp):
    __tablename__ = "public_structures_scan_state"

    # Singleton row (id=1) storing the resume cursor for the global scanner.
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    cursor: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_completed_at: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())


class MarketOrderbookViewCacheModel(BaseApp):
    __tablename__ = "market_orderbook_view_cache"
    __table_args__ = (
        UniqueConstraint(
            "hub",
            "region_id",
            "station_id",
            "side",
            "type_id",
            "at_hub",
            name="uq_market_orderbook_view_cache_key",
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)

    # Market context
    hub: Mapped[str] = mapped_column(String, nullable=False)  # e.g. 'jita'
    region_id: Mapped[int] = mapped_column(Integer, nullable=False)
    station_id: Mapped[int] = mapped_column(BigInteger, nullable=False)  # 0 for region-wide fallback

    # What was cached
    side: Mapped[str] = mapped_column(String, nullable=False)  # 'buy' or 'sell'
    type_id: Mapped[int] = mapped_column(Integer, nullable=False)
    at_hub: Mapped[bool] = mapped_column(Boolean, nullable=False)  # True => station-filtered

    # Payload
    depth: Mapped[int] = mapped_column(Integer, nullable=False, default=200)
    levels: Mapped[Optional[list[list[float | int]]]] = mapped_column(JSON, nullable=True)
    total_volume: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    order_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    fetched_at: Mapped[float] = mapped_column(Float, nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)

class IndustryProfilesModel(BaseApp):
    __tablename__ = "industry_profiles"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    character_id: Mapped[int] = mapped_column(Integer, nullable=False)
    profile_name: Mapped[str] = mapped_column(String, nullable=False)
    is_default: Mapped[bool] = mapped_column(Boolean, default=False)
    region_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    system_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    facility_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    facility_type: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    facility_tax: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    scc_surcharge: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    facility_cost_bonus: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    location_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    location_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    location_type: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    manufacturing_cost_index: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    installation_cost_modifier: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    structure_type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    structure_rig_material_bonus: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    structure_rig_time_bonus: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    structure_rig_cost_bonus: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    material_efficiency_bonus: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    time_efficiency_bonus: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    rig_slot0_type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    rig_slot1_type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    rig_slot2_type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())

    def __repr__(self) -> str:
        return f"<IndustryProfile(id={self.id}, profile_name='{self.profile_name}', character_id={self.character_id})>"

class MarketHistoryModel(BaseApp):
    __tablename__ = "market_history"
    __table_args__ = (
        UniqueConstraint("type_id", "region_id", "date", name="uq_market_history_key"),
    )

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False)
    region_id: Mapped[int] = mapped_column(Integer, nullable=False)
    date: Mapped[str] = mapped_column(String, nullable=False)
    close: Mapped[float] = mapped_column(Float, nullable=False)
    high: Mapped[float] = mapped_column(Float, nullable=True)
    low: Mapped[float] = mapped_column(Float, nullable=True)
    volume: Mapped[int] = mapped_column(BigInteger, nullable=False)
    order_count: Mapped[int] = mapped_column(Integer, nullable=False)
    fetched_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now(), onupdate=func.now())

# --------------------------
# SDE
# --------------------------
class Bloodlines(BaseSde):
    __tablename__ = "bloodlines"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    charisma: Mapped[int] = mapped_column(Integer, nullable=False)
    corporationID: Mapped[int] = mapped_column(Integer, nullable=False)
    description: Mapped[dict[str, str]] = mapped_column(JSON, nullable=False)
    iconID: Mapped[int] = mapped_column(Integer, nullable=True)
    intelligence: Mapped[int] = mapped_column(Integer, nullable=False)
    memory: Mapped[int] = mapped_column(Integer, nullable=False)
    name: Mapped[dict[str, str]] = mapped_column(JSON, nullable=False)
    perception: Mapped[int] = mapped_column(Integer, nullable=False)
    raceID: Mapped[int] = mapped_column(Integer, nullable=False)
    willpower: Mapped[int] = mapped_column(Integer, nullable=False)

class Races(BaseSde):
    __tablename__ = "races"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    description: Mapped[str] = mapped_column(JSON, nullable=False)
    iconID: Mapped[int] = mapped_column(Integer, nullable=True)
    name: Mapped[dict[str, str]] = mapped_column(JSON, nullable=False)
    shipTypeID: Mapped[int] = mapped_column(Integer, nullable=True)
    skills: Mapped[dict[str, str]] = mapped_column(JSON, nullable=True)

class Types(BaseSde):
    __tablename__ = "types"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    groupID: Mapped[int] = mapped_column(Integer, nullable=True)
    mass: Mapped[int] = mapped_column(BigInteger, nullable=True)
    name: Mapped[dict[str, str]] = mapped_column(JSON, nullable=True)
    portionSize: Mapped[int] = mapped_column(Integer, nullable=True)
    published: Mapped[bool] = mapped_column(Boolean, nullable=True)
    volume: Mapped[float] = mapped_column(Float, nullable=True)
    # The SDE's packaged (repackaged) volume, from build 3607705 on.
    packagedVolume: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    radius: Mapped[int] = mapped_column(Integer, nullable=True)
    description: Mapped[dict[str, str]] = mapped_column(JSON, nullable=True)
    graphicID: Mapped[int] = mapped_column(Integer, nullable=True)
    soundID: Mapped[int] = mapped_column(Integer, nullable=True)
    iconID: Mapped[int] = mapped_column(Integer, nullable=True)
    raceID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    basePrice: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    marketGroupID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    capacity: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    metaGroupID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    metaLevel: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    variationParentTypeID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    factionID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)

class Groups(BaseSde):
    __tablename__ = "groups"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    anchorable: Mapped[bool] = mapped_column(Boolean, nullable=True)
    anchored: Mapped[bool] = mapped_column(Boolean, nullable=True)
    categoryID: Mapped[int] = mapped_column(Integer, nullable=True)
    fittableNonSingleton: Mapped[bool] = mapped_column(Boolean, nullable=True)
    name: Mapped[dict[str, str]] = mapped_column(JSON, nullable=True)
    published: Mapped[bool] = mapped_column(Boolean, nullable=True)
    useBasePrice: Mapped[bool] = mapped_column(Boolean, nullable=True)
    iconID: Mapped[int] = mapped_column(Integer, nullable=True)

class Categories(BaseSde):
    __tablename__ = "categories"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    name: Mapped[dict[str, str]] = mapped_column(JSON, nullable=False)
    iconID: Mapped[int] = mapped_column(Integer, nullable=True)
    published: Mapped[bool] = mapped_column(Boolean, nullable=True)

class AgentsInSpace(BaseSde):
    __tablename__ = "agentsInSpace"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    dungeonID: Mapped[int] = mapped_column(Integer, nullable=False)
    solarSystemID: Mapped[int] = mapped_column(Integer, nullable=False)
    spawnPointID: Mapped[int] = mapped_column(Integer, nullable=False)
    typeID: Mapped[int] = mapped_column(Integer, nullable=False)

class AgentTypes(BaseSde):
    __tablename__ = "agentTypes"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    name: Mapped[dict[str, str]] = mapped_column(JSON, nullable=False)

class NpcCorporations(BaseSde):
    __tablename__ = "npcCorporations"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    ceoID: Mapped[int] = mapped_column(Integer, nullable=False)
    deleted: Mapped[bool] = mapped_column(Boolean, nullable=False)
    description: Mapped[dict[str, str]] = mapped_column(JSON, nullable=False)
    divisions: Mapped[str] = mapped_column(JSON, nullable=False)
    enemyID: Mapped[Optional[list[int]]] = mapped_column(JSON, nullable=False)
    extent: Mapped[str] = mapped_column(String, nullable=False)
    hasPlayerPersonnelManager: Mapped[bool] = mapped_column(Boolean, nullable=False)
    initialPrice: Mapped[int] = mapped_column(Integer, nullable=False)
    memberLimit: Mapped[int] = mapped_column(Integer, nullable=False)
    minSecurity: Mapped[float] = mapped_column(Float, nullable=False)
    minimumJoinStanding: Mapped[float] = mapped_column(Float, nullable=False)
    name: Mapped[dict[str, str]] = mapped_column(JSON, nullable=False)
    raceID: Mapped[Optional[int]] = mapped_column(Integer, nullable=False)
    sendCharTerminationMessage: Mapped[bool] = mapped_column(Boolean, nullable=False)
    shares: Mapped[int] = mapped_column(Integer, nullable=False)
    size: Mapped[str] = mapped_column(String, nullable=False)
    stationID: Mapped[int] = mapped_column(Integer, nullable=False)
    taxRate: Mapped[float] = mapped_column(Float, nullable=False)
    tickerName: Mapped[str] = mapped_column(String, nullable=False)
    uniqueName: Mapped[bool] = mapped_column(Boolean, nullable=False)
    allowedMemberRaces: Mapped[Optional[list[int]]] = mapped_column(JSON, nullable=False)
    corporationTrades: Mapped[dict[int, float]] = mapped_column(JSON, nullable=True)
    divisions: Mapped[str] = mapped_column(JSON, nullable=False)
    enemyID: Mapped[Optional[list[int]]] = mapped_column(JSON, nullable=False)
    factionID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    friendID: Mapped[Optional[list[int]]] = mapped_column(JSON, nullable=False)
    iconID: Mapped[Optional[int]] = mapped_column(Integer, nullable=False)
    investors: Mapped[Optional[list[dict[int, int]]]] = mapped_column(JSON, nullable=False)
    lpOfferTables: Mapped[Optional[list[int]]] = mapped_column(JSON, nullable=False)
    mainActivityID: Mapped[Optional[int]] = mapped_column(Integer, nullable=False)
    raceID: Mapped[Optional[int]] = mapped_column(Integer, nullable=False)
    sizeFactor: Mapped[float] = mapped_column(Float, nullable=False)  
    solarSystemID: Mapped[int] = mapped_column(Integer, nullable=False)
    secondaryActivityID: Mapped[Optional[int]] = mapped_column(Integer, nullable=False)
    exchangeRates: Mapped[dict[int, float]] = mapped_column(JSON, nullable=True)

class Factions(BaseSde):
    __tablename__ = "factions"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    corporationID: Mapped[int] = mapped_column(Integer, nullable=False)
    description: Mapped[dict[str, str]] = mapped_column(JSON, nullable=False)
    flatLogo: Mapped[str] = mapped_column(String, nullable=True)
    flatLogoWithName: Mapped[str] = mapped_column(String, nullable=True)
    iconID: Mapped[int] = mapped_column(Integer, nullable=True)
    memberRaces: Mapped[Optional[list[int]]] = mapped_column(JSON, nullable=False)
    militiaCorporationID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    name: Mapped[dict[str, str]] = mapped_column(JSON, nullable=False)
    shortDescription: Mapped[Optional[dict[str, str]]] = mapped_column(JSON, nullable=False)
    sizeFactor: Mapped[float] = mapped_column(Float, nullable=False)
    solarSystemID: Mapped[int] = mapped_column(Integer, nullable=False)
    uniqueName: Mapped[bool] = mapped_column(Boolean, nullable=False)

class MarketGroups(BaseSde):
    __tablename__ = "marketGroups"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    description: Mapped[Optional[dict[str, str]]] = mapped_column(JSON, nullable=True)
    iconID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    name: Mapped[Optional[dict[str, str]]] = mapped_column(JSON, nullable=True)
    parentGroupID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    hasTypes: Mapped[bool] = mapped_column(Boolean, nullable=False)

class TypeMaterials(BaseSde):
    __tablename__ = "typeMaterials"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    materials: Mapped[list[dict[str, int]]] = mapped_column(JSON, nullable=False)

class NpcStations(BaseSde):
    __tablename__ = "npcStations"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    celestialIndex: Mapped[int] = mapped_column(Integer, nullable=False)
    operationID: Mapped[int] = mapped_column(Integer, nullable=False)
    orbitID: Mapped[int] = mapped_column(Integer, nullable=False)
    orbitIndex: Mapped[int] = mapped_column(Integer, nullable=False)
    ownerID: Mapped[int] = mapped_column(Integer, nullable=False)
    position: Mapped[dict[str, float]] = mapped_column(JSON, nullable=False)
    reprocessingEfficiency: Mapped[float] = mapped_column(Float, nullable=False)
    reprocessingHangarFlag: Mapped[str] = mapped_column(String, nullable=False)
    reprocessingStationsTake: Mapped[float] = mapped_column(Float, nullable=False)
    solarSystemID: Mapped[int] = mapped_column(Integer, nullable=False)
    typeID: Mapped[int] = mapped_column(Integer, nullable=False)
    useOperationName: Mapped[bool] = mapped_column(Boolean, nullable=False)

class Blueprints(BaseSde):
    __tablename__ = "blueprints"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    # SDE build 3749835 dropped the blueprintTypeID column: it always equalled id.
    blueprintTypeID = synonym("id")
    maxProductionLimit: Mapped[int] = mapped_column(Integer, nullable=False)
    activities: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)

class MapConstellations(BaseSde):
    __tablename__ = "mapConstellations"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    factionID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    name: Mapped[dict[str, str]] = mapped_column(JSON, nullable=False)
    position: Mapped[dict[str, float]] = mapped_column(JSON, nullable=False)
    regionID: Mapped[int] = mapped_column(Integer, nullable=False)
    solarSystemIDs: Mapped[Optional[list[int]]] = mapped_column(JSON, nullable=True)
    wormholeClassID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)

class MapRegions(BaseSde):
    __tablename__ = "mapRegions"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    constellationIDs: Mapped[Optional[list[int]]] = mapped_column(JSON, nullable=True)
    description: Mapped[dict[str, str]] = mapped_column(JSON, nullable=False)
    factionID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    name: Mapped[dict[str, str]] = mapped_column(JSON, nullable=False)
    nebulaID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    position: Mapped[dict[str, float]] = mapped_column(JSON, nullable=False)
    wormholeClassID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)

class MapSolarSystems(BaseSde):
    __tablename__ = "mapSolarSystems"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    border: Mapped[bool] = mapped_column(Boolean, nullable=False)
    constellationID: Mapped[int] = mapped_column(Integer, nullable=False)
    hub: Mapped[bool] = mapped_column(Boolean, nullable=False)
    international: Mapped[bool] = mapped_column(Boolean, nullable=False)
    luminosity: Mapped[float] = mapped_column(Float, nullable=False)
    name: Mapped[dict[str, str]] = mapped_column(JSON, nullable=False)
    planetIDs: Mapped[Optional[list[int]]] = mapped_column(JSON, nullable=True)
    position: Mapped[dict[str, float]] = mapped_column(JSON, nullable=False)
    position2D: Mapped[dict[str, float]] = mapped_column(JSON, nullable=False)
    radius: Mapped[float] = mapped_column(Float, nullable=False)
    regionID: Mapped[int] = mapped_column(Integer, nullable=False)
    regional: Mapped[bool] = mapped_column(Boolean, nullable=False)
    securityClass: Mapped[str] = mapped_column(String, nullable=False)
    securityStatus: Mapped[float] = mapped_column(Float, nullable=False)
    starID: Mapped[int] = mapped_column(Integer, nullable=False)
    stargateIDs: Mapped[Optional[list[int]]] = mapped_column(JSON, nullable=True)
    corridor: Mapped[bool] = mapped_column(Boolean, nullable=False)
    fringe: Mapped[bool] = mapped_column(Boolean, nullable=False)
    wormholeClassID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    visualEffect: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    disallowedAnchorCategories: Mapped[Optional[list[int]]] = mapped_column(JSON, nullable=True)
    disallowedAnchorGroups: Mapped[Optional[list[int]]] = mapped_column(JSON, nullable=True)
    factionID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)

class StationOperations(BaseSde):
    __tablename__ = "stationOperations"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    activityID: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    border: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    corridor: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    description: Mapped[Optional[dict[str, str]]] = mapped_column(JSON, nullable=True)
    fringe: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    hub: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    manufacturingFactor: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    operationName: Mapped[Optional[dict[str, str]]] = mapped_column(JSON, nullable=True)
    ratio: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    researchFactor: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    services: Mapped[Optional[list[int]]] = mapped_column(JSON, nullable=True)
    stationTypes: Mapped[Optional[dict[str, Any]]] = mapped_column(JSON, nullable=True)

class StationServices(BaseSde):
    __tablename__ = "stationServices"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    serviceName: Mapped[dict[str, str]] = mapped_column(JSON, nullable=False)
    description: Mapped[Optional[dict[str, str]]] = mapped_column(JSON, nullable=True)


# --------------------------
# Daily Planner
# --------------------------

class BuildPlanModel(BaseApp):
    __tablename__ = "build_plan"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    status: Mapped[str] = mapped_column(String, nullable=False)  # 'active' | 'stale' | 'archived'
    corp_wallet_snapshot: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    market_snapshot_hash: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    freshness_score: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    plan_summary_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)


class BuildPlanItemModel(BaseApp):
    __tablename__ = "build_plan_item"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    plan_id: Mapped[int] = mapped_column(Integer, nullable=False)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False)
    type_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    meta_group_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    decision: Mapped[str] = mapped_column(String, nullable=False)  # 'build' | 'watch' | 'pause' | 'skip'
    decision_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    target_batches: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    priority_score: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    isk_per_hour: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    margin_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    days_of_supply_current: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    pipeline_stage: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    bpo_investment_recommended: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    bpo_market_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    break_even_days: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    projected_annual_savings: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    effective_velocity: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    snapshot_sell_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    # The best Jita 4-4 buy price the planner read (own orders left out); NULL = no book.
    snapshot_buy_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    bpo_analysis_skip_reason: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    # isk_per_hour is an upper bound (job fees unknown):
    # FeedbackProcessor learns no accuracy from it. NULL on older rows.
    isk_per_hour_is_upper_bound: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    # price_trend_7d - price_trend_30d/4 (PipelineAnalyzer). NULL on older rows.
    momentum_signal: Mapped[Optional[float]] = mapped_column(Float, nullable=True)


class DailyActionLogModel(BaseApp):
    __tablename__ = "daily_action_log"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    plan_id: Mapped[int] = mapped_column(Integer, nullable=False)
    generated_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    character_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    character_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    action_type: Mapped[str] = mapped_column(String, nullable=False)
    shopping_category: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False)
    type_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    quantity: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    runs: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    estimated_cost_isk: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    # manufacture only: the batch's materials + job costs (producer's
    # manufacturing_job.total_cost); FeedbackProcessor's predicted cost basis.
    estimated_build_cost_isk: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    estimated_profit_isk: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    estimated_completion: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)
    status: Mapped[str] = mapped_column(String, nullable=False, default="pending")
    processed_for_feedback: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    notes: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    # invent only: the assigned pilot's effective chance, the producer's
    # best inventor's, the expected (fractional) attempts, and the decryptor
    # the producer chose. None = unknown / not an invent action.
    invention_probability: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    invention_best_probability: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    invention_expected_attempts: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    decryptor_type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    decryptor_type_name: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    # Every job action: the job's estimated install fee, summed into
    # Capital Reserved. NULL = unknown (or a row from before the column).
    estimated_job_fee_isk: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    # Why an unknown fee is unknown; NULL with a NULL fee = no recorded cause
    # (an old plan or overview: a refresh / recompute fixes it).
    estimated_job_fee_unknown_reason: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    # te_research only: queued behind the ME research
    # on the same BPO; the actions tab shows it as queued, not startable today.
    queued_after_me: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    # Job actions: comma-separated type_ids of the buy lines this job waits on
    # ("" = none). NULL = a plan from before the link (the UI then waits on all lines).
    short_type_ids: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    # manufacture only: units to sell into Jita buy orders and the lowest
    # price of those; feedback learns nothing from a job with a buy part.
    buy_exit_units: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    buy_exit_floor_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)


class PlanItemOutcomeModel(BaseApp):
    __tablename__ = "plan_item_outcome"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    plan_item_id: Mapped[int] = mapped_column(Integer, nullable=False)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False)
    completed_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    predicted_isk_per_hour: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    actual_isk_per_hour: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    accuracy_ratio: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    predicted_sell_days: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    actual_sell_days: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    slow_mover: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    # Despite the names, both hold a per-unit BUILD cost, not materials only.
    # predicted = the action's estimated_build_cost_isk / quantity: materials
    # + the producer's total_job_cost (manufacturing, copy, invention,
    # source-copy and SDE-fallback research fees). actual = the sale's
    # industry-built lots' allocated cost / their units: materials + the
    # manufacturing install fee (+ invention cost for T2; copy cost is never
    # recorded). Close, not identical; the residual biases are documented in
    # FeedbackProcessor._process_single_action. Names kept to avoid a rename.
    predicted_material_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    actual_material_cost: Mapped[Optional[float]] = mapped_column(Float, nullable=True)


class PlanLearningWeightsModel(BaseApp):
    __tablename__ = "plan_learning_weights"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False, unique=True)
    accuracy_ema: Mapped[float] = mapped_column(Float, nullable=False, default=1.0)
    velocity_multiplier: Mapped[float] = mapped_column(Float, nullable=False, default=1.0)
    cost_multiplier: Mapped[float] = mapped_column(Float, nullable=False, default=1.0)
    sample_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_updated: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    confidence_tier: Mapped[str] = mapped_column(String, nullable=False, default="low")


class MarketDepthCacheModel(BaseApp):
    __tablename__ = "market_depth_cache"
    __table_args__ = (
        UniqueConstraint("type_id", "hub", name="uq_market_depth_cache_type_hub"),
    )

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False)
    hub: Mapped[str] = mapped_column(String, nullable=False)
    competitor_units: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    vwap_5d: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    spot_sell_price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    competition_index: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    snapshot_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    # NULL on a fresh snapshot; on a kept, stale one why it was not refreshed
    # (the collector marks it, every reader shows it).
    stale_reason: Mapped[Optional[str]] = mapped_column(String, nullable=True)


class InventionOutcomeLogModel(BaseApp):
    __tablename__ = "invention_outcome_log"
    __table_args__ = (
        UniqueConstraint("type_id", "character_id", "completed_at", name="uq_invention_outcome_log_key"),
    )

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False)
    blueprint_type_id: Mapped[int] = mapped_column(Integer, nullable=False)
    decryptor_type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    theoretical_success_pct: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    was_success: Mapped[bool] = mapped_column(Boolean, nullable=False)
    character_id: Mapped[int] = mapped_column(Integer, nullable=False)
    completed_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)


class MarginCorrelationCacheModel(BaseApp):
    __tablename__ = "margin_correlation_cache"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    type_id: Mapped[int] = mapped_column(Integer, nullable=False, unique=True)
    pearson_correlation: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    is_squeeze_sensitive: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    data_points: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    computed_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)


class RealizedInventionDecryptorChoiceModel(BaseApp):
    """The decryptor the last published product overview invents each
    blueprint with (IndustryService.realized_invention_inputs), kept so the
    realized invention estimate knows it after a restart. Replaced as a
    whole on every publish; a blueprint the overview does not plan has no row."""

    __tablename__ = "realized_invention_decryptor_choices"

    blueprint_type_id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    #: None: invented without a decryptor.
    decryptor_type_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    decryptor_type_name: Mapped[str] = mapped_column(String, nullable=False)
    probability_multiplier: Mapped[float] = mapped_column(Float, nullable=False)
    me_modifier: Mapped[int] = mapped_column(Integer, nullable=False)
    te_modifier: Mapped[int] = mapped_column(Integer, nullable=False)
    max_run_modifier: Mapped[int] = mapped_column(Integer, nullable=False)
    #: The producer's DecryptorChoice.reason.
    choice_reason: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    set_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)


class RealizedInventionDecryptorPublishModel(BaseApp):
    """The marker of the last decryptor-choice publish (one row, id 1), so an
    overview that planned no invention (no choice rows) is told apart from no
    overview yet (no marker), also after a restart."""

    __tablename__ = "realized_invention_decryptor_publish"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    published_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
    choice_count: Mapped[int] = mapped_column(Integer, nullable=False)


class AppMetaModel(BaseApp):
    """Small persisted key/value markers of the app DB, e.g. that a one-time
    data fix ran (corp_transfer_costs.restamp_all_blended_corp_transfer_lots_once)."""

    __tablename__ = "app_meta"

    key: Mapped[str] = mapped_column(String, primary_key=True)
    value: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime, nullable=False)
