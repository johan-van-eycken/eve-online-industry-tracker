from __future__ import annotations

import json
import logging
import sqlite3
from typing import Any

from sqlalchemy import text  # pyright: ignore[reportMissingImports]
from sqlalchemy.exc import SQLAlchemyError  # pyright: ignore[reportMissingImports]

from eve_online_industry_tracker.infrastructure.database_manager import DatabaseManager

#: DatabaseManager wraps SQLAlchemy and raises SQLAlchemyError subclasses, but
#: some tests pass a lightweight stand-in backed directly by sqlite3 (see
#: tests/test_daily_planner_repo.py's _FakeDb), which raises the raw DBAPI
#: error instead. Catching both keeps this module's error handling narrower
#: than a bare `except Exception` while working against either backend.
_DB_ERRORS = (SQLAlchemyError, sqlite3.OperationalError)

#: The DB errors a schema change can fail with (sqlite3.DatabaseError covers a
#: malformed or read-only file on the raw sqlite3 stand-in).
_SCHEMA_ERRORS = (SQLAlchemyError, sqlite3.DatabaseError)


class SchemaMigrationError(RuntimeError):
    """A table or column the app's models map could not be created: startup
    fails with this message (the ORM would otherwise fail obscurely, "no such
    column", on every read of the model). Shown on /health as the
    initialisation error."""

    def __init__(self, what: str, exc: BaseException):
        super().__init__(
            f"App database schema migration failed: {what} ({type(exc).__name__}: {exc}). The app's models need "
            "it, so startup stops here. Check that database/eve_app.db is writable, not locked by another process "
            "and not corrupt (restore a backup if it is), then restart."
        )


def _ensure_table(db: DatabaseManager, *, ddl: str, table: str) -> None:
    """CREATE TABLE IF NOT EXISTS; SchemaMigrationError when it fails."""
    try:
        db.execute(ddl)
        logging.info("Ensured table %s", table)
    except _SCHEMA_ERRORS as e:
        logging.error("Failed ensuring table %s: %s", table, str(e))
        raise SchemaMigrationError(f"could not create table {table}", e) from e


def _ensure_index(db: DatabaseManager, *, ddl: str, name: str) -> None:
    """CREATE INDEX IF NOT EXISTS. A DB error (locked, read-only, duplicate
    rows under a unique index) is a WARNING and startup goes on; a
    programming error propagates."""
    try:
        db.execute(ddl)
        logging.info("Ensured index %s", name)
    except _SCHEMA_ERRORS as e:
        logging.warning("Failed ensuring index %s: %s", name, str(e))


def _ensure_market_orderbook_view_cache_unique_key(db: DatabaseManager) -> None:
    try:
        indexes = db.query("PRAGMA index_list(market_orderbook_view_cache);")
    except Exception as e:
        logging.warning("Failed reading market_orderbook_view_cache indexes: %s", str(e))
        return

    for row in indexes:
        try:
            if int(row[2] or 0) == 1:
                cols = db.query(f"PRAGMA index_info({row[1]!r});")
                names = [str(col[2]) for col in cols]
                if names == ["hub", "region_id", "station_id", "side", "type_id", "at_hub"]:
                    return
        except _DB_ERRORS + (IndexError, TypeError, ValueError) as e:
            logging.warning("Failed reading market_orderbook_view_cache index %r: %s", row, str(e))
            continue

    try:
        db.execute(
            "DELETE FROM market_orderbook_view_cache "
            "WHERE id NOT IN ("
            "SELECT MAX(id) FROM market_orderbook_view_cache "
            "GROUP BY hub, region_id, station_id, side, type_id, at_hub"
            ")"
        )
    except Exception as e:
        logging.warning("Failed deduplicating market_orderbook_view_cache: %s", str(e))

    _ensure_index(
        db,
        name="uq_market_orderbook_view_cache_key",
        ddl=(
            "CREATE UNIQUE INDEX IF NOT EXISTS uq_market_orderbook_view_cache_key "
            "ON market_orderbook_view_cache(hub, region_id, station_id, side, type_id, at_hub)"
        ),
    )


def _ensure_transaction_side_key(db: DatabaseManager, table: str) -> None:
    """Replace a wallet transactions table's UNIQUE(transaction_id) by
    UNIQUE(transaction_id, is_buy): a self-trade is one transaction_id that ESI
    returns as the sell and as the buy, and the old key failed the whole
    refresh on it (2026-11-20)."""
    _rebuild_unique_key(db, table, "UNIQUE (transaction_id)",
                        f"CONSTRAINT uq_{table}_transaction_side UNIQUE (transaction_id, is_buy)")


def _ensure_journal_owner_key(db: DatabaseManager, table: str, owner_columns: str) -> None:
    """Replace a wallet journal table's global UNIQUE(wallet_journal_id) by one
    per owner: EVE gives both sides of a transfer the same journal id, so the
    receiving pilot's (or division's) entry was refused (audit 2026-11-24)."""
    key = f"CONSTRAINT uq_{table}_owner_id UNIQUE ({owner_columns}, wallet_journal_id)"
    if not _rebuild_unique_key(db, table, "UNIQUE (wallet_journal_id)", key):
        # The inline form of an older _ensure_table DDL.
        _rebuild_unique_key(db, table, "wallet_journal_id INTEGER NOT NULL UNIQUE", "wallet_journal_id INTEGER NOT NULL",
                            append=f", {key}")


def _rebuild_unique_key(db: DatabaseManager, table: str, old_key: str, new_key: str, *, append: str = "") -> bool:
    """Rebuild `table` from its own DDL with `old_key` replaced by `new_key`
    (and `append` added before the closing parenthesis), in one transaction;
    rows are kept, indexes are recreated by the later _ensure_index calls.
    SQLite cannot drop an inline constraint. Idempotent: a table without
    `old_key` is left alone (False). A failed rebuild raises SchemaMigrationError."""
    rows = db.query("SELECT sql FROM sqlite_master WHERE type='table' AND name=:t", {"t": table})
    ddl = str(rows[0][0]) if rows and rows[0][0] else ""
    if old_key not in ddl:
        return False
    new_ddl = ddl.replace(old_key, new_key, 1)
    if append:
        new_ddl = new_ddl[:new_ddl.rindex(")")] + append + new_ddl[new_ddl.rindex(")"):]
    new_ddl = new_ddl.replace(f"CREATE TABLE {table}", f"CREATE TABLE {table}__rebuild", 1)
    try:
        with db.engine.begin() as conn:
            conn.execute(text(f"DROP TABLE IF EXISTS {table}__rebuild"))
            conn.execute(text(new_ddl))
            conn.execute(text(f"INSERT INTO {table}__rebuild SELECT * FROM {table}"))
            conn.execute(text(f"DROP TABLE {table}"))
            conn.execute(text(f"ALTER TABLE {table}__rebuild RENAME TO {table}"))
        logging.info("Rebuilt %s: %s -> %s", table, old_key, new_key)
        return True
    except _SCHEMA_ERRORS as e:
        logging.error("Failed rebuilding %s (%s): %s", table, new_key, str(e))
        raise SchemaMigrationError(f"could not rebuild {table}", e) from e


def _table_columns(db: DatabaseManager, table: str) -> set[str]:
    """The columns of `table` (empty: the table does not exist);
    SchemaMigrationError when they cannot be read."""
    try:
        rows = db.query(f"PRAGMA table_info({table});")
    except _SCHEMA_ERRORS as e:
        logging.error("Failed reading columns of %s: %s", table, str(e))
        raise SchemaMigrationError(f"could not read the columns of {table}", e) from e

    cols: set[str] = set()
    for r in rows:
        # PRAGMA table_info: cid, name, type, notnull, dflt_value, pk
        try:
            cols.add(str(r[1]))
        except (IndexError, TypeError):
            continue
    return cols


def _ensure_column(db: DatabaseManager, *, table: str, column: str, ddl_type: str) -> None:
    """ALTER TABLE ADD COLUMN when `table` exists without `column`;
    SchemaMigrationError when that fails. A table that does not exist is
    skipped: create_all (or its _ensure_table) makes it with every column."""
    cols = _table_columns(db, table)
    if column in cols:
        return
    if not cols:
        logging.debug("Schema migration: table %s does not exist (yet); column %s is not added", table, column)
        return

    try:
        db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl_type}")
        logging.info("Added column %s.%s", table, column)
    except _SCHEMA_ERRORS as e:
        logging.error("Failed adding column %s.%s: %s", table, column, str(e))
        raise SchemaMigrationError(f"could not add column {table}.{column}", e) from e


def _backfill_blueprint_item_id_sql(db: DatabaseManager, *, table: str) -> None:
    """Populate blueprint_item_id from the stored raw ESI blueprint_id, once.

    Rows synced before the job snapshot read the ESI blueprint_id (mostly
    research jobs) stored it NULL, so the daily planner saw those blueprints
    as free. Idempotent and non-fatal, like _backfill_activity_id_sql.
    """
    try:
        db.execute(
            f"UPDATE {table} "
            "SET blueprint_item_id = json_extract(raw, '$.blueprint_id') "
            "WHERE blueprint_item_id IS NULL AND raw IS NOT NULL "
            "AND json_extract(raw, '$.blueprint_id') IS NOT NULL"
        )
    except Exception as e:
        logging.error("Failed backfilling %s.blueprint_item_id: %s", table, str(e))


def _backfill_activity_id_sql(db: DatabaseManager, *, table: str) -> None:
    """Populate activity_id from the stored raw ESI payload, once.

    Additive and idempotent: only touches rows where activity_id is still
    NULL, so re-running ensure_app_schema on an already-backfilled database
    is a no-op.

    Deliberately non-fatal: a deployed SQLite build without the JSON1
    extension (or any other driver quirk) must not crash app boot over a
    best-effort backfill. But a silent failure here reproduces finding 2 --
    every pre-existing row stays activity_id IS NULL forever, so historical
    jobs remain unindexed and has_active_manufacturing_jobs stays False for
    them -- so both a raised exception and a no-op/partial UPDATE are logged
    at ERROR, loud enough to be seen, rather than WARNING.
    """
    try:
        db.execute(
            f"UPDATE {table} "
            "SET activity_id = json_extract(raw, '$.activity_id') "
            "WHERE activity_id IS NULL AND raw IS NOT NULL "
            "AND json_extract(raw, '$.activity_id') IS NOT NULL"
        )
        logging.info("Backfilled %s.activity_id from raw", table)
    except Exception as e:
        logging.error(
            "Failed backfilling %s.activity_id: %s -- historical jobs will "
            "remain unindexed; the daily planner cannot detect active "
            "manufacturing for them",
            table,
            str(e),
        )
        return

    _verify_activity_id_backfill(db, table=table)


def _verify_activity_id_backfill(db: DatabaseManager, *, table: str) -> None:
    """Confirm the backfill actually populated every row it should have.

    Catches a partial or no-op backfill that did not raise -- e.g. a JSON1
    build present but behaving unexpectedly -- not just an exception from the
    UPDATE itself. This is the check that matters: the UPDATE above can
    "succeed" (no exception) while still leaving rows unindexed.
    """
    try:
        rows = db.query(
            f"SELECT COUNT(*) FROM {table} "
            "WHERE activity_id IS NULL AND raw IS NOT NULL "
            "AND json_extract(raw, '$.activity_id') IS NOT NULL"
        )
        remaining = int(rows[0][0]) if rows else 0
    except Exception as e:
        logging.error(
            "Failed verifying %s.activity_id backfill: %s -- historical jobs "
            "may remain unindexed; the daily planner cannot detect active "
            "manufacturing for them",
            table,
            str(e),
        )
        return

    if remaining:
        logging.error(
            "%s.activity_id backfill left %s row(s) unindexed despite a "
            "matching raw.activity_id -- historical jobs will remain "
            "unindexed; the daily planner cannot detect active manufacturing "
            "for them",
            table,
            remaining,
        )


def backfill_job_activity_ids(session: Any) -> int:
    """ORM-level backfill used by tests and by a one-off repair.

    Returns the number of rows updated.
    """
    from eve_online_industry_tracker.infrastructure.models import (
        CorporationIndustryJobsModel,
    )

    rows = (
        session.query(CorporationIndustryJobsModel)
        .filter(CorporationIndustryJobsModel.activity_id.is_(None))
        .all()
    )
    updated = 0
    for row in rows:
        raw = row.raw if isinstance(row.raw, dict) else None
        if not raw:
            continue
        value = raw.get("activity_id")
        if value is None:
            continue
        try:
            row.activity_id = int(value)
        except (TypeError, ValueError):
            continue
        updated += 1
    if updated:
        session.commit()
    return updated


def normalize_double_encoded_json_column(db: DatabaseManager, *, table: str, column: str) -> int:
    """Idempotently collapse a double-JSON-encoded column back to single-encoded.

    A prior bug in corporation.py's save path called json.dumps() on
    `wallets`/`standings` before assigning them to a mapped_column(JSON, ...)
    column, so SQLAlchemy's JSON type serialized them a second time on
    write -- every existing `corporations.wallets`/`standings` row is a JSON
    string *of* a JSON string, needing two json.loads() calls to reach the
    real value.

    Reads each row's column as raw text via a plain SELECT (bypassing the
    ORM, which would already undo one layer of encoding on load). A row is
    only rewritten when decoding it once yields a *string* that itself
    decodes to a list or dict -- that double-decodability is what marks a
    row as double-encoded. NULL rows, and rows that decode once straight to
    a list/dict (already correct), are left untouched, so re-running this
    against an already-normalized (or never-broken) table is always a
    no-op: it rewrites nothing and returns 0.

    Returns the number of rows rewritten.
    """
    try:
        rows = db.query(f"SELECT id, {column} FROM {table} WHERE {column} IS NOT NULL")
    except _DB_ERRORS as e:
        logging.warning("Failed reading %s.%s for JSON-encoding normalization: %s", table, column, str(e))
        return 0

    fixed = 0
    for row_id, raw in rows:
        if not isinstance(raw, str):
            continue
        try:
            once = json.loads(raw)
        except (TypeError, ValueError):
            continue
        if not isinstance(once, str):
            # Decodes straight to a list/dict -- already singly-encoded, correct as-is.
            continue
        try:
            twice = json.loads(once)
        except (TypeError, ValueError):
            # `once` is a string that isn't itself further-decodable JSON --
            # not the double-encoding shape this migration targets. Leave it.
            continue
        if not isinstance(twice, (list, dict)):
            continue
        try:
            # Bind `once` (the singly-encoded JSON string) directly as raw
            # text via a parameterized UPDATE -- this bypasses the ORM's JSON
            # type (which would serialize it a third time) and stores exactly
            # the single-encoded representation the column should have had.
            db.execute(
                f"UPDATE {table} SET {column} = :value WHERE id = :row_id",
                {"value": once, "row_id": row_id},
            )
            fixed += 1
        except _DB_ERRORS as e:
            logging.warning(
                "Failed normalizing %s.%s for id=%s: %s", table, column, row_id, str(e)
            )
    if fixed:
        logging.info("Normalized %d double-encoded %s.%s row(s)", fixed, table, column)
    return fixed


def ensure_oauth_schema(db_oauth: DatabaseManager) -> None:
    """Forward migrations for the OAuth DB: oauth_meta, and oauth_characters with
    nullable character_id/scopes (a not-activated character) plus the
    is_corp_director/industry_enabled flags. SQLite cannot drop NOT NULL, so the
    table is rebuilt in one transaction with every column value copied (live
    tokens live here). Idempotent."""
    _ensure_table(
        db_oauth, table="oauth_meta",
        ddl="CREATE TABLE IF NOT EXISTS oauth_meta (key TEXT PRIMARY KEY, value TEXT)",
    )
    try:
        info = db_oauth.query("PRAGMA table_info(oauth_characters);")
    except _SCHEMA_ERRORS as e:
        raise SchemaMigrationError("could not read the columns of oauth_characters", e) from e
    # PRAGMA table_info: cid, name, type, notnull, dflt_value, pk
    if not any(r[1] in ("character_id", "scopes") and r[3] == 1 for r in info):
        return

    from sqlalchemy.dialects import sqlite  # pyright: ignore[reportMissingImports]
    from sqlalchemy.schema import CreateTable  # pyright: ignore[reportMissingImports]
    from eve_online_industry_tracker.infrastructure.models import OAuthCharacter

    new_ddl = str(CreateTable(OAuthCharacter.__table__).compile(dialect=sqlite.dialect()))
    new_ddl = new_ddl.replace("CREATE TABLE oauth_characters", "CREATE TABLE oauth_characters_new", 1)
    cols = "id, character_name, character_id, refresh_token, access_token, token_expiry, scopes, is_main"
    try:
        with db_oauth.engine.begin() as conn:
            conn.execute(text("DROP TABLE IF EXISTS oauth_characters_new"))
            conn.execute(text(new_ddl))
            conn.execute(text(f"INSERT INTO oauth_characters_new ({cols}) SELECT {cols} FROM oauth_characters"))
            conn.execute(text("DROP TABLE oauth_characters"))
            conn.execute(text("ALTER TABLE oauth_characters_new RENAME TO oauth_characters"))
        logging.info("Rebuilt oauth_characters with nullable character_id/scopes and the character flags")
    except _SCHEMA_ERRORS as e:
        logging.error("Failed rebuilding oauth_characters: %s", str(e))
        raise SchemaMigrationError("could not rebuild oauth_characters", e) from e


def ensure_app_schema(db_app: DatabaseManager) -> None:
    """Forward migrations for the app DB.

    SQLAlchemy's create_all does not alter existing tables; this adds new columns
    used by newer app versions. A table or column that cannot be created raises
    SchemaMigrationError (startup fails with it); the indexes and backfills
    stay best-effort, logged.
    """

    for table in ("character_wallet_transactions", "corporation_wallet_transactions"):
        _ensure_transaction_side_key(db_app, table)
    _ensure_journal_owner_key(db_app, "character_wallet_journal", "character_id")
    _ensure_journal_owner_key(db_app, "corporation_wallet_journal", "corporation_id, division")

    _ensure_table(
        db_app,
        table="corporation_wars",
        ddl=(
            "CREATE TABLE IF NOT EXISTS corporation_wars ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "corporation_id INTEGER NOT NULL,"
            "war_id INTEGER NOT NULL,"
            "aggressor_corporation_id INTEGER NULL,"
            "aggressor_alliance_id INTEGER NULL,"
            "aggressor_name VARCHAR NULL,"
            "defender_corporation_id INTEGER NULL,"
            "defender_alliance_id INTEGER NULL,"
            "defender_name VARCHAR NULL,"
            "role VARCHAR NULL,"
            "declared VARCHAR NULL,"
            "started VARCHAR NULL,"
            "finished VARCHAR NULL,"
            "retracted VARCHAR NULL,"
            "mutual BOOLEAN NULL,"
            "open_for_allies BOOLEAN NULL,"
            "allies_json JSON NULL,"
            "aggressor_isk_destroyed FLOAT NULL,"
            "defender_isk_destroyed FLOAT NULL,"
            "updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,"
            "CONSTRAINT uq_corporation_wars_corp_war UNIQUE (corporation_id, war_id)"
            ")"
        ),
    )
    _ensure_table(
        db_app,
        table="structure_alerts",
        ddl=(
            "CREATE TABLE IF NOT EXISTS structure_alerts ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "notification_id BIGINT NOT NULL UNIQUE,"
            "corporation_id INTEGER NOT NULL,"
            "structure_id BIGINT NOT NULL,"
            "type VARCHAR NOT NULL,"
            "timestamp VARCHAR NULL,"
            "text_json JSON NULL"
            ")"
        ),
    )
    _ensure_column(db_app, table="corporations", column="alliance_id", ddl_type="INTEGER")
    _ensure_column(db_app, table="corporations", column="war_status_unknown_reason", ddl_type="TEXT")
    _ensure_column(db_app, table="corporations", column="wars_refreshed_at", ddl_type="DATETIME")

    # Character assets cost-basis/provenance columns
    for table in ("character_assets", "corporation_assets"):
        _ensure_column(db_app, table=table, column="acquisition_source", ddl_type="TEXT")
        _ensure_column(db_app, table=table, column="acquisition_unit_cost", ddl_type="REAL")
        _ensure_column(db_app, table=table, column="acquisition_total_cost", ddl_type="REAL")
        _ensure_column(db_app, table=table, column="acquisition_reference_type", ddl_type="TEXT")
        _ensure_column(db_app, table=table, column="acquisition_reference_id", ddl_type="INTEGER")
        _ensure_column(db_app, table=table, column="acquisition_date", ddl_type="TEXT")
        _ensure_column(db_app, table=table, column="acquisition_updated_at", ddl_type="TEXT")

    _ensure_table(
        db_app,
        table="character_asset_history",
        ddl=(
            "CREATE TABLE IF NOT EXISTS character_asset_history ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "character_id INTEGER NOT NULL,"
            "item_id INTEGER NOT NULL,"
            "observed_at TEXT NOT NULL,"
            "snapshot_source TEXT NULL,"
            "type_id INTEGER NOT NULL,"
            "type_name TEXT NULL,"
            "location_id INTEGER NULL,"
            "location_type TEXT NULL,"
            "location_flag TEXT NULL,"
            "is_singleton INTEGER NULL,"
            "quantity INTEGER NULL,"
            "is_blueprint_copy INTEGER NULL,"
            "blueprint_runs INTEGER NULL,"
            "blueprint_time_efficiency INTEGER NULL,"
            "blueprint_material_efficiency INTEGER NULL,"
            "acquisition_source TEXT NULL,"
            "acquisition_unit_cost REAL NULL,"
            "acquisition_total_cost REAL NULL,"
            "acquisition_reference_type TEXT NULL,"
            "acquisition_reference_id INTEGER NULL,"
            "acquisition_date TEXT NULL,"
            "updated_at DATETIME DEFAULT CURRENT_TIMESTAMP"
            ")"
        ),
    )
    _ensure_index(
        db_app,
        name="idx_character_asset_history_owner_item_time",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_character_asset_history_owner_item_time "
            "ON character_asset_history(character_id, item_id, observed_at)"
        ),
    )
    _ensure_index(
        db_app,
        name="idx_character_asset_history_owner_type_time",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_character_asset_history_owner_type_time "
            "ON character_asset_history(character_id, type_id, observed_at)"
        ),
    )
    # The industry-job re-snapshot updates one job's history rows at a time.
    _ensure_index(
        db_app,
        name="idx_character_asset_history_owner_acquisition_ref",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_character_asset_history_owner_acquisition_ref "
            "ON character_asset_history(character_id, acquisition_reference_type, acquisition_reference_id)"
        ),
    )
    # load_owner_invention_evidence groups an owner's BPC rows: read from this index alone, no table rows.
    _ensure_index(
        db_app,
        name="idx_character_asset_history_owner_bpc_evidence",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_character_asset_history_owner_bpc_evidence "
            "ON character_asset_history(character_id, is_blueprint_copy, item_id, type_id, observed_at, blueprint_runs, "
            "blueprint_material_efficiency, blueprint_time_efficiency, snapshot_source)"
        ),
    )

    _ensure_table(
        db_app,
        table="corporation_asset_history",
        ddl=(
            "CREATE TABLE IF NOT EXISTS corporation_asset_history ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "corporation_id INTEGER NOT NULL,"
            "item_id INTEGER NOT NULL,"
            "observed_at TEXT NOT NULL,"
            "snapshot_source TEXT NULL,"
            "type_id INTEGER NOT NULL,"
            "type_name TEXT NULL,"
            "location_id INTEGER NULL,"
            "location_type TEXT NULL,"
            "location_flag TEXT NULL,"
            "is_singleton INTEGER NULL,"
            "quantity INTEGER NULL,"
            "is_blueprint_copy INTEGER NULL,"
            "blueprint_runs INTEGER NULL,"
            "blueprint_time_efficiency INTEGER NULL,"
            "blueprint_material_efficiency INTEGER NULL,"
            "acquisition_source TEXT NULL,"
            "acquisition_unit_cost REAL NULL,"
            "acquisition_total_cost REAL NULL,"
            "acquisition_reference_type TEXT NULL,"
            "acquisition_reference_id INTEGER NULL,"
            "acquisition_date TEXT NULL,"
            "updated_at DATETIME DEFAULT CURRENT_TIMESTAMP"
            ")"
        ),
    )
    _ensure_index(
        db_app,
        name="idx_corporation_asset_history_owner_item_time",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_corporation_asset_history_owner_item_time "
            "ON corporation_asset_history(corporation_id, item_id, observed_at)"
        ),
    )
    _ensure_index(
        db_app,
        name="idx_corporation_asset_history_owner_type_time",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_corporation_asset_history_owner_type_time "
            "ON corporation_asset_history(corporation_id, type_id, observed_at)"
        ),
    )
    # The industry-job re-snapshot updates one job's history rows at a time.
    _ensure_index(
        db_app,
        name="idx_corporation_asset_history_owner_acquisition_ref",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_corporation_asset_history_owner_acquisition_ref "
            "ON corporation_asset_history(corporation_id, acquisition_reference_type, acquisition_reference_id)"
        ),
    )
    # load_owner_invention_evidence groups an owner's BPC rows: read from this index alone, no table rows.
    _ensure_index(
        db_app,
        name="idx_corporation_asset_history_owner_bpc_evidence",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_corporation_asset_history_owner_bpc_evidence "
            "ON corporation_asset_history(corporation_id, is_blueprint_copy, item_id, type_id, observed_at, blueprint_runs, "
            "blueprint_material_efficiency, blueprint_time_efficiency, snapshot_source)"
        ),
    )

    _ensure_table(
        db_app,
        table="character_asset_events",
        ddl=(
            "CREATE TABLE IF NOT EXISTS character_asset_events ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "character_id INTEGER NOT NULL,"
            "item_id INTEGER NULL,"
            "type_id INTEGER NULL,"
            "event_time TEXT NOT NULL,"
            "event_kind TEXT NOT NULL,"
            "quantity_delta INTEGER NULL,"
            "previous_quantity INTEGER NULL,"
            "new_quantity INTEGER NULL,"
            "reason TEXT NULL,"
            "metadata_json JSON NULL,"
            "updated_at DATETIME DEFAULT CURRENT_TIMESTAMP"
            ")"
        ),
    )
    _ensure_index(
        db_app,
        name="idx_character_asset_events_owner_time",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_character_asset_events_owner_time "
            "ON character_asset_events(character_id, event_time)"
        ),
    )

    _ensure_table(
        db_app,
        table="corporation_asset_events",
        ddl=(
            "CREATE TABLE IF NOT EXISTS corporation_asset_events ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "corporation_id INTEGER NOT NULL,"
            "item_id INTEGER NULL,"
            "type_id INTEGER NULL,"
            "event_time TEXT NOT NULL,"
            "event_kind TEXT NOT NULL,"
            "quantity_delta INTEGER NULL,"
            "previous_quantity INTEGER NULL,"
            "new_quantity INTEGER NULL,"
            "reason TEXT NULL,"
            "metadata_json JSON NULL,"
            "updated_at DATETIME DEFAULT CURRENT_TIMESTAMP"
            ")"
        ),
    )
    _ensure_index(
        db_app,
        name="idx_corporation_asset_events_owner_time",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_corporation_asset_events_owner_time "
            "ON corporation_asset_events(corporation_id, event_time)"
        ),
    )

    _ensure_table(
        db_app,
        table="corporation_wallet_journal",
        ddl=(
            "CREATE TABLE IF NOT EXISTS corporation_wallet_journal ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "corporation_id INTEGER NOT NULL,"
            "division INTEGER NULL,"
            "wallet_journal_id INTEGER NOT NULL,"
            "amount REAL NOT NULL,"
            "balance REAL NOT NULL,"
            "context_id INTEGER NULL,"
            "context_id_type TEXT NULL,"
            "date TEXT NOT NULL,"
            "description TEXT NULL,"
            "reason TEXT NULL,"
            "ref_type TEXT NOT NULL,"
            "first_party_id INTEGER NULL,"
            "first_party_name TEXT NULL,"
            "second_party_id INTEGER NULL,"
            "second_party_name TEXT NULL,"
            "tax REAL NULL,"
            "tax_receiver_id INTEGER NULL,"
            "tax_receiver_name TEXT NULL,"
            "updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,"
            "CONSTRAINT uq_corporation_wallet_journal_owner_id UNIQUE (corporation_id, division, wallet_journal_id)"
            ")"
        ),
    )
    _ensure_index(
        db_app,
        name="idx_corporation_wallet_journal_corporation_date",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_corporation_wallet_journal_corporation_date "
            "ON corporation_wallet_journal(corporation_id, date)"
        ),
    )

    # Character market fee metadata (best-effort JSON blob)
    _ensure_column(db_app, table="characters", column="market_fees", ddl_type="TEXT")

    for table in ("character_industry_jobs", "corporation_industry_jobs"):
        _ensure_column(db_app, table=table, column="blueprint_item_id", ddl_type="INTEGER")
        _ensure_column(db_app, table=table, column="blueprint_is_blueprint_copy", ddl_type="BOOLEAN")
        _ensure_column(db_app, table=table, column="blueprint_runs", ddl_type="INTEGER")
        _ensure_column(db_app, table=table, column="blueprint_time_efficiency", ddl_type="INTEGER")
        _ensure_column(db_app, table=table, column="blueprint_material_efficiency", ddl_type="INTEGER")
        _ensure_column(db_app, table=table, column="blueprint_provenance_source", ddl_type="TEXT")
        _ensure_column(db_app, table=table, column="blueprint_provenance_ref_id", ddl_type="INTEGER")
        _ensure_column(db_app, table=table, column="output_quantity", ddl_type="INTEGER")
        _ensure_column(db_app, table=table, column="materials_cost", ddl_type="REAL")
        _ensure_column(db_app, table=table, column="historical_materials_cost", ddl_type="REAL")
        _ensure_column(db_app, table=table, column="historical_material_cost_source", ddl_type="TEXT")
        _ensure_column(db_app, table=table, column="historical_material_coverage_fraction", ddl_type="REAL")
        _ensure_column(db_app, table=table, column="historical_input_costs", ddl_type="JSON")
        _ensure_column(db_app, table=table, column="copy_cost", ddl_type="REAL")
        _ensure_column(db_app, table=table, column="invention_cost", ddl_type="REAL")
        _ensure_column(db_app, table=table, column="invention_cost_unknown_reason", ddl_type="TEXT")
        _ensure_column(db_app, table=table, column="materials_cost_lower_bound_reason", ddl_type="TEXT")
        _ensure_column(db_app, table=table, column="total_build_cost", ddl_type="REAL")
        _ensure_column(db_app, table=table, column="unit_build_cost", ddl_type="REAL")
        _ensure_column(db_app, table=table, column="build_cost_source", ddl_type="TEXT")
        _ensure_column(db_app, table=table, column="activity_id", ddl_type="INTEGER")

    # The decryptor the last published overview invents each blueprint with,
    # read by the realized invention estimate after a restart.
    _ensure_table(
        db_app,
        table="realized_invention_decryptor_choices",
        ddl=(
            "CREATE TABLE IF NOT EXISTS realized_invention_decryptor_choices ("
            "blueprint_type_id INTEGER PRIMARY KEY,"
            "decryptor_type_id INTEGER,"
            "decryptor_type_name TEXT NOT NULL,"
            "probability_multiplier REAL NOT NULL,"
            "me_modifier INTEGER NOT NULL,"
            "te_modifier INTEGER NOT NULL,"
            "max_run_modifier INTEGER NOT NULL,"
            "choice_reason TEXT,"
            "set_at DATETIME NOT NULL"
            ")"
        ),
    )
    # The marker of the last publish: no choice rows with a marker is an
    # overview that planned no invention, without one no overview yet.
    _ensure_table(
        db_app,
        table="realized_invention_decryptor_publish",
        ddl=(
            "CREATE TABLE IF NOT EXISTS realized_invention_decryptor_publish ("
            "id INTEGER PRIMARY KEY,"
            "published_at DATETIME NOT NULL,"
            "choice_count INTEGER NOT NULL"
            ")"
        ),
    )
    # Persisted markers (key/value), e.g. that a one-time data fix ran.
    _ensure_table(
        db_app,
        table="app_meta",
        ddl=(
            "CREATE TABLE IF NOT EXISTS app_meta ("
            "key VARCHAR PRIMARY KEY,"
            "value VARCHAR,"
            "updated_at DATETIME NOT NULL"
            ")"
        ),
    )

    _ensure_index(
        db_app,
        name="ix_corporation_industry_jobs_activity_id",
        ddl=(
            "CREATE INDEX IF NOT EXISTS ix_corporation_industry_jobs_activity_id "
            "ON corporation_industry_jobs (activity_id)"
        ),
    )
    _ensure_index(
        db_app,
        name="ix_character_industry_jobs_activity_id",
        ddl=(
            "CREATE INDEX IF NOT EXISTS ix_character_industry_jobs_activity_id "
            "ON character_industry_jobs (activity_id)"
        ),
    )
    for table in ("character_industry_jobs", "corporation_industry_jobs"):
        _backfill_activity_id_sql(db_app, table=table)
        _backfill_blueprint_item_id_sql(db_app, table=table)

    # Market orderbook view cache (persistent hub pricing aggregates)
    _ensure_table(
        db_app,
        table="market_orderbook_view_cache",
        ddl=(
            "CREATE TABLE IF NOT EXISTS market_orderbook_view_cache ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "hub TEXT NOT NULL,"
            "region_id INTEGER NOT NULL,"
            "station_id INTEGER NOT NULL,"
            "side TEXT NOT NULL,"
            "type_id INTEGER NOT NULL,"
            "at_hub INTEGER NOT NULL,"
            "depth INTEGER NOT NULL DEFAULT 200,"
            "levels TEXT NULL,"
            "total_volume INTEGER NOT NULL DEFAULT 0,"
            "order_count INTEGER NOT NULL DEFAULT 0,"
            "fetched_at REAL NOT NULL,"
            "version INTEGER NOT NULL DEFAULT 1,"
            "UNIQUE(hub, region_id, station_id, side, type_id, at_hub)"
            ")"
        ),
    )
    _ensure_column(db_app, table="market_orderbook_view_cache", column="total_volume", ddl_type="INTEGER NOT NULL DEFAULT 0")
    _ensure_column(db_app, table="market_orderbook_view_cache", column="order_count", ddl_type="INTEGER NOT NULL DEFAULT 0")
    _ensure_index(
        db_app,
        name="idx_market_orderbook_view_cache_lookup",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_market_orderbook_view_cache_lookup "
            "ON market_orderbook_view_cache(hub, region_id, station_id, side, at_hub, type_id)"
        ),
    )
    _ensure_market_orderbook_view_cache_unique_key(db_app)

    _ensure_table(
        db_app,
        table="character_realized_sales_ledger",
        ddl=(
            "CREATE TABLE IF NOT EXISTS character_realized_sales_ledger ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "character_id INTEGER NOT NULL,"
            "transaction_id INTEGER NOT NULL,"
            "journal_ref_id INTEGER NULL,"
            "date TEXT NULL,"
            "type_id INTEGER NULL,"
            "type_name TEXT NULL,"
            "type_group_name TEXT NULL,"
            "type_category_name TEXT NULL,"
            "quantity INTEGER NOT NULL DEFAULT 0,"
            "unit_price REAL NULL,"
            "gross_revenue REAL NULL,"
            "sales_tax_amount REAL NULL,"
            "other_fees_amount REAL NULL,"
            "total_fees_amount REAL NULL,"
            "net_revenue REAL NULL,"
            "allocated_cost REAL NULL,"
            "realized_profit REAL NULL,"
            "realized_margin_fraction REAL NULL,"
            "priced_quantity INTEGER NOT NULL DEFAULT 0,"
            "unpriced_quantity INTEGER NOT NULL DEFAULT 0,"
            "source_mix JSON NULL,"
            "allocation_details JSON NULL,"
            "fee_capture_mode TEXT NULL,"
            "confidence TEXT NULL,"
            "notes JSON NULL,"
            "fee_inputs TEXT NULL,"
            "updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,"
            "UNIQUE(character_id, transaction_id)"
            ")"
        ),
    )
    # The fee estimate's inputs per row (realized profit: a row whose inputs changed is rebuilt on read).
    _ensure_column(db_app, table="character_realized_sales_ledger", column="fee_inputs", ddl_type="TEXT")
    _ensure_index(
        db_app,
        name="idx_character_realized_sales_ledger_character_date",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_character_realized_sales_ledger_character_date "
            "ON character_realized_sales_ledger(character_id, date)"
        ),
    )

    _ensure_table(
        db_app,
        table="corporation_realized_sales_ledger",
        ddl=(
            "CREATE TABLE IF NOT EXISTS corporation_realized_sales_ledger ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "corporation_id INTEGER NOT NULL,"
            "transaction_id INTEGER NOT NULL,"
            "journal_ref_id INTEGER NULL,"
            "date TEXT NULL,"
            "type_id INTEGER NULL,"
            "type_name TEXT NULL,"
            "type_group_name TEXT NULL,"
            "type_category_name TEXT NULL,"
            "quantity INTEGER NOT NULL DEFAULT 0,"
            "unit_price REAL NULL,"
            "gross_revenue REAL NULL,"
            "sales_tax_amount REAL NULL,"
            "other_fees_amount REAL NULL,"
            "total_fees_amount REAL NULL,"
            "net_revenue REAL NULL,"
            "allocated_cost REAL NULL,"
            "realized_profit REAL NULL,"
            "realized_margin_fraction REAL NULL,"
            "priced_quantity INTEGER NOT NULL DEFAULT 0,"
            "unpriced_quantity INTEGER NOT NULL DEFAULT 0,"
            "source_mix JSON NULL,"
            "allocation_details JSON NULL,"
            "fee_capture_mode TEXT NULL,"
            "confidence TEXT NULL,"
            "notes JSON NULL,"
            "updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,"
            "UNIQUE(corporation_id, transaction_id)"
            ")"
        ),
    )
    _ensure_index(
        db_app,
        name="idx_corporation_realized_sales_ledger_corporation_date",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_corporation_realized_sales_ledger_corporation_date "
            "ON corporation_realized_sales_ledger(corporation_id, date)"
        ),
    )

    # ── Daily Planner tables ───────────────────────────────────────────────

    _ensure_table(
        db_app,
        table="build_plan",
        ddl=(
            "CREATE TABLE IF NOT EXISTS build_plan ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "created_at DATETIME NOT NULL,"
            "updated_at DATETIME NOT NULL,"
            "status TEXT NOT NULL,"
            "corp_wallet_snapshot REAL NULL,"
            "market_snapshot_hash TEXT NULL,"
            "freshness_score REAL NULL,"
            "plan_summary_json TEXT NULL"
            ")"
        ),
    )

    _ensure_table(
        db_app,
        table="build_plan_item",
        ddl=(
            "CREATE TABLE IF NOT EXISTS build_plan_item ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "plan_id INTEGER NOT NULL REFERENCES build_plan(id),"
            "type_id INTEGER NOT NULL,"
            "type_name TEXT NULL,"
            "meta_group_id INTEGER NULL,"
            "decision TEXT NOT NULL,"
            "decision_reason TEXT NULL,"
            "target_batches INTEGER NULL,"
            "priority_score REAL NULL,"
            "isk_per_hour REAL NULL,"
            "margin_pct REAL NULL,"
            "days_of_supply_current REAL NULL,"
            "pipeline_stage TEXT NULL,"
            "bpo_investment_recommended INTEGER NULL,"
            "bpo_market_price REAL NULL,"
            "break_even_days REAL NULL,"
            "projected_annual_savings REAL NULL,"
            "effective_velocity REAL NULL,"
            "snapshot_sell_price REAL NULL,"
            "bpo_analysis_skip_reason TEXT NULL,"
            "isk_per_hour_is_upper_bound INTEGER NULL,"
            "momentum_signal REAL NULL"
            ")"
        ),
    )

    _ensure_table(
        db_app,
        table="daily_action_log",
        ddl=(
            "CREATE TABLE IF NOT EXISTS daily_action_log ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "plan_id INTEGER NOT NULL REFERENCES build_plan(id),"
            "generated_at DATETIME NOT NULL,"
            "character_id INTEGER NULL,"
            "character_name TEXT NULL,"
            "action_type TEXT NOT NULL,"
            "shopping_category TEXT NULL,"
            "type_id INTEGER NOT NULL,"
            "type_name TEXT NULL,"
            "quantity INTEGER NULL,"
            "runs INTEGER NULL,"
            "estimated_cost_isk REAL NULL,"
            "estimated_build_cost_isk REAL NULL,"
            "estimated_profit_isk REAL NULL,"
            "estimated_completion DATETIME NULL,"
            "status TEXT NOT NULL DEFAULT 'pending',"
            "processed_for_feedback INTEGER NOT NULL DEFAULT 0,"
            "notes TEXT NULL,"
            "invention_probability REAL NULL,"
            "invention_best_probability REAL NULL,"
            "invention_expected_attempts REAL NULL,"
            "decryptor_type_id INTEGER NULL,"
            "decryptor_type_name TEXT NULL,"
            "estimated_job_fee_isk REAL NULL,"
            "estimated_job_fee_unknown_reason TEXT NULL,"
            "queued_after_me INTEGER NOT NULL DEFAULT 0,"
            "short_type_ids TEXT NULL"
            ")"
        ),
    )

    _ensure_table(
        db_app,
        table="plan_item_outcome",
        ddl=(
            "CREATE TABLE IF NOT EXISTS plan_item_outcome ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "plan_item_id INTEGER NOT NULL REFERENCES build_plan_item(id),"
            "type_id INTEGER NOT NULL,"
            "completed_at DATETIME NOT NULL,"
            "predicted_isk_per_hour REAL NULL,"
            "actual_isk_per_hour REAL NULL,"
            "accuracy_ratio REAL NULL,"
            "predicted_sell_days REAL NULL,"
            "actual_sell_days REAL NULL,"
            "slow_mover INTEGER NOT NULL DEFAULT 0,"
            # predicted_/actual_material_cost hold a per-unit BUILD cost
            # (materials + job fees), not materials only; the names predate
            # that and are kept (see PlanItemOutcomeModel for what each side
            # includes).
            "predicted_material_cost REAL NULL,"
            "actual_material_cost REAL NULL"
            ")"
        ),
    )

    _ensure_table(
        db_app,
        table="plan_learning_weights",
        ddl=(
            "CREATE TABLE IF NOT EXISTS plan_learning_weights ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "type_id INTEGER NOT NULL UNIQUE,"
            "accuracy_ema REAL NOT NULL DEFAULT 1.0,"
            "velocity_multiplier REAL NOT NULL DEFAULT 1.0,"
            "cost_multiplier REAL NOT NULL DEFAULT 1.0,"
            "sample_count INTEGER NOT NULL DEFAULT 0,"
            "last_updated DATETIME NOT NULL,"
            "confidence_tier TEXT NOT NULL DEFAULT 'low'"
            ")"
        ),
    )

    _ensure_table(
        db_app,
        table="market_depth_cache",
        ddl=(
            "CREATE TABLE IF NOT EXISTS market_depth_cache ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "type_id INTEGER NOT NULL,"
            "hub TEXT NOT NULL,"
            "competitor_units INTEGER NULL,"
            "vwap_5d REAL NULL,"
            "spot_sell_price REAL NULL,"
            "competition_index REAL NULL,"
            "snapshot_at DATETIME NOT NULL,"
            "stale_reason TEXT NULL,"
            "UNIQUE(type_id, hub)"
            ")"
        ),
    )
    # NULL on a fresh snapshot, the reason on a kept, stale one.
    _ensure_column(db_app, table="market_depth_cache", column="stale_reason", ddl_type="TEXT")

    _ensure_table(
        db_app,
        table="invention_outcome_log",
        ddl=(
            "CREATE TABLE IF NOT EXISTS invention_outcome_log ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "type_id INTEGER NOT NULL,"
            "blueprint_type_id INTEGER NOT NULL,"
            "decryptor_type_id INTEGER NULL,"
            "theoretical_success_pct REAL NULL,"
            "was_success INTEGER NOT NULL,"
            "character_id INTEGER NOT NULL,"
            "completed_at DATETIME NOT NULL,"
            "UNIQUE(type_id, character_id, completed_at)"
            ")"
        ),
    )

    _ensure_table(
        db_app,
        table="margin_correlation_cache",
        ddl=(
            "CREATE TABLE IF NOT EXISTS margin_correlation_cache ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "type_id INTEGER NOT NULL UNIQUE,"
            "pearson_correlation REAL NULL,"
            "is_squeeze_sensitive INTEGER NULL,"
            "data_points INTEGER NULL,"
            "computed_at DATETIME NOT NULL"
            ")"
        ),
    )

    # Daily Planner indexes
    _ensure_index(
        db_app,
        name="idx_build_plan_item_plan_id",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_build_plan_item_plan_id "
            "ON build_plan_item(plan_id)"
        ),
    )
    _ensure_index(
        db_app,
        name="idx_daily_action_log_plan_id",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_daily_action_log_plan_id "
            "ON daily_action_log(plan_id)"
        ),
    )
    _ensure_index(
        db_app,
        name="idx_daily_action_log_type_id",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_daily_action_log_type_id "
            "ON daily_action_log(type_id)"
        ),
    )
    _ensure_index(
        db_app,
        name="idx_plan_item_outcome_plan_item_id",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_plan_item_outcome_plan_item_id "
            "ON plan_item_outcome(plan_item_id)"
        ),
    )
    _ensure_index(
        db_app,
        name="idx_plan_learning_weights_type_id",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_plan_learning_weights_type_id "
            "ON plan_learning_weights(type_id)"
        ),
    )
    _ensure_index(
        db_app,
        name="idx_market_history_type_region_date",
        ddl=(
            "CREATE INDEX IF NOT EXISTS idx_market_history_type_region_date "
            "ON market_history(type_id, region_id, date DESC)"
        ),
    )

    # Daily planner column migrations (for installations that predate some columns)
    _ensure_column(db_app, table="build_plan", column="freshness_score", ddl_type="REAL")
    _ensure_column(db_app, table="build_plan", column="market_snapshot_hash", ddl_type="TEXT")
    _ensure_column(db_app, table="build_plan", column="plan_summary_json", ddl_type="TEXT")
    _ensure_column(db_app, table="build_plan_item", column="effective_velocity", ddl_type="REAL")
    _ensure_column(db_app, table="build_plan_item", column="bpo_investment_recommended", ddl_type="INTEGER")
    _ensure_column(db_app, table="build_plan_item", column="bpo_market_price", ddl_type="REAL")
    _ensure_column(db_app, table="build_plan_item", column="break_even_days", ddl_type="REAL")
    _ensure_column(db_app, table="build_plan_item", column="projected_annual_savings", ddl_type="REAL")
    # An upper-bound isk_per_hour (job fees unknown).
    _ensure_column(db_app, table="build_plan_item", column="isk_per_hour_is_upper_bound", ddl_type="INTEGER")
    _ensure_column(db_app, table="daily_action_log", column="shopping_category", ddl_type="TEXT")
    _ensure_column(db_app, table="daily_action_log", column="processed_for_feedback", ddl_type="INTEGER")
    _ensure_column(db_app, table="daily_action_log", column="estimated_build_cost_isk", ddl_type="REAL")
    # The invent action's chance figures and the decryptor.
    _ensure_column(db_app, table="daily_action_log", column="invention_probability", ddl_type="REAL")
    _ensure_column(db_app, table="daily_action_log", column="invention_best_probability", ddl_type="REAL")
    _ensure_column(db_app, table="daily_action_log", column="invention_expected_attempts", ddl_type="REAL")
    _ensure_column(db_app, table="daily_action_log", column="decryptor_type_id", ddl_type="INTEGER")
    _ensure_column(db_app, table="daily_action_log", column="decryptor_type_name", ddl_type="TEXT")
    # The job action's estimated install fee (Capital Reserved).
    _ensure_column(db_app, table="daily_action_log", column="estimated_job_fee_isk", ddl_type="REAL")
    _ensure_column(db_app, table="daily_action_log", column="estimated_job_fee_unknown_reason", ddl_type="TEXT")
    # A TE research queued behind the ME job on its BPO.
    _ensure_column(db_app, table="daily_action_log", column="queued_after_me", ddl_type="INTEGER NOT NULL DEFAULT 0")
    # The buy lines a job waits on; an item's momentum signal.
    _ensure_column(db_app, table="daily_action_log", column="short_type_ids", ddl_type="TEXT")
    _ensure_column(db_app, table="build_plan_item", column="momentum_signal", ddl_type="REAL")
    _ensure_column(db_app, table="build_plan_item", column="snapshot_sell_price", ddl_type="REAL")
    # The buy-order part of a job, and the buy price a plan item was planned against.
    _ensure_column(db_app, table="daily_action_log", column="buy_exit_units", ddl_type="INTEGER")
    _ensure_column(db_app, table="daily_action_log", column="buy_exit_floor_price", ddl_type="REAL")
    _ensure_column(db_app, table="build_plan_item", column="snapshot_buy_price", ddl_type="REAL")
    _ensure_column(db_app, table="build_plan_item", column="bpo_analysis_skip_reason", ddl_type="TEXT")
    _ensure_column(db_app, table="corporations", column="wallets_refreshed_at", ddl_type="DATETIME")

    # Belt-and-braces normalization for existing corporations.wallets/standings
    # rows written by the pre-fix double-JSON-encoding bug in corporation.py
    # (see normalize_double_encoded_json_column's docstring). A corp refresh
    # would eventually self-heal these rows anyway via save_corporation(), so
    # this is not load-bearing -- just belt-and-braces for rows that are never
    # refreshed again.
    for column in ("wallets", "standings"):
        normalize_double_encoded_json_column(db_app, table="corporations", column=column)
