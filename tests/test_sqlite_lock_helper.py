import sqlite3

from sqlalchemy.exc import OperationalError

from eve_online_industry_tracker.infrastructure.database_manager import is_sqlite_lock


def _sqlite_error(message, code):
    error = sqlite3.OperationalError(message)
    error.sqlite_errorcode = code
    return error


def test_busy_and_table_locks_count_raw_or_wrapped():
    busy = _sqlite_error("database is locked", sqlite3.SQLITE_BUSY)
    table = _sqlite_error("database table is locked", sqlite3.SQLITE_LOCKED)
    snapshot = _sqlite_error("database is locked", sqlite3.SQLITE_BUSY | (2 << 8))  # SQLITE_BUSY_SNAPSHOT
    for error in (busy, table, snapshot, OperationalError("INSERT", {}, table)):
        assert is_sqlite_lock(error)


def test_other_errors_are_no_lock():
    assert not is_sqlite_lock(_sqlite_error("no such table: x", sqlite3.SQLITE_ERROR))
    assert not is_sqlite_lock(OperationalError("INSERT", {}, Exception("database is locked")))
    assert not is_sqlite_lock(ValueError("database is locked"))
