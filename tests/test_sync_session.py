import gzip
import json
import sqlite3
import subprocess
import sys

import pytest

from fake_s3 import FakeS3
from eve_online_industry_tracker.infrastructure.sync.session import SyncSession, SyncStop
from eve_online_industry_tracker.infrastructure.sync.settings import SyncSettings, SyncState, pc_id
from eve_online_industry_tracker.infrastructure.sync.store import S3Store

DBS = ("eve_app.db", "eve_oauth.db")


def _write(db_dir, value):
    for name in DBS:
        con = sqlite3.connect(db_dir / name)
        con.execute("CREATE TABLE IF NOT EXISTS t (v TEXT)")
        con.execute("DELETE FROM t")
        con.execute("INSERT INTO t VALUES (?)", (value,))
        con.commit()
        con.close()


def _read(db_dir, name="eve_app.db"):
    con = sqlite3.connect(db_dir / name)
    try:
        return con.execute("SELECT v FROM t").fetchone()[0]
    finally:
        con.close()


@pytest.fixture
def s3():
    return FakeS3()


def _pc(tmp_path, s3, name, value=None):
    db_dir = tmp_path / name
    db_dir.mkdir()
    if value is not None:
        _write(db_dir, value)
    settings = SyncSettings("bucket", "pre", "eu-west-1", "p", db_dir)
    return SyncSession(settings, S3Store(s3, "bucket", "pre"), pc_name=name)


def _manifest(s3):
    return json.loads(s3.objects[("bucket", "pre/manifest.json")][0])


def _lock(s3):
    raw = s3.objects.get(("bucket", "pre/lock.json"))
    return json.loads(raw[0]) if raw else None


def test_first_start_uploads_generation_1(tmp_path, s3):
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    assert _manifest(s3)["generation"] == 1
    assert SyncState.load(a.settings.db_dir) == SyncState(1, False)
    assert _lock(s3)["pc_name"] == "a"


def test_second_pc_pulls_newer_when_clean(tmp_path, s3):
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    _write(a.settings.db_dir, "A2")
    a.push()
    b = _pc(tmp_path, s3, "b", "B-old")
    SyncState(1, True).save(b.settings.db_dir)
    b.start()
    assert _read(b.settings.db_dir) == "A2"
    assert _read(b.settings.db_dir, "eve_oauth.db") == "A2"
    assert (b.settings.db_dir / "eve_app.db.before-sync").exists()
    assert SyncState.load(b.settings.db_dir) == SyncState(2, False)


def test_lock_held_by_other_pc_stops_with_message(tmp_path, s3):
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    b = _pc(tmp_path, s3, "b", "B")
    with pytest.raises(SyncStop) as err:
        b.start()
    since = _lock(s3)["since"]
    uploaded_at = _manifest(s3)["uploaded_at"]
    assert str(err.value) == (
        f"Sync lock held by a since {since}. Stop the app there, or start with --take-over "
        f"to continue from the last upload (generation 1, {uploaded_at})."
    )
    assert _lock(s3)["pc_name"] == "a"
    assert _read(b.settings.db_dir) == "B"


def test_take_over_then_old_pc_push_stops_and_uploads_nothing(tmp_path, s3):
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    b = _pc(tmp_path, s3, "b", "B")
    b.start(take_over=True, use_remote=True)
    assert _read(b.settings.db_dir) == "A1"
    lock = _lock(s3)
    _write(a.settings.db_dir, "A2")
    puts = len(s3.puts)
    with pytest.raises(SyncStop) as err:
        a.push()
    assert str(err.value) == (
        f"Sync lock was taken over by b at {lock['since']}. Nothing was uploaded, so the two PCs "
        "don't overwrite each other's data. This session's data stays on this PC."
    )
    assert len(s3.puts) == puts
    assert _lock(s3) == lock
    assert SyncState.load(a.settings.db_dir).clean is False


def test_remote_newer_and_local_dirty_stops(tmp_path, s3):
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    a.push()
    b = _pc(tmp_path, s3, "b", "B")
    SyncState(0, False).save(b.settings.db_dir)
    with pytest.raises(SyncStop) as err:
        b.start()
    assert str(err.value) == (
        "Local data differs from the last upload (local generation 0, remote 1). Start with "
        "--sync-use-local to upload this PC's data, or --sync-use-remote to replace it with the upload."
    )
    assert _lock(s3) is None  # released again
    assert _read(b.settings.db_dir) == "B"


def test_no_state_or_corrupt_state_stops(tmp_path, s3):
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    a.push()
    b = _pc(tmp_path, s3, "b", "B")
    with pytest.raises(SyncStop, match=r"local generation none, remote 1"):
        b.start()
    (b.settings.db_dir / "sync_state.json").write_text("{not json")
    with pytest.raises(SyncStop, match=r"local generation none, remote 1"):
        b.start()


def test_use_local_and_use_remote_resolve(tmp_path, s3):
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    a.push()
    b = _pc(tmp_path, s3, "b", "B")
    b.start(use_local=True)
    assert _manifest(s3)["generation"] == 2
    assert _manifest(s3)["uploaded_by"] == "b"
    b.push()
    a2 = _pc(tmp_path, s3, "c", "C")
    a2.start(use_remote=True)
    assert _read(a2.settings.db_dir) == "B"
    assert SyncState.load(a2.settings.db_dir) == SyncState(2, False)


def test_same_pc_crash_takes_lock_silently(tmp_path, s3):
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()  # crash: no push, lock stays
    again = SyncSession(a.settings, a.store, pc_name="a")
    again.start()  # remote equals local, local dirty: keep local
    assert _lock(s3)["holder"] == pc_id(a.settings.db_dir)
    _write(a.settings.db_dir, "A2")
    again.push()
    assert _manifest(s3)["generation"] == 2
    assert _lock(s3) is None


def test_push_skips_when_unchanged(tmp_path, s3):
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    puts = [k for k in s3.puts if "snapshots/" in k or k.endswith("manifest.json")]
    a.push()
    after = [k for k in s3.puts if "snapshots/" in k or k.endswith("manifest.json")]
    assert after == puts
    assert SyncState.load(a.settings.db_dir) == SyncState(1, True)


def test_push_marks_clean_and_releases(tmp_path, s3):
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    _write(a.settings.db_dir, "A2")
    a.push()
    assert _manifest(s3)["generation"] == 2
    assert SyncState.load(a.settings.db_dir) == SyncState(2, True)
    assert _lock(s3) is None


def test_corrupt_download_replaces_nothing(tmp_path, s3):
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    _write(a.settings.db_dir, "A2")
    a.push()
    s3.objects[("bucket", "pre/snapshots/eve_oauth.db.gz")] = (gzip.compress(b"tampered"), '"x"')
    b = _pc(tmp_path, s3, "b", "B")
    SyncState(1, True).save(b.settings.db_dir)
    with pytest.raises(SyncStop) as err:
        b.start()
    assert str(err.value) == "Downloaded eve_oauth.db does not match the upload (sha256); nothing was replaced."
    assert _read(b.settings.db_dir) == "B"
    assert _read(b.settings.db_dir, "eve_oauth.db") == "B"
    assert SyncState.load(b.settings.db_dir) == SyncState(1, True)


def test_offline_marks_dirty_without_aws(tmp_path):
    class NoAws:
        def __getattr__(self, name):
            raise AssertionError(f"AWS call {name}")

    db_dir = tmp_path / "a"
    db_dir.mkdir()
    SyncState(3, True).save(db_dir)
    session = SyncSession(SyncSettings("b", "p", "r", "x", db_dir), S3Store(NoAws(), "b", "p"), pc_name="a")
    session.offline()
    assert SyncState.load(db_dir) == SyncState(3, False)


def test_build_session_is_the_only_boto3_import():
    code = (
        "import sys\n"
        "import eve_online_industry_tracker.infrastructure.sync.session\n"
        "assert 'boto3' not in sys.modules, 'boto3 imported'\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


def test_any_error_after_claim_releases_the_lock(tmp_path, s3, monkeypatch):
    a = _pc(tmp_path, s3, "a", "A1")
    monkeypatch.setattr(a.store, "manifest", lambda: (_ for _ in ()).throw(RuntimeError("network")))
    with pytest.raises(RuntimeError, match="network"):
        a.start()
    assert _lock(s3) is None


def test_sync_stop_under_take_over_keeps_the_lock(tmp_path, s3):
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    b = _pc(tmp_path, s3, "b", "B")  # no state: local differs
    with pytest.raises(SyncStop, match="local generation none"):
        b.start(take_over=True)
    assert _lock(s3)["pc_name"] == "b"


def test_no_state_stop_leaves_local_files_and_lock_untouched(tmp_path, s3):
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    a.push()
    b = _pc(tmp_path, s3, "b", "B")
    with pytest.raises(SyncStop):
        b.start()
    assert _read(b.settings.db_dir) == "B"
    assert SyncState.load(b.settings.db_dir) is None
    assert not list(b.settings.db_dir.glob("*.before-sync*"))
    assert _lock(s3) is None  # this PC's own claim released; nobody else held it


def test_use_local_uploads_even_when_remote_is_newer_and_clean(tmp_path, s3):
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    _write(a.settings.db_dir, "A2")
    a.push()  # generation 2
    b = _pc(tmp_path, s3, "b", "B")
    SyncState(1, True).save(b.settings.db_dir)
    b.start(use_local=True)
    assert _read(b.settings.db_dir) == "B"
    assert _manifest(s3)["generation"] == 3
    assert _manifest(s3)["uploaded_by"] == "b"


def test_push_removes_the_undo_copies(tmp_path, s3):
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    _write(a.settings.db_dir, "A2")
    a.push()
    b = _pc(tmp_path, s3, "b", "B-old")
    SyncState(1, True).save(b.settings.db_dir)
    b.start()
    for name in DBS:
        for suffix in ("-wal", "-shm"):
            (b.settings.db_dir / f"{name}.before-sync{suffix}").write_text("x")
    assert (b.settings.db_dir / "eve_app.db.before-sync").exists()
    b.push()
    assert not list(b.settings.db_dir.glob("*.before-sync*"))


def test_push_logs_progress_per_file(tmp_path, s3, caplog):
    import logging
    caplog.set_level(logging.INFO)
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    assert "Uploading eve_app.db (0 MB)..." in caplog.text
    assert "Uploading eve_oauth.db (0 MB)..." in caplog.text
