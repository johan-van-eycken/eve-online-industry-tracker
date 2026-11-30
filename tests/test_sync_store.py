import gzip
import sqlite3

import pytest

from fake_s3 import FakeS3
from eve_online_industry_tracker.infrastructure.sync.snapshot import make_snapshot, restore_snapshot
from eve_online_industry_tracker.infrastructure.sync.store import LockHeld, LockLost, S3Store


def _db(path, rows):
    con = sqlite3.connect(path)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("CREATE TABLE t (v INTEGER)")
    con.executemany("INSERT INTO t VALUES (?)", [(r,) for r in rows])
    con.commit()
    return con


def test_snapshot_is_consistent_while_writer_open(tmp_path):
    db = tmp_path / "eve_app.db"
    writer = _db(db, [1, 2, 3])
    writer.execute("INSERT INTO t VALUES (99)")  # uncommitted, must not appear
    out = tmp_path / "out"
    out.mkdir()

    snap = make_snapshot(db, out)
    writer.rollback()
    writer.close()

    assert snap.path == out / "eve_app.db.gz"
    raw = gzip.decompress(snap.path.read_bytes())
    assert snap.bytes == len(raw)
    copy = tmp_path / "copy.db"
    copy.write_bytes(raw)
    con = sqlite3.connect(copy)
    assert [r[0] for r in con.execute("SELECT v FROM t ORDER BY v")] == [1, 2, 3]
    con.close()
    assert sorted(p.name for p in out.iterdir()) == ["eve_app.db.gz"]


def test_restore_removes_stale_wal_and_keeps_before(tmp_path):
    src = tmp_path / "src.db"
    _db(src, [7]).close()
    out = tmp_path / "out"
    out.mkdir()
    snap = make_snapshot(src, out)

    target = tmp_path / "eve_app.db"
    target.write_bytes(b"old")
    (tmp_path / "eve_app.db-wal").write_bytes(b"stale")
    (tmp_path / "eve_app.db-shm").write_bytes(b"stale")

    restore_snapshot(snap.path, target)

    assert (tmp_path / "eve_app.db.before-sync").read_bytes() == b"old"
    assert not (tmp_path / "eve_app.db-wal").exists()
    assert not (tmp_path / "eve_app.db-shm").exists()
    assert not (tmp_path / "eve_app.db.incoming").exists()
    con = sqlite3.connect(target)
    assert con.execute("SELECT v FROM t").fetchall() == [(7,)]
    con.close()


def _snaps(tmp_path):
    out = tmp_path / "out"
    out.mkdir()
    snaps = {}
    for name in ("eve_app.db", "eve_oauth.db"):
        _db(tmp_path / name, [1]).close()
        snaps[name] = make_snapshot(tmp_path / name, out)
    return snaps


def test_upload_writes_manifest_last(tmp_path):
    s3 = FakeS3()
    store = S3Store(s3, "bucket", "pfx")
    snaps = _snaps(tmp_path)

    manifest = store.upload(snaps, generation=1, pc_name="pc-a")
    assert s3.puts == ["pfx/snapshots/1/eve_app.db.gz", "pfx/snapshots/1/eve_oauth.db.gz", "pfx/manifest.json"]
    assert store.manifest() == manifest
    assert manifest["generation"] == 1 and manifest["uploaded_by"] == "pc-a"
    assert manifest["files"]["eve_app.db"] == {"sha256": snaps["eve_app.db"].sha256, "bytes": snaps["eve_app.db"].bytes,
                                               "key": "pfx/snapshots/1/eve_app.db.gz"}

    calls = []
    real_upload = s3.upload_file

    def flaky(Filename, Bucket, Key):
        calls.append(Key)
        if len(calls) == 2:
            raise OSError("network down")
        real_upload(Filename, Bucket, Key)

    s3.upload_file = flaky
    with pytest.raises(OSError):
        store.upload(snaps, generation=2, pc_name="pc-a")
    assert store.manifest()["generation"] == 1


def test_download_writes_dest(tmp_path):
    s3 = FakeS3()
    store = S3Store(s3, "bucket", "pfx")
    snaps = _snaps(tmp_path)
    store.upload(snaps, generation=1, pc_name="pc-a")
    dest = tmp_path / "dl.gz"
    assert store.download("eve_app.db", dest, store.manifest()) == dest
    assert dest.read_bytes() == snaps["eve_app.db"].path.read_bytes()
    assert S3Store(FakeS3(), "bucket", "pfx").manifest() is None


def test_download_falls_back_to_the_flat_key_without_key_in_manifest(tmp_path):
    s3 = FakeS3()
    s3.put_object(Bucket="bucket", Key="pfx/snapshots/eve_app.db.gz", Body=b"old-layout")
    dest = tmp_path / "dl.gz"
    S3Store(s3, "bucket", "pfx").download("eve_app.db", dest, {"files": {"eve_app.db": {"sha256": "x", "bytes": 1}}})
    assert dest.read_bytes() == b"old-layout"


def test_successful_upload_deletes_the_previous_generation(tmp_path, caplog):
    s3 = FakeS3()
    store = S3Store(s3, "bucket", "pfx")
    snaps = _snaps(tmp_path)
    s3.put_object(Bucket="bucket", Key="pfx/snapshots/eve_app.db.gz", Body=b"flat")
    s3.put_object(Bucket="bucket", Key="pfx/manifest.json", Body=b'{"generation": 0, "files": {"eve_app.db": {}}}')
    store.upload(snaps, generation=1, pc_name="pc-a")
    assert ("bucket", "pfx/snapshots/eve_app.db.gz") not in s3.objects  # old flat layout cleaned up too
    store.upload(snaps, generation=2, pc_name="pc-a")
    keys = sorted(k for _, k in s3.objects if "snapshots/" in k)
    assert keys == ["pfx/snapshots/2/eve_app.db.gz", "pfx/snapshots/2/eve_oauth.db.gz"]

    s3.delete_object = lambda **kw: (_ for _ in ()).throw(OSError("denied"))
    store.upload(snaps, generation=3, pc_name="pc-a")  # a failed cleanup only logs
    assert store.manifest()["generation"] == 3
    assert "pfx/snapshots/2/eve_app.db.gz" in caplog.text


def test_second_claim_raises_lock_held():
    store = S3Store(FakeS3(), "bucket", "pfx")
    store.claim_lock("id-a", "pc-a")
    with pytest.raises(LockHeld) as exc:
        store.claim_lock("id-b", "pc-b")
    assert exc.value.lock["holder"] == "id-a"
    assert exc.value.lock["pc_name"] == "pc-a"
    assert exc.value.lock["since"]


def test_check_lock_after_take_over_raises_lock_lost():
    store = S3Store(FakeS3(), "bucket", "pfx")
    etag = store.claim_lock("id-a", "pc-a")
    since = store.lock()["since"]
    etag = store.check_lock(etag, "id-a", "pc-a", since)  # still ours, ETag rotates
    store.take_over("id-b", "pc-b")
    with pytest.raises(LockLost) as exc:
        store.check_lock(etag, "id-a", "pc-a", since)
    assert exc.value.lock["pc_name"] == "pc-b"


def test_release_then_claim_works():
    store = S3Store(FakeS3(), "bucket", "pfx")
    store.claim_lock("id-a", "pc-a")
    store.release()
    assert store.lock() is None
    store.claim_lock("id-b", "pc-b")
    assert store.lock()["holder"] == "id-b"


def test_check_lock_after_release_raises_lock_lost():
    store = S3Store(FakeS3(), "bucket", "pfx")
    etag = store.claim_lock("id-a", "pc-a")
    store.release()
    with pytest.raises(LockLost) as exc:
        store.check_lock(etag, "id-a", "pc-a", "since")
    assert exc.value.lock is None


def test_restore_keeps_uncheckpointed_rows_in_before_sync(tmp_path):
    src = tmp_path / "src.db"
    _db(src, [7]).close()
    out = tmp_path / "out"
    out.mkdir()
    snap = make_snapshot(src, out)

    target = tmp_path / "eve_app.db"
    writer = sqlite3.connect(target)
    writer.execute("PRAGMA journal_mode=WAL")
    writer.execute("PRAGMA wal_autocheckpoint=0")
    writer.execute("CREATE TABLE t (v INTEGER)")
    writer.execute("INSERT INTO t VALUES (42)")
    writer.commit()
    assert (tmp_path / "eve_app.db-wal").stat().st_size > 0

    restore_snapshot(snap.path, target)

    before = sqlite3.connect(tmp_path / "eve_app.db.before-sync")
    assert before.execute("SELECT v FROM t").fetchall() == [(42,)]
    before.close()
    writer.close()


def test_restore_without_keep_before_deletes_side_files(tmp_path):
    src = tmp_path / "src.db"
    _db(src, [7]).close()
    out = tmp_path / "out"
    out.mkdir()
    snap = make_snapshot(src, out)
    target = tmp_path / "eve_app.db"
    target.write_bytes(b"old")
    (tmp_path / "eve_app.db-wal").write_bytes(b"stale")
    restore_snapshot(snap.path, target, keep_before=False)
    assert not (tmp_path / "eve_app.db-wal").exists()
    assert not (tmp_path / "eve_app.db.before-sync").exists()


def test_failed_gunzip_removes_incoming(tmp_path):
    bad = tmp_path / "bad.gz"
    bad.write_bytes(b"not gzip")
    target = tmp_path / "eve_app.db"
    target.write_bytes(b"old")
    with pytest.raises(OSError):
        restore_snapshot(bad, target)
    assert not (tmp_path / "eve_app.db.incoming").exists()
    assert target.read_bytes() == b"old"


def test_snapshot_of_missing_db_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        make_snapshot(tmp_path / "missing.db", tmp_path)
    assert not (tmp_path / "missing.db").exists()


def test_claim_maps_conflict_to_lock_held_and_retries_vanished_lock():
    from fake_s3 import _error

    s3 = FakeS3()
    store = S3Store(s3, "bucket", "pfx")
    store.claim_lock("id-a", "pc-a")
    real_put = s3.put_object

    def conflict(**kw):
        raise _error("ConditionalRequestConflict", 409, "PutObject")

    s3.put_object = conflict
    with pytest.raises(LockHeld) as exc:
        store.claim_lock("id-b", "pc-b")
    assert exc.value.lock["holder"] == "id-a"

    # 412, then the lock is gone on re-read: the second claim attempt succeeds.
    attempts = []

    def vanishing(**kw):
        attempts.append(1)
        if len(attempts) == 1:
            s3.delete_object(Bucket="bucket", Key="pfx/lock.json")
            raise _error("PreconditionFailed", 412, "PutObject")
        return real_put(**kw)

    s3.put_object = vanishing
    store.claim_lock("id-b", "pc-b")
    assert store.lock()["holder"] == "id-b" and len(attempts) == 2
