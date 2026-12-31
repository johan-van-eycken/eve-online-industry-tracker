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
    s3.objects[("bucket", _manifest(s3)["files"]["eve_oauth.db"]["key"])] = (gzip.compress(b"tampered"), '"x"')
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


def test_interrupted_upload_leaves_the_previous_generation_downloadable(tmp_path, s3):
    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    _write(a.settings.db_dir, "A2")
    real_upload, calls = s3.upload_file, []

    def flaky(Filename, Bucket, Key):
        calls.append(Key)
        if len(calls) == 2:
            raise OSError("network down")
        real_upload(Filename, Bucket, Key)

    s3.upload_file = flaky
    with pytest.raises(OSError):
        a.push()
    s3.upload_file = real_upload
    assert _manifest(s3)["generation"] == 1
    b = _pc(tmp_path, s3, "b", "B")
    b.start(take_over=True, use_remote=True)  # sha256 matches generation 1 for both files
    assert _read(b.settings.db_dir) == "A1"
    assert _read(b.settings.db_dir, "eve_oauth.db") == "A1"


def test_failure_while_staging_the_second_file_leaves_both_local_dbs(tmp_path, s3, monkeypatch):
    from eve_online_industry_tracker.infrastructure.sync import session as session_mod

    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    a.push()
    b = _pc(tmp_path, s3, "b", "B")
    real_stage, calls = session_mod.stage_snapshot, []

    def flaky(gz_path, target):
        calls.append(target)
        if len(calls) == 2:
            raise OSError("disk full")
        return real_stage(gz_path, target)

    monkeypatch.setattr(session_mod, "stage_snapshot", flaky)
    with pytest.raises(OSError):
        b.start(use_remote=True)
    assert _read(b.settings.db_dir) == "B"
    assert _read(b.settings.db_dir, "eve_oauth.db") == "B"
    assert not list(b.settings.db_dir.glob("*.incoming")) and not list(b.settings.db_dir.glob("*.before-sync*"))


def test_retried_use_remote_after_a_partial_swap_keeps_the_original_undo_copy(tmp_path, s3, monkeypatch):
    from eve_online_industry_tracker.infrastructure.sync import session as session_mod

    a = _pc(tmp_path, s3, "a", "A1")
    a.start()
    a.push()
    b = _pc(tmp_path, s3, "b", "B")
    real_swap, calls = session_mod.swap_in, []

    def crash_on_second(incoming, target, **kw):
        calls.append(target)
        if len(calls) == 2:
            raise OSError("crash")
        return real_swap(incoming, target, **kw)

    monkeypatch.setattr(session_mod, "swap_in", crash_on_second)
    with pytest.raises(OSError):
        b.start(use_remote=True)
    monkeypatch.setattr(session_mod, "swap_in", real_swap)
    b.start(use_remote=True)
    for name in DBS:
        assert _read(b.settings.db_dir, name) == "A1"
        before = b.settings.db_dir / f"{name}.before-sync"
        con = sqlite3.connect(before)
        assert con.execute("SELECT v FROM t").fetchone()[0] == "B"
        con.close()


def test_fresh_install_without_local_dbs_stops_with_a_hint(tmp_path, s3):
    a = _pc(tmp_path, s3, "a")  # empty bucket, no local DB files
    hint = ("No local database yet. Start once with --sync-offline so the app creates it, "
            "then start again with sync.")
    with pytest.raises(SyncStop) as err:
        a.start()
    assert str(err.value) == hint
    assert _lock(s3) is None
    b = _pc(tmp_path, s3, "b", "B")
    b.start()
    b.push()
    with pytest.raises(SyncStop) as err:
        a.start(use_local=True)
    assert str(err.value) == hint


def test_lock_held_without_details_names_another_pc(tmp_path, s3, monkeypatch):
    from eve_online_industry_tracker.infrastructure.sync.store import LockHeld

    a = _pc(tmp_path, s3, "a", "A1")
    monkeypatch.setattr(a.store, "claim_lock", lambda *args: (_ for _ in ()).throw(LockHeld({})))
    with pytest.raises(SyncStop) as err:
        a.start()
    assert str(err.value).startswith("Sync lock held by another PC since unknown time. ")
    assert str(LockHeld({})) == "Sync lock held by another PC"


def test_ctrl_c_during_start_releases_the_lock(tmp_path, s3, monkeypatch):
    a = _pc(tmp_path, s3, "a", "A1")

    def _interrupted(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(a.store, "upload", _interrupted)
    with pytest.raises(KeyboardInterrupt):
        a.start()
    assert _lock(s3) is None  # a later start, here or on another PC, isn't blocked


def test_build_session_quiets_the_aws_loggers(monkeypatch, tmp_path):
    import logging
    import sys
    import types
    from eve_online_industry_tracker.infrastructure.sync import session as session_mod

    fake_boto3 = types.SimpleNamespace(Session=lambda **kw: types.SimpleNamespace(client=lambda name: FakeS3()))
    monkeypatch.setitem(sys.modules, "boto3", fake_boto3)
    for name in ("boto3", "botocore", "s3transfer", "urllib3"):
        logging.getLogger(name).setLevel(logging.DEBUG)
    session_mod.build_session(SyncSettings("bucket", "pre", "eu-west-1", "p", tmp_path))
    assert all(logging.getLogger(n).level == logging.WARNING for n in ("boto3", "botocore", "s3transfer", "urllib3"))


def _s3_and_other_warnings():
    import warnings
    from urllib3.exceptions import InsecureRequestWarning

    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        from eve_online_industry_tracker.infrastructure.sync.session import quiet_truststore_false_alarm

        quiet_truststore_false_alarm()
        for host in ("bucket.s3.eu-west-1.amazonaws.com", "esi.evetech.net"):
            warnings.warn(f"Unverified HTTPS request is being made to host '{host}'. ...", InsecureRequestWarning)
    return [str(w.message).split("'")[1] for w in seen]


def test_truststore_false_alarm_hidden_only_for_aws(monkeypatch):
    import ssl

    fake = type("SSLContext", (), {"__module__": "truststore._api"})
    monkeypatch.setattr(ssl, "SSLContext", fake)
    monkeypatch.delenv("EIT_SSL_VERIFY", raising=False)
    assert _s3_and_other_warnings() == ["esi.evetech.net"]


def test_truststore_false_alarm_kept_without_truststore_or_with_verify_off(monkeypatch):
    import ssl

    monkeypatch.delenv("EIT_SSL_VERIFY", raising=False)
    monkeypatch.setattr(ssl, "SSLContext", type("SSLContext", (), {"__module__": "ssl"}))
    assert _s3_and_other_warnings() == ["bucket.s3.eu-west-1.amazonaws.com", "esi.evetech.net"]

    monkeypatch.setattr(ssl, "SSLContext", type("SSLContext", (), {"__module__": "truststore._api"}))
    monkeypatch.setenv("EIT_SSL_VERIFY", "0")
    assert _s3_and_other_warnings() == ["bucket.s3.eu-west-1.amazonaws.com", "esi.evetech.net"]


def test_esi_truststore_false_alarm_is_hidden_only_when_verification_is_enabled(monkeypatch):
    import ssl
    import warnings
    from urllib3.exceptions import InsecureRequestWarning
    from utils.requests_ssl import quiet_truststore_warning_for_host_pattern

    monkeypatch.setattr(ssl, "SSLContext", type("SSLContext", (), {"__module__": "truststore._api"}))

    def warned_hosts():
        with warnings.catch_warnings(record=True) as seen:
            warnings.simplefilter("always")
            quiet_truststore_warning_for_host_pattern(r"esi\.evetech\.net")
            for host in ("esi.evetech.net", "other.example"):
                warnings.warn(
                    f"Unverified HTTPS request is being made to host '{host}'.",
                    InsecureRequestWarning,
                )
        return [str(w.message).split("'")[1] for w in seen]

    monkeypatch.delenv("EIT_SSL_VERIFY", raising=False)
    assert warned_hosts() == ["other.example"]

    monkeypatch.setenv("EIT_SSL_VERIFY", "0")
    assert warned_hosts() == ["esi.evetech.net", "other.example"]


def test_the_esi_client_also_hides_the_false_alarm_for_eve_sso(monkeypatch):
    import ssl
    import warnings
    from urllib3.exceptions import InsecureRequestWarning
    from eve_online_industry_tracker.infrastructure.esi_client import TRUSTSTORE_QUIET_HOSTS
    from utils.requests_ssl import quiet_truststore_warning_for_host_pattern

    monkeypatch.setattr(ssl, "SSLContext", type("SSLContext", (), {"__module__": "truststore._api"}))
    monkeypatch.delenv("EIT_SSL_VERIFY", raising=False)
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter("always")
        quiet_truststore_warning_for_host_pattern(TRUSTSTORE_QUIET_HOSTS)
        for host in ("esi.evetech.net", "login.eveonline.com", "login.eveonline.com.evil.example"):
            warnings.warn(f"Unverified HTTPS request is being made to host '{host}'.", InsecureRequestWarning)
    assert [str(w.message).split("'")[1] for w in seen] == ["login.eveonline.com.evil.example"]
