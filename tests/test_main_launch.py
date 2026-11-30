import sys

import pytest

from eve_online_industry_tracker import cli as main
from eve_online_industry_tracker.infrastructure.sync.settings import SyncState


class _Cfg:
    def __init__(self, cfg):
        self.cfg = cfg

    def all(self):
        return self.cfg


@pytest.fixture(autouse=True)
def _no_real_config(monkeypatch, tmp_path):
    # Never read the real config/secret.json: every launch here sees a config without sync.
    monkeypatch.setattr(main, "load_config", lambda: _Cfg({"app": {"database_path": str(tmp_path)}}))
    (tmp_path / "secret.json").write_text("{}")
    monkeypatch.setenv("APP_SECRET_PATH", str(tmp_path / "secret.json"))


class _FakeFlask:
    def __init__(self, stops_on_terminate=True):
        self.stops_on_terminate = stops_on_terminate
        self.terminated = False
        self.killed = False
        self._alive = True
        self.exitcode = None

    def is_alive(self):
        return self._alive

    def terminate(self):
        self.terminated = True
        self._alive = not self.stops_on_terminate

    def join(self, timeout=None):
        pass

    def kill(self):
        self.killed = True
        self._alive = False


def test_run_streamlit_uses_running_interpreter(monkeypatch):
    calls = []
    monkeypatch.setattr(main.subprocess, "Popen", lambda argv, **kw: calls.append(argv) or object())
    main.run_streamlit()
    assert calls == [[sys.executable, "-m", "streamlit", "run", "streamlit_app.py",
                      "--server.showEmailPrompt=false"]]


def test_wait_for_flask_ready_stops_on_failed_init(monkeypatch):
    class _Resp:
        status_code = 503
        headers = {"content-type": "application/json"}
        def json(self):
            return {"init_state": "Initialization Failed at step: Loading Config"}
    monkeypatch.setattr(main.requests, "get", lambda *a, **kw: _Resp())
    monkeypatch.setattr(main.time, "sleep", lambda s: pytest.fail("kept polling after a failed init"))
    with pytest.raises(RuntimeError, match="Loading Config"):
        main.wait_for_flask_ready(timeout=300)


def test_init_db_sde_names_a_missing_sde(tmp_path):
    from utils.app_init import init_db_sde
    missing = tmp_path / "eve_sde.db"
    cfg = type("C", (), {"all": lambda s: {"app": {"database_sde_uri": f"sqlite:///{missing}", "language": "en"}}})()
    with pytest.raises(FileNotFoundError, match="SDE not imported yet"):
        init_db_sde(cfg)
    assert not missing.exists()


def _patch_flask(monkeypatch, fake):
    monkeypatch.setattr(main, "configure_logging", lambda **kw: None)
    monkeypatch.setattr(main.multiprocessing, "Process", lambda target: type("P", (), {
        "start": lambda s: None, "is_alive": fake.is_alive, "terminate": fake.terminate,
        "join": fake.join, "kill": fake.kill,
        "exitcode": property(lambda s: fake.exitcode)})())
    monkeypatch.setattr(main, "wait_for_flask_ready", lambda **kw: True)


def test_flask_is_stopped_when_streamlit_fails_to_start(monkeypatch):
    fake = _FakeFlask()
    _patch_flask(monkeypatch, fake)

    def boom():
        raise FileNotFoundError("streamlit")

    monkeypatch.setattr(main, "run_streamlit", boom)
    with pytest.raises(SystemExit) as exc:
        main.main([])
    assert exc.value.code == 1
    assert fake.terminated


def test_flask_is_killed_when_terminate_does_not_stop_it(monkeypatch):
    fake = _FakeFlask(stops_on_terminate=False)
    _patch_flask(monkeypatch, fake)
    monkeypatch.setattr(main, "run_streamlit", lambda: (_ for _ in ()).throw(FileNotFoundError("streamlit")))
    with pytest.raises(SystemExit) as exc:
        main.main([])
    assert exc.value.code == 1
    assert fake.terminated and fake.killed


class _DeadStreamlit:
    def poll(self):
        return 1


def test_streamlit_relaunch_is_limited_and_flask_is_reaped(monkeypatch):
    fake = _FakeFlask()
    _patch_flask(monkeypatch, fake)
    monkeypatch.setattr(main.time, "sleep", lambda s: None)
    launches = []
    monkeypatch.setattr(main, "run_streamlit", lambda: launches.append(1) or _DeadStreamlit())
    with pytest.raises(SystemExit) as exc:
        main.main([])
    assert exc.value.code == 1
    # The first launch plus one relaunch per failure short of the limit.
    assert len(launches) == main.STREAMLIT_MAX_CONSECUTIVE_FAILURES
    assert fake.terminated


def test_slow_streamlit_exits_do_not_count_as_failures(monkeypatch):
    fake = _FakeFlask()
    _patch_flask(monkeypatch, fake)
    clock = {"t": 0.0}
    monkeypatch.setattr(main.time, "monotonic", lambda: clock.__setitem__("t", clock["t"] + 1000) or clock["t"])
    monkeypatch.setattr(main.time, "sleep", lambda s: None)
    launches = []

    def launch():
        launches.append(1)
        if len(launches) > 20:
            raise KeyboardInterrupt
        return _DeadStreamlit()

    monkeypatch.setattr(main, "run_streamlit", launch)
    # The KeyboardInterrupt path POSTs /shutdown to Flask's real port; never touch it.
    monkeypatch.setattr(main.requests, "post", lambda *a, **kw: None)
    main.main([])
    assert len(launches) > main.STREAMLIT_MAX_CONSECUTIVE_FAILURES


class _LiveStreamlit:
    def __init__(self):
        self.terminated = False

    def poll(self):
        return None if not self.terminated else 0

    def terminate(self):
        self.terminated = True


def test_giving_up_on_flask_exits_non_zero_after_cleanup(monkeypatch):
    fake = _FakeFlask()
    _patch_flask(monkeypatch, fake)
    fake._alive = False  # Flask dies on every check and never comes back
    ready_calls = []

    def ready(**kw):
        ready_calls.append(1)
        if len(ready_calls) > 1:
            raise RuntimeError("Flask failed to become ready")
        return True

    monkeypatch.setattr(main, "wait_for_flask_ready", ready)
    monkeypatch.setattr(main.time, "sleep", lambda s: None)
    streamlit = _LiveStreamlit()
    monkeypatch.setattr(main, "run_streamlit", lambda: streamlit)
    with pytest.raises(SystemExit) as exc:
        main.main([])
    assert exc.value.code == 1
    assert streamlit.terminated


def test_ctrl_c_shutdown_still_exits_normally(monkeypatch):
    fake = _FakeFlask()
    _patch_flask(monkeypatch, fake)
    monkeypatch.setattr(main, "run_streamlit", lambda: (_ for _ in ()).throw(KeyboardInterrupt()))
    monkeypatch.setattr(main.requests, "post", lambda *a, **kw: None)
    main.main([])  # returns: exit status 0
    assert fake.terminated


def _run_one_flask_exit(monkeypatch, exitcode):
    """Flask dies once with `exitcode`, the relaunch stays up, Ctrl+C ends the run."""
    fake = _FakeFlask()
    _patch_flask(monkeypatch, fake)
    fake._alive = False
    fake.exitcode = exitcode
    sleeps = []

    calls = []

    def ready(**kw):
        calls.append(1)
        fake._alive = len(calls) > 1  # first call is the initial launch
        return True

    def sleep(s):
        sleeps.append(s)
        if len(sleeps) >= 4:
            raise KeyboardInterrupt

    monkeypatch.setattr(main, "wait_for_flask_ready", ready)
    monkeypatch.setattr(main.time, "sleep", sleep)
    monkeypatch.setattr(main.requests, "post", lambda *a, **kw: None)
    main.main(["--no-streamlit"])
    return sleeps


def test_exit_75_restarts_without_backoff(monkeypatch):
    # Dead on the first poll, relaunched with no backoff sleep: only the 5 s polls.
    assert _run_one_flask_exit(monkeypatch, 75) == [5, 5, 5, 5]


def test_other_exit_still_backs_off(monkeypatch):
    assert _run_one_flask_exit(monkeypatch, 1)[:2] == [5, 2]


_SYNC_CFG = {"enabled": True, "bucket": "b", "region": "eu-west-1", "aws_profile": "p"}


def _sync_config(monkeypatch, tmp_path):
    monkeypatch.setattr(main, "load_config", lambda: _Cfg({"app": {"database_path": str(tmp_path)}, "sync": _SYNC_CFG}))


class _FakeSession:
    def __init__(self, events, push_error=None):
        self.events = events
        self.push_error = push_error

    def start(self, **kw):
        self.events.append(("start", kw))

    def push(self):
        self.events.append("push")
        if self.push_error:
            raise self.push_error


def _patch_session(monkeypatch, session):
    from eve_online_industry_tracker.infrastructure.sync import session as sync_session
    monkeypatch.setattr(sync_session, "build_session", lambda settings: session)


def _ctrl_c_after_flask(monkeypatch, fake, events):
    _patch_flask(monkeypatch, fake)
    monkeypatch.setattr(main, "run_streamlit", lambda: (_ for _ in ()).throw(KeyboardInterrupt()))
    monkeypatch.setattr(main.requests, "post", lambda *a, **kw: events.append("shutdown"))
    terminate = fake.terminate
    fake.terminate = lambda *a: events.append("flask stopped") or terminate()


def test_no_sync_config_launches_as_before(monkeypatch, tmp_path):
    fake, events = _FakeFlask(), []
    _ctrl_c_after_flask(monkeypatch, fake, events)
    main.main([])
    assert events == ["shutdown", "flask stopped"]
    assert not (tmp_path / "sync_state.json").exists()


def test_no_sync_config_marks_an_existing_sync_state_dirty(monkeypatch, tmp_path):
    SyncState(4, True).save(tmp_path)
    assert main._start_sync(main._build_parser().parse_args([])) is None
    assert SyncState.load(tmp_path) == SyncState(4, False)


def test_launch_without_sync_config_imports_no_boto(tmp_path):
    import subprocess
    code = (
        "import sys\n"
        "from eve_online_industry_tracker import cli\n"
        "cli.load_config = lambda: type('C', (), {'all': lambda s: {'app': {'database_path': sys.argv[1]}}})()\n"
        "assert cli._start_sync(cli._build_parser().parse_args([])) is None\n"
        "assert 'boto3' not in sys.modules, 'boto3 imported'\n"
        "assert 'botocore' not in sys.modules, 'botocore imported'\n"
    )
    subprocess.run([sys.executable, "-c", code, str(tmp_path)], check=True)


def test_sync_stop_exits_before_flask_starts(monkeypatch, tmp_path, caplog):
    from eve_online_industry_tracker.infrastructure.sync.session import SyncStop
    _sync_config(monkeypatch, tmp_path)

    class _Stops(_FakeSession):
        def start(self, **kw):
            raise SyncStop("Sync lock held by other since then.")

    _patch_session(monkeypatch, _Stops([]))
    monkeypatch.setattr(main, "configure_logging", lambda **kw: None)
    monkeypatch.setattr(main.multiprocessing, "Process", lambda target: pytest.fail("Flask started"))
    with pytest.raises(SystemExit) as exc:
        main.main(["--take-over"])
    assert exc.value.code == 1
    assert "Sync lock held by other since then." in caplog.text


def test_ctrl_c_during_sync_start_exits_cleanly(monkeypatch, tmp_path, caplog):
    _sync_config(monkeypatch, tmp_path)

    class _Interrupted(_FakeSession):
        def start(self, **kw):
            raise KeyboardInterrupt

    _patch_session(monkeypatch, _Interrupted([]))
    monkeypatch.setattr(main, "configure_logging", lambda **kw: None)
    monkeypatch.setattr(main.multiprocessing, "Process", lambda target: pytest.fail("Flask started"))
    with pytest.raises(SystemExit) as exc:
        main.main([])
    assert exc.value.code == 1
    assert "Sync start interrupted; the lock was released." in caplog.text


def test_aws_error_on_start_suggests_offline(monkeypatch, tmp_path, caplog):
    from botocore.exceptions import EndpointConnectionError
    _sync_config(monkeypatch, tmp_path)

    class _NoNetwork(_FakeSession):
        def start(self, **kw):
            raise EndpointConnectionError(endpoint_url="https://s3")

    _patch_session(monkeypatch, _NoNetwork([]))
    with pytest.raises(SystemExit) as exc:
        main._start_sync(main._build_parser().parse_args([]))
    assert exc.value.code == 1
    assert "--sync-offline" in caplog.text


def test_ctrl_c_runs_final_push_after_shutdown(monkeypatch, tmp_path):
    _sync_config(monkeypatch, tmp_path)
    fake, events = _FakeFlask(), []
    _patch_session(monkeypatch, _FakeSession(events))
    _ctrl_c_after_flask(monkeypatch, fake, events)
    main.main(["--sync-use-local"])
    assert events == [("start", {"take_over": False, "use_local": True, "use_remote": False}),
                      "shutdown", "flask stopped", "push"]


def test_ctrl_c_push_lock_lost_logs_and_uploads_nothing(monkeypatch, tmp_path, caplog):
    from eve_online_industry_tracker.infrastructure.sync.session import SyncStop
    _sync_config(monkeypatch, tmp_path)
    fake, events = _FakeFlask(), []
    _patch_session(monkeypatch, _FakeSession(events, SyncStop("Sync lock was taken over by b at t.")))
    _ctrl_c_after_flask(monkeypatch, fake, events)
    main.main([])  # still a normal exit
    assert events[-1] == "push"
    assert "Sync lock was taken over by b at t." in caplog.text
    assert "Upload failed" not in caplog.text


def test_ctrl_c_push_failure_keeps_the_lock_message(monkeypatch, tmp_path, caplog):
    _sync_config(monkeypatch, tmp_path)
    fake, events = _FakeFlask(), []
    _patch_session(monkeypatch, _FakeSession(events, OSError("disk")))
    _ctrl_c_after_flask(monkeypatch, fake, events)
    main.main([])
    assert "Upload failed; the lock stays. Next start on this PC will retry." in caplog.text


def test_unexpected_error_does_not_push(monkeypatch, tmp_path, caplog):
    _sync_config(monkeypatch, tmp_path)
    fake, events = _FakeFlask(), []
    _patch_session(monkeypatch, _FakeSession(events))
    _patch_flask(monkeypatch, fake)
    monkeypatch.setattr(main, "run_streamlit", lambda: (_ for _ in ()).throw(FileNotFoundError("streamlit")))
    with pytest.raises(SystemExit):
        main.main([])
    assert "push" not in events
    assert ("The sync lock stays on this PC; the next start here continues, another PC needs --take-over."
            in caplog.text)


def test_sync_offline_skips_aws(monkeypatch, tmp_path):
    _sync_config(monkeypatch, tmp_path)
    from eve_online_industry_tracker.infrastructure.sync import session as sync_session
    monkeypatch.setattr(sync_session, "build_session", lambda settings: pytest.fail("AWS used"))
    SyncState(2, True).save(tmp_path)
    assert main._start_sync(main._build_parser().parse_args(["--sync-offline"])) is None
    assert SyncState.load(tmp_path) == SyncState(2, False)


def test_use_local_and_use_remote_exclude_each_other():
    with pytest.raises(SystemExit):
        main._build_parser().parse_args(["--sync-use-local", "--sync-use-remote"])


def test_config_load_failure_leaves_it_to_flask_init(monkeypatch, caplog):
    fake, events = _FakeFlask(), []
    monkeypatch.setattr(main, "load_config", lambda: (_ for _ in ()).throw(RuntimeError("fill in secret.json")))
    _ctrl_c_after_flask(monkeypatch, fake, events)
    main.main([])
    assert "flask stopped" in events  # Flask was started
    assert "Sync settings" not in caplog.text


def test_missing_secret_file_leaves_it_to_flask_init(monkeypatch, tmp_path):
    monkeypatch.setenv("APP_SECRET_PATH", str(tmp_path / "missing.json"))
    monkeypatch.setattr(main, "load_config", lambda: pytest.fail("load_config called"))
    assert main._start_sync(main._build_parser().parse_args([])) is None


def test_invalid_sync_block_exits_before_flask(monkeypatch, tmp_path, caplog):
    monkeypatch.setattr(main, "load_config", lambda: _Cfg({"app": {"database_path": str(tmp_path)},
                                                           "sync": {"enabled": True}}))
    monkeypatch.setattr(main, "configure_logging", lambda **kw: None)
    monkeypatch.setattr(main.multiprocessing, "Process", lambda target: pytest.fail("Flask started"))
    with pytest.raises(SystemExit) as exc:
        main.main([])
    assert exc.value.code == 1
    assert "sync.bucket is missing" in caplog.text


def test_second_ctrl_c_during_push_logs_interrupted(monkeypatch, tmp_path, caplog):
    _sync_config(monkeypatch, tmp_path)
    fake, events = _FakeFlask(), []
    _patch_session(monkeypatch, _FakeSession(events, KeyboardInterrupt()))
    _ctrl_c_after_flask(monkeypatch, fake, events)
    main.main([])
    assert "Upload interrupted; the lock stays. Next start on this PC will retry." in caplog.text
    assert "Traceback" not in caplog.text


def test_exit_75_restart_with_sync_does_not_push(monkeypatch, tmp_path):
    _sync_config(monkeypatch, tmp_path)
    events = []
    _patch_session(monkeypatch, _FakeSession(events))
    monkeypatch.setattr(main, "_final_push", lambda s: events.append("push"))
    fake = _FakeFlask()
    _patch_flask(monkeypatch, fake)
    fake._alive, fake.exitcode = False, 75
    calls, sleeps = [], []

    def ready(**kw):
        calls.append(1)
        fake._alive = len(calls) > 1
        if len(calls) == 2:
            events.append("restarted")
        return True

    def sleep(s):
        sleeps.append(s)
        if len(sleeps) == 2:
            assert events[-1] == "restarted"  # the restart itself did not push
            raise KeyboardInterrupt

    monkeypatch.setattr(main, "wait_for_flask_ready", ready)
    monkeypatch.setattr(main.time, "sleep", sleep)
    monkeypatch.setattr(main.requests, "post", lambda *a, **kw: None)
    main.main(["--no-streamlit"])
    assert events.count("push") == 1 and events.index("restarted") < events.index("push")
