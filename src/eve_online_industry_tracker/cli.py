from __future__ import annotations

import argparse
import logging
import multiprocessing
import subprocess
import sys
import time
from pathlib import Path

import requests

# Inject macOS Keychain certificates into Python's ssl module so corporate proxies
# (e.g. Zscaler) work. Must run before any subprocess is spawned so child processes
# inherit the patched ssl module on fork, or re-inject themselves on spawn.
try:
    import truststore
    truststore.inject_into_ssl()
except ImportError:
    pass

from flask_app.app import create_app
from flask_app.restart import RESTART_EXIT_CODE
from flask_app.bootstrap import start_background_initialization
from flask_app.settings import (
    flask_debug,
    flask_host,
    flask_port,
    health_poll_timeout_seconds,
    health_request_timeout_seconds,
    refresh_metadata_on_startup,
)
from config.paths import app_secret_path
from utils.app_init import load_config
from utils.logging_setup import configure_logging


def run_flask() -> None:
    # Re-inject here: multiprocessing 'spawn' starts a fresh interpreter that
    # does not inherit the parent's patched ssl module.
    try:
        import truststore
        truststore.inject_into_ssl()
    except ImportError:
        pass

    app = create_app()
    start_background_initialization(app_state=app.extensions.get("app_state"), refresh_metadata=refresh_metadata_on_startup())
    app.run(host=flask_host(), port=flask_port(), debug=flask_debug(), use_reloader=False)


#: Streamlit that exits within this many seconds of launch counts as a failed start.
STREAMLIT_QUICK_EXIT_WINDOW_SECONDS = 30
#: Give up (and shut Flask down) after this many consecutive failed starts.
STREAMLIT_MAX_CONSECUTIVE_FAILURES = 5


def run_streamlit() -> subprocess.Popen:
    # The running interpreter's Streamlit, not whatever `streamlit` is first on PATH.
    return subprocess.Popen([sys.executable, "-m", "streamlit", "run", "streamlit_app.py",
                             "--server.showEmailPrompt=false"])


def wait_for_flask_ready(flask_proc: multiprocessing.Process | None = None, timeout: int = 120) -> bool:
    start = time.time()
    while time.time() - start < timeout:
        if flask_proc is not None and not flask_proc.is_alive():
            raise RuntimeError(f"Flask process exited early (exitcode={flask_proc.exitcode}).")

        try:
            r = requests.get(
                f"http://{flask_host()}:{flask_port()}/health",
                timeout=health_request_timeout_seconds(),
            )

            if r.status_code == 200:
                payload = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
                if payload.get("status") == "OK":
                    logging.info("Flask is ready!")
                    return True
            elif r.status_code == 503:
                try:
                    init_state = str(r.json().get("init_state", "unknown"))
                except Exception:
                    init_state = "unknown (503)"
                # A failed init never recovers: stop now, the error is logged just above.
                if init_state.startswith("Initialization Failed"):
                    raise RuntimeError(f"Flask {init_state}; see the error above.")
                logging.info("Flask not ready yet: %s", init_state)
        except requests.RequestException as e:
            logging.debug("Flask not reachable yet: %s", e)

        time.sleep(1)

    raise RuntimeError("Flask did not become ready in time.")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="eve-online-industry-tracker",
        description="Runs the EVE Online Industry Tracker (Flask API + Streamlit UI).",
    )

    parser.add_argument(
        "--log-level",
        default="DEBUG",
        help="Python logging level (default: %(default)s)",
    )

    parser.add_argument(
        "--no-streamlit",
        action="store_true",
        help="Run only the Flask API (do not start Streamlit).",
    )

    parser.add_argument(
        "--health-timeout-seconds",
        type=int,
        default=None,
        help="Override health polling timeout while waiting for Flask readiness.",
    )

    parser.add_argument(
        "--take-over",
        action="store_true",
        help="Take the sync lock from another PC and continue from the last upload.",
    )
    choice = parser.add_mutually_exclusive_group()
    choice.add_argument(
        "--sync-use-local",
        action="store_true",
        help="Upload this PC's data as the new shared copy (overwrites the last upload).",
    )
    choice.add_argument(
        "--sync-use-remote",
        action="store_true",
        help="Replace this PC's data with the last upload (the old files stay as .before-sync).",
    )
    parser.add_argument(
        "--sync-offline",
        action="store_true",
        help="Start without sync and without the lock; the next sync start uploads this PC's data, "
             "or asks if another PC uploaded since.",
    )

    return parser


def _start_sync(args: argparse.Namespace):
    """Pull before Flask starts. Returns the session to push on stop, or None without sync."""
    # Lazy: the session module imports botocore, and a launch without sync must not.
    from eve_online_industry_tracker.infrastructure.sync.settings import SyncSettings, SyncState

    if not Path(app_secret_path()).exists():
        return None  # Flask init creates the placeholder secret.json and reports it once
    try:
        cfg = load_config().all()
    except Exception:
        return None  # Flask init reports the config error, as before sync existed
    try:
        settings = SyncSettings.from_config(cfg)
    except Exception as e:  # a sync block that is present but invalid
        logging.error(f"Sync settings could not be loaded: {e}")
        sys.exit(1)

    if settings is None:
        # A run without sync writes to the databases, so the next sync start must ask.
        db_dir = Path(cfg["app"]["database_path"])
        try:
            state = SyncState.load(db_dir)
        except (ValueError, KeyError, TypeError, OSError):
            state = None  # corrupt marker: the next sync start asks anyway
        if state and state.clean:
            SyncState(state.generation, False).save(db_dir)
        return None

    from botocore.exceptions import BotoCoreError, ClientError

    from eve_online_industry_tracker.infrastructure.sync.session import SyncSession, SyncStop, build_session

    if args.sync_offline:
        SyncSession(settings, None, pc_name="").offline()
        logging.warning(
            "Starting without sync (--sync-offline). The next sync start uploads this PC's data, "
            "or asks if another PC uploaded since."
        )
        return None

    try:
        session = build_session(settings)
        session.start(take_over=args.take_over, use_local=args.sync_use_local, use_remote=args.sync_use_remote)
    except SyncStop as stop:
        logging.error(str(stop))
        sys.exit(1)
    except KeyboardInterrupt:
        logging.error(
            "Sync start interrupted; the lock was released. If the next start says "
            "\"Local data differs\", start once with --sync-use-local."
        )
        sys.exit(1)
    except (BotoCoreError, ClientError) as e:
        logging.error(
            f"Sync could not reach AWS: {e}. Check the network and the AWS profile, "
            "or start with --sync-offline to run without sync."
        )
        sys.exit(1)
    return session


def _final_push(session) -> None:
    # Only after Flask and Streamlit stopped, so nothing writes during the snapshot.
    from eve_online_industry_tracker.infrastructure.sync.session import SyncStop

    try:
        session.push()
    except SyncStop as stop:
        logging.error(str(stop))
    except KeyboardInterrupt:
        logging.error("Upload interrupted; the lock stays. Next start on this PC will retry.")
    except Exception:
        logging.error("Upload failed; the lock stays. Next start on this PC will retry.", exc_info=True)


def main(argv: list[str] | None = None) -> None:
    parser = _build_parser()
    args = parser.parse_args(argv)

    configure_logging(default_level=str(args.log_level).upper())

    sync_session = _start_sync(args)

    flask_proc: multiprocessing.Process | None = None
    streamlit_proc: subprocess.Popen | None = None

    try:
        logging.info("Starting Flask app...")
        flask_proc = multiprocessing.Process(target=run_flask)
        flask_proc.start()

        logging.info("Waiting for Flask to become ready...")
        wait_timeout = args.health_timeout_seconds or health_poll_timeout_seconds()
        wait_for_flask_ready(flask_proc=flask_proc, timeout=wait_timeout)

        if not args.no_streamlit:
            logging.info("Starting Streamlit app...")
            streamlit_proc = run_streamlit()

        flask_restart_delay = 0
        max_restart_delay = 30
        max_consecutive_failures = 10
        consecutive_failures = 0
        streamlit_launched_at = time.monotonic()
        streamlit_failures = 0

        while True:
            time.sleep(5)

            if not flask_proc.is_alive():
                if flask_proc.exitcode == RESTART_EXIT_CODE:
                    logging.info("Flask restarting to load character changes...")
                else:
                    consecutive_failures += 1
                    if consecutive_failures > max_consecutive_failures:
                        logging.error(
                            "Flask has crashed %d times consecutively. Giving up.",
                            consecutive_failures - 1,
                        )
                        raise RuntimeError("Flask exceeded maximum consecutive restart attempts.")

                    flask_restart_delay = min(2 ** consecutive_failures, max_restart_delay)
                    logging.warning(
                        "Flask process died unexpectedly (attempt %d/%d). "
                        "Restarting in %ds...",
                        consecutive_failures,
                        max_consecutive_failures,
                        flask_restart_delay,
                    )
                    time.sleep(flask_restart_delay)

                flask_proc = multiprocessing.Process(target=run_flask)
                flask_proc.start()
                logging.info("Waiting for Flask to become ready...")
                try:
                    wait_for_flask_ready(flask_proc=flask_proc, timeout=wait_timeout)
                    consecutive_failures = 0  # Reset on successful start
                except RuntimeError:
                    logging.error("Flask failed to become ready after restart.")
                    continue

            if args.no_streamlit or streamlit_proc is None:
                continue

            if streamlit_proc.poll() is not None:
                if time.monotonic() - streamlit_launched_at < STREAMLIT_QUICK_EXIT_WINDOW_SECONDS:
                    streamlit_failures += 1
                else:
                    streamlit_failures = 0
                if streamlit_failures >= STREAMLIT_MAX_CONSECUTIVE_FAILURES:
                    raise RuntimeError(
                        f"Streamlit exited {streamlit_failures} times in a row right after launch. Giving up."
                    )
                logging.warning("Streamlit process died. Restarting...")
                streamlit_proc = run_streamlit()
                streamlit_launched_at = time.monotonic()

    except KeyboardInterrupt:
        logging.info("Interrupt received, shutting down...")

        try:
            requests.post(f"http://{flask_host()}:{flask_port()}/shutdown", timeout=0.5)
            logging.info("Flask shutdown signal sent.")
        except Exception as e:
            logging.warning(f"Could not shutdown Flask gracefully: {e}")

        if flask_proc and flask_proc.is_alive():
            logging.info("Terminating Flask process...")
            flask_proc.terminate()
            flask_proc.join(timeout=5)
            if flask_proc.is_alive():
                logging.warning("Flask did not terminate, killing...")
                flask_proc.kill()

        if streamlit_proc and streamlit_proc.poll() is None:
            logging.info("Terminating Streamlit process...")
            streamlit_proc.terminate()
            try:
                streamlit_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                logging.warning("Streamlit did not terminate, killing...")
                streamlit_proc.kill()

        if sync_session is not None:
            _final_push(sync_session)

        logging.info("Shutdown complete.")

    except Exception as e:
        logging.error(f"Unexpected error: {e}", exc_info=True)
        if flask_proc and flask_proc.is_alive():
            flask_proc.terminate()
            flask_proc.join(timeout=5)
            if flask_proc.is_alive():
                flask_proc.kill()
        if streamlit_proc and streamlit_proc.poll() is None:
            streamlit_proc.terminate()
        if sync_session is not None:
            logging.warning(
                "The sync lock stays on this PC; the next start here continues, another PC needs --take-over."
            )
        # Giving up on Flask or Streamlit is a failure: exit non-zero so a
        # supervisor or shell sees it. Ctrl+C above still exits 0.
        sys.exit(1)


if __name__ == "__main__":
    main()
