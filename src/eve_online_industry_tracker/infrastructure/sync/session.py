import gzip
import hashlib
import logging
import os
import socket
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from .settings import SyncSettings, SyncState, pc_id
from .snapshot import Snapshot, make_snapshot, stage_snapshot, swap_in
from .store import LockHeld, LockLost, S3Store

DB_NAMES = ("eve_app.db", "eve_oauth.db")


class SyncStop(Exception):
    """A user-facing reason not to start (or not to push). The launcher prints it and exits 1."""


def _gunzip_sha256(gz_path: Path) -> str:
    digest = hashlib.sha256()
    with gzip.open(gz_path, "rb") as gz:
        for chunk in iter(lambda: gz.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


class SyncSession:
    def __init__(self, settings: SyncSettings, store: S3Store, *, pc_name: str):
        self.settings = settings
        self.store = store
        self.pc_name = pc_name
        self.db_dir = Path(settings.db_dir)
        self.pc_id = pc_id(self.db_dir)
        self.etag: str | None = None
        self.since: str | None = None

    def _state(self) -> SyncState | None:
        try:
            return SyncState.load(self.db_dir)
        except (ValueError, KeyError, TypeError, OSError):
            return None  # corrupt marker: treat as unknown, so start asks

    def _snapshots(self, out_dir: str) -> dict[str, Snapshot]:
        snaps = {}
        for name in DB_NAMES:
            size = (self.db_dir / name).stat().st_size if (self.db_dir / name).is_file() else 0
            logging.info(f"Sync: snapshot of {name} ({size // 2**20} MB)...")
            snaps[name] = make_snapshot(self.db_dir / name, Path(out_dir))
        return snaps

    def _push_local(self, generation: int) -> None:
        if not all((self.db_dir / name).is_file() for name in DB_NAMES):
            raise SyncStop(
                "No local database yet. Start once with --sync-offline so the app creates it, "
                "then start again with sync."
            )
        with tempfile.TemporaryDirectory(dir=self.db_dir) as tmp:
            self.store.upload(self._snapshots(tmp), generation=generation, pc_name=self.pc_name)
        SyncState(generation, False).save(self.db_dir)

    def _pull(self, manifest: dict) -> None:
        state = self._state()
        with tempfile.TemporaryDirectory(dir=self.db_dir) as tmp:
            downloads = {name: self.store.download(name, Path(tmp) / f"{name}.gz", manifest) for name in DB_NAMES}
            # Verify both before replacing either, so a bad download leaves local untouched.
            for name, gz_path in downloads.items():
                if _gunzip_sha256(gz_path) != manifest["files"][name]["sha256"]:
                    raise SyncStop(f"Downloaded {name} does not match the upload (sha256); nothing was replaced.")
            staged = {}
            try:  # stage both before swapping either, so a failure here leaves both local DBs as they were
                for name, gz_path in downloads.items():
                    staged[name] = stage_snapshot(gz_path, self.db_dir / name)
            except BaseException:
                for incoming in staged.values():
                    incoming.unlink(missing_ok=True)
                raise
        for name, incoming in staged.items():
            target = self.db_dir / name
            # Not clean with an undo copy already there: an earlier pull was cut short, keep the original.
            keep = not (Path(f"{target}.before-sync").exists() and not (state and state.clean))
            swap_in(incoming, target, keep_before=keep)
        SyncState(manifest["generation"], True).save(self.db_dir)

    def start(self, *, take_over: bool = False, use_local: bool = False, use_remote: bool = False) -> None:
        logging.info("Sync: claiming the lock...")
        try:
            self.etag = self.store.claim_lock(self.pc_id, self.pc_name)
        except LockHeld as held:
            lock = held.lock
            if lock.get("holder") != self.pc_id and not take_over:
                m = self.store.manifest() or {}
                holder, since = lock.get("pc_name") or "another PC", lock.get("since") or "unknown time"
                raise SyncStop(
                    f"Sync lock held by {holder} since {since}. Stop the app there, "
                    f"or start with --take-over to continue from the last upload "
                    f"(generation {m.get('generation', 0)}, {m.get('uploaded_at', 'never')})."
                )
            self.etag = self.store.take_over(self.pc_id, self.pc_name)
        # shortcut: close to the store's own timestamp, only rewritten into lock.json right before release.
        self.since = datetime.now(timezone.utc).isoformat(timespec="seconds")
        try:
            manifest = self.store.manifest()
            state = self._state()
            if manifest is None:
                self._push_local(1)
            else:
                remote = manifest["generation"]
                local = state.generation if state else None
                if use_local:
                    self._push_local(remote + 1)
                elif use_remote or (state and state.clean and remote > local):
                    self._pull(manifest)
                elif state and remote == local:
                    pass  # dirty after a crash or offline run: keep local, the next push uploads it
                else:
                    raise SyncStop(
                        f"Local data differs from the last upload (local generation "
                        f"{'none' if local is None else local}, remote {remote}). Start with --sync-use-local "
                        "to upload this PC's data, or --sync-use-remote to replace it with the upload."
                    )
        except BaseException:  # incl. Ctrl+C: never leave the lock behind after a failed start
            if not take_over:
                self.store.release()
            raise
        self.offline()  # mark dirty: this PC is about to write
        logging.info(f"Sync: ready (generation {self._state().generation}).")

    def push(self) -> None:
        try:
            self.etag = self.store.check_lock(self.etag, self.pc_id, self.pc_name, self.since)
        except LockLost as lost:
            lock = lost.lock or {}
            raise SyncStop(
                f"Sync lock was taken over by {lock.get('pc_name', 'another PC')} at {lock.get('since', 'unknown')}. "
                "Nothing was uploaded, so the two PCs don't overwrite each other's data. "
                "This session's data stays on this PC."
            ) from lost
        manifest = self.store.manifest() or {}
        generation = manifest.get("generation", 0)
        with tempfile.TemporaryDirectory(dir=self.db_dir) as tmp:
            snaps = self._snapshots(tmp)
            remote_files = manifest.get("files", {})
            if any(remote_files.get(name, {}).get("sha256") != s.sha256 for name, s in snaps.items()):
                generation += 1
                self.store.upload(snaps, generation=generation, pc_name=self.pc_name)
        SyncState(generation, True).save(self.db_dir)
        self.store.release()
        logging.info(f"Sync: generation {generation} is the shared copy; lock released.")
        for name in DB_NAMES:  # the undo step lasts until the next successful push
            for suffix in ("", "-wal", "-shm"):
                (self.db_dir / f"{name}.before-sync{suffix}").unlink(missing_ok=True)

    def offline(self) -> None:
        state = self._state()
        SyncState(state.generation if state else 0, False).save(self.db_dir)


def quiet_truststore_false_alarm() -> None:
    """Hide urllib3's InsecureRequestWarning for S3 hosts, but only while truststore verifies.

    truststore checks the certificate itself (macOS keychain, Windows store) and hands urllib3 a
    context that formally says CERT_NONE, so urllib3 warns although the request is verified
    (expired and self-signed certificates are rejected). Kept when verification is really off
    (EIT_SSL_VERIFY=0) or truststore isn't active, and for every non-AWS host.
    """
    import ssl
    import warnings

    from urllib3.exceptions import InsecureRequestWarning

    if not ssl.SSLContext.__module__.startswith("truststore"):
        return
    if str(os.getenv("EIT_SSL_VERIFY") or "").strip().lower() in {"0", "false", "no", "off"}:
        return
    warnings.filterwarnings(
        "ignore",
        message=r"Unverified HTTPS request is being made to host '[^']*\.amazonaws\.com'",
        category=InsecureRequestWarning,
    )


def build_session(settings: SyncSettings) -> SyncSession:
    import boto3  # only when sync is enabled

    quiet_truststore_false_alarm()

    # Their DEBUG output is every HTTP request (and the role ARN); the app's default level is DEBUG.
    for name in ("boto3", "botocore", "s3transfer", "urllib3"):
        logging.getLogger(name).setLevel(logging.WARNING)

    client = boto3.Session(profile_name=settings.aws_profile, region_name=settings.region).client("s3")
    return SyncSession(settings, S3Store(client, settings.bucket, settings.prefix), pc_name=socket.gethostname())
