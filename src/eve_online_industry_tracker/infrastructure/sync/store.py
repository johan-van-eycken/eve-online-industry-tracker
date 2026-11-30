import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from botocore.exceptions import ClientError

from .snapshot import Snapshot


class LockHeld(Exception):
    def __init__(self, lock: dict):
        super().__init__(f"Sync lock held by {lock.get('pc_name') or 'another PC'}")
        self.lock = lock


class LockLost(Exception):
    def __init__(self, lock: dict | None):
        super().__init__("Sync lock was taken over")
        self.lock = lock


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _code(err: ClientError) -> str:
    return str(err.response.get("Error", {}).get("Code", ""))


def _status(err: ClientError) -> int | None:
    return err.response.get("ResponseMetadata", {}).get("HTTPStatusCode")


def _precondition_failed(err: ClientError) -> bool:
    return _code(err) == "PreconditionFailed" or _status(err) == 412


def _conflict(err: ClientError) -> bool:
    return _code(err) == "ConditionalRequestConflict" or _status(err) == 409


def _missing(err: ClientError) -> bool:
    return _code(err) in ("NoSuchKey", "404") or _status(err) == 404


class S3Store:
    """Snapshots, manifest and lock under one bucket prefix. Takes a boto3 S3 client (or a fake)."""

    def __init__(self, client, bucket: str, prefix: str):
        self.client = client
        self.bucket = bucket
        self.prefix = prefix.strip("/")

    def _key(self, name: str) -> str:
        return f"{self.prefix}/{name}"

    def _get_json(self, name: str) -> dict | None:
        try:
            resp = self.client.get_object(Bucket=self.bucket, Key=self._key(name))
        except ClientError as err:
            if _missing(err):
                return None
            raise
        return json.loads(resp["Body"].read())

    def _put_lock(self, holder: str, pc_name: str, since: str, **condition) -> str:
        body = json.dumps({"holder": holder, "pc_name": pc_name, "since": since})
        resp = self.client.put_object(Bucket=self.bucket, Key=self._key("lock.json"), Body=body.encode(), **condition)
        return resp["ETag"]

    def manifest(self) -> dict | None:
        return self._get_json("manifest.json")

    def lock(self) -> dict | None:
        return self._get_json("lock.json")

    def upload(self, files: dict[str, Snapshot], *, generation: int, pc_name: str) -> dict:
        previous = self.manifest() or {}
        # Per-generation keys: an interrupted upload never touches the files the current manifest points at.
        keys = {name: self._key(f"snapshots/{generation}/{name}.gz") for name in files}
        for name, snap in files.items():
            logging.info(f"Uploading {name} ({snap.bytes // 2**20} MB)...")
            self.client.upload_file(str(snap.path), self.bucket, keys[name])
        # Manifest last: a half-finished push leaves the previous generation in force.
        manifest = {
            "generation": generation,
            "uploaded_at": _now(),
            "uploaded_by": pc_name,
            "files": {name: {"sha256": s.sha256, "bytes": s.bytes, "key": keys[name]} for name, s in files.items()},
        }
        self.client.put_object(Bucket=self.bucket, Key=self._key("manifest.json"), Body=json.dumps(manifest).encode())
        for name, entry in previous.get("files", {}).items():
            old = self._file_key(name, entry)
            if old in keys.values():
                continue
            try:
                self.client.delete_object(Bucket=self.bucket, Key=old)
            except Exception as err:  # the new generation is in force; a leftover only costs storage
                logging.warning(f"Could not delete the previous upload {old}: {err}")
        return manifest

    def _file_key(self, name: str, entry: dict) -> str:
        return entry.get("key") or self._key(f"snapshots/{name}.gz")  # manifests from before per-generation keys

    def download(self, name: str, dest: Path, manifest: dict) -> Path:
        self.client.download_file(self.bucket, self._file_key(name, manifest["files"][name]), str(dest))
        return Path(dest)

    def claim_lock(self, holder: str, pc_name: str) -> str:
        for attempt in range(2):
            try:
                return self._put_lock(holder, pc_name, _now(), IfNoneMatch="*")
            except ClientError as err:
                if not (_precondition_failed(err) or _conflict(err)):
                    raise
                lock = self.lock()
                if lock is not None or attempt == 1:
                    raise LockHeld(lock or {}) from err
                # The lock vanished between the failed put and the re-read: try once more.

    def check_lock(self, etag: str, holder: str, pc_name: str, since: str) -> str:
        try:
            return self._put_lock(holder, pc_name, since, IfMatch=etag)
        except ClientError as err:
            # S3 answers IfMatch on a missing key (or a delete marker) with 404, a stale ETag with 412.
            if _precondition_failed(err) or _missing(err):
                raise LockLost(self.lock()) from err
            raise

    def take_over(self, holder: str, pc_name: str) -> str:
        return self._put_lock(holder, pc_name, _now())

    def release(self) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=self._key("lock.json"))
