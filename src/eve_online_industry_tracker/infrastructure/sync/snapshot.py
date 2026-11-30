import gzip
import hashlib
import os
import shutil
import sqlite3
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Snapshot:
    path: Path
    sha256: str
    bytes: int


def make_snapshot(db_path: Path, out_dir: Path) -> Snapshot:
    db_path, out_dir = Path(db_path), Path(out_dir)
    tmp = out_dir / f"{db_path.name}.backup"
    gz_path = out_dir / f"{db_path.name}.gz"
    # backup() gives a consistent copy even while the app has the DB and its WAL open.
    src, dst = sqlite3.connect(db_path), sqlite3.connect(tmp)
    try:
        src.backup(dst)
    finally:
        dst.close()
        src.close()
    try:
        digest = hashlib.sha256()
        with open(tmp, "rb") as raw, gzip.open(gz_path, "wb") as gz:
            for chunk in iter(lambda: raw.read(1 << 20), b""):
                digest.update(chunk)
                gz.write(chunk)
        return Snapshot(path=gz_path, sha256=digest.hexdigest(), bytes=tmp.stat().st_size)
    finally:
        tmp.unlink(missing_ok=True)


def restore_snapshot(gz_path: Path, target: Path, *, keep_before: bool = True) -> None:
    target = Path(target)
    incoming = target.with_suffix(".db.incoming")
    with gzip.open(gz_path, "rb") as gz, open(incoming, "wb") as out:
        shutil.copyfileobj(gz, out, 1 << 20)
    for suffix in ("-wal", "-shm"):
        Path(f"{target}{suffix}").unlink(missing_ok=True)
    if keep_before and target.exists():
        os.replace(target, f"{target}.before-sync")
    os.replace(incoming, target)
