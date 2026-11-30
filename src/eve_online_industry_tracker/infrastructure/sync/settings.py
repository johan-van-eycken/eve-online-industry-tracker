import json
import os
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path


@dataclass(frozen=True)
class SyncSettings:
    bucket: str
    prefix: str
    region: str
    aws_profile: str
    db_dir: Path

    @classmethod
    def from_config(cls, cfg: dict) -> "SyncSettings | None":
        sync = cfg.get("sync")
        if not sync or not sync.get("enabled"):
            return None
        for key in ("bucket", "region", "aws_profile"):
            if not sync.get(key):
                raise ValueError(f"sync.{key} is missing in the sync settings")
        return cls(
            bucket=sync["bucket"],
            prefix=sync.get("prefix") or "eve-industry-tracker",
            region=sync["region"],
            aws_profile=sync["aws_profile"],
            db_dir=Path(cfg["app"]["database_path"]),
        )


def pc_id(db_dir: Path) -> str:
    path = Path(db_dir) / "sync_pc_id"
    if path.exists() and (value := path.read_text().strip()):
        return value
    value = uuid.uuid4().hex
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(value)
    return value


@dataclass
class SyncState:
    generation: int = 0
    clean: bool = False

    @classmethod
    def load(cls, db_dir: Path) -> "SyncState | None":
        path = Path(db_dir) / "sync_state.json"
        if not path.exists():
            return None
        data = json.loads(path.read_text())
        return cls(generation=int(data["generation"]), clean=bool(data["clean"]))

    def save(self, db_dir: Path) -> None:
        path = Path(db_dir) / "sync_state.json"
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(asdict(self)))
        os.replace(tmp, path)
