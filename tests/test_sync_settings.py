from pathlib import Path

import pytest

from eve_online_industry_tracker.infrastructure.sync.settings import SyncSettings, SyncState, pc_id


def _cfg(tmp_path, **sync):
    return {"app": {"database_path": str(tmp_path)}, "sync": sync}


def test_no_sync_block_returns_none(tmp_path):
    assert SyncSettings.from_config({"app": {"database_path": str(tmp_path)}}) is None


def test_disabled_returns_none(tmp_path):
    assert SyncSettings.from_config(_cfg(tmp_path, enabled=False, bucket="b")) is None


@pytest.mark.parametrize("missing", ["bucket", "region", "aws_profile"])
def test_missing_bucket_raises_naming_it(tmp_path, missing):
    sync = {"enabled": True, "bucket": "b", "region": "r", "aws_profile": "p"}
    del sync[missing]
    with pytest.raises(ValueError, match=missing):
        SyncSettings.from_config(_cfg(tmp_path, **sync))


def test_prefix_defaults(tmp_path):
    s = SyncSettings.from_config(_cfg(tmp_path, enabled=True, bucket="b", region="r", aws_profile="p"))
    assert s == SyncSettings("b", "eve-industry-tracker", "r", "p", Path(tmp_path))
    s = SyncSettings.from_config(_cfg(tmp_path, enabled=True, bucket="b", region="r", aws_profile="p", prefix="x"))
    assert s.prefix == "x"


def test_pc_id_is_stable_and_created_once(tmp_path):
    first = pc_id(tmp_path)
    assert len(first) == 32
    assert pc_id(tmp_path) == first
    assert (tmp_path / "sync_pc_id").read_text().strip() == first


def test_state_roundtrip_and_missing_is_none(tmp_path):
    assert SyncState.load(tmp_path) is None
    SyncState(generation=3, clean=True).save(tmp_path)
    assert SyncState.load(tmp_path) == SyncState(3, True)
    assert not list(tmp_path.glob("*.tmp"))


def test_empty_pc_id_file_is_regenerated(tmp_path):
    (tmp_path / "sync_pc_id").write_text("  \n")
    value = pc_id(tmp_path)
    assert len(value) == 32
    assert (tmp_path / "sync_pc_id").read_text().strip() == value
