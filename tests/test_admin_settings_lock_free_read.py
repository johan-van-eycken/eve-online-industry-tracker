import json
import threading

from eve_online_industry_tracker.config.admin_settings import ADMIN_SETTINGS_SCHEMA, AdminSettingsManager


def _number_setting():
    for category, cat in ADMIN_SETTINGS_SCHEMA.items():
        for key, spec in cat["settings"].items():
            if spec.get("type") in ("int", "float", "number") and not spec.get("startup_critical"):
                return category, key, spec
    raise AssertionError("no number setting in the schema")


def test_a_read_does_not_wait_for_the_lock(tmp_path):
    """The builder's threads read settings constantly: one shared lock made them wait on each other."""
    category, key, spec = _number_setting()
    manager = AdminSettingsManager(tmp_path / "admin.json")
    done = []
    with manager._lock:
        reader = threading.Thread(target=lambda: done.append(manager.get(category, key)))
        reader.start()
        reader.join(timeout=2)
    assert done == [spec["default"]]


def test_fixing_an_invalid_value_is_read_back_at_once(tmp_path):
    category, key, spec = _number_setting()
    path = tmp_path / "admin.json"
    path.write_text(json.dumps({category: {key: "not a number"}}), encoding="utf-8")
    manager = AdminSettingsManager(path)
    assert manager.invalid()
    manager.set(category, key, spec["default"])
    assert manager.get(category, key) == spec["default"]
    assert manager.invalid() == {}
