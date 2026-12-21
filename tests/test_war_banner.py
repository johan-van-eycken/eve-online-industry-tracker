"""Corporations page war helpers: countdown text, state colour, fuel to keep, ISK/m3 order, banners. Fake ids."""
from datetime import datetime, timedelta, timezone

import pytest

from streamlit_ui.state import war_banner
from streamlit_ui.state.war_banner import (
    countdown_text,
    fuel_burn_per_hour,
    fuel_to_keep,
    render_war_banners,
    structure_state_colour,
    top_assets_by_isk_per_m3,
    wars_table_rows,
)

NOW = datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc)
CORP, ALLIANCE = 98000001, 99000001


def _iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _war(war_id=1, *, started=NOW + timedelta(hours=16), finished=None, **extra):
    return {
        "war_id": war_id, "aggressor_corporation_id": 98000002, "aggressor_alliance_id": None, "aggressor_name": "Black Flag",
        "defender_corporation_id": CORP, "defender_alliance_id": None, "defender_name": "Us",
        "declared": _iso(NOW - timedelta(hours=8)), "started": _iso(started), "finished": finished and _iso(finished),
        "mutual": False, "allies_json": [], "aggressor_isk_destroyed": 5.0, "defender_isk_destroyed": 2.0, **extra,
    }


def _row(wars=(), reason=None, **extra):
    return {"corporation_id": CORP, "corporation_name": "Us Corp", "alliance_id": None, "wars": list(wars),
            "war_status_unknown_reason": reason, **extra}


class FakeSt:
    def __init__(self):
        self.calls = []

    def __getattr__(self, level):
        return lambda text: self.calls.append((level, text))


def test_countdown_text():
    assert countdown_text(NOW + timedelta(hours=16, minutes=5, seconds=30), NOW) == "in 16h 5m"
    assert countdown_text(NOW + timedelta(minutes=7), NOW) == "in 0h 7m"
    assert countdown_text(NOW - timedelta(minutes=1), NOW) == "now"
    assert countdown_text(None, NOW) == "N/A"


@pytest.mark.parametrize("state,colour", [
    ("shield_vulnerable", "green"), ("armor_reinforce", "orange"), ("hull_reinforce", "orange"),
    ("armor_vulnerable", "red"), ("hull_vulnerable", "red"), ("low_power", "red"), (None, "grey"), ("unanchored", "grey"),
])
def test_structure_state_colour(state, colour):
    assert structure_state_colour(state) == colour


def test_fuel_burn_and_keep():
    start = datetime(2026, 12, 21, 8, 12, 48, tzinfo=timezone.utc)
    expires = datetime(2027, 4, 3, 19, 0, tzinfo=timezone.utc)
    assert fuel_burn_per_hour(67047, expires, start) == pytest.approx(27.0, abs=0.01)
    assert fuel_to_keep(67047, expires, start, until=start + timedelta(hours=100)) == pytest.approx(2700.5, abs=1)
    assert fuel_burn_per_hour(0, expires, start) is None
    assert fuel_burn_per_hour(100, start - timedelta(hours=1), start) is None


def test_top_assets_by_isk_per_m3_orders_and_splits_blueprints():
    assets = [
        {"type_name": "Cheap bulky", "quantity": 10, "type_volume": 100.0, "type_average_price": 1000.0},
        {"type_name": "Dense", "quantity": 2, "type_volume": 1.0, "type_average_price": 500.0},
        {"type_name": "Mid", "quantity": 1, "type_volume": 10.0, "type_average_price": 800.0},
        {"type_name": "BP", "quantity": 3, "type_volume": 0.01, "type_average_price": 9e9, "type_category_id": 9},
    ]
    top, bp_count, bp_m3 = top_assets_by_isk_per_m3(assets, limit=2)
    assert [a["type_name"] for a in top] == ["Dense", "Mid"]
    assert (bp_count, bp_m3) == (3, pytest.approx(0.03))


def test_wars_table_rows_puts_ended_last_and_hides_war_page_for_notification_only():
    rows = wars_table_rows([_war(1, started=NOW - timedelta(days=9), finished=NOW - timedelta(days=1)), _war(-5)],
                           CORP, None, NOW)
    assert [r["Status"] for r in rows] == ["pending", "ended"]
    assert rows[0]["Opponent"] == "Black Flag" and rows[0]["Their role"] == "aggressor"
    assert rows[0]["Allies"] == "" and rows[0]["ISK destroyed (them / us)"] == ""


def test_unknown_status_renders_warning_not_error(monkeypatch):
    fake = FakeSt()
    monkeypatch.setattr(war_banner, "st", fake)
    render_war_banners(_row(reason="wars not checked yet"), now=NOW)
    assert [level for level, _ in fake.calls] == ["warning"]
    assert "War status unknown: wars not checked yet" in fake.calls[0][1]
    assert "the corporation's director character" in fake.calls[0][1]


def test_known_and_unknown_both_shown_and_no_war_shows_nothing(monkeypatch):
    fake = FakeSt()
    monkeypatch.setattr(war_banner, "st", fake)
    render_war_banners(_row([_war()], reason="x"), now=NOW)
    assert [level for level, _ in fake.calls] == ["error", "warning"]
    text = fake.calls[0][1]
    assert "AT WAR: Black Flag [aggressor] vs Us Corp" in text and "(in 16h 0m)" in text
    assert "legal targets" in text
    fake.calls.clear()
    render_war_banners(_row(), now=NOW)
    assert fake.calls == []
