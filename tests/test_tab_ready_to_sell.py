from __future__ import annotations

from streamlit_ui.components.daily_planner.tab_ready_to_sell import ready_to_sell_rows


def test_rows_show_both_exits_and_unknowns_with_their_reason():
    payload = {"rows": [
        {"type_id": 34, "type_name": "Tritanium", "status": "in Market", "units": 5, "unit_cost": 100.0,
         "cost_unknown_reason": None,
         "buy": {"units": 3, "floor_price": 150.0, "profit": 142.5, "unknown_reason": None},
         "sell": {"units": 2, "advised_price": 210.0, "est_days": 2.5, "isk_per_day": 400.0,
                  "net_margin_pct": 12.0, "unknown_reason": None}},
        {"type_id": 77, "type_name": None, "status": "to deliver", "units": 4, "unit_cost": None,
         "cost_unknown_reason": "job has no unit_build_cost",
         "buy": {"units": 0, "floor_price": None, "profit": None, "unknown_reason": "cost unknown: x"},
         "sell": {"units": 4, "advised_price": None, "est_days": None, "isk_per_day": None,
                  "net_margin_pct": None, "unknown_reason": "hub sell price unknown"}},
    ]}
    known, unknown = ready_to_sell_rows(payload)
    assert known == {"Type": "Tritanium", "Status": "in Market", "Units": 5, "Cost/unit": 100.0,
                     "To buy orders": 3, "Lowest buy price": 150.0, "Buy profit": 142.5, "Sell order units": 2,
                     "Advised price": 210.0, "Est. days": 2.5, "ISK/day": 400.0, "Note": ""}
    assert unknown["Type"] == "type 77" and unknown["Cost/unit"] is None and unknown["Buy profit"] is None
    assert unknown["Note"] == "cost unknown: job has no unit_build_cost; sell order unknown: hub sell price unknown"


def test_note_carries_fee_and_name_notes():
    (row,) = ready_to_sell_rows({"rows": [
        {"type_id": 77, "type_name": "type 77", "name_unknown": True, "fees_note": "fees assumed: x",
         "status": "to deliver", "units": 1, "unit_cost": 5.0, "buy": {}, "sell": {}}]})
    assert row["Note"] == "type name unknown; fees assumed: x"
