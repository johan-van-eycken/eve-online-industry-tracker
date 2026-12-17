"""The planner decides on the same material prices its buy actions pay."""
from __future__ import annotations

import pytest

from eve_online_industry_tracker.application.daily_planner.material_reprice import reprice_at_planner_prices
from eve_online_industry_tracker.application.industry.market_enrichment import apply_profit_metrics

T1 = 47273
PART = 11399
DATACORE = 20410


def _row(*, t1_take=0, t1_price=28_000_000.0, invention=None, fees=1_000_000.0):
    """A 5-unit T2 batch: 5 T1 inputs + 82 parts, job fees 1M, net proceeds 5 × 36M."""
    lines = {
        str(T1): {"type_id": T1, "type_name": "Heavy Entropic Disintegrator I", "quantity": 5,
                  "take_quantity": t1_take, "buy_quantity": 5 - t1_take, "unit_price": t1_price,
                  "line_total": 5 * t1_price},
        str(PART): {"type_id": PART, "type_name": "Part", "quantity": 82, "take_quantity": 0,
                    "buy_quantity": 82, "unit_price": 18_000.0, "line_total": 82 * 18_000.0},
    }
    material = sum(l["line_total"] for l in lines.values())
    mj = {"runs": 5, "product_quantity_per_run": 1, "time_seconds": 36_000,
          "procurement_materials": lines, "materials": {k: dict(v) for k, v in lines.items()},
          "total_job_cost": fees}
    if invention is not None:
        mj["expected_invention_materials"] = invention
        inv = sum(l["quantity"] * l["unit_price"] for l in invention.values())
        mj["invention_material_cost"] = inv
        material += inv
    mj["material_cost"] = material
    mj["total_cost"] = material + fees
    row = {"type_id": 47918, "quantity": 5, "net_proceeds": 5 * 36_000_000.0,
           "gross_sale_value": 5 * 37_000_000.0, "manufacturing_job": mj}
    apply_profit_metrics(row)
    return row


def _price(spot=None, vwap=None):
    return {"spot_sell_price": spot, "vwap_5d": vwap}


def test_profit_metrics_from_total_cost():
    row = {"net_proceeds": 120.0, "manufacturing_job": {"total_cost": 100.0, "time_seconds": 3600}}
    apply_profit_metrics(row)
    assert row["profit_amount"] == pytest.approx(20.0)
    assert row["profit_margin_fraction"] == pytest.approx(20.0 / 120.0)
    assert row["isk_per_hour"] == pytest.approx(20.0)
    assert row["manufacturing_job"]["profit_amount"] == pytest.approx(20.0)


def test_bought_input_is_repriced_at_the_planner_price():
    row = _row()
    before = row["profit_amount"]
    reprice_at_planner_prices([row], {T1: _price(spot=37_800_000.0), PART: _price(spot=18_000.0)})
    mj = row["manufacturing_job"]
    assert mj["procurement_materials"][str(T1)]["unit_price"] == pytest.approx(37_800_000.0)
    assert mj["material_cost"] == pytest.approx(5 * 37_800_000.0 + 82 * 18_000.0)
    assert mj["total_cost"] == pytest.approx(mj["material_cost"] + 1_000_000.0)
    assert row["profit_amount"] == pytest.approx(before - 5 * 9_800_000.0)
    assert row["profit_margin_fraction"] < 0
    assert "overview_priced_inputs" not in mj


def test_vwap_wins_over_spot():
    row = _row()
    reprice_at_planner_prices([row], {T1: _price(spot=37_800_000.0, vwap=36_000_000.0), PART: _price(spot=18_000.0)})
    assert row["manufacturing_job"]["procurement_materials"][str(T1)]["unit_price"] == pytest.approx(36_000_000.0)


def test_same_price_changes_nothing():
    row = _row(t1_price=37_800_000.0)
    snapshot = {k: row[k] for k in ("profit_amount", "profit_margin_fraction", "isk_per_hour")}
    cost = row["manufacturing_job"]["total_cost"]
    reprice_at_planner_prices([row], {T1: _price(spot=37_800_000.0), PART: _price(spot=18_000.0)})
    assert row["manufacturing_job"]["total_cost"] == pytest.approx(cost)
    for key, value in snapshot.items():
        assert row[key] == pytest.approx(value)


def _split_row():
    """2 T1 from stock at an owned 10M, 3 bought at 28M: the overview's blended unit price is 20.8M."""
    row = _row()
    line = row["manufacturing_job"]["procurement_materials"][str(T1)]
    line.update(take_quantity=2, buy_quantity=3, buy_unit_price=28_000_000.0,
                unit_price=(2 * 10_000_000.0 + 3 * 28_000_000.0) / 5, line_total=2 * 10_000_000.0 + 3 * 28_000_000.0)
    mj = row["manufacturing_job"]
    mj["material_cost"] = line["line_total"] + 82 * 18_000.0
    mj["total_cost"] = mj["material_cost"] + 1_000_000.0
    apply_profit_metrics(row)
    return row


def test_stock_part_keeps_its_owned_cost():
    row = _split_row()
    reprice_at_planner_prices([row], {T1: _price(spot=37_800_000.0), PART: _price(spot=18_000.0)})
    line = row["manufacturing_job"]["procurement_materials"][str(T1)]
    assert line["line_total"] == pytest.approx(2 * 10_000_000.0 + 3 * 37_800_000.0)
    assert line["unit_price"] == pytest.approx(line["line_total"] / 5)
    assert line["buy_unit_price"] == pytest.approx(37_800_000.0)


def test_split_line_at_the_same_buy_price_changes_nothing():
    row = _split_row()
    cost = row["manufacturing_job"]["total_cost"]
    reprice_at_planner_prices([row], {T1: _price(spot=28_000_000.0), PART: _price(spot=18_000.0)})
    assert row["manufacturing_job"]["total_cost"] == pytest.approx(cost)


def test_split_line_without_its_buy_price_is_left_as_it_is():
    row = _split_row()
    del row["manufacturing_job"]["procurement_materials"][str(T1)]["buy_unit_price"]
    cost = row["manufacturing_job"]["total_cost"]
    reprice_at_planner_prices([row], {T1: _price(spot=37_800_000.0), PART: _price(spot=18_000.0)})
    assert row["manufacturing_job"]["total_cost"] == pytest.approx(cost)


def test_invention_inputs_from_stock_keep_their_owned_cost():
    invention = {str(DATACORE): {"type_id": DATACORE, "type_name": "Datacore", "quantity": 4, "take_quantity": 4,
                                 "buy_quantity": 0, "unit_price": 50.0}}
    row = _row(t1_price=37_800_000.0, invention=invention)
    cost = row["manufacturing_job"]["total_cost"]
    reprice_at_planner_prices([row], {T1: _price(spot=37_800_000.0), PART: _price(spot=18_000.0),
                                      DATACORE: _price(spot=150.0)})
    assert row["manufacturing_job"]["total_cost"] == pytest.approx(cost)


def test_invention_inputs_are_repriced():
    invention = {str(DATACORE): {"type_id": DATACORE, "type_name": "Datacore", "quantity": 2.5, "unit_price": 100_000.0}}
    row = _row(t1_price=37_800_000.0, invention=invention)
    cost = row["manufacturing_job"]["total_cost"]
    reprice_at_planner_prices([row], {T1: _price(spot=37_800_000.0), PART: _price(spot=18_000.0),
                                      DATACORE: _price(spot=140_000.0)})
    mj = row["manufacturing_job"]
    assert mj["expected_invention_materials"][str(DATACORE)]["unit_price"] == pytest.approx(140_000.0)
    assert mj["invention_material_cost"] == pytest.approx(2.5 * 140_000.0)
    assert mj["total_cost"] == pytest.approx(cost + 2.5 * 40_000.0)


def test_unpriced_input_keeps_overview_price_and_is_named():
    row = _row()
    cost = row["manufacturing_job"]["total_cost"]
    reprice_at_planner_prices([row], {PART: _price(spot=18_000.0)})
    mj = row["manufacturing_job"]
    assert mj["total_cost"] == pytest.approx(cost)
    assert mj["overview_priced_inputs"] == ["Heavy Entropic Disintegrator I"]


def test_row_without_cost_stays_without():
    row = _row()
    row["manufacturing_job"]["material_cost"] = None
    row["manufacturing_job"]["total_cost"] = None
    reprice_at_planner_prices([row], {T1: _price(spot=37_800_000.0), PART: _price(spot=18_000.0)})
    assert row["manufacturing_job"]["material_cost"] is None
    assert row["manufacturing_job"]["total_cost"] is None


def test_materials_prices_follow_the_procurement_price():
    # chain_planner._material_unit_prices lets a `materials` price win over procurement.
    row = _row()
    reprice_at_planner_prices([row], {T1: _price(spot=37_800_000.0), PART: _price(spot=18_000.0)})
    assert row["manufacturing_job"]["materials"][str(T1)]["unit_price"] == pytest.approx(37_800_000.0)


def test_the_cached_overview_row_is_not_changed():
    cached = _row()
    row = dict(cached)  # get_cached_overview_rows hands out shallow copies
    reprice_at_planner_prices([row], {T1: _price(spot=37_800_000.0), PART: _price(spot=18_000.0)})
    assert cached["manufacturing_job"]["total_cost"] == pytest.approx(5 * 28_000_000.0 + 82 * 18_000.0 + 1_000_000.0)
    assert cached["manufacturing_job"]["procurement_materials"][str(T1)]["unit_price"] == pytest.approx(28_000_000.0)
    assert row["manufacturing_job"]["total_cost"] > cached["manufacturing_job"]["total_cost"]


def test_aggregated_take_and_buy_legs_keep_the_buy_price():
    from eve_online_industry_tracker.application.industry.service import IndustryService
    take = {"type_id": T1, "quantity": 2, "take_quantity": 2, "buy_quantity": 0, "unit_price": 10_000_000.0,
            "line_total": 20_000_000.0}
    buy = {"type_id": T1, "quantity": 3, "unit_price": 28_000_000.0, "line_total": 84_000_000.0}
    (line,) = IndustryService._aggregate_material_entries([take, buy])
    assert (line["take_quantity"], line["buy_quantity"]) == (2, 3)
    assert line["buy_unit_price"] == pytest.approx(28_000_000.0)
    (only_buy,) = IndustryService._aggregate_material_entries([dict(buy)])
    assert only_buy["buy_unit_price"] == pytest.approx(28_000_000.0)


def test_later_batch_invention_inputs_are_repriced():
    row = _row(t1_price=37_800_000.0)
    plan = {"per_attempt_materials": {str(DATACORE): {"type_id": DATACORE, "quantity": 2, "unit_price": 100_000.0,
                                                       "line_total": 200_000.0}}}
    row["manufacturing_job"]["invention_bpc_plan"] = plan
    cost = row["manufacturing_job"]["total_cost"]
    reprice_at_planner_prices([row], {T1: _price(spot=37_800_000.0), PART: _price(spot=18_000.0),
                                      DATACORE: _price(spot=140_000.0)})
    line = row["manufacturing_job"]["invention_bpc_plan"]["per_attempt_materials"][str(DATACORE)]
    assert (line["unit_price"], line["line_total"]) == (140_000.0, 280_000.0)
    assert row["manufacturing_job"]["total_cost"] == pytest.approx(cost)  # later batches are not this batch's cost
    assert plan["per_attempt_materials"][str(DATACORE)]["unit_price"] == 100_000.0  # the cache keeps its own


COMPONENT, TRIT = 6200, 34


def _parent_with_sub_build(invention=None):
    """Parent batch: 5 Tritanium of its own + a sub-built Component (10 Tritanium, job fee 3).
    The overview merged the Tritanium into one line: 15 x 5 = 75; job fees 10 + 3."""
    trit = {"type_id": TRIT, "type_name": "Tritanium", "quantity": 15, "take_quantity": 0, "buy_quantity": 15,
            "unit_price": 5.0, "buy_unit_price": 5.0, "line_total": 75.0}
    child = {"type_id": COMPONENT, "type_name": "Component", "quantity": 1, "blueprint_type_id": 9300,
             "job_cost": 3.0, "build_total_cost": 53.0, "recommended_action": "build",
             "leaf_materials": [{"type_id": TRIT, "quantity": 10, "take_quantity": 0, "buy_quantity": 10,
                                 "line_total": 50.0}],
             "invention_materials": []}
    mj = {"runs": 1, "time_seconds": 3600, "procurement_materials": {str(TRIT): trit},
          "materials": {str(COMPONENT): {"type_id": COMPONENT, "type_name": "Component", "quantity": 1},
                        str(TRIT): {"type_id": TRIT, "type_name": "Tritanium", "quantity": 5}},
          "recursive_activity_breakdown": {f"manufacturing:{COMPONENT}": child},
          "total_job_cost": 13.0, "material_cost": 75.0, "total_cost": 88.0}
    if invention:
        mj["expected_invention_materials"] = invention
        child["invention_materials"] = [dict(line) for line in invention.values()]
        extra = sum(line["line_total"] for line in invention.values())
        mj["invention_material_cost"] = extra
        mj["material_cost"] += extra
        mj["total_cost"] += extra
        child["build_total_cost"] += extra
    row = {"type_id": 7200, "quantity": 1, "net_proceeds": 2000.0, "manufacturing_job": mj}
    apply_profit_metrics(row)
    return row


PRICES = {TRIT: {"spot_sell_price": 5.0}, COMPONENT: {"spot_sell_price": 1000.0}}


def test_a_sub_build_the_planner_cannot_do_is_bought_at_its_price():
    row = _parent_with_sub_build()
    reprice_at_planner_prices([row], PRICES, can_sub_build=lambda bp, t, q: False)
    mj = row["manufacturing_job"]
    assert mj["procurement_materials"][str(TRIT)]["quantity"] == 5
    assert mj["procurement_materials"][str(TRIT)]["line_total"] == pytest.approx(25.0)
    line = mj["procurement_materials"][str(COMPONENT)]
    assert (line["quantity"], line["buy_quantity"], line["unit_price"]) == (1, 1, 1000.0)
    assert mj["total_job_cost"] == pytest.approx(10.0)
    assert mj["material_cost"] == pytest.approx(1025.0)
    assert mj["total_cost"] == pytest.approx(1035.0)
    assert row["profit_amount"] == pytest.approx(965.0)
    assert mj["materials"][str(COMPONENT)]["unit_price"] == 1000.0


def test_a_sub_build_the_planner_can_do_stays_built():
    row = _parent_with_sub_build()
    reprice_at_planner_prices([row], PRICES, can_sub_build=lambda bp, t, q: bp == 9300)
    assert row["manufacturing_job"]["total_cost"] == pytest.approx(88.0)
    assert str(COMPONENT) not in row["manufacturing_job"]["procurement_materials"]


def test_a_bought_sub_build_drops_its_invention_inputs():
    invention = {f"{DATACORE}@9300": {"type_id": DATACORE, "type_name": "Datacore", "quantity": 0.5,
                                      "invented_blueprint_type_id": 9300, "unit_price": 100.0, "line_total": 50.0}}
    row = _parent_with_sub_build(invention)
    reprice_at_planner_prices([row], PRICES, can_sub_build=lambda bp, t, q: False)
    mj = row["manufacturing_job"]
    assert mj["expected_invention_materials"] == {}
    assert mj["invention_material_cost"] == pytest.approx(0.0)
    assert mj["total_cost"] == pytest.approx(1035.0)


def test_a_sub_build_without_a_planner_price_stays_built_and_is_named():
    row = _parent_with_sub_build()
    reprice_at_planner_prices([row], {TRIT: {"spot_sell_price": 5.0}}, can_sub_build=lambda bp, t, q: False)
    mj = row["manufacturing_job"]
    assert mj["total_cost"] == pytest.approx(88.0)
    assert mj["overview_priced_inputs"] == ["Component"]


def test_the_cached_sub_build_row_is_not_changed():
    cached = _parent_with_sub_build()
    reprice_at_planner_prices([dict(cached)], PRICES, can_sub_build=lambda bp, t, q: False)
    assert cached["manufacturing_job"]["procurement_materials"][str(TRIT)]["quantity"] == 15
    assert cached["manufacturing_job"]["total_job_cost"] == 13.0


def _swap(row, prices=PRICES):
    reprice_at_planner_prices([row], prices, can_sub_build=lambda bp, t, q: False)
    return row["manufacturing_job"]


def test_a_buy_only_leaf_leaves_no_phantom_bought_units():
    # The parent takes 100 Tritanium from stock, the child bought 50 (a buy leg: no take/buy keys).
    row = _parent_with_sub_build()
    mj = row["manufacturing_job"]
    mj["procurement_materials"][str(TRIT)].update(quantity=150, take_quantity=100, buy_quantity=50,
                                                  unit_price=(100 * 1.0 + 50 * 5.0) / 150, line_total=350.0)
    mj["recursive_activity_breakdown"][f"manufacturing:{COMPONENT}"]["leaf_materials"] = [
        {"type_id": TRIT, "quantity": 50, "take_quantity": None, "buy_quantity": None, "line_total": 250.0}]
    mj["material_cost"], mj["total_cost"] = 350.0, 363.0
    line = _swap(row)["procurement_materials"][str(TRIT)]
    assert (line["quantity"], line["take_quantity"], line["buy_quantity"]) == (100, 100, 0)
    assert line["line_total"] == pytest.approx(100.0)
    assert row["manufacturing_job"]["total_cost"] == pytest.approx(100.0 + 1000.0 + 10.0)


def test_a_component_partly_bought_already_is_bought_whole_at_the_planner_price():
    # The owned BPC covered 1 of 3; the overview bought the other 2 at 900 (a buy line without buy_quantity).
    row = _parent_with_sub_build()
    mj = row["manufacturing_job"]
    mj["procurement_materials"][str(COMPONENT)] = {"type_id": COMPONENT, "type_name": "Component", "quantity": 2,
                                                   "unit_price": 900.0, "buy_unit_price": 900.0, "line_total": 1800.0}
    mj["material_cost"], mj["total_cost"] = 75.0 + 1800.0, 88.0 + 1800.0
    line = _swap(row)["procurement_materials"][str(COMPONENT)]
    assert (line["quantity"], line["buy_quantity"]) == (3, 3)
    assert line["line_total"] == pytest.approx(3000.0)
    assert row["manufacturing_job"]["total_cost"] == pytest.approx(25.0 + 3000.0 + 10.0)


def test_a_leaf_without_a_line_total_takes_out_its_cost():
    row = _parent_with_sub_build()
    row["manufacturing_job"]["recursive_activity_breakdown"][f"manufacturing:{COMPONENT}"]["leaf_materials"][0][
        "line_total"] = None
    assert _swap(row)["total_cost"] == pytest.approx(1035.0)


def test_a_bought_sub_build_takes_its_time_out():
    row = _parent_with_sub_build()
    mj = row["manufacturing_job"]
    mj["recursive_activity_breakdown"][f"manufacturing:{COMPONENT}"]["time_seconds"] = 1800
    mj.update(elapsed_time_seconds=3600, preparation_time_seconds=1800, manufacturing_time_seconds=1800)
    mj = _swap(row)
    assert (mj["time_seconds"], mj["elapsed_time_seconds"], mj["preparation_time_seconds"]) == (1800, 1800, 0)
    assert row["isk_per_hour"] == pytest.approx(965.0 / 0.5)
