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


def test_stock_part_keeps_its_owned_cost():
    # 2 from stock, 3 bought; the overview's blended unit price is 28M for all five.
    row = _row(t1_take=2)
    reprice_at_planner_prices([row], {T1: _price(spot=37_800_000.0), PART: _price(spot=18_000.0)})
    line = row["manufacturing_job"]["procurement_materials"][str(T1)]
    assert line["line_total"] == pytest.approx(2 * 28_000_000.0 + 3 * 37_800_000.0)
    assert line["unit_price"] == pytest.approx(line["line_total"] / 5)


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
