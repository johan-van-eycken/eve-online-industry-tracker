from eve_online_industry_tracker.application.market_pricing.price_policy import ccp_value, ccp_value_map


def test_eiv_is_adjusted_only():
    assert ccp_value({"average_price": 5.0}, "eiv") is None
    assert ccp_value({"average_price": 5.0, "adjusted_price": 4.0}, "eiv") == 4.0


def test_valuation_is_average_then_adjusted():
    assert ccp_value({"average_price": 5.0, "adjusted_price": 4.0}, "valuation") == 5.0
    assert ccp_value({"average_price": 0, "adjusted_price": 4.0}, "valuation") == 4.0


def test_unreadable_or_missing_rows_have_no_value():
    assert ccp_value(None, "valuation") is None
    assert ccp_value({"average_price": "x", "adjusted_price": float("nan")}, "valuation") is None
    assert ccp_value({"adjusted_price": -1}, "eiv") is None


def test_map_skips_rows_without_type_or_value():
    rows = [{"type_id": 34, "average_price": 5.0}, {"type_id": 0, "average_price": 1.0},
            {"type_id": 35}, "junk", {"type_id": "36", "adjusted_price": "2.5"}]
    assert ccp_value_map(rows, "valuation") == {34: 5.0, 36: 2.5}
    assert ccp_value_map(None, "eiv") == {}
