from datetime import date, datetime, timedelta, timezone

import streamlit as st # pyright: ignore[reportMissingImports]
import pandas as pd # pyright: ignore[reportMissingModuleSource, reportMissingImports]

from streamlit_ui.components.aggrid_formatters import js_eu_isk_formatter, js_eu_number_formatter, js_eu_pct_formatter, js_icon_cell_renderer, js_margin_pct_cell_style
from streamlit_ui.components.assets_data import get_item_image_url as build_item_image_url
from streamlit_ui.components.formatters import format_isk_short
from streamlit_ui.api.market_orders import (
    clear_market_orders_cache,
    fetch_market_orders,
    refresh_market_orders,
    clear_corp_market_orders_cache,
    refresh_corp_market_orders,
    fetch_corp_market_orders_enriched,
)
from streamlit_ui.api.client import api_get
from streamlit_ui.api.realized_profit import fetch_realized_profit
from streamlit_ui.components.batch_errors import show_batch_errors, show_errors
from streamlit_ui.components.webpage_ui import AgGridRuntime, aggrid_height, require_aggrid


def _rerun() -> None:
    st.rerun()


def get_item_image_url(order):
    type_id = order.get("type_id")
    type_category = order.get("type_category_name", "")
    is_bpc = order.get("is_blueprint_copy", False)
    if type_category == "Blueprint":
        variation = "bpc" if is_bpc else "bp"
    elif type_category == "Permanent SKIN":
        variation = "skins"
    else:
        variation = "icon"
    return build_item_image_url(
        type_id=type_id,
        type_category_name=type_category,
        is_blueprint_copy=is_bpc,
        size=32,
    )


# ── Stat card grid (same pattern as Realized Profit page) ────────────────────

def _render_stat_card_grid(cards: list[tuple[str, str]]) -> None:
    st.markdown(
        """
        <style>
        .mo-stat-tile {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(130px, 1fr));
            gap: 0;
            border: 1px solid rgba(255,255,255,0.10);
            border-radius: 12px;
            overflow: hidden;
            background: rgba(255,255,255,0.02);
        }
        .mo-stat-card {
            padding: 12px 14px;
            min-height: 70px;
            position: relative;
        }
        .mo-stat-card:not(:last-child)::after {
            content: "";
            position: absolute;
            top: 14px;
            right: 0;
            width: 1px;
            height: calc(100% - 28px);
            background: rgba(255,255,255,0.10);
        }
        .mo-stat-label {
            color: #d4d4d8;
            font-size: 0.78rem;
            font-weight: 600;
            line-height: 1.15;
            margin-bottom: 8px;
        }
        .mo-stat-value {
            font-size: 1.3rem;
            font-weight: 700;
            line-height: 1.0;
            color: #f4f4f5;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )
    cards_html = "".join(
        f"<div class='mo-stat-card'>"
        f"<div class='mo-stat-label'>{label}</div>"
        f"<div class='mo-stat-value'>{value}</div>"
        f"</div>"
        for label, value in cards
    )
    st.markdown(f"<div class='mo-stat-tile'>{cards_html}</div>", unsafe_allow_html=True)


def _colored(value: str, *, color: str) -> str:
    return f"<span style='color:{color}'>{value}</span>"


def _has_real_cost(o: dict) -> bool:
    return o.get("cost_basis_source") not in (None, "market_order_fallback")


def _order_pricing_issue(order: dict) -> str | None:
    """Why the order has no advised price or no known price: the backend's
    pricing_error and/or price_unknown_reason (either may be absent)."""
    reasons: list[str] = []
    for key in ("pricing_error", "price_unknown_reason"):
        reason = order.get(key)
        if isinstance(reason, str) and reason.strip() and reason.strip() not in reasons:
            reasons.append(reason.strip())
    return "; ".join(reasons) or None


def _order_history_note(order: dict) -> str | None:
    """Why the order's market history was not refreshed (the backend's
    history_unavailable_reason): its advised price then uses the stored
    history. None when it was refreshed."""
    reason = order.get("history_unavailable_reason")
    if not isinstance(reason, str) or not reason.strip():
        return None
    return f"market history not refreshed ({reason.strip()}): the advised price uses the stored history"


def _isk_total_label(known_total: float, unknown_count: int) -> str:
    """A sum of ISK amounts that names the amounts that are unknown."""
    if unknown_count and not known_total:
        return f"unknown ({unknown_count})"
    label = format_isk_short(known_total)
    return f"{label} + {unknown_count} unknown" if unknown_count else label


def _with_unknown(label: str | None, unknown_count: int) -> str:
    """A stat card's value that names the orders it could not include
    (their price, margin or cost basis unknown): "X + N unknown",
    "unknown (N)" when none is known, "—" without orders."""
    if label is None:
        return f"unknown ({unknown_count})" if unknown_count else "—"
    return f"{label} + {unknown_count} unknown" if unknown_count else label


def _order_price_label(price) -> str:
    """The order price, or "unknown" when the backend could not read it (never 0)."""
    return "unknown" if price is None else format_isk_short(price)


def _pricing_issues_warning(orders: list[dict]) -> str | None:
    """One summary line for the orders with a pricing issue, or None."""
    issues = [
        f"{order.get('type_name') or order.get('type_id') or 'unknown item'}: {issue}"
        for order in orders
        if (issue := _order_pricing_issue(order))
    ]
    if not issues:
        return None
    return f"{len(issues)} order(s) have no advised or known price: " + "; ".join(issues)


# ── Summary stats computation ─────────────────────────────────────────────────

def _realized_isk_per_day(rows: list[dict], *, today: date | None = None, days: int = 30) -> float:
    """The ledger's realized profit per day over the last `days` days: what
    the estimates on this page are measured against."""
    cutoff = ((today or datetime.now(timezone.utc).date()) - timedelta(days=days)).isoformat()
    total = sum(float(r["realized_profit"]) for r in rows
                if r.get("realized_profit") is not None and str(r.get("date") or "")[:10] > cutoff)
    return total / days


def _realized_isk_per_day_or_reason() -> tuple[float | None, str | None]:
    """Realized ISK/day over pilots and corporations, or (None, why) when the ledger cannot be read."""
    try:
        rows: list[dict] = []
        for scope in ("character", "corporation"):
            payload = fetch_realized_profit(owner_scope=scope, owner_id=None).get("data") or {}
            rows += [r for r in (payload.get("rows") or []) if isinstance(r, dict)]
    except RuntimeError as exc:
        return None, str(exc)
    return _realized_isk_per_day(rows), None


def _compute_sell_stats(orders: list[dict]) -> dict:
    count = len(orders)
    # An order whose price is unknown (price_unknown_reason) has total_price
    # None: it is counted as unknown, not as 0 ISK listed.
    total_listed = sum(float(o["total_price"]) for o in orders if o.get("total_price") is not None)
    total_listed_unknown = sum(1 for o in orders if o.get("total_price") is None)

    # Est. profit at current price: total_price × net_margin% / 100
    # (net_margin = (net_proceeds - cost) / price × 100, so cost-profit = price × qty × margin/100 = total_price × margin/100)
    profit_cur_parts = [
        float(o.get("total_price") or 0) * float(o["net_margin_pct_current"]) / 100
        for o in orders
        if o.get("net_margin_pct_current") is not None and o.get("total_price") and _has_real_cost(o)
    ]
    est_profit_current = sum(profit_cur_parts) if profit_cur_parts else None

    # Est. profit at advised price: advised_price × volume_remain × margin_adv% / 100
    profit_adv_parts = []
    for o in orders:
        if (
            o.get("advised_price") and
            o.get("net_margin_pct_advised") is not None and
            o.get("total_price") and
            float(o.get("price") or 0) > 0 and
            _has_real_cost(o)
        ):
            vol_remain = float(o["total_price"]) / float(o["price"])
            adv_total = float(o["advised_price"]) * vol_remain
            profit_adv_parts.append(adv_total * float(o["net_margin_pct_advised"]) / 100)
    est_profit_advised = sum(profit_adv_parts) if profit_adv_parts else None

    # ISK/day totals (only for orders with real cost basis)
    isk_day_cur = [float(o["isk_per_day_current"]) for o in orders if o.get("isk_per_day_current") is not None and _has_real_cost(o)]
    isk_day_adv = [float(o["isk_per_day_advised"]) for o in orders if o.get("isk_per_day_advised") is not None and _has_real_cost(o)]
    total_isk_day_current = sum(isk_day_cur) if isk_day_cur else None
    total_isk_day_advised = sum(isk_day_adv) if isk_day_adv else None

    # Weighted-average margin at current price (only orders with real cost basis)
    margin_w = [
        (float(o["net_margin_pct_current"]), float(o.get("total_price") or 0))
        for o in orders
        if o.get("net_margin_pct_current") is not None and o.get("total_price") and _has_real_cost(o)
    ]
    avg_margin_current: float | None = None
    if margin_w:
        total_w = sum(w for _, w in margin_w)
        avg_margin_current = sum(m * w for m, w in margin_w) / total_w if total_w > 0 else None

    below_breakeven = sum(1 for o in orders if (o.get("net_margin_pct_current") or 0) < 0 and _has_real_cost(o))

    below_cost_count = sum(
        1 for o in orders
        if _has_real_cost(o) and o.get("hub_price") and o.get("cost_basis")
        and float(o["hub_price"]) < float(o["cost_basis"])
    )
    below_cost_isk = sum(
        # The order's listed value (price x remaining units); an enriched order carries no volume_remain.
        float(o["total_price"])
        for o in orders
        # An order with an unknown price (price_unknown_reason) has no listed value to count.
        if o.get("total_price") is not None
        and _has_real_cost(o) and o.get("hub_price") and o.get("cost_basis")
        and float(o["hub_price"]) < float(o["cost_basis"])
    )

    # The orders each estimate leaves out: an unknown price, margin or ISK/day,
    # or no real cost basis (their profit is unknown, not 0).
    return {
        "count": count,
        "total_listed": total_listed,
        "total_listed_unknown": total_listed_unknown,
        "est_profit_current": est_profit_current,
        "est_profit_current_unknown": count - len(profit_cur_parts),
        "est_profit_advised": est_profit_advised,
        "est_profit_advised_unknown": count - len(profit_adv_parts),
        "total_isk_day_current": total_isk_day_current,
        "total_isk_day_current_unknown": count - len(isk_day_cur),
        "total_isk_day_advised": total_isk_day_advised,
        "total_isk_day_advised_unknown": count - len(isk_day_adv),
        "avg_margin_current": avg_margin_current,
        "avg_margin_current_unknown": count - len(margin_w) if avg_margin_current is not None else count,
        "below_breakeven": below_breakeven,
        "below_cost_count": below_cost_count,
        "below_cost_isk": below_cost_isk,
        # Slower than the planner's maximum days to sell, and those a buy order takes at a profit now.
        "slow_count": sum(1 for o in orders if o.get("slow_mover")),
        "slow_listed": sum(float(o.get("total_price") or 0) for o in orders if o.get("slow_mover")),
        "sell_now_count": sum(1 for o in orders if o.get("sell_now")),
        "sell_now_profit": sum(float(o.get("instant_sell_profit") or 0) for o in orders if o.get("sell_now")),
    }


def _render_sell_stats_box(stats: dict, realized: tuple[float | None, str | None] = (None, None)) -> None:
    profit_color_cur = "#27ae60" if (stats["est_profit_current"] or 0) >= 0 else "#c0392b"
    profit_color_adv = "#27ae60" if (stats["est_profit_advised"] or 0) >= 0 else "#c0392b"
    margin_color = (
        "#c0392b" if (stats["avg_margin_current"] or 0) < 0
        else "#e67e22" if (stats["avg_margin_current"] or 0) < 5
        else "#27ae60" if (stats["avg_margin_current"] or 0) >= 15
        else "#f4f4f5"
    )
    risk_color = "#c0392b" if stats["below_breakeven"] > 0 else "#27ae60"
    below_cost_color = "#c0392b" if stats["below_cost_count"] > 0 else "#27ae60"

    left_cards = [
        ("Active Orders", str(stats["count"])),
        ("Total Listed ISK", _isk_total_label(stats["total_listed"], stats.get("total_listed_unknown", 0))),
        (
            "Avg Margin % (Current)",
            _with_unknown(
                _colored(f"{stats['avg_margin_current']:.1f}%", color=margin_color)
                if stats["avg_margin_current"] is not None else None,
                stats.get("avg_margin_current_unknown", 0),
            ),
        ),
        (
            "Orders at Risk",
            _colored(str(stats["below_breakeven"]), color=risk_color),
        ),
        (
            "Below Market Cost",
            _colored(
                f"{stats['below_cost_count']} ({format_isk_short(stats['below_cost_isk'])})",
                color=below_cost_color,
            ) if stats["below_cost_count"] > 0 else _colored("0", color="#27ae60"),
        ),
        (
            "Slow Movers",
            f"{stats['slow_count']} ({format_isk_short(stats['slow_listed'])})" if stats["slow_count"] else "0",
        ),
        (
            "Sell Now to Buy Orders",
            f"{stats['sell_now_count']} (+{format_isk_short(stats['sell_now_profit'])})"
            if stats["sell_now_count"] else "0",
        ),
    ]
    right_cards = [
        (
            "Est. Profit (Current)",
            _with_unknown(
                _colored(format_isk_short(stats["est_profit_current"]), color=profit_color_cur)
                if stats["est_profit_current"] is not None else None,
                stats.get("est_profit_current_unknown", 0),
            ),
        ),
        (
            "Est. Profit (Advised)",
            _with_unknown(
                _colored(format_isk_short(stats["est_profit_advised"]), color=profit_color_adv)
                if stats["est_profit_advised"] is not None else None,
                stats.get("est_profit_advised_unknown", 0),
            ),
        ),
        (
            "Est. ISK/day (Current)",
            _with_unknown(
                format_isk_short(stats["total_isk_day_current"])
                if stats["total_isk_day_current"] is not None else None,
                stats.get("total_isk_day_current_unknown", 0),
            ),
        ),
        (
            "Est. ISK/day (Advised)",
            _with_unknown(
                format_isk_short(stats["total_isk_day_advised"])
                if stats["total_isk_day_advised"] is not None else None,
                stats.get("total_isk_day_advised_unknown", 0),
            ),
        ),
        (
            "Realized ISK/day (30d, all owners)",
            format_isk_short(realized[0]) if realized[0] is not None else f"unknown ({realized[1]})",
        ),
    ]

    col_l, col_r = st.columns([4, 6])
    with col_l:
        _render_stat_card_grid(left_cards)
    with col_r:
        _render_stat_card_grid(right_cards)


def _render_buy_stats_box(df: pd.DataFrame) -> None:
    cards = [
        ("Active Buy Orders", str(len(df))),
        ("Total Buy Value", _isk_total_label(
            float(pd.to_numeric(df["Total Price"], errors="coerce").sum()),
            int(pd.to_numeric(df["Total Price"], errors="coerce").isna().sum()),
        )),
        ("Total Escrow", format_isk_short(df["Escrow Remaining"].sum())),
    ]
    _render_stat_card_grid(cards)


# ── Grid row builders ─────────────────────────────────────────────────────────

def _build_order_rows(all_orders: list[dict], *, priority_map: dict | None = None) -> tuple[list[dict], list[dict]]:
    sell_orders: list[dict] = []
    buy_orders: list[dict] = []
    for order in all_orders:
        # Core fields — Station/Region/Range deliberately excluded here, added last below
        core = {
            "Owner": order.get("owner", ""),
            "Icon": get_item_image_url(order),
            "Type": order.get("type_name", ""),
            # None (not 0) when the backend could not read the price
            # (price_unknown_reason); the Pricing Note says why.
            "Price": order.get("price", 0),
            "Price Status": order.get("price_status") or "N/A",
            "Price Difference": (
                None if order.get("price") is None or order.get("price_unknown_reason")
                else (order.get("price_difference") or 0)
            ),
            "Volume": order.get("volume", 0),
            "Total Price": order.get("total_price", 0),
            "Expires In": order.get("expires_in", ""),
        }
        # Trailing location columns — always last
        location = {
            "Station": order.get("station", ""),
            "Region": order.get("region", ""),
            "Range": order.get("range", ""),
        }

        pricing_issue = _order_pricing_issue(order)
        if pricing_issue:
            core["Pricing Note"] = pricing_issue
        history_note = _order_history_note(order)
        if history_note:
            core["History Note"] = history_note
        if order.get("is_buy_order"):
            buy_orders.append({**core, "Min. Volume": order.get("min_volume", 0), "Escrow Remaining": order.get("escrow_remaining", 0), **location})
        else:
            sell_order: dict = dict(core)
            if order.get("advised_price"):
                sell_order["Advised Price"] = order.get("advised_price", 0)
                sell_order["Advice Confidence"] = order.get("advised_price_confidence", "N/A")
            if order.get("estimated_sell_days_advised") is not None:
                sell_order["Est. Days (Adv.)"] = round(float(order["estimated_sell_days_advised"]), 1)
            if order.get("isk_per_day_advised") is not None:
                sell_order["ISK/day (Adv.)"] = order["isk_per_day_advised"]
            if order.get("net_margin_pct_current") is not None and _has_real_cost(order):
                sell_order["Margin % (Current)"] = round(float(order["net_margin_pct_current"]), 1)
            if order.get("net_margin_pct_advised") is not None and _has_real_cost(order):
                sell_order["Margin % (Advised)"] = round(float(order["net_margin_pct_advised"]), 1)
            if order.get("instant_sell_profit") is not None:
                sell_order["Instant Sell Profit"] = order["instant_sell_profit"]
            if order.get("slow_mover"):
                sell_order["Sell Now"] = "Yes" if order.get("sell_now") else "Slow"
            # Cost Status: market price vs build cost
            hub_price = order.get("hub_price")
            cost_basis = order.get("cost_basis")
            break_even = order.get("break_even_price")
            if _has_real_cost(order) and hub_price and cost_basis and float(cost_basis) > 0:
                if float(hub_price) < float(cost_basis):
                    sell_order["Cost Status"] = "Below Cost"
                elif break_even and float(hub_price) < float(break_even):
                    sell_order["Cost Status"] = "Squeeze"
                else:
                    sell_order["Cost Status"] = "OK"
            # Relist Priority column
            if priority_map is not None:
                key = (order.get("type_name", ""), float(order.get("price") or 0), order.get("station", ""))
                sell_order["Relist Priority"] = priority_map.get(key, "")
            # Location always last
            sell_order.update(location)
            sell_orders.append(sell_order)

    return sell_orders, buy_orders


# ── Grid renderer ─────────────────────────────────────────────────────────────

def _render_orders_grid(
    df: pd.DataFrame,
    *,
    runtime: AgGridRuntime,
    img_renderer: object,
    isk_cols: list[str],
    min_volume: bool,
    key: str,
) -> None:
    gb = runtime.grid_options_builder.from_dataframe(df)
    gb.configure_default_column(resizable=True, sortable=True, filter=True, minWidth=80)
    gb.configure_column("Icon", headerName="", width=46, cellRenderer=img_renderer, suppressSizeToFit=True, resizable=False, sortable=False, filter=False)
    if "Type" in df.columns:
        gb.configure_column("Type", minWidth=140)

    right = {"textAlign": "right"}
    for col in isk_cols:
        if col in df.columns:
            gb.configure_column(
                col,
                type=["numericColumn", "numberColumnFilter"],
                # An order whose price the backend could not read has None
                # there (price_unknown_reason): shown "unknown", not blank.
                valueFormatter=js_eu_isk_formatter(
                    JsCode=runtime.js_code, locale=runtime.locale, decimals=2,
                    null_text=("unknown" if col in ("Price", "Total Price") else None),
                ),
                cellStyle=right,
                minWidth=160,
            )

    if "Volume" in df.columns:
        gb.configure_column("Volume", cellStyle=right, minWidth=90)

    if "Est. Days (Adv.)" in df.columns:
        gb.configure_column(
            "Est. Days (Adv.)",
            type=["numericColumn", "numberColumnFilter"],
            valueFormatter=js_eu_number_formatter(JsCode=runtime.js_code, locale=runtime.locale, decimals=1),
            cellStyle=right,
            minWidth=100,
        )

    margin_style = js_margin_pct_cell_style(JsCode=runtime.js_code)
    margin_fmt = js_eu_pct_formatter(JsCode=runtime.js_code, locale=runtime.locale, decimals=1)
    for col in ("Margin % (Current)", "Margin % (Advised)"):
        if col in df.columns:
            gb.configure_column(
                col,
                type=["numericColumn", "numberColumnFilter"],
                valueFormatter=margin_fmt,
                cellStyle=margin_style,
                minWidth=120,
            )

    if min_volume and "Min. Volume" in df.columns:
        gb.configure_column(
            "Min. Volume",
            type=["numericColumn", "numberColumnFilter"],
            valueFormatter=js_eu_number_formatter(JsCode=runtime.js_code, locale=runtime.locale, decimals=0),
            cellStyle=right,
            minWidth=90,
        )

    if "Cost Status" in df.columns:
        cost_status_style = runtime.js_code(
            """
            function(params) {
                var v = params.value;
                if (v === 'Below Cost') return {color: '#ef4444', fontWeight: '700', textAlign: 'center'};
                if (v === 'Squeeze')    return {color: '#f59e0b', fontWeight: '600', textAlign: 'center'};
                return {color: '#6b7280', textAlign: 'center'};
            }
            """
        )
        gb.configure_column("Cost Status", cellStyle=cost_status_style, minWidth=100, maxWidth=130)

    if "Relist Priority" in df.columns:
        priority_style = runtime.js_code(
            """
            function(params) {
                var v = params.value;
                if (v === 'High')   return {color: '#ef4444', fontWeight: '700', textAlign: 'center'};
                if (v === 'Medium') return {color: '#f59e0b', fontWeight: '600', textAlign: 'center'};
                if (v === 'Low')    return {color: '#9ca3af', textAlign: 'center'};
                return {textAlign: 'center'};
            }
            """
        )
        gb.configure_column("Relist Priority", cellStyle=priority_style, minWidth=100, maxWidth=130)

    # Cap location columns so they don't dominate the layout
    for col, max_w in (("Station", 220), ("Region", 160), ("Range", 90)):
        if col in df.columns:
            gb.configure_column(col, minWidth=80, maxWidth=max_w)

    # Auto-size all columns to content. Deferred 150ms so cells have painted first.
    # AG Grid >= 31 merged columnApi into api; fall back to columnApi for older builds.
    auto_size = runtime.js_code(
        """
        function(e) {
            var gridApi = e.api;
            var colApi  = e.columnApi;
            setTimeout(function() {
                if (gridApi && typeof gridApi.autoSizeAllColumns === 'function') {
                    gridApi.autoSizeAllColumns(false);
                } else if (colApi && typeof colApi.autoSizeAllColumns === 'function') {
                    colApi.autoSizeAllColumns(false);
                }
            }, 150);
        }
        """
    )
    gb.configure_grid_options(onFirstDataRendered=auto_size)

    runtime.aggrid_fn(
        df,
        gridOptions=gb.build(),
        allow_unsafe_jscode=True,
        theme="streamlit",
        height=aggrid_height(row_count=len(df), height_max=700),
        key=key,
    )


# ── Pricing analysis panel ────────────────────────────────────────────────────

def _render_pricing_analysis(selected_order: dict) -> None:
    pricing_issue = _order_pricing_issue(selected_order)
    if pricing_issue:
        st.warning(f"No advised price for this order: {pricing_issue}.")
    history_note = _order_history_note(selected_order)
    if history_note:
        st.info(f"{history_note[:1].upper()}{history_note[1:]}.")
    if not selected_order.get("pricing_breakdown"):
        st.info("No pricing analysis available for this order yet.")
        return

    col1, col2, col3 = st.columns(3)

    with col1:
        current_price = selected_order.get("price")
        st.metric("Current Price", _order_price_label(current_price))
        if selected_order.get("advised_price"):
            advised = selected_order.get("advised_price", 0)
            st.metric("Advised Price", format_isk_short(advised))
            if current_price is not None:
                diff = advised - current_price
                diff_pct = selected_order.get("price_difference_pct") or 0
                st.metric("Difference", format_isk_short(diff), f"{diff_pct:+.1f}%")

    with col2:
        st.metric("Confidence", selected_order.get("advised_price_confidence", "N/A"))
        st.caption(selected_order.get("pricing_reasoning", ""))

    with col3:
        if selected_order.get("cost_basis"):
            cost_basis = selected_order.get("cost_basis", 0)
            source = selected_order.get("acquisition_source", "unknown")
            cost_source = selected_order.get("cost_basis_source", "asset")

            if cost_source == "market_order_fallback":
                source_label = "Order Price (no cost record found)"
            elif cost_source == "asset_history":
                base = "Built" if source == "manufactured" else "Bought" if source == "bought" else source.title()
                source_label = f"{base} (from history)"
            else:
                source_label = "Built" if source == "manufactured" else "Bought" if source == "bought" else source.title()
            if cost_source == "ledger_fifo" and selected_order.get("cost_basis_detail"):
                source_label = f"{source_label}, next FIFO lot: {selected_order['cost_basis_detail'].removeprefix('fifo: ')}"

            st.metric("Your Cost", format_isk_short(cost_basis))
            if cost_source == "market_order_fallback":
                st.warning("No acquisition cost found — order price used as estimate. Margin figures are unreliable.")
            else:
                st.caption(f"({source_label})")

            break_even = selected_order.get("break_even_price")
            if break_even:
                st.metric("Break-even Price", format_isk_short(break_even))
                if selected_order.get("broker_fee_basis") == "paid_order_fees":
                    st.caption(
                        f"Broker fee: {format_isk_short(selected_order.get('paid_broker_fee_per_unit'))}/unit already "
                        "paid on this order (sunk, not in the break-even); a new price pays "
                        f"{float(selected_order.get('relist_broker_fee_fraction') or 0):.4%} of it (modification fee)")

            hub_price = selected_order.get("hub_price")
            if hub_price and cost_basis and selected_order.get("cost_basis_source") != "market_order_fallback":
                if float(hub_price) < float(cost_basis):
                    st.error(f"Market ({format_isk_short(hub_price)}) is **below your build cost** — manufacturing this item is currently unprofitable.")
                elif break_even and float(hub_price) < float(break_even):
                    st.warning(f"Market ({format_isk_short(hub_price)}) is below break-even — margin is squeezed by fees.")
        else:
            st.caption("No cost data available")

    net_margin_adv = selected_order.get("net_margin_pct_advised")
    net_margin_cur = selected_order.get("net_margin_pct_current")
    est_days_adv = selected_order.get("estimated_sell_days_advised")
    est_days_cur = selected_order.get("estimated_sell_days_current")
    isk_day_adv = selected_order.get("isk_per_day_advised")
    isk_day_cur = selected_order.get("isk_per_day_current")

    if any(v is not None for v in [net_margin_adv, net_margin_cur, est_days_adv, isk_day_adv]):
        st.write("**Profitability (after sales tax & broker fee):**")
        pm1, pm2, pm3 = st.columns(3)

        with pm1:
            if net_margin_adv is not None:
                st.metric("Net Margin (Advised)", f"{net_margin_adv:.1f}%")
            if net_margin_cur is not None:
                delta = (net_margin_adv - net_margin_cur) if net_margin_adv is not None else None
                st.metric("Net Margin (Current)", f"{net_margin_cur:.1f}%",
                          delta=f"{delta:+.1f}pp" if delta is not None else None)

        with pm2:
            if est_days_adv is not None:
                st.metric("Est. Days to Sell (Advised)", f"{est_days_adv:.1f}d")
            if est_days_cur is not None:
                delta = (est_days_adv - est_days_cur) if est_days_adv is not None else None
                st.metric("Est. Days to Sell (Current)", f"{est_days_cur:.1f}d",
                          delta=f"{delta:+.1f}d" if delta is not None else None,
                          delta_color="inverse")

        with pm3:
            if isk_day_adv is not None:
                st.metric("ISK/day (Advised)", format_isk_short(isk_day_adv))
            if isk_day_cur is not None:
                delta = (isk_day_adv - isk_day_cur) if isk_day_adv is not None else None
                st.metric("ISK/day (Current)", format_isk_short(isk_day_cur),
                          delta=format_isk_short(delta) if delta is not None else None)

    expiry_detail = selected_order.get("expiry_urgency_detail")
    if expiry_detail:
        st.warning(
            f"**Expiry urgency:** {expiry_detail.get('reason', '')}"
            + (f"  \nOriginal advised: **{format_isk_short(expiry_detail.get('original_advised'))}** → "
               f"urgency-adjusted: **{format_isk_short(expiry_detail.get('urgency_adjusted_price'))}**")
        )

    hold_signal = selected_order.get("hold_signal")
    if hold_signal and hold_signal.get("suggested"):
        est_price_7d = hold_signal.get("estimated_price_7d")
        total_gain = hold_signal.get("estimated_gain_total", 0)
        st.info(
            f"**Hold suggestion:** {hold_signal.get('reason', '')}"
            + (f"  \nEstimated price in 7 days: **{format_isk_short(est_price_7d)}**" if est_price_7d else "")
            + (f"  \nTotal extra gain if held: **{format_isk_short(total_gain)}**" if total_gain else "")
        )

    relist_risk = selected_order.get("relist_risk")
    if relist_risk and relist_risk.get("at_risk"):
        relist_cost = relist_risk.get("estimated_relist_cost", 0)
        unsold_qty = relist_risk.get("estimated_unsold_quantity", 0)
        st.warning(
            f"**Relist risk:** {relist_risk.get('reason', '')}"
            + (f"  \nEst. {unsold_qty} units unsold at expiry — relist cost ~**{format_isk_short(relist_cost)}**" if relist_cost else "")
        )

    st.write("**Pricing Components:**")
    breakdown = selected_order.get("pricing_breakdown", {})
    components = breakdown.get("components", {})
    for comp_name, comp_data in components.items():
        value = comp_data.get("value", 0)
        weight = comp_data.get("weight", 0) * 100
        friendly_name = comp_name.replace("_", " ").title()
        st.write(f"• {friendly_name}: {format_isk_short(value)} ({weight:.0f}% weight)", unsafe_allow_html=True)
        if comp_name == "your_recent_sales" and comp_data.get("sample_size"):
            st.caption(f"  Based on {comp_data['sample_size']} recent sales ({comp_data.get('confidence', 'N/A')} confidence)")
        elif comp_name == "market_hub_price" and comp_data.get("volatility_dampened"):
            st.caption(f"  Volatility-dampened (vol={comp_data.get('volatility_pct', 0):.1f}%) — hub weight reduced to {weight:.0f}%")
        elif comp_name == "supply_demand" and comp_data.get("days_of_supply") is not None:
            st.caption(f"  {comp_data.get('label', '')}")
        elif comp_name == "buy_sell_spread" and comp_data.get("spread_pct") is not None:
            st.caption(f"  {comp_data.get('label', '')}")

    fill_rate = selected_order.get("fill_rate_velocity")
    if fill_rate:
        fr_conf = fill_rate.get("confidence", "low")
        fr_txns = fill_rate.get("transaction_count", 0)
        fr_days = fill_rate.get("day_span", 0)
        fr_raw = fill_rate.get("daily_velocity_raw", 0)
        fr_adj = fill_rate.get("daily_velocity_adjusted", 0)
        fr_median = fill_rate.get("median_historical_price", 0)
        elastic = fill_rate.get("elasticity_factor", 1.0)
        st.write(f"**Historical Fill Rate** ({fr_conf} confidence — {fr_txns} sales over {fr_days}d):")
        st.caption(
            f"Raw velocity: {fr_raw:.2f} units/day  |  "
            f"Adjusted (elasticity {elastic:.2f}×): {fr_adj:.2f} units/day  |  "
            f"Median historical sale price: {format_isk_short(fr_median)}"
        )

    conc = selected_order.get("seller_concentration")
    if conc and conc.get("risk_label"):
        sniper = conc.get("sniper_risk", False)
        icon = "🔴" if sniper else ("🟡" if conc.get("front_2_volume_pct", 0) > 60 else "🟢")
        st.write(f"**Queue Concentration:** {icon} {conc.get('risk_label', '')}")
        if conc.get("note"):
            st.caption(
                f"Top level: {conc.get('front_1_volume_pct', 0):.0f}% of visible volume  |  "
                f"Top 2 levels: {conc.get('front_2_volume_pct', 0):.0f}%  |  "
                f"{conc.get('num_price_levels', 0)} price levels  |  "
                f"{conc.get('note', '')}"
            )

    price_band = selected_order.get("price_band")
    min_margin_pct = selected_order.get("min_target_margin_pct")
    if price_band:
        st.write(f"**Price Band** (min target margin: {min_margin_pct or 8:.1f}%):")
        pb_cols = st.columns(3)
        for tier_key, col in [("aggressive", pb_cols[0]), ("target", pb_cols[1]), ("premium", pb_cols[2])]:
            tier = price_band.get(tier_key, {})
            if not tier:
                continue
            with col:
                st.metric(tier.get("label", tier_key.title()), format_isk_short(tier.get("price")) if tier.get("price") else "—")
                details = []
                if tier.get("estimated_sell_days") is not None:
                    details.append(f"~{tier['estimated_sell_days']:.1f}d to sell")
                if tier.get("isk_per_day") is not None:
                    details.append(f"{format_isk_short(tier['isk_per_day'])}/day")
                if tier.get("net_margin_pct") is not None:
                    details.append(f"{tier['net_margin_pct']:.1f}% margin")
                if details:
                    st.caption("  \n".join(details))


# ── Corp order row builders ───────────────────────────────────────────────────

#: {owner kind: {name: error}} of the last refresh, shown after the rerun it triggers.
_REFRESH_ERRORS_KEY = "market_orders_refresh_errors"


def _render_market_orders(runtime: object, img_renderer: object) -> None:
    for owner_kind, errors in (st.session_state.pop(_REFRESH_ERRORS_KEY, None) or {}).items():
        show_errors(errors, f"Refresh: {owner_kind}")
    all_orders = []
    try:
        response = fetch_market_orders()
        all_orders = list(response.get("data", []))
    except Exception as e:
        st.error(f"Error fetching market orders: {str(e)}")
        return
    show_batch_errors(response, "Character")

    # Merge corp orders from the ESI corporation endpoint (adds orders placed by other characters).
    # Read once per run: the refresh below reuses it (one warning when it fails).
    director_corp_ids = _get_director_corp_ids()
    char_order_ids: set[int] = {int(o["order_id"]) for o in all_orders if o.get("order_id") is not None}
    for corp_id in director_corp_ids:
        try:
            corp_orders = fetch_corp_market_orders_enriched(corp_id)
            for o in corp_orders:
                oid = o.get("order_id")
                if oid is not None and int(oid) not in char_order_ids:
                    all_orders.append(o)
                    char_order_ids.add(int(oid))
        except Exception as e:
            st.error(f"Error fetching corporation {corp_id} market orders: {str(e)}")

    # Build Relist Priority map: (type_name, price, station) → "High" / "Medium" / "Low" / ""
    sell_raw_all = [o for o in all_orders if not o.get("is_buy_order")]
    sell_raw_sorted = sorted(sell_raw_all, key=lambda o: o.get("reprice_priority_score", 0), reverse=True)
    priority_map: dict = {}
    for rank, o in enumerate(sell_raw_sorted, start=1):
        score = o.get("reprice_priority_score", 0)
        label = "" if score <= 0 else "High" if rank <= 3 else "Medium" if rank <= 10 else "Low"
        key = (o.get("type_name", ""), float(o.get("price") or 0), o.get("station", ""))
        priority_map[key] = label

    selected_owner = "All"
    sell_orders, buy_orders = _build_order_rows(all_orders, priority_map=priority_map)

    if sell_orders:
        df = pd.DataFrame(sell_orders)
        df = df.reset_index(drop=True).sort_values(by=["Type", "Price"], ascending=[True, True])

        # Owner filter + refresh button
        owner_col, refresh_col, filler = st.columns([1, 2, 3])
        with owner_col:
            owners = ["All"] + sorted(df["Owner"].unique())
            selected_owner = st.selectbox("Filter by Owner", owners, index=0, label_visibility="hidden")
            if selected_owner != "All":
                df = df[df["Owner"] == selected_owner]
        with refresh_col:
            st.write("<br>", unsafe_allow_html=True)
            if st.button("Refresh Market Orders"):
                with st.spinner("Refreshing market orders..."):
                    refresh_errors: dict[str, dict[str, str]] = {"Character": {}, "Corporation": {}}
                    try:
                        refresh_errors["Character"].update(refresh_market_orders() or {})
                    except Exception as e:
                        st.error(f"Refresh failed: {str(e)}")
                    for corp_id in director_corp_ids:
                        try:
                            refresh_errors["Corporation"].update(refresh_corp_market_orders(corp_id) or {})
                        except Exception as e:
                            st.error(f"Corp refresh failed: {str(e)}")
                    # Partial failures: named after the rerun below.
                    st.session_state[_REFRESH_ERRORS_KEY] = {k: v for k, v in refresh_errors.items() if v}
                clear_market_orders_cache()
                clear_corp_market_orders_cache()
                _rerun()
        with filler:
            st.write("")

        st.subheader("Selling")
        pricing_warning = _pricing_issues_warning([o for o in all_orders if not o.get("is_buy_order")])
        if pricing_warning:
            st.warning(pricing_warning)

        sell_raw_filtered = [
            o for o in all_orders
            if not o.get("is_buy_order") and (selected_owner == "All" or o.get("owner") == selected_owner)
        ]
        stats = _compute_sell_stats(sell_raw_filtered)
        _render_sell_stats_box(stats, _realized_isk_per_day_or_reason())
        st.caption(
            "Est. ISK/day adds every order's profit over its own estimated days to sell; Realized ISK/day is "
            "the profit ledger's last 30 days. Slow Movers sell in more than the planner's maximum days to sell; "
            "Sell Now: a Jita 4-4 buy order takes their units at a profit (after sales tax) today."
        )
        st.write("")  # spacing below stat box

        isk_cols = ["Price", "Total Price", "Price Difference"]
        if "Advised Price" in df.columns:
            isk_cols.append("Advised Price")
        if "ISK/day (Adv.)" in df.columns:
            isk_cols.append("ISK/day (Adv.)")
        if "Instant Sell Profit" in df.columns:
            isk_cols.append("Instant Sell Profit")

        _render_orders_grid(df, runtime=runtime, img_renderer=img_renderer, isk_cols=isk_cols, min_volume=False, key="market_orders_sell")
    else:
        st.info("No market sell orders found.")

    if buy_orders:
        st.subheader("Buying")
        buy_pricing_warning = _pricing_issues_warning([o for o in all_orders if o.get("is_buy_order")])
        if buy_pricing_warning:
            st.warning(buy_pricing_warning)
        df_buy = pd.DataFrame(buy_orders)
        df_buy = df_buy.reset_index(drop=True).sort_values(by=["Type", "Price"], ascending=[True, False])
        if selected_owner != "All":
            df_buy = df_buy[df_buy["Owner"] == selected_owner]

        _render_buy_stats_box(df_buy)
        st.write("")

        _render_orders_grid(df_buy, runtime=runtime, img_renderer=img_renderer, isk_cols=["Price", "Total Price", "Price Difference", "Escrow Remaining"], min_volume=True, key="market_orders_buy")
    else:
        st.info("No market buy orders found.")

    # Pricing analysis panel
    if sell_orders:
        st.divider()
        st.subheader("📊 Pricing Analysis")
        full_sell_orders = [o for o in all_orders if not o.get("is_buy_order")]
        if full_sell_orders:
            order_options = [
                f"{o.get('type_name', 'Unknown')} @ {o.get('station', 'Unknown')} - {_order_price_label(o.get('price'))}/unit"
                for o in full_sell_orders
            ]
            selected_idx = st.selectbox(
                "Select order to view detailed pricing analysis",
                range(len(order_options)),
                format_func=lambda i: order_options[i],
            )
            _render_pricing_analysis(full_sell_orders[selected_idx])


def _get_director_corp_ids() -> list[int]:
    from streamlit_ui.api import corporations

    try:
        corps = corporations.fetch_director_corporations()
    except RuntimeError as exc:
        st.warning(f"Corporation market orders are not shown: {exc}")
        return []
    return [int(c["corporation_id"]) for c in corps]



# ── Main render ───────────────────────────────────────────────────────────────

def render():
    st.header("Market Orders")

    runtime = require_aggrid()
    img_renderer = js_icon_cell_renderer(JsCode=runtime.js_code, size_px=24)

    _render_market_orders(runtime=runtime, img_renderer=img_renderer)
