from __future__ import annotations

from typing import Any

import streamlit as st

from streamlit_ui.api.daily_planner import fetch_ready_to_sell
from streamlit_ui.state.daily_planner_page import DailyPlannerPageState


def _note(row: dict[str, Any]) -> str:
    parts = []
    if row.get("cost_unknown_reason"):
        parts.append(f"cost unknown: {row['cost_unknown_reason']}")
    elif (row.get("buy") or {}).get("unknown_reason"):
        parts.append(f"buy orders unknown: {row['buy']['unknown_reason']}")
    if (row.get("sell") or {}).get("unknown_reason"):
        parts.append(f"sell order unknown: {row['sell']['unknown_reason']}")
    if row.get("name_unknown"):
        parts.append("type name unknown")
    if row.get("fees_note"):
        parts.append(row["fees_note"])
    return "; ".join(parts)


def ready_to_sell_rows(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """One display row per payload row; a value that is unknown is None, with its reason in Note."""
    out = []
    for r in payload.get("rows") or []:
        buy, sell = r.get("buy") or {}, r.get("sell") or {}
        out.append({
            "Type": r.get("type_name") or f"type {r.get('type_id')}",
            "Status": r.get("status"),
            "Units": r.get("units"),
            "Cost/unit": r.get("unit_cost"),
            "To buy orders": buy.get("units"),
            "Lowest buy price": buy.get("floor_price"),
            "Buy profit": buy.get("profit"),
            "Sell order units": sell.get("units"),
            "Advised price": sell.get("advised_price"),
            "Est. days": sell.get("est_days"),
            "ISK/day": sell.get("isk_per_day"),
            "Note": _note(r),
        })
    return out


def render_tab_ready_to_sell(state: DailyPlannerPageState) -> None:
    st.subheader("Ready to sell")
    st.caption("Buy units here are computed for this stock alone, independent of the plan's own reservation of "
               "the buy book.")
    st.caption("Stock in the sale containers and jobs still to deliver, newest first: the units Jita buy orders "
               "take at a profit now, and the advised sell order for the rest. Nothing is placed.")
    try:
        payload = fetch_ready_to_sell()
    except RuntimeError as exc:
        st.error(f"Ready to sell could not be loaded: {exc}")
        return
    for note in payload.get("notes") or []:
        st.warning(note)
    rows = ready_to_sell_rows(payload)
    if not rows:
        st.info("No stock to sell.")
        return
    import pandas as pd

    isk = st.column_config.NumberColumn(format="localized")
    st.dataframe(
        pd.DataFrame(rows), hide_index=True, width="stretch",
        column_config={
            "Cost/unit": isk, "Lowest buy price": isk, "Buy profit": isk, "Advised price": isk, "ISK/day": isk,
            "Est. days": st.column_config.NumberColumn(format="%.1f"),
        })
