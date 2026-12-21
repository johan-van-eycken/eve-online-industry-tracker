import logging

import streamlit as st # pyright: ignore[reportMissingImports]
import pandas as pd # pyright: ignore[reportMissingModuleSource, reportMissingImports]
import json
from datetime import datetime, timedelta, timezone
from typing import Any, cast

from streamlit_ui.components.assets_ui import (
    ASSET_FLOAT_COLUMNS,
    ASSET_INT_COLUMNS,
    ASSET_ISK_COLUMNS,
    apply_location_names,
    build_asset_display_frame,
    render_asset_dataframe,
    render_asset_summary,
    render_ship_cards,
    summarize_asset_items,
)
from eve_online_industry_tracker.application.corporations.wallet_age import wallet_age_hours, wallet_stale_reason
from streamlit_ui.api.admin_settings import settings_values
from streamlit_ui.api.client import api_get
from streamlit_ui.components.batch_errors import show_batch_errors
from streamlit_ui.components.formatters import format_datetime, format_date_countdown, format_isk, format_date_into_age
from streamlit_ui.state.session_state import ensure_state_defaults, ensure_valid_state_value
from streamlit_ui.api.streamlit_client import cached_api_get
from streamlit_ui.components.aggrid_formatters import js_category_text_style, js_icon_cell_renderer
from streamlit_ui.components.wallet_ui import build_tooltip, camel_case_header, range_preset_control, render_income_expense_tile, wallet_journal_view, wallet_transactions_view
from streamlit_ui.components.webpage_ui import render_aggrid_table, require_aggrid
from streamlit_ui.api.industry_jobs import fetch_active_industry_jobs
from eve_online_industry_tracker.application.corporations.war_status import parse_esi_datetime, war_live_at
from streamlit_ui.state.war_banner import (
    at_war,
    exposed_structures_text,
    fuel_burn_per_hour,
    fuel_to_keep,
    pilot_assets_from_response,
    render_war_banners,
    war_banner_rows,
    state_html,
    top_assets_by_isk_per_m3,
    war_grace_hours,
    wars_table_rows,
)


_PREFERENCES_NAMESPACE = "corporations_details"


NO_WALLETS_REPORTED = "No wallets reported"
WALLETS_UNREADABLE = "Unavailable (wallet data unreadable, see the logs)"
NO_MASTER_WALLET = "No master wallet (division 1) reported"


def _master_wallet_balance_and_reason(wallets_raw) -> tuple[float | None, str | None]:
    """(master wallet (division 1) balance, None), or (None, why there is
    none): no wallets reported at all, unreadable wallet data, or no
    division 1 among them. Never ISK 0 for a balance nobody reported."""
    try:
        if isinstance(wallets_raw, str):
            wallets = json.loads(wallets_raw) if wallets_raw.strip() else None
        else:
            wallets = wallets_raw
        if not wallets:
            return None, NO_WALLETS_REPORTED
        master_wallet = next((wallet for wallet in wallets if str(wallet.get("division")) == "1"), None)
        if master_wallet is None:
            return None, NO_MASTER_WALLET
        balance = master_wallet.get("balance")
        if balance is None:
            return None, WALLETS_UNREADABLE
        return float(balance), None
    except (ValueError, TypeError, AttributeError) as exc:
        # Malformed JSON, a non-list or a non-dict wallet entry.
        logging.warning("Corporation wallets could not be read for the master wallet balance: %s", exc)
        return None, WALLETS_UNREADABLE


def _extract_master_wallet_balance(wallets_raw) -> float | None:
    """The master wallet (division 1) balance; None when there is none to show."""
    return _master_wallet_balance_and_reason(wallets_raw)[0]


def _wallet_age(refreshed_at, max_age_hours: float) -> tuple[str, str | None]:
    """("read 1.5 h ago" | "never read", stale reason or None); a NaN/missing value counts as never read."""
    refreshed_at = refreshed_at if isinstance(refreshed_at, str) else None
    now = datetime.now(timezone.utc)
    age = wallet_age_hours(refreshed_at, now)
    return (f"read {age:.1f} h ago" if age is not None else "never read"), wallet_stale_reason(refreshed_at, now, max_age_hours)


def _master_wallet_label(balance: float | None, reason: str | None = None) -> str:
    if balance is None:
        return reason or WALLETS_UNREADABLE
    return format_isk(balance)


def _render_asset_table(
    render_table,
    df: pd.DataFrame,
    *,
    key: str,
    height: int | None = None,
    prefer_container_names: bool = False,
    prefer_ship_names: bool = False,
) -> None:
    df_display = build_asset_display_frame(
        df,
        prefer_container_names=prefer_container_names,
        prefer_ship_names=prefer_ship_names,
    )
    render_table(
        df_display,
        key=key,
        image_cols=["image_url"],
        number_cols_0=[column for column in ASSET_INT_COLUMNS if column in df_display.columns],
        number_cols_2=[column for column in ASSET_FLOAT_COLUMNS if column in df_display.columns],
        isk_cols=[column for column in ASSET_ISK_COLUMNS if column in df_display.columns],
        height=height,
    )


def _fetch_current_corporation_assets(corporation_id: int) -> list[dict]:
    response = api_get(f"/corporations/assets?corporation_id={int(corporation_id)}", timeout_seconds=180) or {}
    if response.get("status") != "success":
        raise RuntimeError(response.get("message") or "Failed to refresh corporation assets")
    show_batch_errors(response, "Corporation")

    data = response.get("data") or []
    if not isinstance(data, list):
        return []

    for row in data:
        if not isinstance(row, dict):
            continue
        try:
            if int(row.get("corporation_id") or 0) == int(corporation_id):
                assets = row.get("assets") or []
                return assets if isinstance(assets, list) else []
        except (ValueError, TypeError):
            continue

    return []


def _render_corporation_assets_tab(render_table, corp_row: dict) -> None:
    st.subheader("Assets")

    selected_corporation_id = int(corp_row.get("corporation_id") or 0)
    override_key = f"corporation_assets_override_{selected_corporation_id}"
    status_key = f"corporation_assets_refresh_status_{selected_corporation_id}"

    refresh_col, status_col = st.columns([1, 5])
    with refresh_col:
        if st.button("Refresh Assets", key=f"refresh_corporation_assets_{selected_corporation_id}"):
            try:
                st.session_state[override_key] = _fetch_current_corporation_assets(selected_corporation_id)
                st.session_state[status_key] = ("success", "Showing refreshed current assets.")
            except RuntimeError as exc:
                st.session_state[status_key] = ("error", f"Failed to refresh current assets: {exc}")
    with status_col:
        status_payload = st.session_state.get(status_key)
        if isinstance(status_payload, tuple) and len(status_payload) == 2:
            level, message = status_payload
            if level == "success":
                st.caption(str(message))
            elif level == "error":
                st.error(str(message))

    try:
        corp_assets = st.session_state.get(override_key, corp_row.get("assets", []))
        assets_df = pd.DataFrame(corp_assets)
    except Exception:
        st.warning("No corporation assets data available.")
        st.stop()

    if assets_df.empty or "location_type" not in assets_df.columns:
        st.warning("No corporation assets data available.")
        st.stop()
    assets_df = assets_df[assets_df["location_type"] != "solar_system"]
    assets_df, location_names = apply_location_names(assets_df)
    sorted_location_ids = sorted(location_names.keys(), key=lambda location_id: location_names[location_id].lower())

    asset_map = {f"{row['type_name']}": row["item_id"] for _, row in assets_df.iterrows()}
    dropdown_options = ["Find asset by name:"] + sorted(list(asset_map.keys()))
    selected_asset_label = st.selectbox(
        "Find asset by name:",
        options=dropdown_options,
        label_visibility="collapsed",
    )

    selected_location_id = None
    selected_asset_id = None
    if selected_asset_label != "Find asset by name:":
        selected_asset_id = asset_map[selected_asset_label]
        selected_asset_row = assets_df[assets_df["item_id"] == selected_asset_id].iloc[0]
        selected_location_id = selected_asset_row["top_location_id"]

    loc_index = sorted_location_ids.index(selected_location_id) if selected_location_id in sorted_location_ids else 0
    selected_location_id = st.selectbox(
        "Select a Location:",
        options=sorted_location_ids,
        format_func=lambda location_id: location_names[location_id],
        index=loc_index,
    )

    st.divider()
    if not selected_location_id:
        return

    office_folder_item_ids = assets_df[
        (assets_df["location_flag"] == "OfficeFolder") & (assets_df["location_id"] == selected_location_id)
    ]["item_id"].unique()

    division_flags = ["CorpSAG1", "CorpSAG2", "CorpSAG3", "CorpSAG4", "CorpSAG5", "CorpSAG6", "CorpSAG7"]
    division_labels = [
        "*1st Division*",
        "*2nd Division*",
        "*3rd Division*",
        "*4th Division*",
        "*5th Division*",
        "*6th Division*",
        "*7th Division*",
    ]
    container_mask = (
        ((assets_df["location_id"] == selected_location_id) | (assets_df["location_id"].isin(office_folder_item_ids)))
        & (assets_df["is_container"])
        & (assets_df["location_flag"].isin(division_flags))
    )
    containers: pd.DataFrame = cast(pd.DataFrame, assets_df.loc[container_mask, :]).sort_values(by=["container_name"])

    for division_flag, division_label in zip(division_flags, division_labels):
        division_containers = containers[containers["location_flag"] == division_flag]
        direct_items = assets_df[
            ((assets_df["location_id"] == selected_location_id) | (assets_df["location_id"].isin(office_folder_item_ids)))
            & (assets_df["location_flag"] == division_flag)
            & (~assets_df["is_container"])
        ]
        has_items = not direct_items.empty
        for _, container in division_containers.iterrows():
            if not assets_df[assets_df["location_id"] == container["item_id"]].empty:
                has_items = True
                break

        if not has_items:
            continue

        st.markdown(division_label)
        if not direct_items.empty:
            render_asset_summary(direct_items)
            _render_asset_table(
                render_table,
                direct_items,
                key=f"corp_assets_direct_{int(selected_location_id)}_{division_flag}",
                height=320,
            )

        for _, container in division_containers.iterrows():
            items_in_container = assets_df[assets_df["location_id"] == container["item_id"]]
            is_selected = selected_asset_id in items_in_container["item_id"].values
            if items_in_container.empty:
                continue

            _, _, total_value = summarize_asset_items(items_in_container)
            with st.expander(
                f"{container['container_name']} ({items_in_container['type_name'].nunique()} unique items, Total Value: {total_value:,.2f} ISK)",
                expanded=is_selected,
            ):
                used_volume = float((items_in_container["type_volume"] * items_in_container["quantity"]).sum())
                max_capacity = container.get("type_capacity", None)
                if max_capacity and max_capacity > 0:
                    percent_full = min(used_volume / max_capacity, 1.0)
                    st.progress(percent_full, text=f"{used_volume:,.2f} / {max_capacity:,.2f} m³ used")
                else:
                    st.info("No capacity information available for this container.")

                render_asset_dataframe(
                    items_in_container,
                    height=320,
                )

    st.markdown("**Corporation Deliveries:**")
    exclude_flags = ["RigSlot0", "RigSlot1", "RigSlot2", "ServiceSlot0", "ServiceSlot1", "ServiceSlot2"]
    deliveries_items = assets_df[
        (assets_df["location_id"] == selected_location_id)
        & ~(assets_df["is_container"] | assets_df["is_ship"] | assets_df["is_asset_safety_wrap"] | assets_df["is_office_folder"])
        & (~assets_df["location_flag"].isin(exclude_flags + ["StructureFuel", "QuantumCoreRoom"]))
    ]
    if deliveries_items.empty:
        with st.expander("No corporation deliveries found at this location."):
            st.info("No corporation deliveries found at this location.")
    else:
        render_asset_summary(deliveries_items)
        _render_asset_table(
            render_table,
            deliveries_items,
            key=f"corp_assets_deliveries_{int(selected_location_id)}",
            height=420,
        )
    st.divider()

    for title, flag in [("Structure Fuel:", "StructureFuel"), ("Quantum Core Room:", "QuantumCoreRoom")]:
        items = assets_df[(assets_df["location_id"] == selected_location_id) & (assets_df["location_flag"] == flag)]
        if items.empty:
            continue
        st.markdown(f"**{title}**")
        render_asset_summary(items)
        _render_asset_table(
            render_table,
            items,
            key=f"corp_assets_special_{int(selected_location_id)}_{flag}",
            height=320,
        )
        st.divider()

    assetsafety_locations = assets_df[assets_df["is_asset_safety_wrap"]]["location_id"].unique()
    if selected_location_id in assetsafety_locations:
        st.markdown("**Asset Safety:**")
        wraps = assets_df[assets_df["is_asset_safety_wrap"]]
        if wraps.empty:
            with st.expander("No Asset Safety Wraps found at this location."):
                st.info("No Asset Safety Wraps found at this location.")
        else:
            for _, wrap in wraps.iterrows():
                items_in_wrap = assets_df[assets_df["location_id"] == wrap["item_id"]]
                _, _, total_value = summarize_asset_items(items_in_wrap)
                label = f"{wrap['type_name']} ({items_in_wrap['quantity'].sum()} items, Total Value: {total_value:,.2f} ISK)"
                with st.expander(label):
                    if items_in_wrap.empty:
                        st.info("No items in this container.")
                    else:
                        render_asset_dataframe(
                            items_in_wrap,
                            height=420,
                            prefer_container_names=True,
                            prefer_ship_names=True,
                        )
        st.divider()

    ships = assets_df[(assets_df["location_id"] == selected_location_id) & (assets_df["is_ship"])]
    ships = ships.sort_values(by=["ship_name"])
    st.markdown("**Ships:**")
    if ships.empty:
        with st.expander("No ships found at this location."):
            st.info("No ships found at this location.")
    else:
        render_asset_summary(ships)
        render_ship_cards(ships)

def _reinforce_hour_text(hour) -> str:
    return "N/A" if hour is None or pd.isna(hour) else f"{int(hour):02d}:00 UTC"


def _latest_alert_text(corp_row: dict, structure_id) -> str:
    alert = next((a for a in corp_row.get("structure_alerts") or [] if a.get("structure_id") == structure_id), None)
    return f"{alert.get('type')} ({format_datetime(alert.get('timestamp'))})" if alert else "none"


def _render_war_checklist(struct, corp_row: dict, jobs: list[dict] | None, char_assets: list[dict], grace_hours: float, now: datetime) -> None:
    """Per structure of a corp at war: what to deliver, what ends too late, what to carry out, how much fuel to keep."""
    sid = int(struct.get("structure_id") or 0)
    live = war_live_at(corp_row.get("wars") or [], corporation_id=corp_row.get("corporation_id"),
                       alliance_id=corp_row.get("alliance_id"), now=now)
    if live is None:
        return
    cutoff = live + timedelta(hours=grace_hours)
    with st.expander("War checklist"):
        if jobs is None:
            st.warning("Running jobs could not be read, so the job items are unknown.")
            here: list[dict] = []
        else:
            here = [j for j in jobs if int(j.get("facility_id") or 0) == sid]
        ends = [(j, parse_esi_datetime(j.get("end_date"))) for j in here]

        def _jobs_text(items: list[tuple[dict, datetime | None]]) -> str:
            return "\n".join(f"- {j.get('product_name') or j.get('blueprint_name')} x{j.get('runs')} (ends {format_datetime(j.get('end_date'))})" for j, _ in items) or "- none"

        if jobs is not None:
            st.markdown("**(a) Ready to deliver**\n" + _jobs_text([(j, e) for j, e in ends if e and e <= now]))
            st.markdown(f"**(b) Ending after {format_datetime(cutoff.strftime('%Y-%m-%dT%H:%M:%SZ'))} (war live + {grace_hours:g}h)**\n"
                        + _jobs_text([(j, e) for j, e in ends if e and e > cutoff]))

        assets_here = [a for a in list(corp_row.get("assets") or []) + char_assets if int(a.get("top_location_id") or 0) == sid]
        top, bp_count, bp_m3 = top_assets_by_isk_per_m3(assets_here)
        lines = [f"- {a.get('type_name')}: {a['isk_per_m3']:,.0f} ISK/m³ ({float(a.get('quantity') or 0) * float(a.get('type_volume') or 0):,.1f} m³)" for a in top]
        lines.append(f"- Blueprints: {bp_count} ({bp_m3:,.1f} m³)")
        st.markdown("**(c) Top assets by ISK per m³ (corp + pilots; see the warning above if pilots could not be read)**\n" + "\n".join(lines))

        blocks = sum(float(a.get("quantity") or 0) for a in corp_row.get("assets") or []
                     if int(a.get("location_id") or 0) == sid and a.get("location_flag") == "StructureFuel"
                     and "Fuel Block" in str(a.get("type_name")))
        expires = parse_esi_datetime(struct.get("fuel_expires"))
        burn = fuel_burn_per_hour(blocks, expires, now)
        last_end = max((e for _, e in ends if e), default=None)
        until = max([live + timedelta(days=7)] + ([last_end] if last_end else []))
        keep = fuel_to_keep(blocks, expires, now, until=until)
        if burn is None or keep is None:
            st.markdown("**(d) Fuel to keep:** unknown (no fuel blocks or fuel expiry on record)")
        else:
            st.markdown(f"**(d) Fuel to keep:** {keep:,.0f} blocks ({burn:,.1f}/h until {format_datetime(until.strftime('%Y-%m-%dT%H:%M:%SZ'))})")


def render():
    runtime = require_aggrid()
    img_renderer = js_icon_cell_renderer(JsCode=runtime.js_code, size_px=24)
    wallet_text_style = js_category_text_style(JsCode=runtime.js_code)
    wallet_right_style = js_category_text_style(JsCode=runtime.js_code, align="right")

    def _wallet_column_configs(df: pd.DataFrame, *, numeric_cols: list[str] | None = None, image_cols: list[str] | None = None) -> dict[str, dict[str, Any]]:
        numeric_set = set(numeric_cols or [])
        image_set = set(image_cols or [])
        configs: dict[str, dict[str, Any]] = {}
        for column in df.columns:
            config: dict[str, Any] = {
                "headerName": camel_case_header(column),
            }
            if column not in image_set:
                config["cellStyle"] = wallet_right_style if column in numeric_set else wallet_text_style
            configs[column] = config
        return configs

    def _render_aggrid_table(
        df_in: pd.DataFrame,
        *,
        key: str,
        isk_cols: list[str] | None = None,
        number_cols_0: list[str] | None = None,
        number_cols_2: list[str] | None = None,
        image_cols: list[str] | None = None,
        image_pin_left: bool = True,
        hidden_cols: list[str] | None = None,
        column_configs: dict[str, dict[str, Any]] | None = None,
        auto_size_columns: bool = False,
        height: int | None = None,
        height_max: int = 800,
    ) -> None:
        render_aggrid_table(
            df_in,
            runtime=runtime,
            key=key,
            isk_cols=isk_cols,
            number_cols_0=number_cols_0,
            number_cols_2=number_cols_2,
            image_cols=image_cols,
            image_renderer=img_renderer,
            image_pin_left=image_pin_left,
            hidden_cols=hidden_cols,
            column_configs=column_configs,
            auto_size_columns=auto_size_columns,
            height=height,
            height_max=height_max,
        )

    # -- Custom Style --
    st.markdown("""
    <style>
    .tile-member {
        background-color: #23272f;
        padding: 14px;
        border-radius: 10px;
        box-shadow: 1px 1px 6px rgba(0,0,0,0.3);
        text-align: center;
        margin-bottom: 10px;
        border: 1px solid #444;
    }
    .tile-member.ceo {
        border: 3px solid gold;
    }
    .tile-member .ceo-label {
        color: gold;
        font-weight: bold;
        font-size: 13px;
        margin-bottom: 2px;
    }
    .tile-member .member-label {
        color: #aaa;
        font-weight: bold;
        font-size: 13px;
        margin-bottom: 2px;
    }
    .tile-structure {
        background-color: #23272f;
        padding: 16px;
        border-radius: 10px;
        box-shadow: 1px 1px 6px rgba(0,0,0,0.3);
        text-align: center;
        margin-bottom: 10px;
    }
    .tooltip {
        position: relative;
        display: inline-block;
        cursor: pointer;
    }
    .tooltip .tooltiptext {
        visibility: hidden;
        width: 520px;
        background-color: #1e293b;
        color: #f0f0f0;
        text-align: left;
        padding: 10px;
        border-radius: 8px;
        position: absolute;
        z-index: 10;
        bottom: 125%;
        left: 50%;
        transform: translateX(-50%);
        opacity: 0;
        transition: opacity 0.3s;
        font-size: 13px;
        line-height: 1.4;
        box-shadow: 0 2px 8px rgba(0,0,0,0.5);
    }
    .tooltip:hover .tooltiptext {
        visibility: visible;
        opacity: 1;
    }
    .tooltip .service-online {
        color: #22c55e;
        font-weight: bold;
    }
    .tooltip .service-offline {
        color: #ef4444;
        font-weight: bold;
    }
    </style>
    """, unsafe_allow_html=True)

    st.subheader("Corporations")

    # Fetch all corporations data from backend
    try:
        corporations_response = cached_api_get("/corporations") or {}
        if corporations_response.get("status") != "success":
            st.error(f"Failed to get corporations data: {corporations_response.get('message', 'Unknown error')}")
            st.stop()
        
        corporations_list = corporations_response.get("data", [])
    except Exception as e:
        st.error(f"Failed to get corporations data: {e}")
        st.stop()

    now = datetime.now(timezone.utc)
    for banner_row in war_banner_rows(corporations_list):
        render_war_banners(banner_row, now)

    df = pd.DataFrame(corporations_list)
    wallet_max_age = settings_values("daily_planner", ("wallet_max_age_hours",))[0]["wallet_max_age_hours"]

    # Voeg een logo-url toe indien gewenst (EVE image server)
    if "logo_url" not in df.columns:
        df["logo_url"] = df["corporation_id"].apply(
            lambda cid: f"https://images.evetech.net/corporations/{cid}/logo?size=128"
        )

    # Toon corporations als tegels
    cards_per_row = 4
    for i in range(0, len(df), cards_per_row):
        cols = st.columns(cards_per_row)
        for j, col in enumerate(cols):
            if i + j >= len(df):
                break
            row = df.iloc[i + j]
            ceo_name = row.get("ceo_name")
            tax_rate = row.get("tax_rate")
            tax_rate_str = f"{tax_rate*100:.2f}%" if tax_rate is not None else "N/A"
            war_eligible = row.get("war_eligible")
            war_eligible_str = "Yes" if war_eligible else "No"
            if at_war(corporations_list[i + j], now):
                war_eligible_str = f'<span style="color:#ef4444; font-weight:bold;">{war_eligible_str}</span>'
            has_director = bool(row.get("has_director_access", True))

            # --- Extract Master Wallet balance ---
            master_wallet_balance, master_wallet_reason = _master_wallet_balance_and_reason(row.get("wallets", None))
            age_text, stale_reason = _wallet_age(row.get("wallets_refreshed_at"), wallet_max_age)

            border_style = "2px solid #444" if has_director else "2px dashed #666"
            access_badge = "" if has_director else '<div style="font-size:11px; color:#f59e0b; margin-bottom:6px;">⚠ Limited Access</div>'
            ceo_html = f"CEO: {ceo_name}<br>" if ceo_name else ""
            wallet_html = (f"<b>Master Wallet Balance:</b><br><b>{_master_wallet_label(master_wallet_balance, master_wallet_reason)}</b>"
                           f"<br>{age_text}") if has_director else ""

            tile_html = (
                f'<div style="background-color: rgba(30,30,30,0.95); padding: 20px; border-radius: 10px; border: {border_style}; box-shadow: 2px 2px 10px rgba(0,0,0,0.5); text-align: center; margin-bottom: 10px;">'
                f'{access_badge}'
                f'<img src="{row["logo_url"]}" width="96" style="border-radius:8px; margin-bottom:10px;" />'
                f'<div style="font-size:16px; color:#f0f0f0;">'
                f'<b style="font-size:18px;">{row.get("corporation_name", "Unknown")}</b>&nbsp;'
                f'<span style="color:#aaa;">[{row.get("ticker", "")}]</span><br>'
                f'<b style="font-size:14px; color:#888;">(ID: {row.get("corporation_id", "")})</b><br>'
                f'{ceo_html}'
                f'Members: {row.get("member_count", "N/A")}<br>'
                f'Age: {format_date_into_age(row.get("date_founded"))}<br>'
                f'Tax Rate: {tax_rate_str}<br>'
                f'War Eligible: {war_eligible_str}<br><br>'
                f'{wallet_html}'
                f'</div></div>'
            )

            with col:
                st.markdown(tile_html, unsafe_allow_html=True)
                if has_director and stale_reason:
                    st.warning(stale_reason)

    st.divider()

    # Detailweergave: selecteer een corporation
    st.subheader("Corporation Details")
    corp_options = df.set_index("corporation_id")["corporation_name"].to_dict()
    corp_ids: list[int] = [int(x) for x in corp_options.keys()]
    selected_id = st.selectbox(
        "Select corporation:",
        options=corp_ids,
        format_func=lambda x: corp_options[x]
    )

    if not selected_id:
        return

    # Get selected corporation dict
    corp_row = next((c for c in corporations_list if c["corporation_id"] == selected_id), None)
    if not corp_row:
        st.warning(f"Corporation ({selected_id}) not found.")
        return

    has_director_access = bool(corp_row.get("has_director_access", True))

    if has_director_access:
        detail_sections = ["Members", "Wallet Journal", "Wallet Transactions", "Structures", "Wars", "Assets"]
    else:
        detail_sections = ["Members"]

    ensure_state_defaults({"corporation_details_active_tab": "Members"})
    ensure_valid_state_value(
        "corporation_details_active_tab",
        "Members",
        valid_values=detail_sections,
        coerce=str,
    )
    header_left, header_right = st.columns([3, 2])
    with header_left:
        selected_detail_section = st.segmented_control(
            "Corporation details",
            options=detail_sections,
            key="corporation_details_active_tab",
            label_visibility="collapsed",
        )

    wallet_range_preset = None
    with header_right:
        if selected_detail_section == "Wallet Journal":
            wallet_range_preset = range_preset_control(
                namespace=_PREFERENCES_NAMESPACE,
                label="Wallet Journal range",
                preference_key="wallet_journal_range_preset",
                state_key="corporation_wallet_journal_range_preset",
            )
        elif selected_detail_section == "Wallet Transactions":
            wallet_range_preset = range_preset_control(
                namespace=_PREFERENCES_NAMESPACE,
                label="Wallet Transactions range",
                preference_key="wallet_transactions_range_preset",
                state_key="corporation_wallet_transactions_range_preset",
            )

    render_war_banners(corp_row, now)

    # --- WARS TAB ---
    if selected_detail_section == "Wars":
        war_rows = wars_table_rows(corp_row.get("wars") or [], corp_row.get("corporation_id"), corp_row.get("alliance_id"), now)
        if not war_rows:
            st.info("No wars on record for this corporation.")
        else:
            st.dataframe(
                pd.DataFrame(war_rows).style.apply(lambda r: ["color: #888"] * len(r) if r["Status"] == "ended" else [""] * len(r), axis=1),
                hide_index=True, width="stretch",
            )

    # --- MEMBERS TAB ---
    if selected_detail_section == "Members":
        try:
            corp_members = corp_row.get("members", [])
            if corp_members is None:
                st.info("No members found for this corporation.")
            else:
                # CEO als eerste tile, rest alfabetisch
                ceo_id = corp_row.get("ceo_id")
                df_members = pd.DataFrame(corp_members)
                ceo = df_members[df_members["character_id"] == ceo_id]
                others = df_members[df_members["character_id"] != ceo_id].sort_values("character_name")
                df_members_sorted = pd.concat([ceo, others], ignore_index=True)

                def format_titles(titles):
                    if not titles or titles in ("", "null"):
                        return ""
                    if isinstance(titles, str):
                        try:
                            titles = json.loads(titles)
                        except ValueError:
                            return titles
                    if isinstance(titles, dict):
                        return titles.get("title_name", "")
                    if isinstance(titles, list):
                        return ", ".join(
                            t.get("title_name", str(t)) if isinstance(t, dict) else str(t)
                            for t in titles
                        )
                    return str(titles)

                cards_per_row = 5
                for i in range(0, len(df_members_sorted), cards_per_row):
                    cols = st.columns(cards_per_row)
                    for j, col in enumerate(cols):
                        if i + j >= len(df_members_sorted):
                            break
                        member = df_members_sorted.iloc[i + j]
                        titles_str = format_titles(member["titles"])
                        portrait_url = f"https://images.evetech.net/characters/{member['character_id']}/portrait?size=64"
                        is_ceo = member["character_id"] == ceo_id
                        border = "3px solid gold" if is_ceo else "1px solid #444"
                        crown = "👑 " if is_ceo else ""
                        div_class = "tile-member ceo" if is_ceo else "tile-member"
                        ceo_label_html = '<div class="ceo-label">CEO</div>' if is_ceo else '<div class="member-label">MEMBER</div>'
                        wallet_balance = member['character_wallet_balance'] if 'character_wallet_balance' in member else 0.0
                        with col:
                            st.markdown(
                                f"""
                                <div class="{div_class}">
                                    {ceo_label_html}
                                    <img src="{portrait_url}" width="64" style="border-radius:8px; margin-bottom:8px;" />
                                    <div style="font-size:15px; color:#f0f0f0;">
                                        <b>{crown}{member['character_name']}</b><br>
                                        <span style="color:#aaa;">ID: {member['character_id']}</span><br>
                                        <span style="font-size:13px;">{titles_str}</span><br>
                                        <br>
                                        <span><b> Wallet Balance:</b><br>
                                            {format_isk(wallet_balance)}
                                    </div>
                                </div>
                                """,
                                unsafe_allow_html=True
                            )
        except Exception as e:
            st.info(f"No members found for this corporation. ({e})")

    # --- STRUCTURES TAB ---
    if selected_detail_section == "Structures":
        try:
            corp_structures = corp_row.get("structures", [])
            df_struct = pd.DataFrame(corp_structures)
        except Exception as e:
            st.error(f"Failed to load corporation structures: {e}")
            st.exception(e)  # Shows the full stack trace in Streamlit
            st.stop()
        
        try:
            # Ensure types match for filtering
            df_struct["corporation_id"] = df_struct["corporation_id"].astype(int)
            selected_id_int = int(selected_id)

            df_struct_filtered = df_struct[df_struct["corporation_id"] == selected_id_int]

            corp_at_war = at_war(corp_row, now)
            exposed_text = exposed_structures_text(corp_row, df_struct_filtered.to_dict("records"), now)
            if exposed_text:
                st.error(exposed_text)
            jobs: list[dict] | None = []
            char_assets: list[dict] = []
            grace_hours = 24.0
            if corp_at_war:
                grace_hours = war_grace_hours(settings_values)
                try:
                    jobs = fetch_active_industry_jobs().get("jobs") or []
                except Exception:
                    jobs = None
                char_response = cached_api_get("/characters/assets", timeout_seconds=180)
                char_assets, pilot_problem = pilot_assets_from_response(char_response)
                if pilot_problem:
                    st.warning(pilot_problem)
                    show_batch_errors(char_response, "Character")

            # Now continue with rendering cards using df_struct_filtered
            cards_per_row = 3
            for i in range(0, len(df_struct_filtered), cards_per_row):
                cols = st.columns(cards_per_row)
                for j, col in enumerate(cols):
                    if i + j >= len(df_struct_filtered):
                        break
                    struct = df_struct_filtered.iloc[i + j]
                    # Structure afbeelding
                    type_id = struct.get('type_id', '')
                    type_img_url = f"https://images.evetech.net/types/{type_id}/icon?size=128" if type_id else ""
                
                    with col:
                        fuel_expires_str = format_datetime(struct.get('fuel_expires'))
                        st.markdown(
                            f"""
                            <div class="tile-structure">
                                <div class="tooltip">
                                    <img src="{type_img_url}" width="128" style="border-radius:8px; margin-bottom:8px;" />
                                    <div class="tooltiptext">
                                        <span>{struct.get('type_description', '')}</span><br><br>
                                        {struct.get('services', '')}
                                    </div>
                                </div>
                                <div style="font-size:15px; color:#f0f0f0;">
                                    <b>{struct.get('structure_name', 'Unknown')}</b><br>
                                    <span style="color:#aaa;">ID: {struct.get('structure_id', '')}</span><br>
                                    <span>Location: {struct.get('system_name', '')} - {struct.get('region_name', '')}</span><br>
                                    <span>Type: {struct.get('type_name', '')} - {struct.get('group_name', '')}</span><br>
                                    <span>State: {state_html(struct.get('state'), struct.get('state_timer_end'), now)}</span><br>
                                    <span>Reinforce hour: {_reinforce_hour_text(struct.get('reinforce_hour'))}</span><br>
                                    <span>Latest alert: {_latest_alert_text(corp_row, struct.get('structure_id'))}</span><br>
                                    <span>Fuel until: {format_datetime(struct.get('fuel_expires'))} ({format_date_countdown(struct.get('fuel_expires'))})</span><br><br>
                                </div>
                            </div>
                        """,
                            unsafe_allow_html=True
                        )
                        if corp_at_war:
                            _render_war_checklist(struct, corp_row, jobs, char_assets, grace_hours, now)
        except Exception as e:
            st.info("No structures found for this corporation.")
            st.error(str(e))

    if selected_detail_section == "Wallet Journal":
        journal_data = corp_row.get("wallet_journal", [])
        if not journal_data:
            st.warning("No wallet journal data found.")
            st.stop()
        try:
            range_preset = str(wallet_range_preset or "Past Month")
            journal_df = wallet_journal_view(journal_data, range_preset=range_preset)
            aggregated_journal = journal_df.groupby("category")["amount"].sum()
            journal_breakdown = journal_df.groupby(["category", "ref_type"])["amount"].sum()
            journal_income_tooltip = build_tooltip(journal_breakdown, "Income")
            journal_expense_tooltip = build_tooltip(journal_breakdown, "Expenses")

            render_income_expense_tile(
                income_label="Total Income",
                income_value=format_isk(aggregated_journal.get("Income", 0)),
                income_tooltip=journal_income_tooltip,
                expense_label="Total Expenses",
                expense_value=format_isk(-aggregated_journal.get("Expenses", 0)),
                expense_tooltip=journal_expense_tooltip,
            )

            _render_aggrid_table(
                journal_df,
                key=f"corporation_wallet_journal_{int(selected_id)}",
                isk_cols=[c for c in ["amount", "balance"] if c in journal_df.columns],
                hidden_cols=[
                    column
                    for column in [
                        "id",
                        "corporation_id",
                        "context_id",
                        "context_id_type",
                        "first_party_id",
                        "ref_type",
                        "second_party_id",
                        "tax_receiver_id",
                        "updated_at",
                        "wallet_journal_id",
                    ]
                    if column in journal_df.columns
                ],
                column_configs=_wallet_column_configs(
                    journal_df,
                    numeric_cols=[c for c in ["amount", "balance", "tax", "division"] if c in journal_df.columns],
                ),
                auto_size_columns=True,
            )
        except Exception as e:
            st.warning(f"No wallet journal data found. {e}")
            st.stop()

    if selected_detail_section == "Wallet Transactions":
        transactions_data = corp_row.get("wallet_transactions", [])
        if not transactions_data:
            st.warning("No wallet transactions data available.")
            st.stop()
        try:
            range_preset = str(wallet_range_preset or "Past Month")
            transactions_df = wallet_transactions_view(transactions_data, range_preset=range_preset)
            aggregated_transactions = transactions_df.groupby("category")["total_price"].sum()
            tx_breakdown = transactions_df.groupby(["category", "type_category_name"])["total_price"].sum()
            tx_income_tooltip = build_tooltip(tx_breakdown, "Income", join_labels=False)
            tx_expense_tooltip = build_tooltip(tx_breakdown, "Expenses", join_labels=False)

            render_income_expense_tile(
                income_label="Total Income",
                income_value=format_isk(aggregated_transactions.get("Income", 0)),
                income_tooltip=tx_income_tooltip,
                expense_label="Total Expenses",
                expense_value=format_isk(-aggregated_transactions.get("Expenses", 0)),
                expense_tooltip=tx_expense_tooltip,
            )

            _render_aggrid_table(
                transactions_df,
                key=f"corporation_wallet_transactions_{int(selected_id)}",
                isk_cols=[c for c in ["unit_price", "total_price"] if c in transactions_df.columns],
                number_cols_0=[c for c in ["quantity", "location_id"] if c in transactions_df.columns],
                image_cols=["Icon"],
                image_pin_left=False,
                hidden_cols=[
                    column
                    for column in [
                        "id",
                        "corporation_id",
                        "client_id",
                        "is_buy",
                        "is_personal",
                        "journal_ref_id",
                        "location_id",
                        "transaction_id",
                        "type_category_id",
                        "type_group_id",
                        "type_id",
                    ]
                    if column in transactions_df.columns
                ],
                column_configs=_wallet_column_configs(
                    transactions_df,
                    numeric_cols=[
                        c for c in ["division", "quantity", "location_id", "unit_price", "total_price"] if c in transactions_df.columns
                    ],
                    image_cols=["Icon"],
                ),
                auto_size_columns=True,
            )
        except Exception:
            st.warning("No wallet transactions data available.")
            st.stop()
        
    # --- CORPORATION ASSETS TAB ---
    if selected_detail_section == "Assets":
        _render_corporation_assets_tab(_render_aggrid_table, corp_row)