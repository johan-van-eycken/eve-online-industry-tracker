"""EVE game constants (ids, ceilings) shared across the app. Imports nothing from the app."""

JITA = "jita"
JITA_REGION_ID = 10000002  # The Forge
JITA_4_4_STATION_ID = 60003760  # Jita IV - Moon 4 - Caldari Navy Assembly Plant

# shortcut: only Jita 4-4 is supported, add a hub here when multi-hub trading is.
MARKET_HUBS: dict[str, dict] = {
    JITA: {"label": "Jita 4-4", "region_id": JITA_REGION_ID, "station_id": JITA_4_4_STATION_ID},
}

SKILL_ACCOUNTING = 16622
SKILL_BROKER_RELATIONS = 3446
TRITANIUM_TYPE_ID = 34
BLUEPRINT_CATEGORY_ID = 9
#: SDE groups.id "Science": the invention science and encryption skills.
SCIENCE_SKILL_GROUP_ID = 270
MARKET_ORDER_MAX_DURATION_DAYS = 90
#: EVE's research ceilings; a blueprint's ME/TE never leaves 0..10 / 0..20.
MAX_BLUEPRINT_ME = 10
MAX_BLUEPRINT_TE = 20
