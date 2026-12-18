"""The NPC-station market fees, from the admin settings industry/*.

    sales tax  = base_sales_tax_rate x (1 - accounting_skill_reduction x Accounting)
    broker fee = clamp(broker_fee_base
                       - broker_relations_reduction_per_level x Broker Relations
                       - faction_standing_reduction_per_point x the owner faction's standing
                       - corp_standing_reduction_per_point x the owner corporation's standing,
                       broker_fee_min, broker_fee_base)

The one copy of the formula: the producer (IndustryService's market fee
context), the character's stored market fees (Character.refresh_market_fees),
the price suggestion and the realized-profit fee estimates use it.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from eve_online_industry_tracker.config.admin_settings import ADMIN_SETTINGS_SCHEMA

_KEYS = ("base_sales_tax_rate", "accounting_skill_reduction", "broker_fee_base", "broker_fee_min",
         "broker_relations_reduction_per_level", "faction_standing_reduction_per_point",
         "corp_standing_reduction_per_point")


@dataclass(frozen=True)
class MarketFeeSettings:
    base_sales_tax_rate: float
    accounting_skill_reduction: float
    broker_fee_base: float
    broker_fee_min: float
    broker_relations_reduction_per_level: float
    faction_standing_reduction_per_point: float
    corp_standing_reduction_per_point: float

    @classmethod
    def from_admin(cls, admin_settings: Any) -> "MarketFeeSettings":
        """The industry/* settings, read now (a change applies to the next
        computation); the schema defaults without a settings store. A stored
        invalid value raises AdminSettingInvalid naming it."""
        specs = ADMIN_SETTINGS_SCHEMA["industry"]["settings"]
        values = {key: float(specs[key]["default"] if admin_settings is None else admin_settings.get("industry", key))
                  for key in _KEYS}
        return cls(**values)


def sales_tax_fraction(settings: MarketFeeSettings, *, accounting_level: int) -> float:
    rate = settings.base_sales_tax_rate * (1.0 - settings.accounting_skill_reduction * float(accounting_level))
    return max(0.0, min(1.0, rate))


def broker_fee_fraction(settings: MarketFeeSettings, *, broker_relations_level: int, faction_standing: float,
                        corp_standing: float) -> float:
    fee = (settings.broker_fee_base
           - settings.broker_relations_reduction_per_level * float(broker_relations_level)
           - settings.faction_standing_reduction_per_point * float(faction_standing)
           - settings.corp_standing_reduction_per_point * float(corp_standing))
    return max(settings.broker_fee_min, min(settings.broker_fee_base, fee))


def _assumed(settings: MarketFeeSettings, why: str) -> tuple[float, float, str]:
    tax = sales_tax_fraction(settings, accounting_level=0)
    broker = broker_fee_fraction(settings, broker_relations_level=0, faction_standing=0.0, corp_standing=0.0)
    return tax, broker, (f"fees assumed at {tax:.2%} sales tax and {broker:.2%} broker fee (no Accounting, Broker "
                         f"Relations or standings): {why}")


def fees_from_stored_market_fees(raw: Any, settings: MarketFeeSettings) -> tuple[float, float, str | None]:
    """(sales tax, broker fee, None) from a character's stored market fees
    (Character.refresh_market_fees: its skills and standings at Jita 4-4)
    with the current settings. Without them: the fees of an untrained
    character without standings (the highest, so a price is not set too low)
    and the reason they are assumed."""
    payload = raw
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except ValueError:
            return _assumed(settings, "the character's stored market fees are unreadable")
    if not payload:
        return _assumed(settings, "no stored market fees for the character (refresh it)")
    jita = payload.get("jita_4_4") if isinstance(payload, dict) else None
    if not isinstance(jita, dict):
        return _assumed(settings, "the character's stored market fees are unreadable")
    if jita.get("unknown_reason"):
        return _assumed(settings, str(jita["unknown_reason"]))
    skills, standings = jita.get("skills") or {}, jita.get("standings") or {}
    try:
        accounting = int(skills["accounting_level"])
        broker_relations = int(skills["broker_relations_level"])
        faction = float(standings.get("faction_standing") or 0.0)
        corp = float(standings.get("corp_standing") or 0.0)
    except (KeyError, TypeError, ValueError):
        return _assumed(settings, "the character's stored market fees lack its skills")
    return (sales_tax_fraction(settings, accounting_level=accounting),
            broker_fee_fraction(settings, broker_relations_level=broker_relations, faction_standing=faction,
                                corp_standing=corp),
            None)


def modification_fee_fraction(broker_fraction: float, abr_level: int) -> float:
    """The broker fee fraction of a price modification: broker rate x (1 - (0.5 + 0.06 x Advanced Broker
    Relations)) of the new value."""
    return broker_fraction * (1.0 - min(1.0, 0.5 + 0.06 * abr_level))


def relist_listings_per_unit(selling_days: float, order_duration_days: int) -> float:
    """How often a unit is relisted on average when the stock sells evenly over selling_days: at each
    order expiry k only the units still unsold (1 - k x duration / selling_days) are listed again."""
    expiries = int(selling_days / order_duration_days) if selling_days > 0 else 0
    return sum(max(0.0, 1.0 - k * order_duration_days / selling_days) for k in range(1, expiries + 1))


# ── Prices, margins and profit: the one margin basis is net proceeds ─────────────────

def net_unit(price: float, sales_tax: float, broker_fee: float) -> float:
    """What a unit sold at `price` pays out after sales tax and broker fee."""
    return price * (1.0 - sales_tax - broker_fee)


def margin(net: float, cost: float) -> float | None:
    """(net - cost) / net, as a fraction; None without positive net proceeds."""
    return (net - cost) / net if net > 0 else None


def break_even_price(cost: float | None, sales_tax: float, broker_fee: float) -> float | None:
    rate = 1.0 - sales_tax - broker_fee
    return cost / rate if cost and cost > 0 and rate > 0 else None


def min_target_price(cost: float | None, sales_tax: float, broker_fee: float, min_margin: float) -> float | None:
    """The price whose net proceeds leave `min_margin` over the cost: cost / ((1 - m)(1 - t - b))."""
    if min_margin <= 0 or min_margin >= 1:
        return None
    price = break_even_price(cost, sales_tax, broker_fee)
    return price / (1.0 - min_margin) if price is not None else None


def isk_per_day(net: float, cost: float | None, quantity: int, days: float | None) -> float | None:
    if not cost or cost <= 0 or not quantity or quantity <= 0 or not days or days <= 0:
        return None
    return (net - cost) * quantity / days
