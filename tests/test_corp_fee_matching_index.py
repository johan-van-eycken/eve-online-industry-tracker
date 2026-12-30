"""The corp fee matching reads each journal entry's date once per ledger run (entry_index), and matches
exactly as without the index. Fake data."""
from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from eve_online_industry_tracker.application.characters import realized_profit as rp

START = datetime(2026, 12, 1, tzinfo=timezone.utc)


def _entries(rng):
    brokers, taxes = [], []
    for jid in range(1, 400):
        at = (START + timedelta(seconds=rng.randrange(0, 6 * 3600))).strftime("%Y-%m-%dT%H:%M:%SZ")
        entry = SimpleNamespace(wallet_journal_id=jid, date=at, division=rng.choice([1, 2, None]),
                                amount=-rng.uniform(1_000, 60_000), first_party_id=rng.choice([1, 2]),
                                context_id=rng.choice([None, None, 5000 + jid % 60]))
        (brokers if jid % 2 else taxes).append(entry)
    return brokers, taxes


def _sells(rng):
    return [dict(gross_revenue=rng.uniform(100_000, 3_000_000),
                 sell_date=START + timedelta(seconds=rng.randrange(0, 6 * 3600)),
                 sell_transaction_id=rng.choice([None, 5000 + rng.randrange(0, 80)]),
                 sell_division=rng.choice([1, 2])) for _ in range(250)]


def _run(sells, brokers, taxes, **extra):
    used: set[int] = set()
    out = []
    for sell in sells:
        out.append(rp._corp_journal_fee_breakdown(
            **sell, brokers_fee_entries=brokers, transaction_tax_entries=taxes, used_journal_ids=used,
            expected_tax_rate=0.036, broker_rate_by_character={1: 0.015, 2: 0.03}, fallback_broker_rate=0.03,
            **extra))
    return out, used


def test_the_index_matches_exactly_as_without_it():
    rng = random.Random(7)
    brokers, taxes = _entries(rng)
    sells = _sells(rng)
    assert _run(sells, brokers, taxes, entry_index={}) == _run(sells, brokers, taxes)


def test_each_entry_date_is_parsed_once_per_run(monkeypatch):
    rng = random.Random(3)
    brokers, taxes = _entries(rng)
    sells = _sells(rng)
    calls = []
    real = rp._parse_eve_date
    monkeypatch.setattr(rp, "_parse_eve_date", lambda value: calls.append(value) or real(value))
    _run(sells, brokers, taxes, entry_index={})
    assert len(calls) <= len(brokers) + len(taxes) + len(sells)
