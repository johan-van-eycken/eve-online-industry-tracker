"""The ledger re-stamps only the history rows of the re-priced jobs. Fake ids."""
from sqlalchemy import event

from eve_online_industry_tracker.application.characters.realized_profit import (
    CorporationRealizedProfitLedgerService,
)
from eve_online_industry_tracker.infrastructure.models import CharacterAssetHistoryModel, CorporationAssetHistoryModel

CORP, REPRICED, OTHER, PRODUCT = 98000001, 5001, 5002, 990003


def _row(model, owner, item_id, job_id, cost):
    return model(**owner, item_id=item_id, observed_at="2026-10-01T01:00:00Z", type_id=PRODUCT, quantity=10,
                 acquisition_source="industry_build", acquisition_unit_cost=cost,
                 acquisition_reference_type="industry_job", acquisition_reference_id=job_id)


def test_only_the_rows_of_re_priced_jobs_are_read_and_re_stamped(app_session):
    app_session.add_all([
        _row(CorporationAssetHistoryModel, {"corporation_id": CORP}, 1, REPRICED, 100.0),
        _row(CorporationAssetHistoryModel, {"corporation_id": CORP}, 2, OTHER, 100.0),
        _row(CharacterAssetHistoryModel, {"character_id": 7001}, 3, REPRICED, 100.0),
    ])
    app_session.commit()
    selects = []
    engine = app_session.get_bind()
    listener = lambda conn, cur, stmt, params, ctx, many: selects.append(stmt) if (
        stmt.lstrip().upper().startswith("SELECT") and "asset_history" in stmt) else None
    event.listen(engine, "before_cursor_execute", listener)
    try:
        CorporationRealizedProfitLedgerService(app_session=app_session, sde_session=None, market_prices=[]) \
            ._restamp_keyed_history({REPRICED: 150.0})
    finally:
        event.remove(engine, "before_cursor_execute", listener)
    app_session.commit()

    # Every ledger rebuild read all ~337k job-stamped rows to find a handful.
    assert selects and all("acquisition_reference_id IN" in s for s in selects)
    costs = {r.item_id: (r.acquisition_unit_cost, r.acquisition_total_cost)
             for m in (CorporationAssetHistoryModel, CharacterAssetHistoryModel) for r in app_session.query(m)}
    assert costs[1] == (150.0, 1500.0) and costs[3] == (150.0, 1500.0)
    assert costs[2][0] == 100.0
