"""A new corp member is saved without binding the in-memory member list to the session. Fake ids."""
from types import SimpleNamespace

from eve_online_industry_tracker.application.corporations.corporation import Corporation
from eve_online_industry_tracker.infrastructure.models import CorporationMemberModel


def test_a_new_member_stays_readable_after_the_session_closes(app_session) -> None:
    corp = object.__new__(Corporation)
    corp.corporation_id, corp.corporation_name = 9, "Corp"
    corp._db_app = SimpleNamespace(session=app_session)
    corp.members = [CorporationMemberModel(corporation_id=9, character_id=1, character_name="New Alt",
                                           character_wallet_balance=0.0, titles=[])]

    corp.save_corporation_members(corp.members)
    app_session.close()

    assert [m.character_name for m in corp.members] == ["New Alt"]  # get_corporation() reads these
    assert [r.character_name for r in app_session.query(CorporationMemberModel)] == ["New Alt"]
