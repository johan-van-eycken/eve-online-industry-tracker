"""refresh_profile recomputes the market fees only once the skills are loaded: in refresh_all
the skills load right after it, so an earlier call only logged a false "skills not loaded" warning."""
from unittest.mock import MagicMock

import pandas as pd
import pytest

from eve_online_industry_tracker.application.characters.character import Character


class _Profile(dict):
    def __missing__(self, key):  # every profile field ESI would return; values don't matter here
        return None


def _character(skills):
    c = object.__new__(Character)
    c.character_name, c.character_id, c.skills = "Pilot", 1, skills
    c.ensure_esi = lambda: None
    c._esi_client = MagicMock()
    c._esi_client.esi_get.side_effect = lambda path, *a, **k: [] if "standings" in path else (1.0 if "wallet" in path else _Profile(corporation_id=2))
    c._cfg = {"app": {"language": "en"}}
    c._db_sde = MagicMock()
    c._db_sde.language = "en"
    c._db_sde.load_df.return_value = pd.DataFrame({"id": [], "name": []})
    c.save_character = lambda: None
    c.calls = []
    c.refresh_market_fees = lambda: c.calls.append("fees")
    return c


@pytest.mark.parametrize("skills, expected", [
    (None, []),
    ({}, []),
    ({"skills": []}, []),
    ({"skills": [{"skill_id": 16622, "trained_skill_level": 5}]}, ["fees"]),
])
def test_refresh_profile_computes_fees_only_with_skills(skills, expected):
    c = _character(skills)
    c.refresh_profile()
    assert c.calls == expected
