"""The draft scrape asks for the season's own draft and joins prospects on athlete id.

Fixtures are real ESPN answers for the 2025 draft (captured 2026-12-22), trimmed
to picks 1, 2 and 58: ``draft_2025_site.json`` is the site payload before the
join, ``draft_2025_prospects.json`` those players' core-API prospect records.
"""

import json
from pathlib import Path

import espn_nba_05_draft_scrape as draft
import pytest

FIXTURES = Path(__file__).parent / "fixtures" / "draft"
PROSPECT_URL = "http://sports.core.api.espn.com/prospect/"


def _load(name):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


class _Response:
    def __init__(self, body):
        self._body = body

    def json(self):
        return self._body


@pytest.fixture
def espn(monkeypatch):
    """ESPN's 2025 answers; the draft endpoint ignores everything but ``season=``."""
    prospects = {p["id"]: p for p in _load("draft_2025_prospects.json")}
    asked = []

    def download(url, *args, **kwargs):
        asked.append(url)
        if url.startswith(PROSPECT_URL):
            return _Response(prospects[url.removeprefix(PROSPECT_URL)])
        if "/draft/athletes" in url:
            # prospect ranking order, which is not pick order
            refs = [{"$ref": PROSPECT_URL + i} for i in reversed(prospects)]
            return _Response({"pageCount": 1, "items": refs})
        return _Response(_load("draft_2025_site.json"))

    monkeypatch.setattr(draft, "download", download)
    return asked


def test_each_pick_keeps_its_own_player(espn, tmp_path):
    assert draft.download_draft(2025, tmp_path, False) == "ok 2025 (3 of 3 picks matched)"
    assert espn[0].endswith("/nba/draft?season=2025")
    picks = json.loads((tmp_path / "2025.json").read_text(encoding="utf-8"))["picks"]
    site = _load("draft_2025_site.json")["picks"]
    assert [p["athlete"]["displayName"] for p in picks] == ["Cooper Flagg", "Dylan Harper", "Saliou Niang"]
    for got, was in zip(picks, site, strict=True):
        assert was["athlete"].items() <= got["athlete"].items()  # the pick's own values win
        assert got["athlete"]["firstName"] == got["athlete"]["displayName"].split()[0]


def test_another_years_draft_is_refused_and_the_stored_file_kept(espn, tmp_path):
    stored = tmp_path / "2013.json"
    stored.write_text("{}")
    assert draft.download_draft(2013, tmp_path, True) == "refused 2013: asked for the 2013 draft, got 2025"
    assert stored.read_text() == "{}"


def test_a_failed_prospect_walk_still_stores_the_picks(espn, monkeypatch, tmp_path):
    answer = draft.download

    def no_prospects(url, *args, **kwargs):
        if "/draft/athletes" in url:
            raise ConnectionError("core API down")
        return answer(url)

    monkeypatch.setattr(draft, "download", no_prospects)
    assert draft.download_draft(2025, tmp_path, False) == "ok 2025 (0 of 3 picks matched)"
    assert json.loads((tmp_path / "2025.json").read_text(encoding="utf-8")) == _load("draft_2025_site.json")
