"""A failed ESPN fetch has to fail the step, whatever step it is.

Each step runs here as its own command line, through the real ``download``; only
``requests.Session.get`` is replaced, answering with captured bodies
(``tests/fixtures/fetch_outcomes/README.md``).
"""

from __future__ import annotations

import re
import runpy
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import requests
from scrape_common.outcomes import finish_step
from sportsdataverse import dl_utils

REPO = Path(__file__).resolve().parents[1]
FIXTURES = REPO / "tests" / "fixtures" / "fetch_outcomes"
ACCESS_DENIED = (FIXTURES / "access_denied_403.html").read_bytes()
NOT_FOUND = (FIXTURES / "no_team_stats_404.json").read_bytes()
PLAYER_BOX = (FIXTURES / "player_box_2027.parquet").read_bytes()

STEPS = [
    "espn_nba_03_standings_scrape",
    "espn_nba_04_game_rosters_scrape",
    "espn_nba_05_draft_scrape",
    "espn_nba_06_player_stats_scrape",
    "espn_nba_07_team_stats_scrape",
    "espn_nba_08_team_rosters_scrape",
    "espn_nba_09_player_core_scrape",
]


def _response(url: str, status: int, body: bytes, content_type: str) -> requests.Response:
    resp = requests.Response()
    resp.status_code, resp._content, resp.url = status, body, url
    resp.headers["Content-Type"] = content_type
    return resp


@pytest.fixture()
def run_step(tmp_path, monkeypatch):
    """Run one step for 2027 in an empty tree; ESPN answers every request the same way."""
    monkeypatch.chdir(tmp_path)  # the steps read, write and log relative to here
    schedules = tmp_path / "nba" / "schedules" / "parquet"
    schedules.mkdir(parents=True)
    shutil.copy(FIXTURES / "nba_schedule_2027.parquet", schedules)
    monkeypatch.setattr(dl_utils, "_wait", lambda *a, **k: 0.0)
    for state in ("_espn_403_until", "_espn_proxy_until"):
        monkeypatch.setattr(dl_utils, state, {})
    monkeypatch.delenv("SDV_PY_ESPN_PROXY", raising=False)

    def run(step: str, status: int, body: bytes, content_type: str, release_status: int = 200) -> int:
        def get(self, url, **kwargs):
            if "github.com" in url:
                box = PLAYER_BOX if release_status == 200 else b"unavailable"
                return _response(url, release_status, box, "application/octet-stream")
            return _response(url, status, body, content_type)

        monkeypatch.setattr(requests.Session, "get", get)
        script = REPO / "python" / f"{step}.py"
        monkeypatch.setattr(sys, "argv", [script.name, "-s", "2027", "-e", "2027"])
        with pytest.raises(SystemExit) as exit_:
            runpy.run_path(str(script), run_name="__main__")
        return exit_.value.code

    return run


@pytest.mark.parametrize("step", STEPS)
def test_a_refused_step_fails_and_says_why(step, run_step, tmp_path, capfd):
    assert run_step(step, 403, ACCESS_DENIED, "text/html") == 1
    out = capfd.readouterr().out
    assert re.search(r": ok=0 skip=0 no_data=0 err=[1-9]\d* refused=0$", out, re.M), out
    assert "\n  err " in out
    assert not list((tmp_path / "nba").rglob("*.json"))  # nothing saved, so the next run retries


@pytest.mark.parametrize("step", STEPS)
def test_a_404_is_an_answer(step, run_step, tmp_path, capfd):
    assert run_step(step, 404, NOT_FOUND, "application/json") == 0
    out = capfd.readouterr().out
    assert re.search(r": ok=0 skip=0 no_data=[1-9]\d* err=0 refused=0$", out, re.M), out
    assert not list((tmp_path / "nba").rglob("*.json"))


@pytest.mark.parametrize("step", [s for s in STEPS if "player" in s])
def test_a_missing_player_list_is_not_an_unreadable_one(step, run_step, capfd):
    """A season with no player_box release yet has no athletes; a GitHub error is a failure."""
    assert run_step(step, 200, b"{}", "application/json", release_status=404) == 0
    assert run_step(step, 200, b"{}", "application/json", release_status=503) == 1
    assert "err player_box_2027" in capfd.readouterr().out


def test_every_kind_is_counted_and_only_failures_fail(capsys):
    assert finish_step("x", ["ok 1", "skip 2", "no_data 3"]) == 0
    assert finish_step("x", ["ok 1", "refused 2"]) == 1
    assert "x: ok=1 skip=0 no_data=0 err=0 refused=1\n  refused 2\n" in capsys.readouterr().out
    assert finish_step("x", []) == 0
    with pytest.raises(ValueError, match="unknown fetch outcome"):
        finish_step("x", ["maybe 1"])


def test_many_failures_print_a_few_causes(capsys):
    assert finish_step("x", [f"err {i}: {'long ' * 100}" for i in range(400)]) == 1
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 7 and lines[-1] == "  ... and 395 more"
    assert max(map(len, lines)) <= 202


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_the_exit_code_reaches_the_scrape_health_check(tmp_path):
    """The daily script's own run_scraper turns exit 1 into the line check_scrape_log.sh reports."""
    daily = (REPO / "scripts" / "daily_nba_scraper.sh").read_text()
    run_scraper = re.search(r"^run_scraper\(\) \{.*?^\}", daily, re.S | re.M).group(0)
    log = tmp_path / "season.log"
    script = f'FAILLOG="{tmp_path}/fail"\n{run_scraper}\nrun_scraper "team rosters" bash -c "exit 1"\n'
    log.write_text(subprocess.run(["bash", "-c", script], capture_output=True, text=True).stdout)
    check = subprocess.run(
        ["bash", str(REPO / "scripts" / "check_scrape_log.sh"), str(log)], capture_output=True, text=True
    )
    assert check.returncode == 1 and "SCRAPER FAILED (rc=1): team rosters" in check.stdout
