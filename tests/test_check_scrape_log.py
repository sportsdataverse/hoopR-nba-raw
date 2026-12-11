"""scripts/check_scrape_log.sh on real committed season logs.

The fixtures are logs/hoopR_nba_raw_logfile_2027.log as the droplet committed
it on 2026-12-03 (schedules answered 403, hoopR-nba-data #39) and on
2026-12-05 (the first clean run after the sportsdataverse-py retry fix).
"""

import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "check_scrape_log.sh"
LOGS = Path(__file__).resolve().parent / "fixtures" / "logs"
FAILED = LOGS / "hoopR_nba_raw_logfile_2027_2026-12-03.log"
CLEAN = LOGS / "hoopR_nba_raw_logfile_2027_2026-12-05.log"

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")


def _run(*args):
    return subprocess.run(["bash", str(SCRIPT), *map(str, args)], capture_output=True, text=True)


def test_the_403_day_fails_and_names_the_scraper():
    r = _run(FAILED)
    assert r.returncode == 1
    errors = [ln for ln in r.stdout.splitlines() if ln.startswith("::error ")]
    assert errors == [f"::error file={FAILED}::!!! SCRAPER FAILED (rc=1): schedules"]


def test_the_recovered_day_passes():
    r = _run(CLEAN)
    assert r.returncode == 0, r.stdout
    assert "::error" not in r.stdout


def test_one_failed_log_among_clean_ones_fails_the_run():
    r = _run(CLEAN, FAILED)
    assert r.returncode == 1
    assert r.stdout.count("::error ") == 1


def test_a_failed_push_line_is_reported(tmp_path):
    log = tmp_path / "push.log"
    log.write_text(
        CLEAN.read_text() + "::error ::push still rejected after 3 attempts: NBA Raw Updated\n"
    )
    r = _run(log)
    assert r.returncode == 1
    assert f"::error file={log}::push still rejected after 3 attempts: NBA Raw Updated" in r.stdout


def test_a_mention_mid_line_is_not_a_failure(tmp_path):
    log = tmp_path / "quoted.log"
    log.write_text(CLEAN.read_text() + "see the !!! SCRAPER FAILED marker in run_scraper\n")
    assert _run(log).returncode == 0


def test_a_scraper_that_dies_mid_progress_bar_is_caught(tmp_path):
    # No newline after the last tqdm redraw: the marker shares the bar's line.
    log = tmp_path / "midbar.log"
    log.write_text(
        CLEAN.read_text()
        + "NBA game rosters 2027:  41%|####      | 128/311\r!!! SCRAPER FAILED (rc=1): game_rosters\n"
    )
    r = _run(log)
    assert r.returncode == 1
    assert "!!! SCRAPER FAILED (rc=1): game_rosters" in r.stdout


def test_a_rotated_away_log_is_skipped_not_fatal(tmp_path):
    r = _run(tmp_path / "gone.log", CLEAN)
    assert r.returncode == 0
    assert "::notice ::" in r.stdout


def test_no_arguments_is_a_usage_error():
    assert _run().returncode == 2
