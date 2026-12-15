#!/bin/bash
# Scrape raw ESPN NBA game JSON, schedules and per-dataset payloads
# Usage: bash scripts/daily_nba_scraper.sh [-s 2025 -e 2025] [-r true]
#   (no -s/-e: the current season, see "Season resolution" below)


# Commit + push, surviving a remote that moved while the build was running.
#
# Pulling BEFORE staging can only abort: the build has just rewritten tracked
# parquet/csv/json, so `git pull` refuses with "Your local changes would be
# overwritten by merge". The old form then committed anyway, pushed into a
# non-fast-forward rejection, and swallowed it -- a GREEN job that published
# nothing (wehoop-wnba-data 32192069433/32192069566, hoopR-nba-data 32204419012).
#
# Stage and commit FIRST so the tree is clean, then reconcile. `rebase --merge`
# rather than `pull --rebase`: the default am backend base64-encodes every blob
# it replays, which crawls on these binary-asset repos.
sdv_commit_push() {
  local msg="$1"; shift
  # Rotate any tracked *.log over 50 MiB before staging: GitHub's pre-receive hook rejects a
  # push carrying a blob over 100 MiB, and every later push then carries it too (2026-09-30,
  # cfb_player_stats_logfile_2026.log at 105 MB). A no-op where the droplet helper is absent.
  [ -x "${SDV_ROTATE_LOGS:-/mnt/sdv_repos/bin/rotate_tracked_logs.sh}" ] && "${SDV_ROTATE_LOGS:-/mnt/sdv_repos/bin/rotate_tracked_logs.sh}" -- "$@"
  git add -- "$@" >/dev/null 2>&1 || true
  if git diff --cached --quiet; then
    echo "nothing to commit for: $msg"
    return 0
  fi
  git commit -m "$msg" >/dev/null || { echo "::warning ::commit failed: $msg"; return 1; }
  local attempt
  for attempt in 1 2 3; do
    if git push origin HEAD >/dev/null 2>&1; then
      echo "pushed: $msg (attempt $attempt)"
      return 0
    fi
    echo "push rejected (attempt $attempt); syncing with origin"
    git fetch --quiet origin main || true
    if ! git rebase --merge origin/main >/dev/null 2>&1; then
      git rebase --abort >/dev/null 2>&1 || true
      echo "::error ::cannot rebase onto origin/main for: $msg"
      return 1
    fi
  done
  echo "::error ::push still rejected after 3 attempts: $msg"
  return 1
}

# Season resolution. With -s/-e omitted the run scrapes the current NBA season,
# so the crontab need not hard-code a year; an explicit -s/-e always wins, and
# either one alone sets both ends. NBA seasons are named by the year they END
# (2027 = 2026-27) and roll over on October 1 (UTC): Oct-Dec of year Y -> Y+1,
# Jan-Sep -> Y. Same rule as sportsdataverse-py's most_recent_nba_season().
#   check: bash scripts/daily_nba_scraper.sh --print-season [-s 2027 -e 2027 -r true]
#          parses the arguments, prints the resolved values and exits: no scrape,
#          no interpreter, no git.
# SDV_SEASON_DATE=YYYY-MM-DD stands in for today (tests and what-if checks).
sdv_current_season() {
  local today="${SDV_SEASON_DATE:-$(date -u +%Y-%m-%d)}"
  if ! [[ "$today" =~ ^[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])$ ]]; then
    echo "ERROR: season date must be YYYY-MM-DD, got '$today'" >&2
    return 1
  fi
  local year=$((10#${today:0:4})) month=$((10#${today:5:2}))
  if [ "$month" -ge 10 ]; then echo $((year + 1)); else echo "$year"; fi
}

PRINT_SEASON=false
_args=()
for _a in "$@"; do
  if [ "$_a" = "--print-season" ]; then PRINT_SEASON=true; else _args+=("$_a"); fi
done
set -- ${_args[@]+"${_args[@]}"}

while getopts s:e:r: flag
do
    case "${flag}" in
        s) START_YEAR=${OPTARG};;
        e) END_YEAR=${OPTARG};;
        r) RESCRAPE=${OPTARG};;
        # An unknown or malformed option (e.g. --print-season=true) stops here
        # instead of falling through into a live run.
        \?) echo "usage: bash scripts/daily_nba_scraper.sh [--print-season] [-s YYYY -e YYYY] [-r true|false]" >&2; exit 2;;
    esac
done
# getopts stops at the first non-option word; a leftover one (a bare year, an
# em-dash flag) would otherwise run the default season unasked.
shift $((OPTIND - 1))
if [ $# -gt 0 ]; then
  echo "unexpected argument: $1" >&2; echo "usage: bash scripts/daily_nba_scraper.sh [--print-season] [-s YYYY -e YYYY] [-r true|false]" >&2; exit 2
fi

if [ -z "${START_YEAR:-}" ] && [ -z "${END_YEAR:-}" ]; then
  START_YEAR=$(sdv_current_season) || exit 2
fi
START_YEAR=${START_YEAR:-$END_YEAR}
END_YEAR=${END_YEAR:-$START_YEAR}
RESCRAPE=${RESCRAPE:-TRUE}
# getopts takes the next word as an option's value even when it is another
# flag (-s -e 2027 sets START_YEAR=-e), so check the resolved values too.
if ! [[ "$START_YEAR" =~ ^[0-9]{4}$ && "$END_YEAR" =~ ^[0-9]{4}$ ]] || [[ "$RESCRAPE" == -* ]]; then
  echo "invalid arguments: START_YEAR='$START_YEAR' END_YEAR='$END_YEAR' RESCRAPE='$RESCRAPE'" >&2
  echo "usage: bash scripts/daily_nba_scraper.sh [--print-season] [-s YYYY -e YYYY] [-r true|false]" >&2; exit 2
fi
if [ "$PRINT_SEASON" = true ]; then
  printf 'START_YEAR=%s\nEND_YEAR=%s\nRESCRAPE=%s\n' "$START_YEAR" "$END_YEAR" "$RESCRAPE"
  exit 0
fi
echo "Seasons set to: $START_YEAR-$END_YEAR"
echo "Rescrape set to: $RESCRAPE"
mkdir -p logs

# Resolve the interpreter once, via the shared resolver. Deliberately not
# `uv run`: that resyncs the venv to the lockfile mid-sweep (it can swap
# sportsdataverse under a running multi-hour scrape) and makes uv a RUNTIME
# dependency of every scrape. Build the venv ahead of time with `uv sync`.
# shellcheck source=scripts/_venv.sh
. "$(dirname "${BASH_SOURCE[0]}")/_venv.sh"
PY="$SDV_PY"
echo "Interpreter: $PY"

# ESPN Site API refusing both of its hosts: sportsdataverse-py then tries the
# request through ProxyBonanza, then Decodo (SDV_PY_ESPN_PROXY, sdv-py #1517).
# Credentials come from ~/.Renviron at call time (Python never reads it); an
# already-exported value wins, and nothing is printed.
export SDV_PY_ESPN_PROXY="${SDV_PY_ESPN_PROXY:-1}"
RENV="${HOME}/.Renviron"
for v in PROXY_KEY PROXY_PKG DECODO_USER_NAME DECODO_PASSWORD; do
  if [ -z "${!v:-}" ] && [ -f "$RENV" ]; then
    export "$v=$(grep -E "^$v=" "$RENV" | head -1 | cut -d= -f2- | tr -d '"\r')"
  fi
done

# The resolver's last-resort ambient-python fallback is only safe with this
# check -- see sdv_preflight in scripts/_venv.sh.
sdv_preflight sportsdataverse.scrape.espn sportsdataverse.nba

# Fail fast on a stale sportsdataverse, BEFORE any scraping.
#
# The sibling hoopR-mbb-raw lost espn_mbb_06 for two sportsdataverse-py release
# cycles to exactly this: the stage aborted at import on a removed symbol every
# day while the run stayed green. wehoop-wnba-raw lost three weeks of in-season
# scraping to it on 2026-08-02, because pip does not upgrade an
# already-satisfied `>=` requirement on a host with persistent site-packages.
# This repo runs off-GitHub, so nothing else would surface the skew.
if ! $PY - <<'PY'
from sportsdataverse.dl_utils import download  # noqa: F401
from sportsdataverse.scrape.espn.cli import str2bool  # noqa: F401
from sportsdataverse.scrape.espn.persist import write_payload  # noqa: F401
import sportsdataverse.nba  # noqa: F401
PY
then
    echo "FATAL: the sportsdataverse surface these scrapers need is missing."
    echo "       Fix (uv-managed project):  uv sync --upgrade-package sportsdataverse"
    echo ""
    echo "       If uv is unavailable and you are falling back to pip, note that"
    echo "       --upgrade alone is NOT enough: pip decides satisfaction by"
    echo "       VERSION, so a git branch whose version string has not changed"
    echo "       is a silent no-op. You need:"
    echo "         pip install --force-reinstall --no-deps \\"
    echo "           'sportsdataverse @ git+https://github.com/sportsdataverse/sportsdataverse-py@main'"
    echo "       uv does not have that failure mode, which is why this repo"
    echo "       moved to pyproject.toml + uv.lock."
    exit 1
fi

# Scraper failures used to be swallowed: each scraper ran bare, so a crash left
# the loop running, the partial day got committed, and the job still exited 0.
# espn_nba_06_player_stats_scrape.py sat dead for two sportsdataverse-py release cycles
# that way -- aborting at import on a removed symbol, every day, silently green.
#
# run_scraper keeps that resilience (one dead scraper must not stop the others,
# and whatever DID scrape should still be committed) but records the failure so
# the run goes RED at the end and someone actually looks.
#
# NOTE: the scrapers run inside `{ ... } | tee`, and a pipe is a SUBSHELL -- a
# counter variable incremented in there is discarded when it exits. That's why
# failures go to a FILE. Do not "simplify" this to a FAILED=$((FAILED+1)) var.
FAILLOG=$(mktemp "/tmp/hoopR_nba_raw_failures.XXXXXX")
trap 'rm -f "$FAILLOG"' EXIT

run_scraper() {
    local label="$1"; shift
    "$@"
    local rc=$?
    if [ "$rc" -ne 0 ]; then
        echo "!!! SCRAPER FAILED (rc=$rc): $label"
        echo "$label rc=$rc" >> "$FAILLOG"
    fi
    return 0
}
for i in $(seq "${START_YEAR}" "${END_YEAR}")
do
    LOGFILE="logs/hoopR_nba_raw_logfile_${i}.log"
    TMPLOG=$(mktemp "/tmp/hoopR_nba_raw_logfile_${i}.XXXXXX.log")
    echo "=== Processing season $i ==="
    # Tee inside the block writes to /tmp (untracked) so the `git pull` calls
    # don't trip over their own log output being written to a tracked file.
    {
        git pull >> /dev/null
        git config --local user.email "action@github.com"
        git config --local user.name "Github Action"
        run_scraper schedules    $PY python/espn_nba_01_schedules_scrape.py    -s $i -e $i -r $RESCRAPE
        run_scraper json         $PY python/espn_nba_02_pbp_scrape.py          -s $i -e $i -r $RESCRAPE
        run_scraper standings    $PY python/espn_nba_03_standings_scrape.py    -s $i -e $i -r $RESCRAPE
        run_scraper game_rosters $PY python/espn_nba_04_game_rosters_scrape.py -s $i -e $i -r $RESCRAPE
        run_scraper draft        $PY python/espn_nba_05_draft_scrape.py        -s $i -e $i -r $RESCRAPE
        run_scraper player_stats $PY python/espn_nba_06_player_stats_scrape.py -s $i -e $i -r $RESCRAPE
        run_scraper team_stats   $PY python/espn_nba_07_team_stats_scrape.py   -s $i -e $i -r $RESCRAPE
        run_scraper team_rosters $PY python/espn_nba_08_team_rosters_scrape.py -s $i -e $i -r $RESCRAPE
        run_scraper player_core  $PY python/espn_nba_09_player_core_scrape.py  -s $i -e $i -r $RESCRAPE
        sdv_commit_push "NBA Raw Updated (Start: $i End: $i)" nba || PUSH_RC=1
    } 2>&1 | tee "$TMPLOG"

    # Block is finished and pushed; tee has closed $TMPLOG. Now copy the log
    # into its tracked location and commit/push it on its own.
    cp "$TMPLOG" "$LOGFILE"
    sdv_commit_push "NBA Raw log update (Start: $i End: $i)" $LOGFILE || PUSH_RC=1
    rm -f "$TMPLOG"
done

# Everything that could scrape has scraped, and every partial result is
# committed and pushed -- only now do we decide the exit code. A dead scraper
# must turn the run RED; a green run over silently-missing data is worse than
# an obvious failure.
if [ -s "$FAILLOG" ]; then
    echo ""
    echo "=================================================="
    echo "SCRAPER FAILURES (data for these is NOT up to date)"
    cat "$FAILLOG"
    echo "=================================================="
    exit 1
fi
echo "All scrapers OK."

# A rejected push is a FAILED run, not a green one. Release assets upload on a
# separate path and can succeed while the repo mirror is left stale.
if [ "${PUSH_RC:-0}" != "0" ]; then
  echo "::error ::At least one commit failed to reach origin; the repo mirror is stale."
  exit 1
fi
