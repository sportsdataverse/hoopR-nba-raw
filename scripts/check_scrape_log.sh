#!/bin/bash
# Fail when a committed season log records a failed scraper or push.
# Usage: bash scripts/check_scrape_log.sh logs/hoopR_nba_raw_logfile_2027.log [...]
#
# daily_nba_scraper.sh runs on the droplet, off GitHub. When a scraper dies it
# still commits and pushes whatever DID scrape (by design: one dead scraper must
# not hold back the others), then exits 1 -- but that exit code lands in the
# droplet's cron, where nobody sees it. On 2026-12-03 and 12-04 ESPN's
# scoreboard answered 403, espn_nba_01_schedules_scrape failed both days, and
# the only trace was a "!!! SCRAPER FAILED" line in the committed log
# (hoopR-nba-data #39). The scrape_health workflow runs this on every pushed
# log so the failure turns a GitHub run red instead.
#
# Exit 0 when every given log is clean, 1 when any records a failure, 2 on
# usage errors. A log named here but not on disk is reported, not fatal: the
# droplet's log rotation can move a log in the same push.

if [ "$#" -eq 0 ]; then
    echo "usage: $0 LOGFILE [LOGFILE ...]" >&2
    exit 2
fi

status=0
for log in "$@"; do
    if [ ! -f "$log" ]; then
        echo "::notice ::$log is not in this checkout; skipped"
        continue
    fi
    # The wrapper's own markers, written at the start of a line:
    #   run_scraper     -> "!!! SCRAPER FAILED (rc=N): label"
    #   sdv_commit_push -> "::error ::..." (push or rebase failed)
    # tqdm redraws with bare \r, so a scraper that dies mid-bar leaves the
    # marker after a \r on the bar's line: split on \r too. -a because those
    # progress-bar lines can make grep call the log binary.
    hits=$(tr '\r' '\n' < "$log" | grep -a -E '^(!!! SCRAPER FAILED|::error )')
    if [ -n "$hits" ]; then
        status=1
        while IFS= read -r line; do
            echo "::error file=$log::${line#::error ::}"
        done <<< "$hits"
    else
        echo "$log: no scraper or push failures"
    fi
done
exit $status
