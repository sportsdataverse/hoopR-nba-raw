"""Say what a batch of fetches did, and fail the step when any of them failed.

Every ``download_*`` worker catches its own exception, so that one bad key
cannot stop a season, and returns a string: ``ok 401``, ``skip 401``,
``no_data 401``, ``refused 401`` or ``err 401: <cause>``. The batches used to
throw those strings away. When ESPN refused every request (HTTP 403) the step
still exited 0 and wrote its warnings only to a local logfile, so the outage
looked like a day with nothing new.

``finish_step`` runs after the last season, so whatever could be fetched is on
disk (and committed) before the step goes red. ``scripts/daily_*_scraper.sh``
turns the exit code into a ``!!! SCRAPER FAILED`` line and the scrape-health
workflow turns that line into a red run.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable

# "no_data" is an answer (HTTP 404, NoDataError): the key has nothing behind it.
# "refused" is an error body that write_payload would not save.
FAILED = ("err", "refused")
ORDER = ("ok", "skip", "no_data", *FAILED)
MAX_CAUSES = 5
MAX_CAUSE_CHARS = 200


def finish_step(step: str, outcomes: Iterable[str]) -> int:
    """Print one summary line, and the causes when there are failures.

    Args:
        step: The step's name as the log should show it.
        outcomes: The strings the ``download_*`` workers returned.

    Returns:
        The process exit code: 1 when any fetch failed, else 0.

    Raises:
        ValueError: An outcome is none of the five known kinds. A new kind has
            to be classed as a failure or not, never dropped.
    """
    outcomes = list(outcomes)
    counts = Counter(outcome.split(" ", 1)[0] for outcome in outcomes)
    unknown = set(counts) - set(ORDER)
    if unknown:
        raise ValueError(f"unknown fetch outcome(s): {sorted(unknown)}")

    tally = " ".join(f"{kind}={counts[kind]}" for kind in ORDER)
    print(f"{step}: {tally}", flush=True)

    failures = [outcome for outcome in outcomes if outcome.split(" ", 1)[0] in FAILED]
    for failure in failures[:MAX_CAUSES]:
        print(f"  {' '.join(failure.split())[:MAX_CAUSE_CHARS]}", flush=True)
    if len(failures) > MAX_CAUSES:
        print(f"  ... and {len(failures) - MAX_CAUSES} more", flush=True)
    return 1 if failures else 0
