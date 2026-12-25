"""Scrape ESPN NBA draft results per year.

Output: ``nba/draft/json/{season}.json`` -- the raw ESPN draft payload, each
pick's ``athlete`` filled in with that player's core-API prospect record. The
draft builder in ``hoopR-nba-data`` reads these files and publishes the
``espn_nba_draft`` release.

The year goes in ``season=``. The endpoint ignores ``year=`` and answers with
the current draft, which is how every file from 2003 to 2025 came to hold the
2026 picks. A payload whose own ``year`` is not the one asked for is refused.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import gc
import json
import logging
import sys
import time
from pathlib import Path
from typing import Any

from scrape_common.outcomes import finish_step
from sportsdataverse.dl_utils import download
from sportsdataverse.errors import NoDataError
from sportsdataverse.scrape.espn.persist import write_payload
from tqdm import tqdm

logging.basicConfig(
    level=logging.INFO,
    filename="hoopR_nba_raw_draft_logfile.txt",
)
logger = logging.getLogger(__name__)

PATH_TO_OUTPUT = "nba/draft/json"
DEFAULT_THREADS = 1

DRAFT_URL = (
    "https://site.web.api.espn.com/apis/site/v2/sports/basketball/nba/"
    "draft?season={season}"
)

# CORE-API season-draft athletes collection. It holds every prospect in ESPN's
# prospect ranking, NOT in draft order, so records join to picks on athlete id.
DRAFT_PROSPECTS_REF = (
    "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/"
    "seasons/{season}/draft/athletes"
)


def _resp_json(resp: Any) -> Any:
    return resp.json() if hasattr(resp, "json") else json.loads(
        getattr(resp, "text", resp)
    )


def _draft_prospects(season: int) -> dict[str, dict]:
    """Walk the CORE-API season-draft athletes (paginated ``$ref``s) and return
    the prospect records keyed by athlete id. A record that cannot be read is
    logged and left out: the pick keeps the site payload's own athlete block."""
    out: dict[str, dict] = {}
    base = DRAFT_PROSPECTS_REF.format(season=int(season))
    page = 1
    try:
        while True:
            sep = "&" if "?" in base else "?"
            pg = _resp_json(download(f"{base}{sep}page={page}&limit=100"))
            for it in pg.get("items", []):
                ref = it.get("$ref") if isinstance(it, dict) else None
                if not ref:
                    continue
                try:
                    prospect = _resp_json(download(ref))
                    out[str(prospect["id"])] = prospect
                except Exception as e:  # noqa: BLE001
                    logger.warning(
                        f"draft {season}: prospect fetch failed: {e!r}"
                    )
            if page >= pg.get("pageCount", 1):
                break
            page += 1
            if page > 20:
                break
    except Exception as e:  # noqa: BLE001
        logger.warning(f"draft {season}: prospect walk failed: {e!r}")
    return out


def merge_prospects(payload: dict, prospects: dict[str, dict]) -> int:
    """Fill each pick's ``athlete`` from the prospect with the same id.

    The pick's own values win; the prospect only adds what the pick lacks (first
    and last name, guid, height in inches, college reference). Returns the number
    of picks that found their prospect."""
    matched = 0
    for pick in payload.get("picks") or []:
        athlete = pick.get("athlete") or {}
        prospect = prospects.get(str(athlete.get("id")))
        if prospect:
            pick["athlete"] = {**prospect, **athlete}
            matched += 1
    return matched


def download_draft(
    season: int, output_dir: Path, rerun_existing: bool
) -> str:
    out_path = Path(output_dir) / f"{season}.json"
    if out_path.exists() and not rerun_existing:
        return f"skip {season}"
    try:
        raw = _resp_json(download(DRAFT_URL.format(season=int(season))))
        if raw.get("year") != int(season):
            msg = f"asked for the {season} draft, got {raw.get('year')}"
            logger.warning(f"refused {out_path}: {msg}")
            return f"refused {season}: {msg}"
        matched = merge_prospects(raw, _draft_prospects(int(season)))
        if not write_payload(out_path, raw, indent=0):
            logger.warning(f"refused error/empty payload: {out_path}")
            return f"refused {out_path.stem}"
        return f"ok {season} ({matched} of {len(raw.get('picks') or [])} picks matched)"
    except NoDataError:
        return f"no_data {season}"
    except Exception as e:
        logger.warning(f"season={season} failed: {e!r}")
        return f"err {season}: {e}"


def download_draft_batch(
    seasons: list[int],
    output_dir: Path,
    rerun_existing: bool,
    cores: int,
) -> list[str]:
    outcomes: list[str] = []
    threads = min(cores, max(1, len(seasons)))
    with concurrent.futures.ThreadPoolExecutor(max_workers=threads) as executor:
        futs = {
            executor.submit(
                download_draft, s, output_dir, rerun_existing
            ): s
            for s in seasons
        }
        for fut in tqdm(
            concurrent.futures.as_completed(futs),
            total=len(futs),
            desc="NBA draft",
        ):
            # The daily log keeps stdout: a refused or failed draft must show there.
            outcomes.append(fut.result())
            tqdm.write(outcomes[-1])
    return outcomes


def main() -> int:
    # ESPN NBA draft coverage starts in the 2002 season.
    if args.start_year < 2003:
        start_year = 2003
    else:
        start_year = args.start_year
    end_year = args.end_year if args.end_year is not None else start_year
    cores = args.cores if args.cores is not None else DEFAULT_THREADS
    base_output_dir = Path(args.output_dir or PATH_TO_OUTPUT)
    base_output_dir.mkdir(parents=True, exist_ok=True)
    rerun_existing = args.rerun_existing or args.force

    outcomes: list[str] = []
    seasons = list(range(start_year, end_year + 1))
    logger.info(f"seasons={seasons}")
    if not seasons:
        return finish_step("draft", outcomes)
    t0 = time.time()
    outcomes += download_draft_batch(seasons, base_output_dir, rerun_existing, cores)
    t1 = time.time()
    logger.info(
        f"{(t1 - t0) / 60:.2f} minutes to download {len(seasons)} draft payloads."
    )

    gc.collect()
    return finish_step("draft", outcomes)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--start_year",
        "--start-year",
        "-s",
        dest="start_year",
        type=int,
        required=True,
        help="Start year of NBA draft scrape (YYYY), e.g. 2025 for the 2024-25 season",
    )
    parser.add_argument(
        "--end_year",
        "--end-year",
        "-e",
        dest="end_year",
        type=int,
        help="End year of NBA draft scrape (YYYY)",
    )
    parser.add_argument(
        "--cores",
        "--workers",
        "-c",
        dest="cores",
        type=int,
        default=DEFAULT_THREADS,
        help="Concurrent worker threads (default 1 -- one HTTP call per season).",
    )
    parser.add_argument(
        "--output-dir",
        "--output_dir",
        dest="output_dir",
        type=str,
        default=None,
        help=f"Override output directory (default {PATH_TO_OUTPUT}).",
    )
    parser.add_argument(
        "--rerun_existing",
        "-r",
        nargs="?",
        const=True,
        default=False,
        type=lambda v: str(v).lower() in ("true", "1", "yes", "y", "t"),
        help="Re-scrape the draft even when the output file already exists. Accepts a true/false value (e.g. `-r true`) for compat with the legacy umbrella workflow; bare `-r` defaults to True.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Alias for --rerun_existing.",
    )
    args = parser.parse_args()

    sys.exit(main())
