# **hoopR-nba-raw** <a href='https://hoopR.sportsdataverse.org/'><img alt="hoopR hex logo" src='https://raw.githubusercontent.com/sportsdataverse/hoopR/main/logo.png' align="right" width="20%" min-width="100px"/></a>

**Raw ESPN NBA data: one JSON file per game plus schedules, rosters, standings and season statistics, saved daily in season and built into tables by `hoopR-nba-data`.**

<!-- badges: start -->

[![tests](https://img.shields.io/github/actions/workflow/status/sportsdataverse/hoopR-nba-raw/tests.yml?branch=main&label=tests&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/hoopR-nba-raw/actions/workflows/tests.yml?query=branch%3Amain)
[![orphan scripts](https://img.shields.io/github/actions/workflow/status/sportsdataverse/hoopR-nba-raw/orphan_scripts.yml?branch=main&label=orphan%20scripts&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/hoopR-nba-raw/actions/workflows/orphan_scripts.yml?query=branch%3Amain)
[![License: CC BY 4.0](https://img.shields.io/badge/License-CC%20BY%204.0-blue.svg?style=for-the-badge)](https://github.com/sportsdataverse/hoopR-nba-raw/blob/main/LICENSE)
[![Contributors](https://img.shields.io/github/contributors/sportsdataverse/hoopR-nba-raw?style=for-the-badge)](https://github.com/sportsdataverse/hoopR-nba-raw/graphs/contributors)
[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/hoopR-nba-raw?logo=github&style=for-the-badge)](https://github.com/sportsdataverse/hoopR-nba-raw)
[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

<!-- badges: end -->

## **hoopR ESPN NBA workflow diagram**

This repository scrapes ESPN and stores what it returns, one JSON file per game.
[`hoopR-nba-data`](https://github.com/sportsdataverse/hoopR-nba-data) compiles those files into one table per season and publishes them as
GitHub releases on [`sportsdataverse-data`](https://github.com/sportsdataverse/sportsdataverse-data/releases).

```mermaid
  graph LR;
    A[hoopR-nba-raw]-->B[hoopR-nba-data];
    B[hoopR-nba-data]-->C1[espn_nba_schedules];
    B[hoopR-nba-data]-->C2[espn_nba_pbp];
    B[hoopR-nba-data]-->C3[espn_nba_team_boxscores];
    B[hoopR-nba-data]-->C4[espn_nba_player_boxscores];
    B[hoopR-nba-data]-->C5[espn_nba_rosters];
    B[hoopR-nba-data]-->C6[espn_nba_game_rosters];
    B[hoopR-nba-data]-->C7[espn_nba_player_core];
    B[hoopR-nba-data]-->C8[espn_nba_player_season_stats];
    B[hoopR-nba-data]-->C9[espn_nba_team_season_stats];
    B[hoopR-nba-data]-->C10[espn_nba_standings];
    B[hoopR-nba-data]-->C11[espn_nba_officials];
    B[hoopR-nba-data]-->C12[espn_nba_shots];
    B[hoopR-nba-data]-->C13[espn_nba_draft];
    B[hoopR-nba-data]-->C14[nba_crosswalk];
```

```mermaid
flowchart TB;
    subgraph A[hoopR-nba-raw];
        direction TB;
        A0[scripts/daily_nba_scraper.sh]-->A1[python/espn_nba_01_schedules_scrape.py];
        A1[python/espn_nba_01_schedules_scrape.py]-->A2[python/espn_nba_02_pbp_scrape.py];
        A2[python/espn_nba_02_pbp_scrape.py]-->A3[python/espn_nba_03_standings_scrape.py];
        A3[python/espn_nba_03_standings_scrape.py]-->A4[python/espn_nba_04_game_rosters_scrape.py];
        A4[python/espn_nba_04_game_rosters_scrape.py]-->A5[python/espn_nba_05_draft_scrape.py];
        A5[python/espn_nba_05_draft_scrape.py]-->A6[python/espn_nba_06_player_stats_scrape.py];
        A6[python/espn_nba_06_player_stats_scrape.py]-->A7[python/espn_nba_07_team_stats_scrape.py];
        A7[python/espn_nba_07_team_stats_scrape.py]-->A8[python/espn_nba_08_team_rosters_scrape.py];
        A8[python/espn_nba_08_team_rosters_scrape.py]-->A9[python/espn_nba_09_player_core_scrape.py];
    end;

    subgraph B[hoopR-nba-data];
        direction TB;
        B0[scripts/daily_nba_data_processor.sh]-->B1[python/espn_nba_01_pbp_creation.py];
        B1[python/espn_nba_01_pbp_creation.py]-->B2[python/espn_nba_02_team_box_creation.py];
        B2[python/espn_nba_02_team_box_creation.py]-->B3[python/espn_nba_03_player_box_creation.py];
        B3[python/espn_nba_03_player_box_creation.py]-->B4[python/espn_nba_04_rosters_creation.py];
        B4[python/espn_nba_04_rosters_creation.py]-->B5[python/espn_nba_05_player_season_stats_creation.py];
        B5[python/espn_nba_05_player_season_stats_creation.py]-->B6[python/espn_nba_06_team_season_stats_creation.py];
        B6[python/espn_nba_06_team_season_stats_creation.py]-->B7[python/espn_nba_07_standings_creation.py];
        B7[python/espn_nba_07_standings_creation.py]-->B8[python/espn_nba_08_draft_creation.py];
        B8[python/espn_nba_08_draft_creation.py]-->B9[python/espn_nba_09_game_rosters_creation.py];
        B9[python/espn_nba_09_game_rosters_creation.py]-->B10[python/espn_nba_10_officials_creation.py];
        B10[python/espn_nba_10_officials_creation.py]-->B11[python/espn_nba_11_team_crosswalk_creation.py];
        B11[python/espn_nba_11_team_crosswalk_creation.py]-->B12[python/espn_nba_12_schedule_crosswalk_creation.py];
        B12[python/espn_nba_12_schedule_crosswalk_creation.py]-->B13[python/espn_nba_13_player_crosswalk_creation.py];
        B13[python/espn_nba_13_player_crosswalk_creation.py]-->B14[python/espn_nba_14_schedules_creation.py];
        B14[python/espn_nba_14_schedules_creation.py]-->B15[python/espn_nba_15_shots_creation.py];
        B15[python/espn_nba_15_shots_creation.py]-->B16[python/espn_nba_16_player_core_creation.py];
    end;

    subgraph C[sportsdataverse-data Releases];
        direction TB;
        C1[espn_nba_schedules];
        C2[espn_nba_pbp];
        C3[espn_nba_team_boxscores];
        C4[espn_nba_player_boxscores];
        C5[espn_nba_rosters];
        C6[espn_nba_game_rosters];
        C7[espn_nba_player_core];
        C8[espn_nba_player_season_stats];
        C9[espn_nba_team_season_stats];
        C10[espn_nba_standings];
        C11[espn_nba_officials];
        C12[espn_nba_shots];
        C13[espn_nba_draft];
        C14[nba_crosswalk];
    end;

    A-->B;
    B-->C;
```

`scripts/daily_nba_scraper.sh` and `scripts/daily_nba_data_processor.sh` are the
daily drivers (the `00` role); stage numbers are intended build order, not run order.

## **What it produces**

The files are committed here. This repository publishes no releases. A season is the year it ends in: 2027 is 2026-27.
Schedules start in 1993-94; the other files start when ESPN's own coverage does.

| Folder or file | What it holds |
|---|---|
| `nba/nba_schedule_master.parquet` | Every season's schedule in one table: regular-season, play-in and playoff games only |
| `nba/schedules/` | One schedule per season, as `parquet` and `rds` |
| `nba/json/raw/` | Each game as ESPN returned it, one file per game id |
| `nba/json/final/` | Each game after cleaning: play-by-play, box scores and game details. The build reads these |
| `nba/game_rosters/` | Who was on each roster, by game |
| `nba/team_rosters/` | Team rosters, by season. ESPN always sends the current roster, so each file is the roster on the day it was fetched |
| `nba/player_core/` | One file per player: name, position, size, birth date |
| `nba/player_season_stats/` | Season statistics by player |
| `nba/team_stats/` | Season statistics by team |
| `nba/standings/` | Standings, by season |
| `nba/draft/` | Draft picks, by year |

## **Usage**

### **Use the data**

Most people want the finished tables, not these files. [`hoopR`](https://hoopR.sportsdataverse.org/) loads them in R, and
[`sportsdataverse`](https://py.sportsdataverse.org/) loads them in Python. To read one stored game yourself:

```python
import requests

base = "https://raw.githubusercontent.com/sportsdataverse/hoopR-nba-raw/main"
game = requests.get(f"{base}/nba/json/final/401938765.json").json()
```

Other game ids are in `nba/nba_schedule_master.parquet`.

### **Run the scrapers**

| Command | What it does |
|---|---|
| `bash scripts/daily_nba_scraper.sh` | Scrapes every dataset for the current season, commits and **pushes** |
| `bash scripts/daily_nba_scraper.sh -s 2027 -e 2027 -r false` | The same for a range of seasons, skipping files already saved |
| `bash scripts/daily_nba_scraper.sh --print-season` | Prints the seasons it would scrape, and stops |

- **Reprocess or recreate:** `-r true`, the default, asks ESPN for every file again. `-r false` skips files already saved, so use it to resume a run that stopped. A game counts as saved once its file is in `nba/json/final/`: if a run died while writing one, delete that file first, and if only the raw file is missing, delete the final one to fetch both. It also keeps the saved schedule and never fetches a missing one: if games were added or a season has no schedule file, fetch its schedule first with `uv run python python/espn_nba_01_schedules_scrape.py -s 2027 -e 2027 -r true`.
- **Rosters:** ESPN ignores the season you ask for, so don't run a past season with `-r true` unless you mean to replace its saved rosters with today's.
- **Player statistics** take their player ids from the published player box score release, so a player new to it appears only after that release is rebuilt.
- **One dataset at a time:** each numbered script in `python/` takes the same `-s`, `-e` and `-r` options and doesn't commit.
- **A push to `main` starts the NBA data build** through `hoopR_nba_data_trigger.yaml`. Put `[skip ci]` in the message of a commit that changes no data.

## **Repository layout**

<!-- BEGIN GENERATED: layout -->

```
hoopR-nba-raw/
├── logs/   # per-run logs (gitignored where large)
├── nba/
│   ├── draft/
│   ├── game_rosters/
│   ├── json/
│   ├── player_core/
│   ├── player_season_stats/
│   ├── schedules/
│   ├── standings/
│   ├── team_rosters/
│   └── team_stats/
├── ops/   # cron definitions and runbooks
│   └── oneoff/
├── python/   # Python pipeline stages, numbered in build order
│   ├── espn_nba_01_schedules_scrape.py
│   ├── espn_nba_02_pbp_scrape.py
│   ├── espn_nba_03_standings_scrape.py
│   ├── espn_nba_04_game_rosters_scrape.py
│   ├── espn_nba_05_draft_scrape.py
│   ├── espn_nba_06_player_stats_scrape.py
│   ├── espn_nba_07_team_stats_scrape.py
│   ├── espn_nba_08_team_rosters_scrape.py
│   └── espn_nba_09_player_core_scrape.py
├── scripts/   # bash drivers (the daily/weekly entry points)
│   ├── _venv.sh
│   └── daily_nba_scraper.sh
└── tests/   # test suite
    ├── test_cli_contract.py
    └── test_scripts_importable.py
```

<!-- END GENERATED: layout -->

## **Reports & explainers**

<!-- BEGIN GENERATED: reports -->

| Report | What it is | Last updated |
|---|---|---|
| _none yet_ | — | — |

<!-- END GENERATED: reports -->

## **Automation & status**

<!-- BEGIN GENERATED: status -->

| workflow | schedule | last run |
|---|---|---|
| [![orphan_scripts.yml](https://github.com/sportsdataverse/hoopR-nba-raw/actions/workflows/orphan_scripts.yml/badge.svg)](https://github.com/sportsdataverse/hoopR-nba-raw/actions/workflows/orphan_scripts.yml) | on push / PR / dispatch | 2026-08-19 |
| [![tests.yml](https://github.com/sportsdataverse/hoopR-nba-raw/actions/workflows/tests.yml/badge.svg)](https://github.com/sportsdataverse/hoopR-nba-raw/actions/workflows/tests.yml) | on push / PR / dispatch | 2026-08-19 |
| [![hoopR_nba_data_trigger.yaml](https://github.com/sportsdataverse/hoopR-nba-raw/actions/workflows/hoopR_nba_data_trigger.yaml/badge.svg)](https://github.com/sportsdataverse/hoopR-nba-raw/actions/workflows/hoopR_nba_data_trigger.yaml) | on push / dispatch | 2026-08-19 |

<!-- END GENERATED: status -->

## **Consumers**

- **R:** [`hoopR`](https://hoopR.sportsdataverse.org/)
- **Python:** [`sportsdataverse.nba`](https://py.sportsdataverse.org/)

Both load the tables that [`hoopR-nba-data`](https://github.com/sportsdataverse/hoopR-nba-data) builds from these files.

Related repositories:

- [hoopR-mbb-raw repository (source: ESPN)](https://github.com/sportsdataverse/hoopR-mbb-raw)
- [hoopR-mbb-data repository (source: ESPN)](https://github.com/sportsdataverse/hoopR-mbb-data)
- [hoopR-nba-data repository (source: ESPN)](https://github.com/sportsdataverse/hoopR-nba-data)
- [hoopR-nba-stats-raw repository (source: NBA Stats)](https://github.com/sportsdataverse/hoopR-nba-stats-raw)
- [hoopR-nba-stats-data repository (source: NBA Stats)](https://github.com/sportsdataverse/hoopR-nba-stats-data)
- [ncaa-mbb-hoops-raw repository (source: stats.ncaa.org)](https://github.com/sportsdataverse/ncaa-mbb-hoops-raw)
- [ncaa-mbb-hoops-data repository (source: stats.ncaa.org)](https://github.com/sportsdataverse/ncaa-mbb-hoops-data)

## **Stage inventory**

Every numbered stage in `python/`:

- `python/espn_nba_01_schedules_scrape.py`
- `python/espn_nba_02_pbp_scrape.py`
- `python/espn_nba_03_standings_scrape.py`
- `python/espn_nba_04_game_rosters_scrape.py`
- `python/espn_nba_05_draft_scrape.py`
- `python/espn_nba_06_player_stats_scrape.py`
- `python/espn_nba_07_team_stats_scrape.py`
- `python/espn_nba_08_team_rosters_scrape.py`
- `python/espn_nba_09_player_core_scrape.py`

## **Maintainer setup**

- **Python 3 with [uv](https://docs.astral.sh/uv/).** These are the checks `tests.yml` runs:

  ```sh
  uv sync --frozen --dev
  uv run --no-sync pytest -q -m "not archive"
  uv run --no-sync ruff check python tests
  (for f in scripts/*.sh; do bash -n "$f" || exit 1; done)
  ```

- **Secrets (names only):** `SDV_GH_TOKEN` lets the trigger workflow start the build in [`hoopR-nba-data`](https://github.com/sportsdataverse/hoopR-nba-data).
- Contributions are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) has the commit and pull request rules; run the checks above instead of its R package steps.

## **The SportsDataverse**

`hoopR-nba-raw` is part of the [SportsDataverse](https://sportsdataverse.org/), a set of
open-source packages for sports data. It stores the raw ESPN data behind the NBA tables that `hoopR` and the Python package load.

| Package | Sport / Scope |
|---|---|
| [**cfbfastR**](https://cfbfastR.sportsdataverse.org/) | College football |
| [**hoopR**](https://hoopR.sportsdataverse.org/) | Men's basketball (NBA and NCAA) |
| [**wehoop**](https://wehoop.sportsdataverse.org/) | Women's basketball (WNBA and NCAA) |
| [**fastRhockey**](https://fastRhockey.sportsdataverse.org/) | Hockey (NHL and PWHL) |
| [**baseballr**](https://billpetti.github.io/baseballr/) | Baseball (MLB, MiLB, NCAA) |
| [**softballR**](https://github.com/sportsdataverse/softballR) | College softball |
| [**oddsapiR**](https://oddsapiR.sportsdataverse.org/) | Sports betting odds |
| [**recruitR**](https://recruitR.sportsdataverse.org/) | College football recruiting |
| [**usfootballR**](https://usfootballR.sportsdataverse.org/) | US soccer |
| [**cfbseedR**](https://cfbseedR.sportsdataverse.org/) · [**cfb4th**](https://cfb4th.sportsdataverse.org/) | CFB playoff simulation · fourth-down decisions |
| [**cfbplotR**](https://cfbplotR.sportsdataverse.org/) · [**sdvplotR**](https://sdvplotR.sportsdataverse.org/) · [**sportyR**](https://sportyR.sportsdataverse.org/) | Logos, colors, tables · playing surfaces |
| [**sportsdataverse-R**](https://r.sportsdataverse.org/) | Umbrella R metapackage |
| [**sportsdataverse-py**](https://py.sportsdataverse.org/) · [**sportsdataverse.js**](https://js.sportsdataverse.org/) | Python and Node.js |

See the full ecosystem at [sportsdataverse.org](https://sportsdataverse.org/).

## **Follow the [SportsDataverse](https://x.com/SportsDataverse) on X and star this repo**

[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/hoopR-nba-raw.svg?color=eee&logo=github&style=for-the-badge&label=Star%20hoopR--nba--raw&maxAge=2592000)](https://github.com/sportsdataverse/hoopR-nba-raw)

## **Our Authors**

- [Saiem Gilani](https://x.com/saiemgilani)
  <a href="https://x.com/saiemgilani" target="blank"><img src="https://img.shields.io/twitter/follow/saiemgilani?color=blue&label=%40saiemgilani&logo=x&style=for-the-badge" alt="@saiemgilani" /></a>
  <a href="https://github.com/saiemgilani" target="blank"><img src="https://img.shields.io/github/followers/saiemgilani?color=eee&logo=Github&style=for-the-badge" alt="@saiemgilani" /></a>

Contributors: Jason Lee, Billy Fryer and Ross Drucker.

## **Code of Conduct**

This project has a [Code of Conduct](CODE_OF_CONDUCT.md). By contributing, you agree to follow it.

## **Citations**

To cite this data in publications, please use:

```bibtex
@misc{hoopR_nba_raw,
  author = {Gilani, Saiem},
  title = {hoopR-nba-raw: raw ESPN NBA data for the SportsDataverse},
  url = {https://github.com/sportsdataverse/hoopR-nba-raw},
  year = {2023}
}
```

## **License**

The data in this repository and its releases is licensed under the [Creative Commons Attribution 4.0 International license (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/); see [LICENSE](LICENSE). You may share and adapt SportsDataverse's part of it for any purpose, including commercially, as long as you give credit. Suggested credit: "Data: SportsDataverse (sportsdataverse.org), CC BY 4.0."

The license covers SportsDataverse's rights in the data: how it was collected, cleaned, joined and modeled. It doesn't grant rights a source holds itself, such as league or team names and logos or a provider's own terms, and it doesn't cover betting lines or odds that appear in the data.

How this applies to private research, commercial use and upstream providers' terms: see [DATA-USE.md](https://github.com/sportsdataverse/sportsdataverse-data/blob/main/DATA-USE.md).
