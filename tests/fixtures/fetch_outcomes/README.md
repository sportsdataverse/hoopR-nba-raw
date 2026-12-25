# fetch_outcomes fixtures

Real captures behind `tests/test_fetch_outcomes.py`, taken 2026-12-25 (UTC).

| File | Source | What it is |
| --- | --- | --- |
| `nba_schedule_2027.parquet` | `nba/schedules/parquet/nba_schedule_2027.parquet` on `main` | The first 3 completed games by `game_id`, every column |
| `player_box_2027.parquet` | `sportsdataverse-data` release `espn_nba_player_boxscores` | 3 athletes' rows, every column |
| `no_team_stats_404.json` | `https://site.api.espn.com/apis/site/v2/sports/basketball/nba/teams/-1/statistics?season=2027` | HTTP 404: ESPN's body for a team with no statistics (no team has the id `-1`) |
| `access_denied_403.html` | `https://official.nba.com/l2m/json/0042500405.json`, captured for sportsdataverse-py | HTTP 403: Akamai's "Access Denied" page. Not an ESPN capture: ESPN was answering normally when these were taken |
