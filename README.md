# nba_analytics dbt Project

This dbt project transforms raw NBA data loaded into BigQuery by the Python loaders in `nba/` into analytics-ready tables for dashboards and ad-hoc analysis. Raw tables in the `nba_raw` schema are cleaned and typed in staging views, joined and enriched in intermediate tables (with `int_player_game_advanced` as the single source of truth for all player analytics), and aggregated into mart tables that feed Looker.

**Data flow**: NBA Stats API → Python loaders (`nba/`) → `nba-analytics-499420.nba_raw` → staging views → intermediate tables → mart tables

**Related documentation** (Python loader repo):

- Loader documentation and setup: [`nba/README.md`](https://github.com/khangnguyen518/nba-loaders/blob/main/README.md)
- Adding a new loader: [`nba/docs/adding-a-loader.md`](https://github.com/khangnguyen518/nba-loaders/blob/main/docs/adding-a-loader.md)

---

## Prerequisites

- **Python loaders running**: the [`nba-loaders`](https://github.com/khangnguyen518/nba-loaders) repo must have already populated `nba_raw` tables in BigQuery. See [`nba/README.md`](https://github.com/khangnguyen518/nba-loaders/blob/main/README.md).
- **dbt profile configured**: `~/.dbt/profiles.yml` must contain a `nba_analytics` profile pointing at the `nba-analytics-499420` BigQuery project with a valid service account key.
- **BigQuery access**: your service account needs `roles/bigquery.dataEditor` on the project and read access to `nba_raw`.
- **dbt version**: dbt-bigquery 1.x (check `dbt_project.yml` for the exact version pin).

Example profile entry (`~/.dbt/profiles.yml`):

```yaml
nba_analytics:
  target: dev
  outputs:
    dev:
      type: bigquery
      method: service-account
      project: nba-analytics-499420
      dataset: nba_staging_dev        # dev target writes to a _dev schema
      keyfile: /path/to/bigquery-keyfile.json
      threads: 4
      timeout_seconds: 300
    prod:
      type: bigquery
      method: service-account
      project: nba-analytics-499420
      dataset: nba_staging
      keyfile: /path/to/bigquery-keyfile.json
      threads: 8
      timeout_seconds: 300
```

---

## Quick Start

```bash
# Install dbt and BigQuery adapter
pip install dbt-bigquery

# Navigate to the dbt project
cd dbt_nba/nba_analytics

# Verify connection
dbt debug

# Install dbt packages (if any declared in packages.yml)
dbt deps

# Run all models
dbt run

# Run tests
dbt test

# Check source freshness
dbt source freshness
```

---

## Layer Structure

| Layer | Prefix | Materialization | BigQuery Schema | Example |
|-------|--------|-----------------|-----------------|---------|
| Staging | `stg_` | view | `nba_staging` | `stg_player_game_logs` |
| Intermediate | `int_` | table | `nba_intermediate` | `int_player_game_advanced` |
| Marts | `mart_` | table | `nba_marts` | `mart_player_season_summary` |

Materialization defaults are set in `dbt_project.yml`. Override per-model with `{{ config(materialized='...') }}`.

---

## Models

### Staging (`models/staging/`)

1:1 transformations of raw tables. Each model selects from a single source, renames columns to snake_case, and casts types. No joins, no business logic.

| Model | Source Table | Description |
|-------|-------------|-------------|
| `stg_players` | `raw_players` | Player biographical data — player_id, full name, first/last name, is_active flag. |
| `stg_teams` | `raw_teams` | NBA team reference data — team_id, name, abbreviation, nickname, city, state, year founded. |
| `stg_player_game_logs` | `raw_player_game_logs` | Game-level player box scores — all shooting, rebounding, playmaking, and plus/minus stats per game. |
| `stg_team_game_logs` | `raw_team_game_logs` | Game-level team box scores — team totals per game including W/L record at time of game. |
| `stg_player_career_stats` | `raw_player_career_stats` | Season-by-season career totals per player per team — full counting stats. |
| `stg_player_common_info` | `raw_player_common_info` | Extended biographical and roster data — birth date, height, weight, position, draft info, flags. |

### Intermediate (`models/intermediate/`)

Joins, window functions, and derived metrics. Always built as tables. All models derive from `int_player_game_advanced` — never reference staging game logs directly.

| Model | Description |
|-------|-------------|
| `int_player_game_advanced` | **Single source of truth.** Game-level advanced metrics: TS%, eFG%, Hollinger game score, per-36 stats. All downstream models build from this. |
| `int_player_season_stats` | Season rollup aggregated from `int_player_game_advanced`. TS% and eFG% computed from season totals (not averaged from game-level) for proper weighting. |
| `int_player_rolling_stats` | Per-game rolling averages (L5, L10) of advanced metrics including hot/cold streak detection. |
| `int_player_situational_splits` | Home/away and win/loss performance splits with TS%, eFG%, game score, and plus/minus differentials. |

### Marts (`models/marts/`)

Final aggregates for dashboards. Built as tables.

| Model | Description |
|-------|-------------|
| `mart_player_season_summary` | Consolidated season summary — one row per player × season × season_type. Traditional stats, advanced metrics, situational splits, and recent form for Looker dashboards. |
| `mart_player_game_logs` | Game-level drill-through companion to the season summary. Includes rolling averages as they stood at the time of each game (historical snapshot, not current). |

---

## Common dbt Commands

```bash
# Run all models
dbt run

# Run a single model
dbt run --select stg_players

# Run a model and all downstream dependencies (+ suffix)
dbt run --select int_player_game_advanced+

# Run all staging models
dbt run --select staging

# Run tests on a single model
dbt test --select stg_player_game_logs

# Run all tests
dbt test

# Generate and serve documentation
dbt docs generate
dbt docs serve

# Check source data freshness against thresholds in sources.yml
dbt source freshness

# Compile SQL without running (useful for debugging Jinja)
dbt compile --select int_player_season_stats

# Full refresh of a table model (rebuilds from scratch)
dbt run --select int_player_game_advanced --full-refresh
```

---

## Adding a New Model

1. **Decide the layer.** Staging if it's a 1:1 clean of a raw table. Intermediate if it joins or computes metrics. Mart if it's a final dashboard aggregate.
2. **Create the SQL file** at the correct path (`models/<layer>/<prefix>_<name>.sql`) using `{{ config(materialized='view') }}` for staging or `{{ config(materialized='table') }}` for intermediate/marts.
3. **Reference sources correctly.** Staging models use `{{ source('nba_raw', 'raw_<table>') }}`. All other models use `{{ ref('<model_name>') }}`.
4. **Add the model to `schema.yml`** in its layer directory. Include a description, column descriptions, and `unique`/`not_null` tests on key columns.
5. **Run and test.**
   ```bash
   dbt run --select <model_name>
   dbt test --select <model_name>
   ```

---

## References

- **Loader documentation and setup**: [`nba/README.md`](https://github.com/khangnguyen518/nba-loaders/blob/main/README.md)
- **Adding a new loader**: [`nba/docs/adding-a-loader.md`](https://github.com/khangnguyen518/nba-loaders/blob/main/docs/adding-a-loader.md)
