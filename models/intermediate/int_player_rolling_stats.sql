{{
    config(
        materialized='incremental',
        schema='intermediate',
        unique_key='player_game_key',
        partition_by={
            'field': 'game_date',
            'data_type': 'date',
            'granularity': 'month'
        },
        cluster_by=['player_id', 'season_id']
    )
}}

/*
    rolling averages calculated from int_player_game_advanced.

    because we're rolling over already-calculated game-level metrics,
    we get rolling ts%, rolling game score, rolling efg% — not just
    rolling points and rebounds. this is the key advantage of the
    game-first architecture.

    window: rolling over game_date within each player's season.
    l5 = last 5 games, l10 = last 10 games.
*/

with game_advanced as (
    select * from {{ ref('int_player_game_advanced') }}

    {% if is_incremental() %}
        where game_date > (
            select {{ dbt.dateadd('day', -30, 'max(game_date)') }} from {{ this }}
        )
    {% endif %}
),

rolling as (
    select
        -- -------------------------
        -- keys
        -- -------------------------
        player_game_key,
        player_id,
        game_id,
        season_id,
        game_date,
        game_location,
        is_win,

        -- game number within season (used for context)
        row_number() over (
            partition by player_id, season_id
            order by game_date
        ) as game_number_in_season,

        -- -------------------------
        -- raw stats (pass-through for game log mart)
        -- -------------------------
        points,
        total_rebounds,
        assists,
        steals,
        blocks,
        turnovers,
        minutes_played,
        plus_minus,
        game_score,
        true_shooting_pct,
        effective_fg_pct,
        field_goals_made,
        field_goals_attempted,
        field_goal_pct,
        three_pointers_made,
        three_pointers_attempted,
        three_point_attempt_rate,
        three_point_pct,
        free_throw_rate,
        free_throws_made,
        free_throws_attempted,
        free_throw_pct,
        offensive_rebounds,
        defensive_rebounds,
        personal_fouls,

        -- -------------------------
        -- l5: last 5 games rolling averages
        -- -------------------------
        avg(points) over (
            partition by player_id, season_id
            order by game_date
            rows between 4 preceding and current row
        ) as l5_avg_points,

        avg(total_rebounds) over (
            partition by player_id, season_id
            order by game_date
            rows between 4 preceding and current row
        ) as l5_avg_rebounds,

        avg(assists) over (
            partition by player_id, season_id
            order by game_date
            rows between 4 preceding and current row
        ) as l5_avg_assists,

        avg(true_shooting_pct) over (
            partition by player_id, season_id
            order by game_date
            rows between 4 preceding and current row
        ) as l5_avg_true_shooting_pct,

        avg(game_score) over (
            partition by player_id, season_id
            order by game_date
            rows between 4 preceding and current row
        ) as l5_avg_game_score,

        avg(minutes_played) over (
            partition by player_id, season_id
            order by game_date
            rows between 4 preceding and current row
        ) as l5_avg_minutes,

        -- -------------------------
        -- l10: last 10 games rolling averages
        -- -------------------------
        avg(points) over (
            partition by player_id, season_id
            order by game_date
            rows between 9 preceding and current row
        ) as l10_avg_points,

        avg(total_rebounds) over (
            partition by player_id, season_id
            order by game_date
            rows between 9 preceding and current row
        ) as l10_avg_rebounds,

        avg(assists) over (
            partition by player_id, season_id
            order by game_date
            rows between 9 preceding and current row
        ) as l10_avg_assists,

        avg(true_shooting_pct) over (
            partition by player_id, season_id
            order by game_date
            rows between 9 preceding and current row
        ) as l10_avg_true_shooting_pct,

        avg(effective_fg_pct) over (
            partition by player_id, season_id
            order by game_date
            rows between 9 preceding and current row
        ) as l10_avg_effective_fg_pct,

        avg(game_score) over (
            partition by player_id, season_id
            order by game_date
            rows between 9 preceding and current row
        ) as l10_avg_game_score,

        avg(minutes_played) over (
            partition by player_id, season_id
            order by game_date
            rows between 9 preceding and current row
        ) as l10_avg_minutes,

        -- -------------------------
        -- l10 variance (is the player consistent or streaky?)
        -- -------------------------
        stddev(points) over (
            partition by player_id, season_id
            order by game_date
            rows between 9 preceding and current row
        ) as l10_points_stddev,

        stddev(game_score) over (
            partition by player_id, season_id
            order by game_date
            rows between 9 preceding and current row
        ) as l10_game_score_stddev,

        -- -------------------------
        -- season-to-date rolling averages
        -- (how is the season trending overall)
        -- -------------------------
        avg(points) over (
            partition by player_id, season_id
            order by game_date
            rows between unbounded preceding and current row
        ) as season_to_date_avg_points,

        avg(true_shooting_pct) over (
            partition by player_id, season_id
            order by game_date
            rows between unbounded preceding and current row
        ) as season_to_date_avg_ts_pct,

        avg(game_score) over (
            partition by player_id, season_id
            order by game_date
            rows between unbounded preceding and current row
        ) as season_to_date_avg_game_score,

        -- -------------------------
        -- hot/cold detection
        -- compare l5 to season-to-date to identify streaks
        -- positive = on a hot streak, negative = cold stretch
        -- -------------------------
        avg(points) over (
            partition by player_id, season_id
            order by game_date
            rows between 4 preceding and current row
        ) - avg(points) over (
            partition by player_id, season_id
            order by game_date
            rows between unbounded preceding and current row
        ) as l5_points_vs_season_avg,

        avg(true_shooting_pct) over (
            partition by player_id, season_id
            order by game_date
            rows between 4 preceding and current row
        ) - avg(true_shooting_pct) over (
            partition by player_id, season_id
            order by game_date
            rows between unbounded preceding and current row
        ) as l5_ts_pct_vs_season_avg

    from game_advanced
)

select * from rolling