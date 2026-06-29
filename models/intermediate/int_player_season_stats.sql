{{
    config(
        materialized='table',
        schema='intermediate'
    )
}}

/*
    season-level rollup of player stats and advanced metrics.

    important: this model aggregates from int_player_game_advanced,
    not from raw game logs. this ensures season averages of metrics
    like ts% and efg% are consistent with how we calculate them
    at the game level, and that all downstream models share the
    same calculation logic.
*/

with game_advanced as (
    select * from {{ ref('int_player_game_advanced') }}
),

season_rollup as (
    select
        player_id,
        season_id,

        -- -------------------------
        -- volume metrics
        -- -------------------------
        count(distinct game_id)                     as games_played,
        sum(minutes_played)                         as total_minutes,
        avg(minutes_played)                         as avg_minutes,

        -- -------------------------
        -- season totals
        -- -------------------------
        sum(points)                                 as total_points,
        sum(field_goals_made)                       as total_fgm,
        sum(field_goals_attempted)                  as total_fga,
        sum(three_pointers_made)                    as total_3pm,
        sum(three_pointers_attempted)               as total_3pa,
        sum(free_throws_made)                       as total_ftm,
        sum(free_throws_attempted)                  as total_fta,
        sum(offensive_rebounds)                     as total_oreb,
        sum(defensive_rebounds)                     as total_dreb,
        sum(total_rebounds)                         as total_reb,
        sum(assists)                                as total_ast,
        sum(steals)                                 as total_stl,
        sum(blocks)                                 as total_blk,
        sum(turnovers)                              as total_tov,
        sum(personal_fouls)                         as total_pf,
        sum(plus_minus)                             as total_plus_minus,

        -- -------------------------
        -- per-game averages (traditional)
        -- -------------------------
        avg(points)                                 as avg_points,
        avg(total_rebounds)                         as avg_rebounds,
        avg(assists)                                as avg_assists,
        avg(steals)                                 as avg_steals,
        avg(blocks)                                 as avg_blocks,
        avg(turnovers)                              as avg_turnovers,
        avg(plus_minus)                             as avg_plus_minus,

        -- -------------------------
        -- shooting percentages (from totals — most accurate for season)
        -- -------------------------
        safe_divide(sum(field_goals_made), sum(field_goals_attempted))
            as season_fg_pct,

        safe_divide(sum(three_pointers_made), sum(three_pointers_attempted))
            as season_3p_pct,

        safe_divide(sum(free_throws_made), sum(free_throws_attempted))
            as season_ft_pct,

        -- -------------------------
        -- advanced efficiency (from totals for season-level accuracy)
        -- calculated from totals here because avg(game_ts_pct) would
        -- weight a 5-fga game equally with a 25-fga game
        -- -------------------------
        safe_divide(
            sum(points),
            2.0 * (sum(field_goals_attempted) + (0.44 * sum(free_throws_attempted)))
        ) as season_true_shooting_pct,

        safe_divide(
            sum(field_goals_made) + (0.5 * sum(three_pointers_made)),
            sum(field_goals_attempted)
        ) as season_effective_fg_pct,

        -- -------------------------
        -- shot profile
        -- -------------------------
        safe_divide(sum(three_pointers_attempted), sum(field_goals_attempted))
            as season_three_point_attempt_rate,

        safe_divide(sum(free_throws_attempted), sum(field_goals_attempted))
            as season_free_throw_rate,

        -- -------------------------
        -- per-36 averages (aggregate of game-level per-36)
        -- -------------------------
        avg(pts_per_36)                             as avg_pts_per_36,
        avg(reb_per_36)                             as avg_reb_per_36,
        avg(ast_per_36)                             as avg_ast_per_36,
        avg(stl_per_36)                             as avg_stl_per_36,
        avg(blk_per_36)                             as avg_blk_per_36,
        avg(tov_per_36)                             as avg_tov_per_36,

        -- -------------------------
        -- points distribution
        -- -------------------------
        safe_divide(sum(points_from_3pt), sum(points))
            as pct_points_from_3pt,

        safe_divide(sum(points_from_2pt), sum(points))
            as pct_points_from_2pt,

        safe_divide(sum(points_from_ft), sum(points))
            as pct_points_from_ft,

        -- -------------------------
        -- playmaking
        -- -------------------------
        safe_divide(sum(assists), nullif(sum(turnovers), 0))
            as season_assist_to_turnover_ratio,

        -- -------------------------
        -- game score (average across all games)
        -- -------------------------
        avg(game_score)                             as avg_game_score,
        max(game_score)                             as best_game_score,
        stddev(game_score)                          as game_score_stddev,

        -- -------------------------
        -- consistency metrics
        -- these can only be calculated from game-level data —
        -- impossible to derive from season totals alone
        -- -------------------------
        stddev(points)                              as points_stddev,
        avg(case when is_30_point_game then 1.0 else 0.0 end)
            as pct_30_point_games,
        avg(case when is_20_point_game then 1.0 else 0.0 end)
            as pct_20_point_games,
        avg(case when is_sub_10_game then 1.0 else 0.0 end)
            as pct_sub_10_games,
        avg(case when is_efficient_game then 1.0 else 0.0 end)
            as pct_efficient_games,
        sum(case when is_efficient_game then 1 else 0 end)
            as count_efficient_games,

        -- -------------------------
        -- win/loss record
        -- -------------------------
        sum(case when is_win then 1 else 0 end)    as wins,
        sum(case when not is_win then 1 else 0 end) as losses,
        safe_divide(
            sum(case when is_win then 1 else 0 end),
            count(*)
        )                                           as win_percentage,

        -- -------------------------
        -- season date range
        -- -------------------------
        min(game_date)                              as first_game_date,
        max(game_date)                              as last_game_date

    from game_advanced
    group by 1, 2
)

select * from season_rollup