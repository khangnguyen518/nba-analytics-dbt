{{
    config(
        materialized='incremental',
        schema='marts',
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
    game-level mart for looker drill-through.

    this is the companion to mart_player_season_summary.
    in looker, a user can start at the season view (aggregated),
    click a row, and drill through to see every individual game
    that made up those season numbers — including game-level ts%,
    efg%, game score, and rolling averages at the time of each game.

    incremental build: only adds new games.
*/

with rolling as (
    select * from {{ ref('int_player_rolling_stats') }}

    {% if is_incremental() %}
        where game_date > (select max(game_date) from {{ this }})
    {% endif %}
),

players as (
    select * from {{ ref('stg_players') }}
),

teams as (
    select * from {{ ref('stg_teams') }}
),

player_info as (
    select player_id, position
    from {{ ref('stg_player_common_info') }}
),

-- resolve team, season_type, and position for each game
game_teams as (
    select
        game_id,
        player_id,
        team_id,
        season_type
    from {{ ref('int_player_game_advanced') }}
),

final as (
    select
        -- -------------------------
        -- keys
        -- -------------------------
        r.player_game_key,
        r.player_id,
        r.game_id,
        r.season_id,
        r.game_date,

        -- -------------------------
        -- player info
        -- -------------------------
        p.player_name,
        p.first_name,
        p.last_name,
        pi.position,

        -- -------------------------
        -- game context
        -- -------------------------
        r.game_location,
        r.is_win,
        r.game_number_in_season,
        gt.season_type,

        -- team for this specific game
        t.team_abbreviation,
        t.team_name,

        -- -------------------------
        -- raw box score
        -- -------------------------
        r.minutes_played,
        r.points,
        r.field_goals_made,
        r.field_goals_attempted,
        r.three_pointers_made,
        r.three_pointers_attempted,
        r.free_throws_made,
        r.free_throws_attempted,
        r.offensive_rebounds,
        r.defensive_rebounds,
        r.total_rebounds,
        r.assists,
        r.steals,
        r.blocks,
        r.turnovers,
        r.personal_fouls,
        r.plus_minus,

        -- -------------------------
        -- game-level advanced metrics
        -- -------------------------
        r.field_goal_pct,
        r.three_point_pct,
        r.free_throw_pct,
        r.true_shooting_pct,
        r.effective_fg_pct,
        r.three_point_attempt_rate,
        r.free_throw_rate,
        r.game_score,

        -- -------------------------
        -- rolling averages at time of game
        -- (shows trajectory — how was the player trending?)
        -- -------------------------
        r.l5_avg_points,
        r.l5_avg_rebounds,
        r.l5_avg_assists,
        r.l5_avg_true_shooting_pct,
        r.l5_avg_game_score,

        r.l10_avg_points,
        r.l10_avg_rebounds,
        r.l10_avg_assists,
        r.l10_avg_true_shooting_pct,
        r.l10_avg_effective_fg_pct,
        r.l10_avg_game_score,
        r.l10_points_stddev,

        -- season-to-date at time of game
        r.season_to_date_avg_points,
        r.season_to_date_avg_ts_pct,
        r.season_to_date_avg_game_score,

        -- hot/cold at time of this game
        r.l5_points_vs_season_avg,
        r.l5_ts_pct_vs_season_avg,

        case
            when r.l5_points_vs_season_avg >= 5  then 'hot'
            when r.l5_points_vs_season_avg <= -5 then 'cold'
            else 'normal'
        end                                         as form_at_game_time,

        -- -------------------------
        -- metadata
        -- -------------------------
        current_timestamp()                         as dbt_updated_at

    from rolling r
    inner join players p
        on r.player_id = p.player_id
    left join player_info pi
        on r.player_id = pi.player_id
    left join game_teams gt
        on r.game_id = gt.game_id
        and r.player_id = gt.player_id
    left join teams t
        on gt.team_id = t.team_id
)

select * from final