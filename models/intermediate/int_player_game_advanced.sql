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
    core model: game-level advanced metrics
    
    this is the single source of truth for all player analytics.
    all downstream models (season rollups, rolling averages, splits)
    derive from this model — never from raw game logs directly.
    
    incremental strategy: only process new games since last run
    to keep build times fast as game log table grows.
*/

with game_logs as (
    select * from {{ ref('stg_player_game_logs') }}
    where minutes_played > 0
    
    {% if is_incremental() %}
        and game_date > (select max(game_date) from {{ this }})
    {% endif %}
),

teams as (
    select 
        team_id,
        team_abbreviation
    from {{ ref('stg_teams') }}
),

-- derive team from matchup and join to get team_id
with_team as (
    select
        g.*,
        -- extract team abbreviation from matchup
        case
            when g.matchup like '%vs.%' then trim(split(g.matchup, 'vs.')[safe_offset(0)])
            when g.matchup like '%@%' then trim(split(g.matchup, '@')[safe_offset(0)])
            else null
        end as team_abbreviation
    from game_logs g
),

enriched as (
    select
        wt.*,
        t.team_id
    from with_team wt
    left join teams t
        on wt.team_abbreviation = t.team_abbreviation
),

game_advanced as (
    select
        -- keys
        concat(cast(player_id as string), '-', game_id) as player_game_key,
        player_id,
        game_id,
        team_id,
        season_id,
        season_type,
        game_date,
        matchup,
        
        -- derive game location from matchup string
        case 
            when matchup like '%vs.%' then 'HOME'
            when matchup like '%@%' then 'AWAY'
            else null
        end as game_location,
        
        -- derive win/loss boolean
        case 
            when win_loss = 'W' then true
            when win_loss = 'L' then false
            else null
        end as is_win,

        -- -------------------------
        -- raw box score (pass-through)
        -- -------------------------
        minutes_played,
        points,
        field_goals_made,
        field_goals_attempted,
        three_pointers_made,
        three_pointers_attempted,
        free_throws_made,
        free_throws_attempted,
        offensive_rebounds,
        defensive_rebounds,
        total_rebounds,
        assists,
        steals,
        blocks,
        turnovers,
        personal_fouls,
        plus_minus,

        -- -------------------------
        -- shooting percentages (recalculated from raw for accuracy)
        -- the nba api sometimes sends null pct when attempts = 0,
        -- safe_divide handles this cleanly
        -- -------------------------
        safe_divide(field_goals_made, field_goals_attempted)
            as field_goal_pct,

        safe_divide(three_pointers_made, three_pointers_attempted)
            as three_point_pct,

        safe_divide(free_throws_made, free_throws_attempted)
            as free_throw_pct,

        -- -------------------------
        -- true shooting %
        -- ts% = pts / (2 * (fga + 0.44 * fta))
        -- most accurate single-number shooting efficiency metric
        -- -------------------------
        safe_divide(
            points,
            2.0 * (field_goals_attempted + (0.44 * free_throws_attempted))
        ) as true_shooting_pct,

        -- -------------------------
        -- effective field goal %
        -- efg% = (fgm + 0.5 * 3pm) / fga
        -- like fg% but gives 3pt makes 1.5x weight
        -- -------------------------
        safe_divide(
            field_goals_made + (0.5 * three_pointers_made),
            field_goals_attempted
        ) as effective_fg_pct,

        -- -------------------------
        -- shot selection profile
        -- -------------------------
        safe_divide(three_pointers_attempted, field_goals_attempted)
            as three_point_attempt_rate,

        safe_divide(free_throws_attempted, field_goals_attempted)
            as free_throw_rate,

        -- two-point attempts (derived)
        field_goals_attempted - three_pointers_attempted
            as two_point_attempts,

        field_goals_made - three_pointers_made
            as two_point_makes,

        safe_divide(
            field_goals_made - three_pointers_made,
            field_goals_attempted - three_pointers_attempted
        ) as two_point_pct,

        -- -------------------------
        -- points breakdown by type
        -- -------------------------
        three_pointers_made * 3                         as points_from_3pt,
        (field_goals_made - three_pointers_made) * 2   as points_from_2pt,
        free_throws_made                                as points_from_ft,

        safe_divide(three_pointers_made * 3, nullif(points, 0))
            as pct_points_from_3pt,

        safe_divide((field_goals_made - three_pointers_made) * 2, nullif(points, 0))
            as pct_points_from_2pt,

        safe_divide(free_throws_made, nullif(points, 0))
            as pct_points_from_ft,

        -- -------------------------
        -- per-36 minute stats
        -- normalized for playing time so you can compare
        -- a 20-min player to a 35-min player fairly
        -- -------------------------
        safe_divide(points * 36.0, minutes_played)          as pts_per_36,
        safe_divide(total_rebounds * 36.0, minutes_played)  as reb_per_36,
        safe_divide(assists * 36.0, minutes_played)         as ast_per_36,
        safe_divide(steals * 36.0, minutes_played)          as stl_per_36,
        safe_divide(blocks * 36.0, minutes_played)          as blk_per_36,
        safe_divide(turnovers * 36.0, minutes_played)       as tov_per_36,

        -- -------------------------
        -- playmaking metrics
        -- -------------------------
        safe_divide(assists, nullif(turnovers, 0))
            as assist_to_turnover_ratio,

        -- -------------------------
        -- rebounding breakdown
        -- -------------------------
        safe_divide(offensive_rebounds, nullif(total_rebounds, 0))
            as offensive_rebound_share,

        safe_divide(defensive_rebounds, nullif(total_rebounds, 0))
            as defensive_rebound_share,

        -- -------------------------
        -- scoring consistency helpers
        -- used downstream for variance calculations
        -- -------------------------
        case when points >= 30 then true else false end  as is_30_point_game,
        case when points >= 20 then true else false end  as is_20_point_game,
        case when points <= 10 then true else false end  as is_sub_10_game,

        -- "efficient game" flag: ts% above 0.600 with >= 10 fga
        case
            when field_goals_attempted >= 10
            and safe_divide(
                    points,
                    2.0 * (field_goals_attempted + (0.44 * free_throws_attempted))
                ) >= 0.600
            then true
            else false
        end as is_efficient_game,

        -- -------------------------
        -- john hollinger game score
        -- gmsc = pts + 0.4*fgm - 0.7*fga - 0.4*(fta-ftm)
        --        + 0.7*orb + 0.3*drb + stl + 0.7*ast
        --        + 0.7*blk - 0.4*pf - tov
        -- -------------------------
        (
            points
            + (0.4  * field_goals_made)
            - (0.7  * field_goals_attempted)
            - (0.4  * (free_throws_attempted - free_throws_made))
            + (0.7  * offensive_rebounds)
            + (0.3  * defensive_rebounds)
            + steals
            + (0.7  * assists)
            + (0.7  * blocks)
            - (0.4  * personal_fouls)
            - turnovers
        ) as game_score,

        -- -------------------------
        -- metadata
        -- -------------------------
        current_timestamp() as dbt_updated_at

    from enriched
)

select * from game_advanced