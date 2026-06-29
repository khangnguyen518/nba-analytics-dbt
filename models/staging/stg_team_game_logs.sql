{{ config(
    materialized='view'
) }}

with source as (
    select * from {{ source('nba_raw', 'raw_team_game_logs') }}
),

renamed as (
    select
        cast(game_id as string) as game_id,
        cast(team_id as int64) as team_id,
        cast(game_date as string) as game_date,
        cast(matchup as string) as matchup,
        cast(wl as string) as win_loss,

        -- Game stats
        cast(min as float64) as minutes_played,
        cast(fgm as int64) as field_goals_made,
        cast(fga as int64) as field_goals_attempted,
        cast(fg_pct as float64) as field_goal_percentage,
        cast(fg3m as int64) as three_pointers_made,
        cast(fg3a as int64) as three_pointers_attempted,
        cast(fg3_pct as float64) as three_point_percentage,
        cast(ftm as int64) as free_throws_made,
        cast(fta as int64) as free_throws_attempted,
        cast(ft_pct as float64) as free_throw_percentage,

        -- Rebounds
        cast(oreb as int64) as offensive_rebounds,
        cast(dreb as int64) as defensive_rebounds,
        cast(reb as int64) as total_rebounds,

        -- Other stats
        cast(ast as int64) as assists,
        cast(stl as int64) as steals,
        cast(blk as int64) as blocks,
        cast(tov as int64) as turnovers,
        cast(pf as int64) as personal_fouls,
        cast(pts as int64) as points,
        
        loaded_at
    from source
)

select * from renamed