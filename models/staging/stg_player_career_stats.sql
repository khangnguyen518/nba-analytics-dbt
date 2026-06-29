{{ config(
    materialized='view'
) }}

with source as (
    select * from {{ source('nba_raw', 'raw_player_career_stats') }}
),

renamed as (
    select
        cast(player_id as int64) as player_id,
        cast(season_id as string) as season_id,
        cast(league_id as int64) as league_id,
        cast(team_id as int64) as team_id,
        cast(team_abbreviation as string) as team_abbreviation,

        -- Season info
        cast(player_age as float64) as player_age,
        cast(gp as int64) as games_played,
        cast(gs as int64) as games_started,
        cast(min as float64) as minutes_played,

        -- Shooting stats
        cast(fgm as int64) as field_goals_made,
        cast(fga as int64) as field_goals_attempted,
        cast(fg_pct as float64) as field_goal_percentage,
        cast(fg3m as float64) as three_pointers_made,
        cast(fg3a as float64) as three_pointers_attempted,
        cast(fg3_pct as float64) as three_point_percentage,
        cast(ftm as int64) as free_throws_made,
        cast(fta as int64) as free_throws_attempted,
        cast(ft_pct as float64) as free_throw_percentage,

        -- Rebound stats
        cast(oreb as float64) as offensive_rebounds,
        cast(dreb as float64) as defensive_rebounds,
        cast(reb as float64) as total_rebounds,

        -- Other stats
        cast(ast as float64) as assists,
        cast(stl as float64) as steals,
        cast(blk as float64) as blocks,
        cast(tov as float64) as turnovers,
        cast(pf as int64) as personal_fouls,
        cast(pts as int64) as points,
        
        loaded_at
    from source
)

select * from renamed