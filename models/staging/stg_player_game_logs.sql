{{
    config(
        materialized='view',
        schema='staging'
    )
}}

with source as (
    select * from {{ source('nba_raw', 'raw_player_game_logs') }}
),

cleaned as (
    select
        -- ids and keys
        cast(player_id as int64) as player_id,
        cast(game_id as string) as game_id,
        cast(season_id as string) as season_id,
        
        -- game context
        parse_date('%b %d, %Y', game_date) as game_date,
        cast(matchup as string) as matchup,
        cast(wl as string) as win_loss,
        cast(season_type as string) as season_type,
        
        -- playing time
        cast(min as float64) as minutes_played,
        
        -- scoring
        cast(fgm as float64) as field_goals_made,
        cast(fga as float64) as field_goals_attempted,
        cast(fg_pct as float64) as field_goal_percentage,
        cast(fg3m as float64) as three_pointers_made,
        cast(fg3a as float64) as three_pointers_attempted,
        cast(fg3_pct as float64) as three_point_percentage,
        cast(ftm as float64) as free_throws_made,
        cast(fta as float64) as free_throws_attempted,
        cast(ft_pct as float64) as free_throw_percentage,
        
        -- rebounding
        cast(oreb as float64) as offensive_rebounds,
        cast(dreb as float64) as defensive_rebounds,
        cast(reb as float64) as total_rebounds,
        
        -- playmaking and defense
        cast(ast as float64) as assists,
        cast(stl as float64) as steals,
        cast(blk as float64) as blocks,
        cast(tov as float64) as turnovers,
        cast(pf as float64) as personal_fouls,
        
        -- total points
        cast(pts as float64) as points,
        
        -- plus/minus
        cast(plus_minus as float64) as plus_minus,
        
        -- video availability
        cast(video_available as boolean) as video_available,
        
        loaded_at

    from source
    where game_date is not null  -- filter out invalid records
)

select * from cleaned