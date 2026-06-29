{{ config(
    materialized='view'
) }}

with source as (
    select * from {{ source('nba_raw', 'raw_player_common_info') }}
),

renamed as (
    select
        cast(person_id as int64) as player_id,
        cast(first_name as string) as first_name,
        cast(last_name as string) as last_name,
        cast(display_first_last as string) as player_name,
        cast(display_fi_last as string) as player_name_abbrev,
        cast(playercode as string) as player_code,
        cast(player_slug as string) as player_slug,

        -- Biographical info
        parse_date('%Y-%m-%d', substr(birthdate, 1, 10)) as birth_date,
        cast(country as string) as country,
        cast(height as string) as height,
        cast(weight as string) as weight_lbs,
        cast(position as string) as position,
        cast(jersey as string) as jersey_number,

        -- Team info
        cast(team_id as int64) as team_id,
        cast(team_name as string) as team_name,
        cast(team_abbreviation as string) as team_abbreviation,
        cast(team_code as string) as team_code,
        cast(team_city as string) as team_city,

        -- Career info
        cast(from_year as int64) as from_year,
        cast(to_year as int64) as to_year,
        cast(school as string) as college,
        cast(last_affiliation as string) as last_affiliation,
        cast(rosterstatus as string) as roster_status,
        cast(season_exp as int64) as seasons_experience,

        -- Draft info
        cast(draft_year as string) as draft_year,
        cast(draft_round as string) as draft_round,
        cast(draft_number as string) as draft_pick,

        -- Flags
        case when nba_flag = 'Y' then true when nba_flag = 'N' then false else null end as played_in_nba,
        case when dleague_flag = 'Y' then true when dleague_flag = 'N' then false else null end as played_in_gleague,
        case when greatest_75_flag = 'Y' then true when greatest_75_flag = 'N' then false else null end as is_greatest_75,
        case when games_played_flag = 'Y' then true when games_played_flag = 'N' then false else null end as has_game_stats,
        loaded_at
    from source
)

select * from renamed