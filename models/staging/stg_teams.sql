{{ config(
    materialized='view'
) }}

with source as (
    select * from {{ source('nba_raw', 'raw_teams') }}
),

renamed as (
    select
        cast(id as int64) as team_id,
        cast(full_name as string) as team_name,
        cast(abbreviation as string) as team_abbreviation,
        cast(nickname as string) as team_nickname,
        cast(city as string) as city,
        cast(state as string) as state,
        cast(year_founded as int64) as year_founded
    from source
)

select * from renamed