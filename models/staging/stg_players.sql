{{ config(
    materialized='view'
) }}

with source as (
    select * from {{ source('nba_raw', 'raw_players') }}
),

renamed as (
    select
        cast(id as int64) as player_id,
        cast(full_name as string) as player_name,
        cast(first_name as string) as first_name,
        cast(last_name as string) as last_name,
        cast(is_active as boolean) as is_active
    from source
)

select * from renamed