{{
    config(
        materialized='table',
        schema='marts',
        partition_by={
            'field': 'season_year',
            'data_type': 'int64',
            'range': {
                'start': 1946,
                'end': 2030,
                'interval': 1
            }
        },
        cluster_by=['player_id']
    )
}}

/*
    Consolidated season-level mart for the NBA player analytics dashboard.

    Grain: one row per player × season × season_type.
    The season_type split (Regular Season / Playoffs) is a top-level
    dashboard filter, so it has to be preserved at this grain.

    All metrics derive from int_player_game_advanced as the single source
    of truth, plus stg_team_game_logs for the USG% denominator.

*/

with game_advanced as (
    select * from {{ ref('int_player_game_advanced') }}
),

team_games as (
    select
        game_id,
        team_id,
        minutes_played        as team_minutes,
        field_goals_attempted as team_fga,
        free_throws_attempted as team_fta,
        turnovers             as team_tov
    from {{ ref('stg_team_game_logs') }}
),

players as (
    select player_id, player_name, first_name, last_name, is_active
    from {{ ref('stg_players') }}
),

player_info as (
    select player_id, position, college
    from {{ ref('stg_player_common_info') }}
),

teams as (
    select team_id, team_abbreviation, team_name, city
    from {{ ref('stg_teams') }}
),

player_games as (
    select
        g.player_game_key,
        g.player_id,
        g.game_id,
        g.team_id,
        g.season_id,
        g.season_type,
        g.game_date,
        g.game_location,
        g.is_win,
        g.minutes_played,
        g.points,
        g.field_goals_made,
        g.field_goals_attempted,
        g.three_pointers_made,
        g.three_pointers_attempted,
        g.free_throws_made,
        g.free_throws_attempted,
        g.total_rebounds,
        g.assists,
        g.steals,
        g.blocks,
        g.turnovers,
        g.plus_minus,
        g.true_shooting_pct,
        g.effective_fg_pct,
        g.game_score,
        g.points_from_3pt,
        g.points_from_2pt,
        g.points_from_ft,
        g.pts_per_36,
        g.reb_per_36,
        g.ast_per_36,
        g.stl_per_36,
        g.blk_per_36,
        g.tov_per_36,
        g.is_30_point_game,
        g.is_20_point_game,
        g.is_sub_10_game,
        g.is_efficient_game,
        safe_divide(
            g.field_goals_attempted + (0.44 * g.free_throws_attempted) + g.turnovers,
            safe_divide(g.minutes_played, t.team_minutes)
            * (t.team_fga + (0.44 * t.team_fta) + t.team_tov)
        ) as per_game_usage_rate
    from game_advanced g
    left join team_games t
        on g.game_id = t.game_id
        and g.team_id = t.team_id
),

player_primary_teams as (
    select
        player_id,
        season_id,
        season_type,
        team_id,
        row_number() over (
            partition by player_id, season_id, season_type
            order by count(*) desc
        ) as team_rank
    from player_games
    group by 1, 2, 3, 4
),

primary_teams as (
    select player_id, season_id, season_type, team_id
    from player_primary_teams
    where team_rank = 1
),

season_rollup as (
    select
        player_id,
        season_id,
        season_type,

        -- extract year for partition key (e.g. '2024-25' → 2024)
        cast(split(season_id, '-')[safe_offset(0)] as int64) as season_year,

        count(distinct game_id) as games_played,
        sum(minutes_played)     as total_minutes,
        avg(minutes_played)     as avg_minutes,

        avg(points)         as avg_points,
        avg(total_rebounds) as avg_rebounds,
        avg(assists)        as avg_assists,
        avg(steals)         as avg_steals,
        avg(blocks)         as avg_blocks,
        avg(turnovers)      as avg_turnovers,
        avg(plus_minus)     as avg_plus_minus,

        safe_divide(sum(field_goals_made), sum(field_goals_attempted))         as season_fg_pct,
        safe_divide(sum(three_pointers_made), sum(three_pointers_attempted))   as season_3p_pct,
        safe_divide(sum(free_throws_made), sum(free_throws_attempted))         as season_ft_pct,

        safe_divide(
            sum(points),
            2.0 * (sum(field_goals_attempted) + (0.44 * sum(free_throws_attempted)))
        ) as season_true_shooting_pct,

        safe_divide(
            sum(field_goals_made) + (0.5 * sum(three_pointers_made)),
            sum(field_goals_attempted)
        ) as season_effective_fg_pct,

        safe_divide(
            sum(points),
            sum(field_goals_attempted) + (0.44 * sum(free_throws_attempted))
        ) as pts_per_shot,

        safe_divide(sum(three_pointers_attempted), sum(field_goals_attempted)) as season_three_point_attempt_rate,
        safe_divide(sum(free_throws_attempted),   sum(field_goals_attempted)) as season_free_throw_rate,

        avg(per_game_usage_rate) as usage_rate,

        avg(pts_per_36) as avg_pts_per_36,
        avg(reb_per_36) as avg_reb_per_36,
        avg(ast_per_36) as avg_ast_per_36,
        avg(stl_per_36) as avg_stl_per_36,
        avg(blk_per_36) as avg_blk_per_36,
        avg(tov_per_36) as avg_tov_per_36,

        safe_divide(sum(assists), nullif(sum(turnovers), 0)) as season_assist_to_turnover_ratio,

        safe_divide(sum(points_from_3pt), sum(points)) as pct_points_from_3pt,
        safe_divide(sum(points_from_2pt), sum(points)) as pct_points_from_2pt,
        safe_divide(sum(points_from_ft),  sum(points)) as pct_points_from_ft,

        avg(game_score)    as avg_game_score,
        max(game_score)    as best_game_score,
        stddev(game_score) as game_score_stddev,

        stddev(points)                                          as points_stddev,
        avg(case when is_30_point_game then 1.0 else 0.0 end)  as pct_30_point_games,
        avg(case when is_20_point_game then 1.0 else 0.0 end)  as pct_20_point_games,
        avg(case when is_sub_10_game   then 1.0 else 0.0 end)  as pct_sub_10_games,
        avg(case when is_efficient_game then 1.0 else 0.0 end) as pct_efficient_games,
        sum(case when is_efficient_game then 1 else 0 end)     as count_efficient_games,

        sum(points)                   as total_points,
        sum(field_goals_made)         as total_fgm,
        sum(field_goals_attempted)    as total_fga,
        sum(three_pointers_made)      as total_3pm,
        sum(three_pointers_attempted) as total_3pa,
        sum(free_throws_made)         as total_ftm,
        sum(free_throws_attempted)    as total_fta,
        sum(total_rebounds)           as total_reb,
        sum(assists)                  as total_ast,
        sum(steals)                   as total_stl,
        sum(blocks)                   as total_blk,
        sum(turnovers)                as total_tov,

        sum(case when is_win then 1 else 0 end)     as wins,
        sum(case when not is_win then 1 else 0 end) as losses,

        min(game_date) as first_game_date,
        max(game_date) as last_game_date

    from player_games
    group by 1, 2, 3
),

location_split as (
    select
        player_id,
        season_id,
        season_type,
        game_location,
        count(distinct game_id) as games,
        avg(points)             as avg_points,
        avg(total_rebounds)     as avg_rebounds,
        avg(assists)            as avg_assists,
        safe_divide(sum(field_goals_made), sum(field_goals_attempted))       as fg_pct,
        safe_divide(sum(three_pointers_made), sum(three_pointers_attempted)) as three_p_pct,
        safe_divide(
            sum(points),
            2.0 * (sum(field_goals_attempted) + (0.44 * sum(free_throws_attempted)))
        ) as ts_pct,
        safe_divide(
            sum(field_goals_made) + (0.5 * sum(three_pointers_made)),
            sum(field_goals_attempted)
        ) as efg_pct,
        avg(game_score) as avg_game_score,
        avg(plus_minus) as avg_plus_minus,
        sum(case when is_win then 1 else 0 end)     as wins,
        sum(case when not is_win then 1 else 0 end) as losses
    from player_games
    where game_location is not null
    group by 1, 2, 3, 4
),

home_away_pivoted as (
    select
        player_id,
        season_id,
        season_type,
        max(case when game_location = 'HOME' then games end)              as home_games,
        max(case when game_location = 'HOME' then avg_points end)         as home_avg_points,
        max(case when game_location = 'HOME' then avg_rebounds end)       as home_avg_rebounds,
        max(case when game_location = 'HOME' then avg_assists end)        as home_avg_assists,
        max(case when game_location = 'HOME' then fg_pct end)             as home_fg_pct,
        max(case when game_location = 'HOME' then three_p_pct end)        as home_3p_pct,
        max(case when game_location = 'HOME' then ts_pct end)             as home_ts_pct,
        max(case when game_location = 'HOME' then efg_pct end)            as home_efg_pct,
        max(case when game_location = 'HOME' then avg_game_score end)     as home_avg_game_score,
        max(case when game_location = 'HOME' then avg_plus_minus end)     as home_avg_plus_minus,
        max(case when game_location = 'HOME' then wins end)               as home_wins,
        max(case when game_location = 'HOME' then losses end)             as home_losses,
        max(case when game_location = 'AWAY' then games end)              as away_games,
        max(case when game_location = 'AWAY' then avg_points end)         as away_avg_points,
        max(case when game_location = 'AWAY' then avg_rebounds end)       as away_avg_rebounds,
        max(case when game_location = 'AWAY' then avg_assists end)        as away_avg_assists,
        max(case when game_location = 'AWAY' then fg_pct end)             as away_fg_pct,
        max(case when game_location = 'AWAY' then three_p_pct end)        as away_3p_pct,
        max(case when game_location = 'AWAY' then ts_pct end)             as away_ts_pct,
        max(case when game_location = 'AWAY' then efg_pct end)            as away_efg_pct,
        max(case when game_location = 'AWAY' then avg_game_score end)     as away_avg_game_score,
        max(case when game_location = 'AWAY' then avg_plus_minus end)     as away_avg_plus_minus,
        max(case when game_location = 'AWAY' then wins end)               as away_wins,
        max(case when game_location = 'AWAY' then losses end)             as away_losses
    from location_split
    group by 1, 2, 3
),

result_split as (
    select
        player_id,
        season_id,
        season_type,
        is_win,
        avg(points)         as avg_points,
        avg(total_rebounds) as avg_rebounds,
        avg(assists)        as avg_assists,
        safe_divide(sum(field_goals_made), sum(field_goals_attempted)) as fg_pct,
        safe_divide(
            sum(points),
            2.0 * (sum(field_goals_attempted) + (0.44 * sum(free_throws_attempted)))
        ) as ts_pct,
        avg(game_score) as avg_game_score
    from player_games
    where is_win is not null
    group by 1, 2, 3, 4
),

win_loss_pivoted as (
    select
        player_id,
        season_id,
        season_type,
        max(case when is_win then avg_points end)         as avg_points_in_wins,
        max(case when is_win then avg_rebounds end)       as avg_rebounds_in_wins,
        max(case when is_win then avg_assists end)        as avg_assists_in_wins,
        max(case when is_win then fg_pct end)             as fg_pct_in_wins,
        max(case when is_win then ts_pct end)             as ts_pct_in_wins,
        max(case when is_win then avg_game_score end)     as avg_game_score_in_wins,
        max(case when not is_win then avg_points end)     as avg_points_in_losses,
        max(case when not is_win then avg_rebounds end)   as avg_rebounds_in_losses,
        max(case when not is_win then avg_assists end)    as avg_assists_in_losses,
        max(case when not is_win then fg_pct end)         as fg_pct_in_losses,
        max(case when not is_win then ts_pct end)         as ts_pct_in_losses,
        max(case when not is_win then avg_game_score end) as avg_game_score_in_losses
    from result_split
    group by 1, 2, 3
),

rolling_form_raw as (
    select
        player_id,
        season_id,
        season_type,
        game_date,
        avg(points) over win5 as l5_avg_points,
        avg(total_rebounds) over win5 as l5_avg_rebounds,
        avg(assists) over win5 as l5_avg_assists,
        avg(true_shooting_pct) over win5 as l5_avg_true_shooting_pct,
        avg(game_score) over win5 as l5_avg_game_score,
        avg(points) over win10 as l10_avg_points,
        avg(total_rebounds) over win10 as l10_avg_rebounds,
        avg(assists) over win10 as l10_avg_assists,
        avg(true_shooting_pct) over win10 as l10_avg_true_shooting_pct,
        avg(effective_fg_pct) over win10 as l10_avg_effective_fg_pct,
        avg(game_score) over win10 as l10_avg_game_score,
        stddev(points) over win10 as l10_points_stddev,
        avg(points) over win_all as std_avg_points,
        avg(true_shooting_pct) over win_all as std_avg_ts_pct
    from player_games
    window
        win5 as (
            partition by player_id, season_id, season_type
            order by game_date
            rows between 4 preceding and current row
        ),
        win10 as (
            partition by player_id, season_id, season_type
            order by game_date
            rows between 9 preceding and current row
        ),
        win_all as (
            partition by player_id, season_id, season_type
            order by game_date
            rows between unbounded preceding and current row
        )
),

current_form as (
    select
        player_id,
        season_id,
        season_type,
        l5_avg_points,
        l5_avg_rebounds,
        l5_avg_assists,
        l5_avg_true_shooting_pct,
        l5_avg_game_score,
        l10_avg_points,
        l10_avg_rebounds,
        l10_avg_assists,
        l10_avg_true_shooting_pct,
        l10_avg_effective_fg_pct,
        l10_avg_game_score,
        l10_points_stddev,
        l5_avg_points - std_avg_points as l5_points_vs_season_avg,
        l5_avg_true_shooting_pct - std_avg_ts_pct as l5_ts_pct_vs_season_avg
    from rolling_form_raw
    qualify row_number() over (
        partition by player_id, season_id, season_type
        order by game_date desc
    ) = 1
),

final as (
    select
        sr.player_id,
        p.player_name,
        p.first_name,
        p.last_name,
        p.is_active,
        pi.position,
        pi.college,

        t.team_id,
        t.team_abbreviation,
        t.team_name,
        t.city as team_city,

        sr.season_id,
        sr.season_type,
        sr.season_year,

        sr.games_played,
        sr.total_minutes,
        sr.avg_minutes,

        sr.avg_points,
        sr.avg_rebounds,
        sr.avg_assists,
        sr.avg_steals,
        sr.avg_blocks,
        sr.avg_turnovers,
        sr.avg_plus_minus,

        sr.season_fg_pct,
        sr.season_3p_pct,
        sr.season_ft_pct,

        sr.season_true_shooting_pct,
        sr.season_effective_fg_pct,
        sr.usage_rate,
        sr.pts_per_shot,
        sr.season_three_point_attempt_rate,
        sr.season_free_throw_rate,
        sr.avg_game_score,
        sr.best_game_score,
        sr.game_score_stddev,

        sr.avg_pts_per_36,
        sr.avg_reb_per_36,
        sr.avg_ast_per_36,
        sr.avg_stl_per_36,
        sr.avg_blk_per_36,
        sr.avg_tov_per_36,

        sr.season_assist_to_turnover_ratio,

        sr.pct_points_from_3pt,
        sr.pct_points_from_2pt,
        sr.pct_points_from_ft,

        sr.points_stddev,
        sr.pct_30_point_games,
        sr.pct_20_point_games,
        sr.pct_sub_10_games,
        sr.pct_efficient_games,
        sr.count_efficient_games,

        sr.total_points,
        sr.total_fgm,
        sr.total_fga,
        sr.total_3pm,
        sr.total_3pa,
        sr.total_ftm,
        sr.total_fta,
        sr.total_reb,
        sr.total_ast,
        sr.total_stl,
        sr.total_blk,
        sr.total_tov,

        sr.wins,
        sr.losses,
        safe_divide(sr.wins, sr.wins + sr.losses) as win_percentage,
        sr.first_game_date,
        sr.last_game_date,

        ha.home_games,
        ha.home_avg_points,
        ha.home_avg_rebounds,
        ha.home_avg_assists,
        ha.home_fg_pct,
        ha.home_3p_pct,
        ha.home_ts_pct,
        ha.home_efg_pct,
        ha.home_avg_game_score,
        ha.home_avg_plus_minus,
        ha.home_wins,
        ha.home_losses,

        ha.away_games,
        ha.away_avg_points,
        ha.away_avg_rebounds,
        ha.away_avg_assists,
        ha.away_fg_pct,
        ha.away_3p_pct,
        ha.away_ts_pct,
        ha.away_efg_pct,
        ha.away_avg_game_score,
        ha.away_avg_plus_minus,
        ha.away_wins,
        ha.away_losses,

        ha.home_avg_points     - ha.away_avg_points     as home_away_points_diff,
        ha.home_fg_pct         - ha.away_fg_pct         as home_away_fg_pct_diff,
        ha.home_ts_pct         - ha.away_ts_pct         as home_away_ts_pct_diff,
        ha.home_avg_game_score - ha.away_avg_game_score as home_away_game_score_diff,

        wl.avg_points_in_wins,
        wl.avg_rebounds_in_wins,
        wl.avg_assists_in_wins,
        wl.fg_pct_in_wins,
        wl.ts_pct_in_wins,
        wl.avg_game_score_in_wins,
        wl.avg_points_in_losses,
        wl.avg_rebounds_in_losses,
        wl.avg_assists_in_losses,
        wl.fg_pct_in_losses,
        wl.ts_pct_in_losses,
        wl.avg_game_score_in_losses,
        wl.avg_points_in_wins     - wl.avg_points_in_losses     as win_loss_points_diff,
        wl.ts_pct_in_wins         - wl.ts_pct_in_losses         as win_loss_ts_pct_diff,
        wl.avg_game_score_in_wins - wl.avg_game_score_in_losses as win_loss_game_score_diff,

        cf.l5_avg_points,
        cf.l5_avg_rebounds,
        cf.l5_avg_assists,
        cf.l5_avg_true_shooting_pct,
        cf.l5_avg_game_score,
        cf.l5_points_vs_season_avg,
        cf.l5_ts_pct_vs_season_avg,

        cf.l10_avg_points,
        cf.l10_avg_rebounds,
        cf.l10_avg_assists,
        cf.l10_avg_true_shooting_pct,
        cf.l10_avg_effective_fg_pct,
        cf.l10_avg_game_score,
        cf.l10_points_stddev,

        case
            when cf.l5_points_vs_season_avg >= 5  then 'Hot'
            when cf.l5_points_vs_season_avg <= -5 then 'Cold'
            else 'Normal'
        end as current_form_label,

        current_timestamp() as dbt_updated_at

    from season_rollup sr
    inner join players p
        on sr.player_id = p.player_id
    left join player_info pi
        on sr.player_id = pi.player_id
    left join primary_teams pt
        on sr.player_id   = pt.player_id
        and sr.season_id  = pt.season_id
        and sr.season_type = pt.season_type
    left join teams t
        on pt.team_id = t.team_id
    left join home_away_pivoted ha
        on sr.player_id   = ha.player_id
        and sr.season_id  = ha.season_id
        and sr.season_type = ha.season_type
    left join win_loss_pivoted wl
        on sr.player_id   = wl.player_id
        and sr.season_id  = wl.season_id
        and sr.season_type = wl.season_type
    left join current_form cf
        on sr.player_id   = cf.player_id
        and sr.season_id  = cf.season_id
        and sr.season_type = cf.season_type
)

select * from final
