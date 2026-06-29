{{
    config(
        materialized='table',
        schema='intermediate'
    )
}}

/*
    situational performance splits derived from int_player_game_advanced.

    because game-level ts%, efg%, and game score are already calculated,
    these splits are simply group by aggregations — no recalculation logic.
    
    splits covered:
    - home vs away
    - wins vs losses
*/

with game_advanced as (
    select * from {{ ref('int_player_game_advanced') }}
),

-- -------------------------
-- home/away split
-- -------------------------
home_away_split as (
    select
        player_id,
        season_id,
        game_location,

        count(distinct game_id)                                         as games,
        avg(minutes_played)                                             as avg_minutes,

        -- traditional stats
        avg(points)                                                     as avg_points,
        avg(total_rebounds)                                             as avg_rebounds,
        avg(assists)                                                    as avg_assists,
        avg(steals)                                                     as avg_steals,
        avg(blocks)                                                     as avg_blocks,
        avg(turnovers)                                                  as avg_turnovers,

        -- shooting from totals (accurate weighting)
        safe_divide(sum(field_goals_made), sum(field_goals_attempted))  as fg_pct,
        safe_divide(sum(three_pointers_made), sum(three_pointers_attempted)) as three_pt_pct,
        safe_divide(sum(free_throws_made), sum(free_throws_attempted))  as ft_pct,

        -- advanced efficiency from totals
        safe_divide(
            sum(points),
            2.0 * (sum(field_goals_attempted) + (0.44 * sum(free_throws_attempted)))
        )                                                               as true_shooting_pct,

        safe_divide(
            sum(field_goals_made) + (0.5 * sum(three_pointers_made)),
            sum(field_goals_attempted)
        )                                                               as effective_fg_pct,

        -- impact
        avg(game_score)                                                 as avg_game_score,
        avg(plus_minus)                                                 as avg_plus_minus,

        -- record
        sum(case when is_win then 1 else 0 end)                        as wins,
        sum(case when not is_win then 1 else 0 end)                    as losses

    from game_advanced
    where game_location is not null
    group by 1, 2, 3
),

-- -------------------------
-- win/loss split
-- -------------------------
win_loss_split as (
    select
        player_id,
        season_id,
        is_win,

        count(distinct game_id)                                         as games,
        avg(minutes_played)                                             as avg_minutes,

        avg(points)                                                     as avg_points,
        avg(total_rebounds)                                             as avg_rebounds,
        avg(assists)                                                    as avg_assists,
        avg(turnovers)                                                  as avg_turnovers,

        safe_divide(sum(field_goals_made), sum(field_goals_attempted))  as fg_pct,

        safe_divide(
            sum(points),
            2.0 * (sum(field_goals_attempted) + (0.44 * sum(free_throws_attempted)))
        )                                                               as true_shooting_pct,

        avg(game_score)                                                 as avg_game_score,
        avg(plus_minus)                                                 as avg_plus_minus

    from game_advanced
    where is_win is not null
    group by 1, 2, 3
),

-- -------------------------
-- pivot home/away into columns
-- -------------------------
home_away_pivoted as (
    select
        player_id,
        season_id,

        max(case when game_location = 'HOME' then games             end) as home_games,
        max(case when game_location = 'HOME' then avg_points        end) as home_avg_points,
        max(case when game_location = 'HOME' then avg_rebounds      end) as home_avg_rebounds,
        max(case when game_location = 'HOME' then avg_assists       end) as home_avg_assists,
        max(case when game_location = 'HOME' then fg_pct            end) as home_fg_pct,
        max(case when game_location = 'HOME' then three_pt_pct      end) as home_3p_pct,
        max(case when game_location = 'HOME' then true_shooting_pct end) as home_ts_pct,
        max(case when game_location = 'HOME' then effective_fg_pct  end) as home_efg_pct,
        max(case when game_location = 'HOME' then avg_game_score    end) as home_avg_game_score,
        max(case when game_location = 'HOME' then avg_plus_minus    end) as home_avg_plus_minus,
        max(case when game_location = 'HOME' then wins              end) as home_wins,
        max(case when game_location = 'HOME' then losses            end) as home_losses,

        max(case when game_location = 'AWAY' then games             end) as away_games,
        max(case when game_location = 'AWAY' then avg_points        end) as away_avg_points,
        max(case when game_location = 'AWAY' then avg_rebounds      end) as away_avg_rebounds,
        max(case when game_location = 'AWAY' then avg_assists       end) as away_avg_assists,
        max(case when game_location = 'AWAY' then fg_pct            end) as away_fg_pct,
        max(case when game_location = 'AWAY' then three_pt_pct      end) as away_3p_pct,
        max(case when game_location = 'AWAY' then true_shooting_pct end) as away_ts_pct,
        max(case when game_location = 'AWAY' then effective_fg_pct  end) as away_efg_pct,
        max(case when game_location = 'AWAY' then avg_game_score    end) as away_avg_game_score,
        max(case when game_location = 'AWAY' then avg_plus_minus    end) as away_avg_plus_minus,
        max(case when game_location = 'AWAY' then wins              end) as away_wins,
        max(case when game_location = 'AWAY' then losses            end) as away_losses

    from home_away_split
    group by 1, 2
),

-- -------------------------
-- pivot win/loss into columns
-- -------------------------
win_loss_pivoted as (
    select
        player_id,
        season_id,

        max(case when is_win     then games             end) as win_games,
        max(case when is_win     then avg_points        end) as avg_points_in_wins,
        max(case when is_win     then avg_rebounds      end) as avg_rebounds_in_wins,
        max(case when is_win     then avg_assists       end) as avg_assists_in_wins,
        max(case when is_win     then fg_pct            end) as fg_pct_in_wins,
        max(case when is_win     then true_shooting_pct end) as ts_pct_in_wins,
        max(case when is_win     then avg_game_score    end) as avg_game_score_in_wins,
        max(case when is_win     then avg_plus_minus    end) as avg_plus_minus_in_wins,

        max(case when not is_win then games             end) as loss_games,
        max(case when not is_win then avg_points        end) as avg_points_in_losses,
        max(case when not is_win then avg_rebounds      end) as avg_rebounds_in_losses,
        max(case when not is_win then avg_assists       end) as avg_assists_in_losses,
        max(case when not is_win then fg_pct            end) as fg_pct_in_losses,
        max(case when not is_win then true_shooting_pct end) as ts_pct_in_losses,
        max(case when not is_win then avg_game_score    end) as avg_game_score_in_losses,
        max(case when not is_win then avg_plus_minus    end) as avg_plus_minus_in_losses

    from win_loss_split
    group by 1, 2
),

-- -------------------------
-- combine + calculate differentials
-- -------------------------
final as (
    select
        coalesce(ha.player_id, wl.player_id)        as player_id,
        coalesce(ha.season_id, wl.season_id)        as season_id,

        -- home stats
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

        -- away stats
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

        -- home/away differentials (positive = better at home)
        ha.home_avg_points     - ha.away_avg_points      as home_away_points_diff,
        ha.home_fg_pct         - ha.away_fg_pct          as home_away_fg_pct_diff,
        ha.home_ts_pct         - ha.away_ts_pct          as home_away_ts_pct_diff,
        ha.home_avg_game_score - ha.away_avg_game_score  as home_away_game_score_diff,

        -- win stats
        wl.win_games,
        wl.avg_points_in_wins,
        wl.avg_rebounds_in_wins,
        wl.avg_assists_in_wins,
        wl.fg_pct_in_wins,
        wl.ts_pct_in_wins,
        wl.avg_game_score_in_wins,
        wl.avg_plus_minus_in_wins,

        -- loss stats
        wl.loss_games,
        wl.avg_points_in_losses,
        wl.avg_rebounds_in_losses,
        wl.avg_assists_in_losses,
        wl.fg_pct_in_losses,
        wl.ts_pct_in_losses,
        wl.avg_game_score_in_losses,
        wl.avg_plus_minus_in_losses,

        -- win/loss differentials
        wl.avg_points_in_wins     - wl.avg_points_in_losses     as win_loss_points_diff,
        wl.ts_pct_in_wins         - wl.ts_pct_in_losses         as win_loss_ts_pct_diff,
        wl.avg_game_score_in_wins - wl.avg_game_score_in_losses as win_loss_game_score_diff

    from home_away_pivoted ha
    full outer join win_loss_pivoted wl
        on ha.player_id = wl.player_id
        and ha.season_id = wl.season_id
)

select * from final