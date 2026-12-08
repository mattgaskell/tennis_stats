select 
winner_name as player_name,
tournament_date,
winner_age_yrs,
tournament_name,
tournament_level,
count(*) over title_history as cum_tournaments_won,
countif(tournament_level = 'G') over title_history as cum_slams_won,
countif(tournament_level = 'M') over title_history as cum_masters_won
from {{ ref('stg_matches')}}
where 1=1 
and round = 'F'
and tournament_level in ('G', 'M', 'A', 'F', 'D')
window title_history as (
    partition by winner_player_id
    order by tournament_date, tournament_id, match_number
    rows between unbounded preceding and current row
)
order by 1,2
