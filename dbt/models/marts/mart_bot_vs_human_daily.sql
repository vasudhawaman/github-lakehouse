-- Powers "bot vs human activity"
select
    event_date,
    is_bot,
    count(*)                 as events,
    count(distinct actor_id) as actors
from {{ ref('fct_events') }}
group by 1, 2
