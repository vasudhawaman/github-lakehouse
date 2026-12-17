-- Fails if any event is dated more than a day in the future (clock / parsing bug)
select event_id, created_at
from {{ ref('fct_events') }}
where created_at > dateadd(day, 1, current_timestamp()::timestamp_ntz)
