select
    actor_id,
    max_by(actor_login, created_at)  as actor_login,
    boolor_agg(is_bot)               as is_bot,
    min(created_at)                  as first_seen_at,
    max(created_at)                  as last_seen_at,
    count(*)                         as total_events
from {{ ref('stg_github_events') }}
where actor_id is not null
group by actor_id
