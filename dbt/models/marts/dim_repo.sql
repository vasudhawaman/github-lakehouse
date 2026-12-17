select
    repo_id,
    max_by(repo_name, created_at)  as repo_name,
    mode(base_language)            as primary_language,   -- only PR events carry language
    min(created_at)                as first_seen_at,
    max(created_at)                as last_seen_at,
    count(*)                       as total_events
from {{ ref('stg_github_events') }}
where repo_id is not null
group by repo_id
