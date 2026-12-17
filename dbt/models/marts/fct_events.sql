{{ config(
    materialized='incremental',
    unique_key='event_id',
    incremental_strategy='merge'
) }}

select
    event_id,
    event_type,
    actor_id,
    repo_id,
    org_id,
    created_at,
    created_at::date            as event_date,
    hour(created_at)            as event_hour,
    action,
    is_bot,
    is_pr_merged,
    base_language,
    loaded_at
from {{ ref('stg_github_events') }}
{% if is_incremental() %}
where loaded_at > (
    select dateadd(hour, -{{ var('lookback_hours') }}, coalesce(max(loaded_at), '1970-01-01'::timestamp_ltz))
    from {{ this }}
)
{% endif %}
