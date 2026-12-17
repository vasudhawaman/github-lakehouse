{{ config(
    materialized='incremental',
    unique_key='event_id',
    incremental_strategy='merge',
    on_schema_change='append_new_columns'
) }}

-- Flatten the VARIANT payload, type-cast, and de-duplicate by event id.
with src as (

    select payload, source_file, loaded_at
    from {{ source('github', 'github_events') }}
    {% if is_incremental() %}
    where loaded_at > (
        select dateadd(hour, -{{ var('lookback_hours') }}, coalesce(max(loaded_at), '1970-01-01'::timestamp_ltz))
        from {{ this }}
    )
    {% endif %}

),

parsed as (

    select
        payload:id::string                                        as event_id,
        payload:type::string                                      as event_type,
        payload:actor.id::number                                  as actor_id,
        payload:actor.login::string                               as actor_login,
        payload:repo.id::number                                   as repo_id,
        payload:repo.name::string                                 as repo_name,
        payload:org.id::number                                    as org_id,
        payload:public::boolean                                   as is_public,
        payload:created_at::timestamp_ntz                         as created_at,
        payload:payload:action::string                            as action,
        coalesce(payload:payload:pull_request.merged::boolean, false) as is_pr_merged,
        payload:payload:pull_request.base.repo.language::string   as base_language,
        (
            lower(payload:actor.login::string) like '%[bot]'
            or lower(payload:actor.login::string) like '%-bot'
        )                                                         as is_bot,
        source_file,
        loaded_at
    from src
    where payload:id is not null

)

select *
from parsed
qualify row_number() over (partition by event_id order by loaded_at desc) = 1
