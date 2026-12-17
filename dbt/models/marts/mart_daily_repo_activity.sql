-- Powers "fastest-growing repos by language"
select
    e.event_date,
    e.repo_id,
    r.repo_name,
    r.primary_language,
    count_if(e.event_type = 'WatchEvent')                                as stars,
    count_if(e.event_type = 'ForkEvent')                                 as forks,
    count_if(e.event_type = 'PullRequestEvent' and e.action = 'opened')  as prs_opened,
    count(*)                                                             as events
from {{ ref('fct_events') }} e
join {{ ref('dim_repo') }} r using (repo_id)
group by 1, 2, 3, 4
