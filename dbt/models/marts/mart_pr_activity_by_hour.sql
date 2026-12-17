-- Powers "peak PR hours" (UTC)
select
    event_date,
    event_hour,
    count_if(action = 'opened')                          as prs_opened,
    count_if(action = 'closed' and is_pr_merged)         as prs_merged
from {{ ref('fct_events') }}
where event_type = 'PullRequestEvent'
group by 1, 2
