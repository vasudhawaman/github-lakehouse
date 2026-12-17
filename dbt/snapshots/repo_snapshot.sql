{% snapshot repo_snapshot %}

{{ config(
    target_schema=target.schema ~ '_snapshots',
    unique_key='repo_id',
    strategy='check',
    check_cols=['repo_name', 'primary_language']
) }}

-- SCD Type 2 history of repo renames / language changes
select repo_id, repo_name, primary_language
from {{ ref('dim_repo') }}

{% endsnapshot %}
