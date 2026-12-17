{% macro drop_ci_schemas() %}
  {% for suffix in ['', '_STAGING', '_MARTS', '_SNAPSHOTS'] %}
    {% do run_query('drop schema if exists ' ~ target.database ~ '.' ~ target.schema ~ suffix ~ ' cascade') %}
  {% endfor %}
{% endmacro %}
