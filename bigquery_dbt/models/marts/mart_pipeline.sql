-- depends_on: {{ ref('stg_opportunities') }}
{% if target.type == 'bigquery' and var('bq_optimize_layout', false) and var('bq_selective_pipeline', false) %}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['date_day', 'account_id', 'region', 'owner'],
    partition_by={'field': 'date_day', 'data_type': 'date', 'granularity': 'day'},
    cluster_by=['account_id', 'region'],
    on_schema_change='fail',
    pre_hook="{{ clear_changed_pipeline_accounts() }}"
) }}
{% elif target.type == 'bigquery' and var('bq_optimize_layout', false) %}
{{ config(
    materialized='table',
    partition_by={'field': 'date_day', 'data_type': 'date', 'granularity': 'day'},
    cluster_by=['account_id', 'region']
) }}
{% elif var('bq_selective_pipeline', false) %}
{{ config(
    materialized='incremental',
    incremental_strategy='append',
    on_schema_change='fail',
    pre_hook="{{ clear_changed_pipeline_accounts() }}"
) }}
{% endif %}
select f.date_day, f.account_id, a.region, a.owner,
 sum(case when f.stage = 'open' then f.amount_cents else 0 end) as pipeline_cents
from {{ ref('fct_opportunity_daily') }} f
join {{ ref('dim_account') }} a
 on f.account_id = a.account_id and f.date_day >= a.valid_from and f.date_day < a.valid_to
{% if var('bq_selective_pipeline', false) and is_incremental() and ((var('bq_prior_ingest_seq', 0) | int) > 0 or var('bq_keys_table', '') != '') %}
where f.account_id in (
  {{ affected_pipeline_accounts_subquery(this) }}
)
{% endif %}
group by f.date_day, f.account_id, a.region, a.owner
