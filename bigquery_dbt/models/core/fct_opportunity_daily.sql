{% if target.type == 'bigquery' and var('bq_optimize_layout', false) %}
{{ config(
    materialized='incremental',
    unique_key='opportunity_day_key',
    incremental_strategy='merge',
    partition_by={'field': 'date_day', 'data_type': 'date', 'granularity': 'day'},
    cluster_by=['opportunity_id', 'account_id'],
    on_schema_change='fail',
    pre_hook="{{ clear_changed_opportunities() }}"
) }}
{% elif target.type == 'bigquery' %}
{{ config(
    materialized='incremental',
    unique_key='opportunity_day_key',
    incremental_strategy='merge',
    on_schema_change='fail',
    pre_hook="{{ clear_changed_opportunities() }}"
) }}
{% else %}
{{ config(
    materialized='incremental',
    unique_key='opportunity_day_key',
    incremental_strategy='delete+insert',
    on_schema_change='fail',
    pre_hook="{{ clear_changed_opportunities() }}"
) }}
{% endif %}
with latest as (select * from {{ ref('stg_opportunities') }}),
impacted as (
 {% if is_incremental() %}
 {{ affected_opportunities_subquery(this) }}
 union distinct
 select distinct l.opportunity_id from latest l
 left join (
   select distinct opportunity_id, account_id from {{ this }}
 ) existing on l.opportunity_id = existing.opportunity_id and l.account_id = existing.account_id
 where existing.opportunity_id is null
 {% else %}
 select distinct opportunity_id from latest
 {% endif %}
), intervals as (
 select e.*,
   max(e.ingest_seq) over (partition by e.opportunity_id) as last_ingest_seq,
   lead(e.effective_date) over (partition by e.opportunity_id order by e.effective_date, e.event_id) as next_effective_date
 from latest e join impacted i on e.opportunity_id = i.opportunity_id
), states as (
 select e.*, d.date_day from intervals e
 join {{ ref('dim_date') }} d on e.effective_date <= d.date_day
  and (e.next_effective_date is null or d.date_day < e.next_effective_date)
 where d.date_day <= cast('{{ var("period_end") }}' as date)
)
select opportunity_id || ':' || cast(date_day as {{ dbt.type_string() }}) as opportunity_day_key,
 opportunity_id, account_id, created_date, date_day, stage, amount_cents, origin, last_ingest_seq
from states
