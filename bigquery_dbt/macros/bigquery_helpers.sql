{% macro add_days(column, days) -%}
  {%- if target.type == 'bigquery' -%}
    date_add({{ column }}, interval {{ days }} day)
  {%- elif target.type == 'snowflake' -%}
    dateadd(day, {{ days }}, {{ column }})
  {%- else -%}
    cast({{ column }} + interval '{{ days }} days' as date)
  {%- endif -%}
{%- endmacro %}

{% macro except_distinct_op() -%}
  {%- if target.type == 'bigquery' -%}
    except distinct
  {%- else -%}
    except
  {%- endif -%}
{%- endmacro %}

{% macro cents_to_dollars(expr) -%}
  {%- if target.type == 'bigquery' -%}
    cast(cast({{ expr }} as bignumeric) / 100 as numeric)
  {%- else -%}
    ({{ expr }}) / 100.0
  {%- endif -%}
{%- endmacro %}

{% macro cast_numeric_scale(expr, precision, scale) -%}
  {%- if target.type == 'bigquery' -%}
    cast(round(cast({{ expr }} as bignumeric), {{ scale }}) as numeric)
  {%- else -%}
    cast({{ expr }} as decimal({{ precision }},{{ scale }}))
  {%- endif -%}
{%- endmacro %}

{% macro null_numeric(precision, scale) -%}
  {%- if target.type == 'bigquery' -%}
    cast(null as numeric)
  {%- else -%}
    cast(null as decimal({{ precision }},{{ scale }}))
  {%- endif -%}
{%- endmacro %}

{% macro ratio_decimal(numerator, denominator) -%}
  {%- if target.type == 'bigquery' -%}
    cast(round(cast({{ numerator }} as bignumeric) / nullif(cast({{ denominator }} as bignumeric), 0), 8) as numeric)
  {%- else -%}
    cast(({{ numerator }}) * 1.0 / nullif({{ denominator }}, 0) as decimal(18,8))
  {%- endif -%}
{%- endmacro %}

{% macro annualized_cents(fee_cents, billing_months) -%}
  {%- if target.type == 'bigquery' -%}
    cast(round(cast({{ fee_cents }} as bignumeric) * 12 / nullif(cast({{ billing_months }} as bignumeric), 0), 2) as numeric)
  {%- else -%}
    cast({{ fee_cents }} * 12.0 / nullif({{ billing_months }}, 0) as decimal(18,2))
  {%- endif -%}
{%- endmacro %}

{% macro stg_opportunities_columns() -%}
  event_id, opportunity_id, account_id, created_date, effective_date, stage, amount_cents, origin, ingest_seq
{%- endmacro %}

{% macro affected_opportunities_subquery(this_relation) -%}
  select distinct opportunity_id from {{ ref('stg_opportunities') }}
  where ingest_seq > (select coalesce(max(last_ingest_seq), 0) from {{ this_relation }})
  union distinct
  select distinct prev.opportunity_id from {{ this_relation }} prev
  left join (
    select distinct opportunity_id, account_id from {{ ref('stg_opportunities') }}
  ) cur on prev.opportunity_id = cur.opportunity_id and prev.account_id = cur.account_id
  where cur.opportunity_id is null
  {% if var('bq_keys_table', '') != '' %}
  union distinct
  select distinct opportunity_id from (
    select {{ stg_opportunities_columns() }} from {{ ref('stg_opportunities') }}
    {{ except_distinct_op() }}
    select {{ stg_opportunities_columns() }} from {{ var('bq_keys_table') }}
  ) added_or_changed_events
  union distinct
  select distinct opportunity_id from (
    select {{ stg_opportunities_columns() }} from {{ var('bq_keys_table') }}
    {{ except_distinct_op() }}
    select {{ stg_opportunities_columns() }} from {{ ref('stg_opportunities') }}
  ) deleted_or_superseded_events
  {% endif %}
{%- endmacro %}

{% macro clear_changed_opportunities() %}
  {% if is_incremental() %}
    delete from {{ this }} where opportunity_id in (
      {{ affected_opportunities_subquery(this) }}
    )
  {% else %}select 1{% endif %}
{% endmacro %}

{% macro affected_pipeline_accounts_subquery(this_relation) -%}
  select distinct account_id from {{ ref('stg_opportunities') }}
  where ingest_seq > {{ var('bq_prior_ingest_seq', 0) | int }}
  union distinct
  select distinct account_id from {{ ref('fct_opportunity_daily') }}
  where last_ingest_seq > {{ var('bq_prior_ingest_seq', 0) | int }}
  union distinct
  select distinct prev.account_id from {{ this_relation }} prev
  left join (
    select distinct account_id from {{ ref('fct_opportunity_daily') }}
  ) cur on prev.account_id = cur.account_id
  where cur.account_id is null
  {% if var('bq_keys_table', '') != '' %}
  union distinct
  select distinct account_id from (
    select {{ stg_opportunities_columns() }} from {{ ref('stg_opportunities') }}
    {{ except_distinct_op() }}
    select {{ stg_opportunities_columns() }} from {{ var('bq_keys_table') }}
  ) added_or_changed_accounts
  union distinct
  select distinct account_id from (
    select {{ stg_opportunities_columns() }} from {{ var('bq_keys_table') }}
    {{ except_distinct_op() }}
    select {{ stg_opportunities_columns() }} from {{ ref('stg_opportunities') }}
  ) deleted_or_superseded_accounts
  {% endif %}
{%- endmacro %}

{% macro clear_changed_pipeline_accounts() %}
  {% if is_incremental() and var('bq_selective_pipeline', false) and ((var('bq_prior_ingest_seq', 0) | int) > 0 or var('bq_keys_table', '') != '') %}
    delete from {{ this }} where account_id in (
      {{ affected_pipeline_accounts_subquery(this) }}
    )
  {% else %}select 1{% endif %}
{% endmacro %}
