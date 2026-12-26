with regions as (select distinct region from {{ ref('dim_account') }} union all select 'ALL'),
p as (select region, sum(pipeline_cents) as amount from {{ ref('mart_pipeline') }} where date_day = cast('{{ var("period_end") }}' as date) group by region),
f as (select region, sum(bookings_cents) as b, sum(invoiced_cents) as i, sum(cash_cents) as c from {{ ref('mart_flows') }} where event_date between cast('{{ var("period_start") }}' as date) and cast('{{ var("period_end") }}' as date) group by region),
a as (select region, sum(arr_cents) as amount from {{ ref('mart_arr') }} where date_day = cast('{{ var("period_end") }}' as date) group by region),
w as (select region, sum(wins) as wins, sum(mature_opportunities) as mature, sum(opportunities - mature_opportunities) as excluded from {{ ref('mart_cohorts') }} where cohort_month between cast('{{ var("period_start") }}' as date) and cast('{{ var("period_end") }}' as date) group by region),
by_region as (
 select r.region, coalesce(p.amount, 0) as pipeline, coalesce(f.b, 0) as bookings, coalesce(f.i, 0) as invoiced, coalesce(f.c, 0) as cash, coalesce(a.amount, 0) as arr,
 coalesce(w.wins, 0) as wins, coalesce(w.mature, 0) as mature, coalesce(w.excluded, 0) as excluded
 from regions r left join p on r.region = p.region left join f on r.region = f.region left join a on r.region = a.region left join w on r.region = w.region where r.region <> 'ALL'
), combined as (select * from by_region union all select 'ALL', sum(pipeline), sum(bookings), sum(invoiced), sum(cash), sum(arr), sum(wins), sum(mature), sum(excluded) from by_region),
long_metrics as (
 select region, 'open_pipeline' as metric_id, {{ cents_to_dollars('pipeline') }} as value, {{ null_numeric(18, 2) }} as numerator, {{ null_numeric(18, 2) }} as denominator, 0 as excluded, 'USD' as unit, '1.0' as definition_version from combined
 union all select region, 'net_bookings', {{ cents_to_dollars('bookings') }}, {{ null_numeric(18, 2) }}, {{ null_numeric(18, 2) }}, 0, 'USD', '1.0' from combined
 union all select region, 'net_invoiced', {{ cents_to_dollars('invoiced') }}, {{ null_numeric(18, 2) }}, {{ null_numeric(18, 2) }}, 0, 'USD', '1.0' from combined
 union all select region, 'cash_received', {{ cents_to_dollars('cash') }}, {{ null_numeric(18, 2) }}, {{ null_numeric(18, 2) }}, 0, 'USD', '1.0' from combined
 union all select region, 'period_end_arr', {{ cents_to_dollars('arr') }}, {{ null_numeric(18, 2) }}, {{ null_numeric(18, 2) }}, 0, 'USD', '{{ var("arr_policy") }}' from combined
 union all select region, 'cohort_win_rate', {{ ratio_decimal('wins', 'mature') }}, {{ cast_numeric_scale('wins', 18, 2) }}, {{ cast_numeric_scale('mature', 18, 2) }}, excluded, 'ratio', '1.0' from combined
)
select region, metric_id,
 {% if target.type == 'bigquery' %}value{% else %}cast(value as decimal(18,8)){% endif %} as value,
 numerator, denominator, excluded, unit, definition_version,
 cast('{{ var("period_start") }}' as date) as period_start, cast('{{ var("period_end") }}' as date) as period_end
from long_metrics
