-- Every month since the date we promised (the pipeline's RATES_START_DATE) must have rates
-- for every currency. A source that quietly returns nothing for a period fails here,
-- instead of looking like a successful run. (This would have caught the 2006-2012 gap.)
-- The first and the newest month can be partly over, so only the full months between count.
with expected_months as (
    select cast(month as date) as month
    from range(
        date_trunc('month', cast('{{ var("rates_expected_from") }}' as date)) + interval 1 month,
        date_trunc('month', (select max(rate_date) from {{ ref('stg_exchange_rates') }})),
        interval 1 month
    ) as months(month)
),

currencies as (
    select distinct currency from {{ ref('stg_exchange_rates') }}
),

published as (
    select cast(date_trunc('month', rate_date) as date) as month, currency, count(*) as days
    from {{ ref('stg_exchange_rates') }}
    group by 1, 2
)

select e.month, c.currency, coalesce(p.days, 0) as days_published
from expected_months as e
cross join currencies as c
left join published as p on p.month = e.month and p.currency = c.currency
where coalesce(p.days, 0) < 10  -- BoZ publishes on about 20 working days a month
