-- One row per month and currency: the average rate, the last rate of the month, and how
-- much the kwacha moved compared with the same month a year earlier.
with monthly as (
    select
        date_trunc('month', rate_date)::date as month,
        currency,
        avg(kwacha_per_unit) as average_rate,
        arg_max(kwacha_per_unit, rate_date) as month_end_rate,
        count(*) as days_published
    from {{ ref('stg_exchange_rates') }}
    group by 1, 2
)

select
    this_year.month,
    this_year.currency,
    cast(this_year.average_rate as decimal(20, 4)) as average_rate,
    cast(this_year.month_end_rate as decimal(20, 4)) as month_end_rate,
    this_year.days_published,
    cast(
        100 * (this_year.average_rate / last_year.average_rate - 1) as decimal(9, 2)
    ) as change_vs_last_year_pct
from monthly as this_year
left join monthly as last_year
    on last_year.currency = this_year.currency
    and last_year.month = this_year.month - interval 1 year
