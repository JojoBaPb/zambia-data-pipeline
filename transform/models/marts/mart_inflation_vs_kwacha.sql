-- The question this whole pipeline was built to answer: when the kwacha gets weaker
-- against the dollar, do prices in Zambia follow? One row per month with both numbers.
select
    i.month,
    i.annual_rate_pct as inflation_pct,
    food.annual_rate_pct as food_inflation_pct,
    k.average_rate as kwacha_per_usd,
    k.change_vs_last_year_pct as kwacha_vs_usd_change_pct
from {{ ref('fct_inflation_monthly') }} as i
join {{ ref('fct_inflation_monthly') }} as food
    on food.month = i.month and food.group_code = '01'
join {{ ref('fct_kwacha_monthly') }} as k
    on k.month = i.month and k.currency = 'USD'
where i.group_code = '00'
