-- One row per day and currency: how many kwacha one unit of that currency cost.
select
    rate_date,
    currency,
    rate as kwacha_per_unit,
    provider
from {{ source('raw', 'exchange_rates') }}
where quote = 'ZMW'
