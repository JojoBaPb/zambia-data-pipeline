-- One row per day and currency: how many (new) kwacha one unit of that currency cost.
--
-- On 1 January 2013 Zambia rebased the kwacha: 1,000 old kwacha (ZMK) = 1 new kwacha (ZMW).
-- BoZ's rates before 2013 are in ZMK, so they're divided by 1,000 here, and the raw table
-- keeps them exactly as published. (docs/incidents/0001-kwacha-rebasing.md)
select
    rate_date,
    currency,
    -- "* 0.001", not "/ 1000": in DuckDB dividing a decimal gives a float, multiplying
    -- two decimals stays exact. 13 decimal places keep every digit BoZ published.
    cast(
        case quote
            when 'ZMK' then rate * 0.001
            else rate
        end
        as decimal(24, 13)
    ) as kwacha_per_unit,
    quote as published_in,
    provider
from {{ source('raw', 'exchange_rates') }}
where quote in ('ZMW', 'ZMK')
