-- Daily kwacha rates with the change since the previous published day.
select
    rate_date,
    currency,
    kwacha_per_unit,
    published_in,  -- ZMK before 2013 (already converted to new kwacha), ZMW after
    -- Dividing two decimals gives a float in DuckDB, so cast back to an exact decimal
    cast(
        100 * (kwacha_per_unit / lag(kwacha_per_unit) over (
            partition by currency order by rate_date
        ) - 1)
        as decimal(9, 3)
    ) as change_pct  -- positive = the kwacha got weaker against this currency
from {{ ref('stg_exchange_rates') }}
