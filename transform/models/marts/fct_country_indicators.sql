-- World Bank indicators with country names, one row per country, indicator and year.
select
    c.country_name,
    w.iso3,
    c.shares_border_with_zambia,
    w.indicator,
    w.year,
    w.value
from {{ ref('stg_world_bank_indicators') }} as w
join {{ ref('countries') }} as c using (iso3)
