-- Cross-check against an independent source: our yearly average kwacha per dollar must be
-- within 2% of the World Bank's official yearly rate. Measured gap 2006-2025: at most 0.81%.
-- If BoZ data, the ZMK conversion or our averaging goes wrong, this disagrees loudly.
with ours as (
    select year(rate_date) as year, avg(kwacha_per_unit) as kwacha_per_usd, count(*) as days
    from {{ ref('stg_exchange_rates') }}
    where currency = 'USD'
    group by 1
)

select ours.year, ours.kwacha_per_usd, wb.value as world_bank_rate
from ours
join {{ ref('stg_world_bank_indicators') }} as wb
    on wb.year = ours.year and wb.iso3 = 'ZMB' and wb.indicator = 'official_rate_per_usd'
where ours.days >= 200  -- Whole years only: a few days aren't a yearly average
  and abs(ours.kwacha_per_usd / wb.value - 1) > 0.02
