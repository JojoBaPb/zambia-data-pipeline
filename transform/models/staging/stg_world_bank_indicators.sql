-- One row per indicator, country and year, with readable names instead of codes.
select
    i.short_name as indicator,
    w.ref_area as iso3,
    w.year,
    w.value,
    w.obs_status
from {{ source('raw', 'world_bank_indicators') }} as w
join {{ ref('indicators') }} as i on i.indicator = w.indicator
where w.value is not null
