-- Annual inflation by CPI group and month, with readable group names.
select
    c.month,
    c.group_code,
    g.group_name,
    c.weight,
    c.annual_rate_pct,
    c.reported_in
from {{ ref('stg_cpi_annual_inflation') }} as c
join {{ ref('cpi_groups') }} as g using (group_code)
