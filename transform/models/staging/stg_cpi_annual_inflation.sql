-- One row per CPI group and month. The same month is printed in up to 13 bulletins;
-- when they disagree (a revision), the newest bulletin wins.
with ranked as (
    select
        group_code,
        month,
        weight,
        annual_rate_pct,
        bulletin_month,
        row_number() over (
            partition by group_code, month
            order by bulletin_month desc
        ) as newest_first
    from {{ source('raw', 'cpi_annual_inflation') }}
)

select group_code, month, weight, annual_rate_pct, bulletin_month as reported_in
from ranked
where newest_first = 1
