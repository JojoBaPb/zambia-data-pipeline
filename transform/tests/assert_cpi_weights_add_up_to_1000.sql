-- In every bulletin, the 12 CPI group weights must add up to the "All items" 1000.
-- (The parser already checks this; testing it again here guards the raw table itself.)
select bulletin_sha256, month, sum(weight) as total_weight
from {{ source('raw', 'cpi_annual_inflation') }}
where group_code <> '00'
group by bulletin_sha256, month
having abs(sum(weight) - 1000) > 0.1
