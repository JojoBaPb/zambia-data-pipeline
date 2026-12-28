# 0004: `dbt build` is the quality gate

## Context
Bad data that reaches a chart is worse than no chart: people believe charts.

## Decision
Models and their tests run together with `dbt build`, in dependency order. If a test fails,
every model downstream is skipped and the run fails. The dashboard reads only marts. Tests
cover duplicates, unknown codes, impossible values, daily moves over 25% (over 15% warns),
CPI weights that don't add up, months with no rates (completeness), and a cross-check
against the World Bank's yearly exchange rate.

## Consequences
- The dashboard always shows the last data that passed.
- A failed test stops fresh data too; that's the point, and the freshness check makes sure
  someone notices within days.
- Tests encode beliefs. One belief ("a 15% daily move never happens") was wrong; the full
  history showed it. Thresholds are checked against all the data, not guessed.
