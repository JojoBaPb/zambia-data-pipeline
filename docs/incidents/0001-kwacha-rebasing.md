# Incident 0001: Seven years of exchange rates went missing, and every run said "succeeded"

**Date found:** 13 November 2026, during the first backfill to 2006
**Impact:** none outside the project (found before the history was used), but every chart and
model before 2013 would have been empty or wrong
**Status:** fixed, with three new data tests so it can't come back quietly

## What happened

The pipeline was built and tested on rates from 2020 onwards. To load the full history, we
backfilled from 2006, the first year the Bank of Zambia's rates are available:

```text
$ python -m pipeline ingest rates --from 2006-01-01 --to 2019-12-31
USD 2006-01-01 to 2006-12-31: 0 rates
...
USD 2012-01-01 to 2012-12-31: 0 rates
USD 2013-01-01 to 2013-12-31: 250 rates
...
rates: 6932 new, 0 updated, 28 unchanged
```

The run log said **succeeded**. Every currency had 0 rates for 2006 to 2012, and nothing
failed, because "zero rows" is a perfectly valid answer from an API.

## Why

On **1 January 2013 Zambia rebased the kwacha**: 1,000 old kwacha (currency code **ZMK**)
became 1 new kwacha (**ZMW**). The Bank of Zambia's rates before that date are published in
ZMK. The loader asked only for `quotes=ZMW`, so for every day before 2013 the honest answer
was "nothing":

| Date | Published in | Kwacha per US dollar |
|---|---|---|
| 28 Dec 2012 | ZMK | 5,146.61 |
| 2 Jan 2013 | ZMW | 5.22 |

## How it was found, and the two fixes that didn't work

1. **Noticed by reading the log, not by a test.** The per-year "0 rates" lines stood out. No
   test failed, which was the real problem.
2. **First fix: also ask for ZMK.** The ZMK rows loaded, `dbt build` passed all 34 checks...
   and the marts were still empty before 2013. The staging model had `where quote = 'ZMW'`,
   which quietly dropped every ZMK row. Data tests only see the rows that reach them.
3. **Second try: let ZMK through as if it were kwacha.** Now the tests did their job:
   `accepted_range` on `kwacha_per_unit` (0.1 to 100) failed on all 6,952 ZMK rows (a dollar
   "cost" 5,000 kwacha) and dbt skipped the 9 models downstream. Without that test the daily
   chart would have shown the kwacha getting 1,000 times stronger overnight.

## The fix

- **Raw keeps what BoZ published** (ZMK values stay ZMK). The loader asks for `ZMW,ZMK`.
- **Staging converts once, in one place:** ZMK x 0.001 = ZMW, with a comment pointing here.
  (Multiplying, not dividing: in DuckDB a decimal divided by a number becomes a float.)
- Across the rebasing, the dollar now moves +1.35% from 28 Dec 2012 to 2 Jan 2013: an
  ordinary day, not a 99.9% crash.

## Tests added so it can't come back quietly

| Test | Catches |
|---|---|
| `assert_no_month_without_rates` | Any full month since `RATES_START_DATE` with fewer than 10 published days for any currency. The 2006-2012 gap would have failed this on the first run. |
| `assert_usd_rate_matches_the_world_bank` | Our yearly average kwacha per dollar more than 2% away from the World Bank's official yearly rate. After the fix, the biggest gap from 2006 to 2025 is **0.81%** (2015). A wrong conversion (1,000x) or a broken source can't pass. |
| `change_pct` between -25% and 25% (error) | A unit change like the rebasing (-99.9% in a day). |

## Something else the backfill showed

The old daily-move test said "over 15% never happens". History disagrees: 31 October to
3 November 2008 has moves of 13.6% to 17.1%. Some of it looks like a source error: on
31 Oct 2008 the USD rate drops 16.8% while GBP barely moves, which would put the pound at
1.94 dollars (1.62 on 29 October, the last published day before). We **keep the numbers exactly as published** and flag
them: over 15% is now a **warning** (3 rows, all in that week), over 25% an error.

## Lessons

- **"Succeeded" is not the same as "complete".** A job that loads zero rows for a period
  should fail a test, not pass silently. Completeness is something you test for.
- **A filter in staging can hide a problem from every test after it.**
- **Check your data against an independent source** when one exists. Two organisations
  agreeing within 1% is strong evidence; a test that says "has never happened" is only a guess
  until you've looked at the whole history.
- **Store what the source said; fix it in one documented place.** If the conversion is ever
  wrong, the original numbers are still there.
