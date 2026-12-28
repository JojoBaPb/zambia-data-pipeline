# 0002: Store raw data exactly as published; fix it in one place

## Context
Sources have quirks: BoZ quotes rates before 2013 in old kwacha (ZMK), ZamStats revises past
months in later bulletins, the World Bank revises old years. If a loader "fixes" data on the
way in and the fix is wrong, the original numbers are gone.

## Decision
- The `raw` schema holds what the source said, with where it came from (run id, bulletin
  fingerprint, provider).
- Every correction happens once, in a dbt staging model, with a comment saying why
  (ZMK x 0.001 in `stg_exchange_rates`; newest bulletin wins in `stg_cpi_annual_inflation`).
- Downloaded PDFs are kept under their SHA-256 fingerprint, never overwritten.

## Consequences
- A wrong correction is fixed by changing one SQL file and re-running dbt; no re-download.
- Suspicious source values (31 Oct 2008) are flagged by a warning test, not edited.
- Raw takes a little more space than "clean only". Worth it.
