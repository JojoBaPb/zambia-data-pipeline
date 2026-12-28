# Architecture

## The flow

```mermaid
flowchart LR
    subgraph Sources
        F[Frankfurter API<br/>Bank of Zambia rates]
        W[World Bank Data360 API]
        Z[zamstats.gov.zm<br/>monthly bulletin PDFs]
    end

    subgraph Python loaders
        C[PoliteClient<br/>robots.txt, pacing, retries]
        L1[exchange_rates]
        L2[world_bank]
        L3[zamstats crawler]
        P[cpi_bulletins parser]
    end

    subgraph DuckDB warehouse
        R[(raw<br/>as published)]
        M[(meta<br/>run log)]
        S[(staging<br/>views)]
        K[(marts<br/>tables)]
    end

    F --> C --> L1 --> R
    W --> C --> L2 --> R
    Z --> C --> L3 --> R
    L3 -. PDFs on disk .-> P --> R
    R -- dbt build: models + 38 tests --> S --> K
    K --> D[Streamlit dashboard]
    L1 & L2 & L3 & P --> M
    O[Dagster: schedules, retries, freshness check] -.runs.-> L1 & L2 & L3 & P
    O -.runs.-> S
```

## Layers

| Layer | Written by | Rule |
|---|---|---|
| `raw` | Python loaders | Exactly what the source said (ZMK stays ZMK). Upserts only: re-running changes nothing. |
| `meta` | Every job | One row per run: when, what changed (new / updated / unchanged), how it ended. |
| `reference` | dbt seeds | Small CSVs kept in git: CPI group names, countries, indicator names. |
| `staging` | dbt (views) | Cleaned: renamed, converted (ZMK to ZMW), deduplicated (newest bulletin wins). |
| `marts` | dbt (tables) | Answers to questions. The only layer the dashboard reads. |

## When things go wrong

| Problem | What happens |
|---|---|
| A source is slow, rate-limits us or has a bad moment | `PoliteClient` retries timeouts, 429 and 5xx with backoff and honours `Retry-After`; Dagster retries the step twice more. |
| A source answers "200 OK" with an HTML error page | Refused: Data360 answers must be JSON, bulletins must start with `%PDF-`. |
| A bulletin's table can't be read | Quarantined in `raw.document_parses` with the reason; the other bulletins still load. |
| A dead link on the bulletin page | Logged and counted as failed; the rest of the crawl continues. |
| Data that doesn't add up | A dbt test fails, everything downstream is skipped, the run fails. The dashboard keeps showing the last good marts. |
| A source quietly returns nothing for months | The completeness test fails (see incident 0001). |
| BoZ stops publishing | The freshness check in Dagster fails after 5 days. |
| A run is writing while someone opens the dashboard | The dashboard says "updating, refresh in a minute" instead of crashing. |

## Decisions

The reasons behind the main choices are in [adr/](adr). The one real incident so far is in
[incidents/0001-kwacha-rebasing.md](incidents/0001-kwacha-rebasing.md).
