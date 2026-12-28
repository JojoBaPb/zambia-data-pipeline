<h1 align="center">🇿🇲 Zambia Data Pipeline</h1>

<p align="center">
Collects public Zambian economic data (kwacha exchange rates, inflation, World Bank indicators),
checks it, models it and serves it, on a schedule.
</p>

---

> 🚧 Work in progress: this README grows with every stage of the build.

## 📦 Quick Start (Docker)

```bash
docker compose run --rm pipeline init
docker compose run --rm pipeline runs
```

## ⚙️ Manual Installation

```bash
python -m venv venv
# Windows:            venv\Scripts\activate
# Linux/macOS/Termux: source venv/bin/activate
pip install -r requirements-dev.txt
cp .env.example .env          # optional: the defaults work as they are
python -m pipeline init       # creates data/warehouse.duckdb
python -m pipeline runs       # shows the run log
```

## 📥 Sources

| Source | What | How |
|---|---|---|
| Bank of Zambia, via [Frankfurter](https://frankfurter.dev) | Daily average kwacha rates for USD, EUR, GBP and ZAR | `python -m pipeline ingest rates` |
| [ZamStats](https://www.zamstats.gov.zm/monthly-bulletin-2/) "The Monthly" | Monthly bulletin PDFs with the official inflation figures (283 issues, 2003 on) | `python -m pipeline ingest zamstats` |
| [World Bank Data360](https://data360.worldbank.org) | Inflation, GDP growth, GDP per person, official exchange rate, population and unemployment for Zambia and its 8 neighbours, 1960 on | `python -m pipeline ingest worldbank` |

Every load is an **upsert**: running it twice changes nothing, a corrected rate is updated (never
duplicated), and the run log counts what was new, updated and unchanged. Incremental runs start a
week before the newest rate, so late or corrected publications are picked up.

## 🔁 Backfills and Re-runs

The full history (2006 to today, about 20,700 rates) loads with the same command as a daily
run, one yearly request per currency, five seconds apart. Every load is idempotent, so a
backfill can be stopped and started again, or repeated, safely. The proof, on the real data:

```text
$ python -m pipeline fingerprint raw.exchange_rates
raw.exchange_rates: 20684 rows, fingerprint df544b4aedec5f0b7567f1b2d2b7ffbc
$ python -m pipeline ingest rates --from 2006-01-01 --to 2012-12-31
rates: 0 new, 0 updated, 6976 unchanged
$ python -m pipeline fingerprint raw.exchange_rates
raw.exchange_rates: 20684 rows, fingerprint df544b4aedec5f0b7567f1b2d2b7ffbc
```

The first backfill found a real problem: **seven years of rates were missing and every run
said "succeeded"** (the kwacha was rebased in 2013 and older rates are in ZMK). The write-up,
the two fixes that didn't work and the tests that now guard it:
[docs/incidents/0001-kwacha-rebasing.md](docs/incidents/0001-kwacha-rebasing.md).

The ZamStats crawler downloads a few bulletins per run (newest first), stores each file once under
its SHA-256 fingerprint, and on `--recheck` asks "has it changed?" (`If-Modified-Since`), which
costs a `304` with no body instead of a 2 MB download.

`python -m pipeline parse` then reads the **Annual Inflation by CPI Main Groups** table out of
each bulletin (13 groups x 13 months). A bulletin that doesn't add up (weights not totalling
1000, a missing group, an unbelievable rate) is quarantined with the reason and waits for a new parser
version (or `parse --retry-failed`); nothing is guessed. On the 65 most recent real bulletins: 58 parsed (October 2021 to
October 2026), 7 quarantined (5 use the older 2021 layout; in 2 the table continues on the
next page).

## 🧱 Models and Tests (dbt)

```mermaid
flowchart LR
    R1[raw.exchange_rates] --> S1[stg_exchange_rates] --> D[fct_kwacha_daily]
    S1 --> M[fct_kwacha_monthly]
    R2[raw.cpi_annual_inflation] --> S2[stg_cpi_annual_inflation] --> I[fct_inflation_monthly]
    R3[raw.world_bank_indicators] --> S3[stg_world_bank_indicators] --> C[fct_country_indicators]
    I --> X[mart_inflation_vs_kwacha]
    M --> X
```

`python -m pipeline transform` runs `dbt build`: seeds, then each model, then that model's tests
**before** anything downstream is built. If a test fails, the models after it are skipped and the
command exits with code 1. Bad data never reaches a mart. Among the 38 checks:

- a rate outside 0.1 to 100 kwacha, or a daily move over 25% (over 15% is a warning),
- **a full month with no rates** since `RATES_START_DATE` (completeness),
- **our yearly dollar rate more than 2% away from the World Bank's** (an independent source;
  the largest gap from 2006 to 2025 is 0.81%),
- duplicates, unknown CPI groups, and CPI weights that don't add up to 1000.

## 📊 Dashboard

```bash
streamlit run dashboard/app.py      # then open http://localhost:8501
```

Headline numbers (kwacha per dollar, inflation, food inflation), the kwacha since 2006 in new
kwacha (no cliff at the 2013 rebasing), inflation by CPI group, inflation next to the kwacha's
yearly change against the dollar, and Zambia beside its eight neighbours. It reads only the
dbt marts, so everything on the page has passed the data tests.

DuckDB lets one process write at a time, and while it writes, no other process can open the
file. The dashboard opens the warehouse read-only for each query and closes it at once,
caches answers for 10 minutes, and says "the pipeline is updating the data" instead of
crashing if a run is in progress.

## ⚡ A Spark Job: How Jumpy Is the Kwacha?

`spark_jobs/currency_volatility.py` reads about **106,000 daily rates** (17 African currencies
against the dollar, 2006 to today) and works out, per currency and year, the change over the
year, the biggest one-day move and the yearly volatility, then ranks the currencies.

```bash
pip install -r requirements-spark.txt                  # PySpark; needs Java 17+
python -m spark_jobs.currency_volatility download      # ~21 polite requests
python -m spark_jobs.currency_volatility run           # Spark -> Parquet, one folder per year
python -m spark_jobs.currency_volatility duckdb        # the same answer with DuckDB
```

Honest note: 106,000 rows is tiny for Spark, which is built to spread billions of rows over a
cluster; DuckDB gives the same answer in about a second. The job is here to show the Spark
way of working (lazy DataFrame plans, window functions, partitioned Parquet output), and the
tests check Spark's answer against DuckDB's. CI runs them on real Spark with Java 17.

## ⏰ Scheduling (Dagster)

```bash
dagster dev        # then open http://localhost:3000
```

| Job | When (Lusaka time) | What |
|---|---|---|
| `daily_refresh` | Weekdays 18:30 | BoZ rates, new bulletins, parse, dbt build |
| `weekly_world_bank` | Mondays 06:00 | World Bank indicators, dbt build |

Each raw table is a Dagster asset, so the UI shows what depends on what, what each run changed
(new / updated / unchanged), and a freshness check (the newest BoZ rate is at most 5 days old).
Internet steps retry twice with growing waits. Steps run **one at a time in one process**:
DuckDB allows a single writing process, and Dagster's default runs steps in parallel processes.

## 🤝 A Polite Robot

Every request goes through one client (`pipeline/fetching.py`) that:

- says who it is (a User-Agent with a link to this repository),
- reads each site's `robots.txt` first and never fetches what it disallows (RFC 9309),
- waits at least a second between calls to the same site,
- retries timeouts, `429` and `5xx` with exponential backoff and jitter, honouring `Retry-After`,
- gives up after 4 attempts and says why.

```bash
python -m pipeline robots https://www.zamstats.gov.zm/wp-admin/    # DISALLOWED
```

## 🧪 Run the Tests

```bash
pytest                    # everything
pytest -m "not dbt"       # skip the slower tests that run dbt
```

CI runs the linter and the tests on every push.

## 🛠 Tech Stack

| Component | Technology |
|---|---|
| Language | Python 3.14 |
| Warehouse | DuckDB (one file, no server) |
| Models and data tests | dbt-core + dbt-duckdb |
| Scheduling | Dagster |
| Dashboard | Streamlit |
| Big-data example | PySpark 4 (checked against DuckDB) |
| HTTP | httpx |
| PDF tables | pdfplumber |
| Settings | pydantic-settings |
| Containerization | Docker / Docker Compose |
| CI | GitHub Actions |
