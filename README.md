<h1 align="center">🇿🇲 Zambia Data Pipeline</h1>

<p align="center">
Collects public Zambian economic data (Bank of Zambia exchange rates, ZamStats inflation, World
Bank indicators), checks it, models it and serves it on a dashboard, on a schedule.
</p>

<p align="center">
<a href="https://github.com/JojoBaPb/zambia-data-pipeline/actions/workflows/ci.yml"><img src="https://github.com/JojoBaPb/zambia-data-pipeline/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
</p>

---

Zambia's economic numbers are public but scattered: exchange rates on the Bank of Zambia's
website, inflation inside a PDF that ZamStats publishes every month, everything else at the
World Bank. This pipeline gathers them every weekday, refuses data that doesn't add up, and
answers one question on a dashboard: **when the kwacha gets weaker, do prices follow?**

## ✨ What This Demonstrates

- 🕸 **Crawling done politely** – robots.txt (RFC 9309), a User-Agent with a contact link,
  pacing per site, retries with backoff that honour `Retry-After`, conditional GETs (`304`).
- 📄 **Reading real PDFs** – the CPI table out of 58 ZamStats bulletins, whatever its table
  number or wording that month; anything that doesn't add up is quarantined, never guessed.
- 🔁 **Idempotent loads and backfills** – every load is an upsert that counts new / updated /
  unchanged; a seven-year backfill re-run leaves the table's fingerprint unchanged.
- 🧪 **Data tests as a gate** – 38 dbt checks, including completeness and a cross-check
  against the World Bank; a failure skips everything downstream.
- 🚨 **A real incident, written up** – seven years of rates were missing while every run said
  "succeeded" ([incident 0001](docs/incidents/0001-kwacha-rebasing.md)).
- ⏰ **Orchestration** – Dagster schedules in Lusaka time, retries, a freshness check, one
  writer at a time.
- ⚡ **Spark basics, checked** – a PySpark job whose answer is tested against DuckDB.

## 🔄 How It Fits Together

```mermaid
flowchart LR
    F[Bank of Zambia rates<br/>via Frankfurter] --> P[Polite HTTP client]
    W[World Bank Data360] --> P
    Z[ZamStats bulletin PDFs] --> P
    P --> R[(raw: as published)]
    R -- "dbt build: 38 checks" --> M[(marts)]
    M --> D[Streamlit dashboard]
    O[Dagster schedules] -.-> P
    O -.-> M
```

More: [docs/architecture.md](docs/architecture.md) and the decision records in [docs/adr](docs/adr).

## 📏 Real Numbers

Measured on a laptop on 13 November 2026, against the live sources.

| What | Number |
|---|---|
| BoZ daily rates (USD, EUR, GBP, ZAR, 12 Jan 2006 to 12 Nov 2026) | 20,684 |
| World Bank observations (6 indicators, 9 countries, 1960 on) | 2,854 |
| ZamStats bulletins downloaded / parsed / quarantined | 65 / 58 / 7 |
| Inflation numbers read from the PDFs (Oct 2020 to Oct 2026) | 9,802 |
| Full history backfill of BoZ rates (84 requests, paced) | about 7 minutes |
| Scheduled daily run (crawl check, rates, parse, freshness, 38 dbt checks) | 50 seconds |
| `dbt build` on the full history | about 5 seconds |
| Largest gap between our yearly USD rate and the World Bank's, 2006 to 2025 | 0.81% |
| Automated tests | 133 (+2 that need Java, run in CI) |

What the data says today: the kwacha is K20.42 per dollar (12 Nov 2026), 10.5% stronger than a
year before, and annual inflation is 6.3% (October 2026). In June 2024 the kwacha was 38.8%
weaker than a year before and inflation was 15.2%.

## 📦 Quick Start (Docker)

```bash
docker compose up --build
```

Dagster: http://localhost:3000 · Dashboard: http://localhost:8501

The warehouse starts empty: press **Materialize all** in Dagster, or run the commands at the
top of `docker-compose.yml`. The first run loads the full BoZ history (about 7 minutes).
There's no hosted demo; everything runs on your machine.

## ⚙️ Manual Installation

```bash
python -m venv venv
# Windows:            venv\Scripts\activate
# Linux/macOS/Termux: source venv/bin/activate
pip install -r requirements-dev.txt
cp .env.example .env               # optional: the defaults work as they are

python -m pipeline ingest rates     # BoZ history from 2006 (about 7 minutes the first time)
python -m pipeline ingest worldbank
python -m pipeline ingest zamstats  # 12 bulletins per run, newest first
python -m pipeline parse
python -m pipeline transform        # dbt build: models + 38 checks
streamlit run dashboard/app.py
```

Other commands: `runs` (the run log), `robots URL`, `fingerprint TABLE`, `docs` (dbt's data
dictionary), `parse --retry-failed`, `ingest zamstats --recheck`.

## 📥 Sources

| Source | What | Licence / terms |
|---|---|---|
| Bank of Zambia, via [Frankfurter](https://frankfurter.dev) | Daily average rates (provider `BOZ`) | Frankfurter is free, no key; rate-limited, so requests are 5 s apart. |
| [ZamStats](https://www.zamstats.gov.zm/monthly-bulletin-2/) "The Monthly" | Annual inflation by CPI group | robots.txt allows the uploads; PDFs stay on your machine (`data/` is git-ignored), never redistributed. |
| [World Bank Data360](https://data360.worldbank.org) | WDI indicators for Zambia and its 8 neighbours | World Bank data, CC BY 4.0. |

## 🧱 Models and Tests (dbt)

`raw` (what the source said) → `staging` (cleaned: ZMK converted, newest bulletin wins) →
`marts` (what the dashboard reads). Among the 38 checks:

- a rate outside 0.1 to 100 kwacha, or a daily move over 25% (over 15% is a warning: real
  history has 17% days in 2008),
- **a full month with no rates** since `RATES_START_DATE` (completeness),
- **our yearly dollar rate more than 2% away from the World Bank's**,
- duplicates, unknown CPI groups, and CPI weights that don't add up to 1000.

## 🔁 Backfills and Re-runs

```text
$ python -m pipeline fingerprint raw.exchange_rates
raw.exchange_rates: 20684 rows, fingerprint df544b4aedec5f0b7567f1b2d2b7ffbc
$ python -m pipeline ingest rates --from 2006-01-01 --to 2012-12-31
rates: 0 new, 0 updated, 6976 unchanged
$ python -m pipeline fingerprint raw.exchange_rates
raw.exchange_rates: 20684 rows, fingerprint df544b4aedec5f0b7567f1b2d2b7ffbc
```

Bulletins that can't be read wait in quarantine (`raw.document_parses`, with the reason) until
the parser version changes or you run `parse --retry-failed`.

## ⏰ Scheduling (Dagster)

| Job | When (Lusaka time) | What |
|---|---|---|
| `daily_refresh` | Weekdays 18:30 | BoZ rates, new bulletins, parse, dbt build |
| `weekly_world_bank` | Mondays 06:00 | World Bank indicators, dbt build |

The schedules start switched on (Dagster's default is off), so `docker compose up` is enough
for the daemon to run them. Internet steps retry twice with growing waits. A freshness check
fails if the newest BoZ rate is more than 5 days old. Steps run one at a time and runs are
queued one at a time, because DuckDB allows a single writing process.

## ⚡ The Spark Job

`spark_jobs/currency_volatility.py` ranks 17 African currencies by yearly volatility from about
106,000 daily rates (2006 on). Spark is overkill at this size (DuckDB answers in about a
second); the job shows the Spark way of working and its tests check Spark against DuckDB.

```bash
pip install -r requirements-spark.txt     # PySpark; needs Java 17+
python -m spark_jobs.currency_volatility download
python -m spark_jobs.currency_volatility run
```

## 🧪 Run the Tests

```bash
pytest                    # everything
pytest -m "not dbt"       # skip the slower tests that run dbt
```

CI runs the linter, the tests, and the Spark tests on real Spark (Java 17) on every push.

## ⚖️ Decisions and Trade-offs

- **DuckDB, not PostgreSQL.** One file, no server, fast for analysis, runs in CI as-is. The
  price: one writing process at a time, which shaped the scheduler and dashboard design.
- **Raw data stays as published.** Corrections (ZMK to ZMW, newest bulletin wins) happen once,
  in a staging model, with a comment. A wrong correction never destroys the original.
- **Fail the run rather than show wrong numbers.** A failed data test skips everything
  downstream; the dashboard keeps showing the last data that passed.
- **Quarantine, don't guess.** Seven old bulletins are a known gap instead of unknown wrong
  numbers.
- **Tests are beliefs; check them against all the data.** "A 15% daily move never happens"
  was wrong (2008), so it became a warning with a 25% error limit.
- **Spark where it can be checked.** The honest answer for this data size is DuckDB.

## 🛠 Tech Stack

| Component | Technology |
|---|---|
| Language | Python 3.14 |
| Warehouse | DuckDB (one file, no server) |
| Models and data tests | dbt-core + dbt-duckdb |
| Scheduling | Dagster |
| Dashboard | Streamlit |
| Big-data example | PySpark 4 (checked against DuckDB) |
| HTTP / PDF tables | httpx / pdfplumber |
| Containerization | Docker / Docker Compose |
| CI | GitHub Actions |

## 🤖 How I Built This

I planned and wrote this project with an AI pair-programmer, one commit at a time, and studied,
ran and tested every stage before committing it. The incident write-up, the measurements and
the trade-offs above come from running it against the real sources.
