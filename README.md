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

```text
$ python -m pipeline ingest rates
rates: 6800 new, 0 updated, 24 unchanged      # first run, from 2020-01-01
$ python -m pipeline ingest rates
rates: 0 new, 0 updated, 24 unchanged         # second run: nothing to do
```

The ZamStats crawler downloads a few bulletins per run (newest first), stores each file once under
its SHA-256 fingerprint, and on `--recheck` asks "has it changed?" (`If-Modified-Since`), which
costs a `304` with no body instead of a 2 MB download.

`python -m pipeline parse` then reads the **Annual Inflation by CPI Main Groups** table out of
each bulletin (13 groups x 13 months). A bulletin that doesn't add up (weights not totalling
1000, a missing group, an unbelievable rate) is quarantined with the reason and tried again next
run; nothing is guessed. On the 32 most recent real bulletins: 32 parsed, 0 failed.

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
pytest
```

CI runs the linter and the tests on every push.

## 🛠 Tech Stack

| Component | Technology |
|---|---|
| Language | Python 3.14 |
| Warehouse | DuckDB (one file, no server) |
| HTTP | httpx |
| PDF tables | pdfplumber |
| Settings | pydantic-settings |
| Containerization | Docker / Docker Compose |
| CI | GitHub Actions |
