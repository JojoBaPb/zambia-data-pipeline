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
| Settings | pydantic-settings |
| Containerization | Docker / Docker Compose |
| CI | GitHub Actions |
