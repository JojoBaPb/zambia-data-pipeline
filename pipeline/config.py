from datetime import date
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """
    Holds pipeline settings. Every value can be overridden with an
    environment variable or a .env file.
    """

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # -------------------------------
    # Warehouse
    # -------------------------------
    data_dir: Path = Path("data")  # Downloaded files and the warehouse live here
    warehouse_path: Path = Path("data/warehouse.duckdb")  # One file, no server needed

    # -------------------------------
    # Polite HTTP (every request to every source goes through pipeline.fetching)
    # -------------------------------
    # Say who we are, with a link, so a site owner can contact us instead of blocking us
    user_agent: str = "zambia-data-pipeline/0.1 (+https://github.com/JojoBaPb/zambia-data-pipeline)"
    http_timeout_seconds: float = 30.0
    http_min_interval_seconds: float = 1.0  # At least this long between calls to one host
    http_max_attempts: int = 4  # 1 try + 3 retries
    http_backoff_seconds: float = 1.0  # First retry waits about this long, then doubles

    # -------------------------------
    # Sources
    # -------------------------------
    # Bank of Zambia exchange rates, served by Frankfurter (free, no key)
    frankfurter_url: str = "https://api.frankfurter.dev/v2"
    frankfurter_min_interval_seconds: float = 5.0  # Measured: ~14 quick requests, then 429
    rates_start_date: date = date(2006, 1, 12)  # BoZ's first rate on Frankfurter: full history
    rates_overlap_days: int = 7  # Re-read the last week each run (late or corrected rates)

    # World Bank indicators (Data360 API, free, no key)
    world_bank_url: str = "https://data360api.worldbank.org/data360"
    # Zambia and its eight neighbours, so every number has something to be compared with
    world_bank_countries: list[str] = [
        "ZMB",
        "AGO",
        "BWA",
        "COD",
        "MWI",
        "MOZ",
        "NAM",
        "TZA",
        "ZWE",
    ]

    # ZamStats monthly bulletins (PDFs, crawled from the website)
    zamstats_listing_url: str = "https://www.zamstats.gov.zm/monthly-bulletin-2/"
    zamstats_max_new_documents: int = 12  # Per run: a year of bulletins, about 25 MB
    zamstats_min_interval_seconds: float = 3.0  # Gentler than APIs: it's a small website

    # -------------------------------
    # Logging
    # -------------------------------
    log_level: str = "INFO"
    log_json: bool = False  # One JSON object per line (for Docker and log tools)


settings = Settings()
