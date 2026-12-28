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
    # Logging
    # -------------------------------
    log_level: str = "INFO"
    log_json: bool = False  # One JSON object per line (for Docker and log tools)


settings = Settings()
