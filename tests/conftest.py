"""Shared test setup.

Every test that needs the warehouse gets its own empty DuckDB file in a temporary folder,
so tests never touch your real data/warehouse.duckdb and never affect each other.
"""

import pytest

from pipeline import warehouse
from pipeline.config import settings


@pytest.fixture(autouse=True)
def isolated_settings(tmp_path, monkeypatch):
    """Points the data folder and the warehouse at a temporary folder for every test."""
    monkeypatch.setattr(settings, "data_dir", tmp_path / "data")
    monkeypatch.setattr(settings, "warehouse_path", tmp_path / "data" / "warehouse.duckdb")


@pytest.fixture
def con():
    """An open, initialised warehouse connection."""
    with warehouse.connect() as connection:
        warehouse.init_warehouse(connection)
        yield connection
