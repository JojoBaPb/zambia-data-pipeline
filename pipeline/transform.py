"""
Runs dbt, which turns the raw tables into tested models (staging views and mart tables).

    python -m pipeline transform

`dbt build` does everything in the right order: load the seeds, build each model, then run
that model's tests before anything that depends on it is built. If a test fails, the models
after it are skipped and we raise TransformError: bad data never reaches the dashboard.
"""

import json
import logging
import os
from pathlib import Path

from dbt.cli.main import dbtRunner

from pipeline.config import settings

log = logging.getLogger("pipeline.transform")

PROJECT_DIR = Path(__file__).resolve().parent.parent / "transform"


class TransformError(Exception):
    """dbt failed: a model didn't build or a data test found bad rows."""


def run_dbt(*args: str) -> None:
    """Runs one dbt command (e.g. "build") against our warehouse. Raises TransformError."""
    # dbt reads the warehouse location from profiles.yml, which reads this variable
    os.environ["DBT_DUCKDB_PATH"] = str(settings.warehouse_path.resolve())
    result = dbtRunner().invoke(
        [
            *args,
            "--project-dir",
            str(PROJECT_DIR),
            "--profiles-dir",
            str(PROJECT_DIR),
            "--target-path",
            str(settings.data_dir.resolve() / "dbt_target"),  # Keep dbt's output out of git
            "--log-path",
            str(settings.data_dir.resolve() / "dbt_logs"),
        ]
    )
    if result.exception:
        raise TransformError(f"dbt {args[0]} crashed: {result.exception}") from result.exception
    if not result.success:
        problems = [
            f"{r.node.name}: {r.status}"
            for r in (result.result or [])
            if r.status in ("error", "fail")
        ]
        raise TransformError(f"dbt {args[0]} failed: {', '.join(problems) or 'see the log above'}")
    log.info("dbt %s succeeded", " ".join(args))


def generate_docs() -> Path:
    """Writes dbt's data dictionary (every model, column, test and the lineage graph)."""
    run_dbt(
        "docs",
        "generate",
        "--vars",
        json.dumps({"rates_expected_from": str(settings.rates_start_date)}),
    )
    return settings.data_dir.resolve() / "dbt_target" / "index.html"


def build() -> None:
    """Builds the seeds, models and tests, in dependency order."""
    # The completeness test checks every month from the date the pipeline promises
    run_dbt("build", "--vars", json.dumps({"rates_expected_from": str(settings.rates_start_date)}))
