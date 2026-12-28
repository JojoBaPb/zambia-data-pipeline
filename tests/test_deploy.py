"""
Checks on the deployment files. Docker isn't available everywhere the tests run, so these
read the files and check the promises they make.
"""

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent


def load(name: str) -> dict:
    return yaml.safe_load((ROOT / name).read_text(encoding="utf-8"))


def test_only_one_dagster_run_at_a_time():
    # DuckDB allows one writing process: the web server and the daemon must not both run jobs
    config = load("deploy/dagster.yaml")
    assert config["run_coordinator"]["class"] == "QueuedRunCoordinator"
    assert config["run_coordinator"]["config"]["max_concurrent_runs"] == 1


def test_compose_shares_one_warehouse_between_every_service():
    services = load("docker-compose.yml")["services"]

    assert set(services) == {"dagster-webserver", "dagster-daemon", "dashboard", "pipeline"}
    for service in services.values():
        assert "warehouse:/app/data" in service["volumes"]


def test_the_cli_service_only_starts_when_asked():
    assert load("docker-compose.yml")["services"]["pipeline"]["profiles"] == ["tools"]


def test_the_image_has_everything_the_services_run():
    dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    for folder in ("pipeline", "transform", "dashboard"):
        assert f"COPY {folder} ./{folder}" in dockerfile
    assert "USER appuser" in dockerfile  # Not root
