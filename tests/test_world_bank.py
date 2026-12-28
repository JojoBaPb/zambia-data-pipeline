import json
from datetime import date
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

from pipeline.fetching import FetchError, PoliteClient
from pipeline.sources import world_bank

FIXTURES = Path(__file__).parent / "fixtures"
REAL_ROWS = json.loads((FIXTURES / "data360_zmb_mwi_2020_2025.json").read_text())["value"]


class FakeData360:
    """
    Answers like data360api.worldbank.org from a real saved response (22 observations for
    Zambia and Malawi, 2020-2025). Small pages make the tests walk through pagination.
    """

    def __init__(self, rows=None, page_size=10):
        self.rows = [dict(r) for r in (REAL_ROWS if rows is None else rows)]
        self.page_size = page_size
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(404, json={"statusCode": 404})  # Like the real one
        self.requests.append(request)
        skip = int(request.url.params.get("skip", 0))
        page = self.rows[skip : skip + self.page_size]
        return httpx.Response(200, json={"count": len(self.rows), "value": page})


def client_for(handler) -> PoliteClient:
    return PoliteClient(transport=httpx.MockTransport(handler), sleep=lambda s: None)


@pytest.fixture
def data360():
    return FakeData360()


@pytest.fixture
def client(data360):
    with client_for(data360) as c:
        yield c


# -------------------------------
# Fetching
# -------------------------------
def test_every_page_is_collected(client, data360):
    rows = world_bank.fetch_all(client)

    assert len(rows) == 22
    assert [int(r.url.params["skip"]) for r in data360.requests] == [0, 10, 20]


def test_one_observation_becomes_one_clean_row(client):
    rows = world_bank.fetch_all(client)
    zambia_2024 = next(
        r
        for r in rows
        if (r["ref_area"], r["indicator"], r["year"]) == ("ZMB", "WB_WDI_FP_CPI_TOTL_ZG", 2024)
    )
    original = next(
        r
        for r in REAL_ROWS
        if (r["REF_AREA"], r["INDICATOR"], r["TIME_PERIOD"])
        == ("ZMB", "WB_WDI_FP_CPI_TOTL_ZG", "2024")
    )

    assert zambia_2024["value"] == Decimal(original["OBS_VALUE"])  # Exact, from the text
    assert zambia_2024["unit_measure"] == "PC_A"


def test_the_request_names_our_indicators_and_countries(client, data360):
    world_bank.fetch_all(client, start=date(2020, 1, 1), end=date(2025, 12, 31))

    params = data360.requests[0].url.params
    assert params["DATABASE_ID"] == "WB_WDI"
    assert params["INDICATOR"].split(",") == list(world_bank.INDICATORS)
    assert "ZMB" in params["REF_AREA"].split(",")
    assert (params["timePeriodFrom"], params["timePeriodTo"]) == ("2020", "2025")


def test_an_html_page_is_not_mistaken_for_data():
    def blocked(request):
        if request.url.path == "/robots.txt":
            return httpx.Response(404)
        return httpx.Response(200, html="<html><title>5xx Error Page</title></html>")

    with client_for(blocked) as client, pytest.raises(FetchError, match="expected JSON"):
        world_bank.fetch_all(client)


def test_an_empty_page_before_the_end_stops_instead_of_looping_forever():
    def stuck(request):
        if request.url.path == "/robots.txt":
            return httpx.Response(404)
        skip = int(request.url.params["skip"])
        return httpx.Response(200, json={"count": 50, "value": REAL_ROWS[:10] if skip == 0 else []})

    with client_for(stuck) as client, pytest.raises(FetchError, match="stopped at 10 of 50"):
        world_bank.fetch_all(client)


def test_a_missing_value_is_kept_as_null():
    row = world_bank.to_row({**REAL_ROWS[0], "OBS_VALUE": None})
    assert row["value"] is None


def test_garbage_in_a_number_fails_loudly():
    with pytest.raises(FetchError, match="not a number"):
        world_bank.to_row({**REAL_ROWS[0], "OBS_VALUE": "n/a"})


# -------------------------------
# Loading
# -------------------------------
def test_load_then_reload(con, client):
    assert world_bank.ingest(con, client) == {"inserted": 22, "updated": 0, "unchanged": 0}
    assert world_bank.ingest(con, client) == {"inserted": 0, "updated": 0, "unchanged": 22}


def test_a_revised_year_counts_as_updated(con, client, data360):
    world_bank.ingest(con, client)
    data360.rows[0]["OBS_VALUE"] = "99.5"  # The World Bank revised one number

    assert world_bank.ingest(con, client) == {"inserted": 0, "updated": 1, "unchanged": 21}


def test_no_observations_at_all_is_a_failed_run(con):
    with (
        client_for(FakeData360(rows=[])) as client,
        pytest.raises(FetchError, match="no observations"),
    ):
        world_bank.ingest(con, client)

    assert con.execute("SELECT status FROM meta.ingest_runs").fetchone()[0] == "failed"
