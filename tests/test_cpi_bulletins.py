import hashlib
from datetime import date
from decimal import Decimal

import pytest

from pipeline.config import settings
from pipeline.sources import cpi_bulletins, zamstats
from pipeline.sources.cpi_bulletins import ParseError, group_code, months_back, parse_number
from tests.bulletin_maker import OCTOBER_2026, make_bulletin


# -------------------------------
# Small helpers
# -------------------------------
@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("6.3", "6.3"),
        ("(0.6)", "-0.6"),
        ("1 000", "1000"),
        ("534.85", "534.85"),
        (" 10.8 ", "10.8"),
    ],
)
def test_parse_number(text, expected):
    assert parse_number(text) == Decimal(expected)


def test_parse_number_refuses_words():
    with pytest.raises(ParseError):
        parse_number("Weight")


@pytest.mark.parametrize(
    ("name", "code"),
    [
        ("All Items", "00"),
        ("Food and Non-\nalcoholic Beverages", "01"),
        ("Food and non-\nalcoholic beverages", "01"),  # Table 2 spells it differently
        ("Furnishing, Household\nEquip., Routine\nHousehold\nMaintenance", "05"),
        ("Communications", "08"),
        ("Restaurants and\nhotels", "11"),
        ("Miscellaneous Goods\n& Services", "12"),
    ],
)
def test_group_names_map_to_coicop_codes(name, code):
    assert group_code(name) == code


def test_an_unknown_group_is_refused_not_guessed():
    with pytest.raises(ParseError, match="unknown CPI group"):
        group_code("Mobile Money Fees")


def test_months_back():
    months = months_back(date(2026, 2, 1), 13)
    assert months[0] == date(2025, 2, 1) and months[-1] == date(2026, 2, 1) and len(months) == 13
    assert date(2025, 12, 1) in months and date(2026, 1, 1) in months  # Crosses the new year


# -------------------------------
# Reading a bulletin
# -------------------------------
def test_the_october_2026_table_is_read_exactly(tmp_path):
    month, rows = cpi_bulletins.parse_bulletin(make_bulletin(tmp_path / "october.pdf"))

    assert month == date(2026, 10, 1)
    assert len(rows) == 13 * 13  # 13 groups x 13 months
    lookup = {(r["group_code"], r["month"]): r["annual_rate_pct"] for r in rows}
    assert lookup[("00", date(2026, 10, 1))] == Decimal("6.3")  # The headline number
    assert lookup[("07", date(2025, 10, 1))] == Decimal("-0.6")  # "(0.6)" in the PDF
    assert lookup[("04", date(2025, 10, 1))] == Decimal("17.1")  # A name over 3 lines


def test_the_table_number_and_punctuation_can_change(tmp_path):
    # December 2025's bulletin calls it "Table 3", and August 2026's uses commas
    title = "Table 3: Annual Inflation by CPI Main Groups, October 2025- October 2026 (%)"
    month, rows = cpi_bulletins.parse_bulletin(
        make_bulletin(tmp_path / "b.pdf", title=title, pages_before=3)
    )

    assert month == date(2026, 10, 1) and len(rows) == 169


def test_the_2022_wording_is_understood(tmp_path):
    # Bulletins from 2022-2023 call it "Annual Inflation Trends by CPI Main Groups"
    title = "Table 4: Annual Inflation Trends by CPI Main Groups: October 2025- October 2026 (%)"
    month, rows = cpi_bulletins.parse_bulletin(make_bulletin(tmp_path / "b.pdf", title=title))

    assert month == date(2026, 10, 1) and len(rows) == 169


def test_an_en_dash_between_the_months_is_understood():
    # The test PDF font can't draw an en dash, so this one checks the title pattern directly
    text = "Table 1: Annual Inflation Trends by CPI Main Groups: Apr 2021 – Apr 2022 (%)."
    found = cpi_bulletins.TITLE.search(text)

    assert found is not None and found.groups() == ("Apr", "2021", "Apr", "2022")


def test_a_bulletin_without_the_table_is_refused(tmp_path):
    with pytest.raises(ParseError, match="no 'Annual Inflation by CPI Main Groups' table"):
        cpi_bulletins.parse_bulletin(make_bulletin(tmp_path / "b.pdf", title="Table 9: Exports"))


def test_a_missing_group_is_refused(tmp_path):
    without_health = [row for row in OCTOBER_2026 if row[0] != "Health"]

    with pytest.raises(ParseError, match=r"missing CPI groups \['06'\]"):
        cpi_bulletins.parse_bulletin(make_bulletin(tmp_path / "b.pdf", rows=without_health))


def test_weights_that_dont_add_up_are_refused(tmp_path):
    misread = [
        (n, "5.81" if n == "Transport" else w, v) for n, w, v in OCTOBER_2026
    ]  # 58.08 lost a digit

    with pytest.raises(ParseError, match="add up to"):
        cpi_bulletins.parse_bulletin(make_bulletin(tmp_path / "b.pdf", rows=misread))


def test_an_unbelievable_rate_is_refused(tmp_path):
    typo = [
        (n, w, v.replace("10.8", "108.0") if n == "Transport" else v) for n, w, v in OCTOBER_2026
    ]
    typo = [(n, w, v.replace("108.0", "1080.0")) for n, w, v in typo]

    with pytest.raises(ParseError, match="not a believable annual rate"):
        cpi_bulletins.parse_bulletin(make_bulletin(tmp_path / "b.pdf", rows=typo))


# -------------------------------
# Parsing what the crawler downloaded
# -------------------------------
def add_document(con, url: str, pdf_bytes: bytes) -> str:
    """Puts a bulletin where the crawler would have put it."""
    con.execute(zamstats.TABLE_SQL)
    sha256, _ = zamstats.store_file(pdf_bytes)
    con.execute(
        "INSERT INTO raw.documents (url, source, sha256, size_bytes, first_seen_at, fetched_at, "
        "run_id) VALUES (?, 'zamstats', ?, ?, now(), now(), 'run_test')",
        [url, sha256, len(pdf_bytes)],
    )
    return sha256


def parses(con):
    return con.execute(
        "SELECT status, rows_found, error FROM raw.document_parses ORDER BY status"
    ).fetchall()


def test_downloaded_bulletins_are_parsed_once(con, tmp_path):
    add_document(con, "https://x/october.pdf", make_bulletin(tmp_path / "o.pdf").read_bytes())

    first = cpi_bulletins.ingest(con)
    second = cpi_bulletins.ingest(con)

    assert (first["parsed"], first["inserted"]) == (1, 169)
    assert (second["parsed"], second["inserted"]) == (0, 0)  # Nothing new to read
    assert parses(con) == [("parsed", 169, None)]


def test_a_bad_bulletin_is_quarantined_and_the_rest_still_load(con, tmp_path):
    add_document(con, "https://x/good.pdf", make_bulletin(tmp_path / "good.pdf").read_bytes())
    add_document(
        con,
        "https://x/bad.pdf",
        make_bulletin(tmp_path / "bad.pdf", title="Table 9: GDP").read_bytes(),
    )

    counts = cpi_bulletins.ingest(con)

    assert (counts["parsed"], counts["failed"], counts["inserted"]) == (1, 1, 169)
    assert [row[:2] for row in parses(con)] == [("failed", 0), ("parsed", 169)]
    assert "no 'Annual Inflation" in parses(con)[0][2]


def test_failures_wait_for_a_new_parser_version(con, tmp_path, monkeypatch):
    add_document(con, "https://x/october.pdf", make_bulletin(tmp_path / "o.pdf").read_bytes())
    real_parse = cpi_bulletins.parse_bulletin

    def buggy_parse(path):
        raise ParseError("a bug in the parser")

    monkeypatch.setattr(cpi_bulletins, "parse_bulletin", buggy_parse)
    assert cpi_bulletins.ingest(con)["failed"] == 1

    monkeypatch.setattr(cpi_bulletins, "parse_bulletin", real_parse)  # "We fixed the parser"
    assert cpi_bulletins.ingest(con)["parsed"] == 0  # Same version: the failure isn't retried

    monkeypatch.setattr(cpi_bulletins, "PARSER_VERSION", "cpi-main-groups-test")  # New version
    counts = cpi_bulletins.ingest(con)
    assert (counts["parsed"], counts["inserted"]) == (1, 169)


def test_retry_failed_tries_them_again_without_a_new_version(con, tmp_path, monkeypatch):
    add_document(con, "https://x/october.pdf", make_bulletin(tmp_path / "o.pdf").read_bytes())
    real_parse = cpi_bulletins.parse_bulletin

    def disk_error(path):
        raise OSError("the disk was busy")

    monkeypatch.setattr(cpi_bulletins, "parse_bulletin", disk_error)
    cpi_bulletins.ingest(con)

    monkeypatch.setattr(cpi_bulletins, "parse_bulletin", real_parse)  # The disk is back
    assert cpi_bulletins.ingest(con, retry_failed=True)["parsed"] == 1


def test_a_missing_file_is_a_failure_not_a_crash(con):
    con.execute(zamstats.TABLE_SQL)
    con.execute(
        "INSERT INTO raw.documents (url, source, sha256, size_bytes, first_seen_at, fetched_at, "
        "run_id) VALUES ('https://x/gone.pdf', 'zamstats', ?, 1, now(), now(), 'run_test')",
        [hashlib.sha256(b"gone").hexdigest()],
    )
    assert not (settings.data_dir / "zamstats").exists()

    assert cpi_bulletins.ingest(con)["failed"] == 1
