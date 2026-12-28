import pytest

from pipeline import transform

pytestmark = pytest.mark.dbt


def test_the_data_dictionary_is_generated(con):
    con.close()  # dbt can build docs on an empty warehouse: it describes the models
    page = transform.generate_docs()

    assert page.exists()
    assert (page.parent / "catalog.json").exists()
