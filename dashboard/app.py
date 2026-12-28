"""
The Zambia Data Pipeline dashboard.

    streamlit run dashboard/app.py      # then open http://localhost:8501

It only reads the marts, so everything on this page has passed the dbt tests.
"""

import sys
from pathlib import Path

import pandas as pd
import streamlit as st

# `streamlit run dashboard/app.py` puts dashboard/ on the path, not the project folder
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from dashboard import queries  # noqa: E402
from pipeline.config import settings  # noqa: E402

CACHE_SECONDS = 600  # The data changes once a day: no need to ask DuckDB on every click

st.set_page_config(page_title="Zambia Data Pipeline", page_icon="🇿🇲", layout="wide")


# 1. Cached readers (each one opens the warehouse read-only for a moment, then closes it)
@st.cache_data(ttl=CACHE_SECONDS)
def load(warehouse: str, name: str, *args):
    """Runs a query, cached by warehouse path too: a different file means different answers."""
    return getattr(queries, name)(*args, path=Path(warehouse))


def show_or_explain(name: str, *args):
    """Runs a query, or explains why there's nothing to show, instead of a red error."""
    try:
        return load(str(settings.warehouse_path), name, *args)
    except queries.WarehouseBusy:
        st.info("⏳ The pipeline is updating the data right now. Refresh in a minute.")
    except queries.NoDataYet:
        st.warning(
            "No data yet. Run the pipeline first: `python -m pipeline ingest rates`, "
            "`ingest worldbank`, `ingest zamstats`, `parse`, then `transform`."
        )
    st.stop()


# 2. Headline numbers
st.title("🇿🇲 Zambia in numbers")
st.caption(
    "Bank of Zambia exchange rates, ZamStats inflation and World Bank indicators, "
    "collected and checked by this pipeline."
)

rates = show_or_explain("latest_rates")
inflation = show_or_explain("inflation_history")
usd = rates[rates.currency == "USD"].iloc[0]
latest_inflation = inflation.dropna(subset=["all_items"]).iloc[-1]

col1, col2, col3 = st.columns(3)
col1.metric(
    f"Kwacha per US dollar ({usd.rate_date:%d %b %Y})",
    f"K{usd.kwacha_per_unit:,.2f}",
    f"{usd.change_vs_last_year_pct:+.1f}% in a year"
    if pd.notna(usd.change_vs_last_year_pct)
    else None,
    delta_color="inverse",  # More kwacha per dollar = a weaker kwacha = red
)
col2.metric(
    f"Annual inflation ({latest_inflation.month:%B %Y})", f"{latest_inflation.all_items:.1f}%"
)
col3.metric(f"Food inflation ({latest_inflation.month:%B %Y})", f"{latest_inflation.food:.1f}%")

# 3. The kwacha over time
st.header("💱 The kwacha")
left, right = st.columns([1, 3])
currency = left.selectbox("Currency", ["USD", "EUR", "GBP", "ZAR"])
since = left.selectbox("Since", ["2006-01-01", "2013-01-01", "2020-01-01", "2024-01-01"], index=0)
left.caption(
    "Before 2013 BoZ published rates in old kwacha (ZMK). They're shown here in new kwacha "
    "(divided by 1,000), so the line doesn't jump at the 2013 rebasing."
)
history = show_or_explain("kwacha_history", currency, since)
right.line_chart(history, x="month", y="kwacha_per_unit", y_label=f"Kwacha per {currency}")

# 4. Inflation
st.header("🛒 Inflation")
left, right = st.columns([1, 1])
left.line_chart(
    inflation.rename(columns={"all_items": "All items", "food": "Food"}),
    x="month",
    y=["All items", "Food"],
    y_label="% change in a year",
)
groups = show_or_explain("inflation_by_group")
right.caption(f"By group, {groups.month.iloc[0]:%B %Y}")
right.dataframe(groups.drop(columns="month"), hide_index=True)

# 5. The question: does a weaker kwacha mean higher prices?
st.header("🔗 Inflation and the kwacha")
st.caption(
    "When the kwacha loses value against the dollar, imported goods and fuel cost more. "
    "Here are both lines together, month by month."
)
joined = show_or_explain("inflation_vs_kwacha")
st.line_chart(joined, x="month", y=["Inflation %", "Kwacha vs USD, change in a year %"])

# 6. Neighbours
st.header("🌍 Zambia and its neighbours")
choices = {
    "Inflation (%)": "inflation_pct",
    "GDP growth (%)": "gdp_growth_pct",
    "GDP per person (US$)": "gdp_per_person_usd",
    "Unemployment (%)": "unemployment_pct",
}
label = st.selectbox("Indicator (World Bank, newest year for each country)", list(choices))
neighbours = show_or_explain("neighbours", choices[label])
st.bar_chart(neighbours, x="country", y="value", y_label=label, horizontal=True, sort="-value")

# 7. How fresh is this?
st.divider()
runs = show_or_explain("last_runs")
st.caption(
    "Last successful runs (UTC): "
    + " · ".join(
        f"{r.source} {r.last_success.tz_convert('UTC'):%d %b %H:%M}" for r in runs.itertuples()
    )
)
