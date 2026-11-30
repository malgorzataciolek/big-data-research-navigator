"""Research Navigator: semantic search over the arXiv Gold tables.

The query is embedded locally with the same model as 05_embeddings.py and sent
to the Databricks Vector Search index built by 06_vector_search.py. Search is
limited to one embedded year, the same year partition 05_embeddings.py embeds.
A SQL warehouse serves small tables (the embedding run log, the pre-aggregated
trend tables) and one live query that reads a single year partition.
"""

import json
import os
from collections import Counter

import pandas as pd
import streamlit as st
from databricks import sql
from databricks.vector_search.client import VectorSearchClient
from fastembed import TextEmbedding

MODEL_NAME = "BAAI/bge-small-en-v1.5"
TOP_K = 5
SUGGESTION_POOL = 50   # nearest papers used to suggest categories
ALL_CATEGORIES = "All categories"

catalog = os.environ.get("RESEARCH_NAVIGATOR_CATALOG", "workspace")
endpoint_name = os.environ.get("RESEARCH_NAVIGATOR_ENDPOINT", "research-navigator")
index_name = f"{catalog}.gold.paper_vector_index"
gold = "`" + catalog.replace("`", "``") + "`.gold"

# Two ways to sign in:
# * Locally: a personal access token in DATABRICKS_TOKEN, with
#   DATABRICKS_SERVER_HOSTNAME and DATABRICKS_HTTP_PATH.
# * As a Databricks App: the app's own service principal. Databricks injects
#   DATABRICKS_HOST, DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET, and
#   app.yaml passes the SQL warehouse ID from the app's resources.
token = os.environ.get("DATABRICKS_TOKEN")
host = (os.environ.get("DATABRICKS_SERVER_HOSTNAME") or os.environ.get("DATABRICKS_HOST", "")).removeprefix("https://").rstrip("/")
http_path = os.environ.get("DATABRICKS_HTTP_PATH") or f"/sql/1.0/warehouses/{os.environ.get('DATABRICKS_WAREHOUSE_ID', '')}"

RESULT_COLUMNS = [
    "paper_id", "title", "abstract", "primary_category_code", "primary_category_full_name",
    "categories_text", "authors_text", "first_submission_date", "abs_url", "pdf_url",
]
NEIGHBOUR_COLUMNS = ["paper_id", "primary_category_code", "primary_category_full_name"]


# Stop after a few attempts instead of retrying for minutes, so a wrong warehouse
# or a missing permission shows up as an error on the page.
CONNECT_OPTIONS = {"_retry_stop_after_attempts_count": 3, "_socket_timeout": 60}


@st.cache_resource
def connection():
    if not host or http_path.endswith("/warehouses/"):
        raise RuntimeError(
            f"Missing connection settings: host={host!r}, http_path={http_path!r}. "
            "As a Databricks App, add the SQL warehouse as a resource with the key 'sql-warehouse'."
        )
    if token:
        return sql.connect(server_hostname=host, http_path=http_path, access_token=token, **CONNECT_OPTIONS)
    from databricks.sdk.core import Config

    config = Config()  # reads the service principal credentials Databricks Apps injects
    return sql.connect(
        server_hostname=host, http_path=http_path, credentials_provider=lambda: config.authenticate, **CONNECT_OPTIONS
    )


@st.cache_resource
def vector_index():
    if token:
        client = VectorSearchClient(workspace_url=f"https://{host}", personal_access_token=token, disable_notice=True)
    else:
        client = VectorSearchClient(
            workspace_url=f"https://{host}",
            service_principal_client_id=os.environ["DATABRICKS_CLIENT_ID"],
            service_principal_client_secret=os.environ["DATABRICKS_CLIENT_SECRET"],
            disable_notice=True,
        )
    return client.get_index(endpoint_name=endpoint_name, index_name=index_name)


@st.cache_resource
def model():
    return TextEmbedding(MODEL_NAME)


def run(query, parameters=None):
    with connection().cursor() as cursor:
        cursor.execute(query, parameters or {})
        columns = [column[0] for column in cursor.description]
        return pd.DataFrame.from_records(cursor.fetchall(), columns=columns)


@st.cache_data(ttl=3600)
def embed_query(text):
    # query_embed adds the BGE retrieval instruction to the query.
    vector = next(iter(model().query_embed([text])))
    return json.dumps([float(value) for value in vector])


def nearest(query_vector, columns, num_results, year, category_code=None):
    # The index has no partitions; the year filter is applied inside the index,
    # so only vectors from that year are searched.
    filters = {"first_submission_year": int(year)}
    if category_code:
        filters["primary_category_code"] = category_code
    response = vector_index().similarity_search(
        query_vector=json.loads(query_vector), columns=columns, num_results=num_results, filters=filters
    )
    names = [column["name"] for column in response["manifest"]["columns"]]
    rows = response["result"].get("data_array") or []
    if rows and len(rows[0]) == len(names) + 1:
        names.append("score")  # the relevance score is returned after the requested columns
    return pd.DataFrame(rows, columns=names)


@st.cache_data(ttl=3600)
def neighbours(query_vector, year):
    return nearest(query_vector, NEIGHBOUR_COLUMNS, SUGGESTION_POOL, year)


@st.cache_data(ttl=3600)
def search(query_vector, year, category_code):
    return nearest(query_vector, RESULT_COLUMNS, TOP_K, year, category_code)


@st.cache_data(ttl=3600)
def embedded_years():
    # The embedding run log has one row per saved chunk, so this never touches
    # the vectors.
    return run(f"""
        SELECT DISTINCT year FROM {gold}.embedding_runs ORDER BY year DESC
    """)["year"].astype(int).tolist()


@st.cache_data(ttl=3600)
def year_categories(year):
    # Primary categories with papers in that year, from the small pre-aggregated
    # trend table instead of the paper-level tables.
    return run(f"""
        SELECT category_code, category_full_name
        FROM {gold}.category_yearly_trends
        WHERE year = :year AND primary_paper_count > 0
        ORDER BY category_full_name
    """, {"year": int(year)})


@st.cache_data(ttl=3600)
def category_trend(category_code):
    # Pre-aggregated in Gold over all years, so the chart reads a few dozen rows.
    trend = run(f"""
        SELECT year, paper_count, share_of_year_papers, is_partial_year
        FROM {gold}.category_yearly_trends
        WHERE category_code = :code
        ORDER BY year
    """, {"code": category_code})
    status = run(f"""
        SELECT category_full_name, trend_status, trend_window, share_growth_index
        FROM {gold}.dim_category WHERE category_code = :code
    """, {"code": category_code})
    return trend, status


@st.cache_data(ttl=3600)
def monthly_papers(category_code, year):
    # Live aggregation over paper-level Gold data. The year filter is on the
    # partition column of gold.paper_search_documents, so the warehouse reads one
    # year of files instead of all 3.26 million papers.
    return run(f"""
        SELECT month(first_submission_date) AS month, count(*) AS papers
        FROM {gold}.paper_search_documents
        WHERE first_submission_year = :year
          AND array_contains(category_codes, :code)
        GROUP BY month(first_submission_date)
        ORDER BY month
    """, {"year": int(year), "code": category_code})


st.set_page_config(page_title="Research Navigator", layout="wide")
st.title("Research Navigator")

try:
    with st.spinner(f"Connecting to the SQL warehouse ({http_path}). A stopped warehouse can take a minute to start."):
        years = embedded_years()
except Exception as error:
    st.error(f"Could not query the SQL warehouse at {host}{http_path}: {error}")
    st.caption(
        "Check that the app has the SQL warehouse as a resource (key 'sql-warehouse', permission Can use) "
        "and that its service principal has USE CATALOG, USE SCHEMA and SELECT on the gold schema."
    )
    st.stop()
if not years:
    st.error("No embedded papers yet. Run 05_embeddings.py and 06_vector_search.py first.")
    st.stop()

# 1. Search window, limited to one embedded year (newest by default)
year = st.selectbox("Year to search", years)
query = " ".join(st.text_input(
    "Describe the research you are looking for",
    placeholder="machine learning, time series, sales prediction",
).split())
if not query:
    st.stop()

query_vector = embed_query(query)
near = neighbours(query_vector, year)

# 2. Category choice by name: categories of the nearest papers come first
suggested = Counter(zip(near["primary_category_code"], near["primary_category_full_name"])) if not near.empty else Counter()
codes_by_label = {
    f"{name} ({count} of the top {SUGGESTION_POOL})": code for (code, name), count in suggested.most_common()
}
suggested_codes = {code for code, _ in suggested}
for row in year_categories(year).itertuples():
    if row.category_code not in suggested_codes:
        codes_by_label[row.category_full_name] = row.category_code

choice = st.selectbox(
    "Which category are you looking in? Categories of the papers nearest to your query come first.",
    [ALL_CATEGORIES, *codes_by_label],
)
category_code = codes_by_label.get(choice)

# 3. Top 5 articles
results = search(query_vector, year, category_code)
st.subheader(f"Top {TOP_K} articles from {year}")
if results.empty:
    st.info("No indexed articles in this category and year. Try another category.")

for rank, paper in enumerate(results.itertuples(), start=1):
    st.markdown(f"**{rank}. [{paper.title}]({paper.abs_url})**")
    st.caption(
        f"{paper.primary_category_full_name} · {paper.first_submission_date} · "
        f"relevance {paper.score:.3f} · [PDF]({paper.pdf_url})"
    )
    st.write(paper.authors_text)
    with st.expander("Abstract"):
        st.write(paper.abstract)
        st.caption("Categories: " + (paper.categories_text or ""))

# Chart: is the category growing? Uses the chosen category, or the category most
# common among the nearest papers when no category is chosen. Covers all years.
trend_code = category_code or (suggested.most_common(1)[0][0][0] if suggested else None)
if trend_code:
    trend, status = category_trend(trend_code)
    if not trend.empty and not status.empty:
        info = status.iloc[0]
        st.subheader(f"Category trend: {info.category_full_name}")
        growth = info.share_growth_index
        st.caption(
            f"Status: **{info.trend_status}** ({info.trend_window}"
            + (f", share of arXiv x{growth:.2f}" if pd.notna(growth) else "")
            + "). Share of all arXiv papers per year, all years; the partial last year is left out."
        )
        complete = trend[~trend["is_partial_year"].astype(bool)].copy()
        complete["share of arXiv papers (%)"] = complete["share_of_year_papers"].astype(float) * 100
        st.line_chart(complete.set_index("year")[["share of arXiv papers (%)"]])

        # Chart: papers per month in the selected year, queried live from one partition.
        months = monthly_papers(trend_code, year)
        if not months.empty:
            st.subheader(f"Papers per month in {year}: {info.category_full_name}")
            st.caption(
                "All papers listed in this category (primary or cross-listed) by month of first "
                "submission, counted live from the year's partition. Months after the snapshot end are empty."
            )
            months["papers"] = months["papers"].astype(int)
            st.bar_chart(months.set_index("month")[["papers"]])
