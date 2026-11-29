"""Research Navigator: semantic search over the arXiv Gold tables.

The query is embedded locally with the same model as 05_embeddings.py and sent
to the Databricks Vector Search index built by 06_vector_search.py. A SQL
warehouse serves the category list and the trend tables.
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
TIMELINE_POOL = 200    # nearest papers used for the topic timeline
ALL_CATEGORIES = "All categories"

host = os.environ["DATABRICKS_SERVER_HOSTNAME"]
token = os.environ["DATABRICKS_TOKEN"]
catalog = os.environ.get("RESEARCH_NAVIGATOR_CATALOG", "workspace")
endpoint_name = os.environ.get("RESEARCH_NAVIGATOR_ENDPOINT", "research-navigator")
index_name = f"{catalog}.gold.paper_vector_index"
gold = "`" + catalog.replace("`", "``") + "`.gold"

RESULT_COLUMNS = [
    "paper_id", "title", "abstract", "primary_category_code", "primary_category_full_name",
    "categories_text", "authors_text", "first_submission_date", "abs_url", "pdf_url",
]
NEIGHBOUR_COLUMNS = ["paper_id", "primary_category_code", "primary_category_full_name", "first_submission_year"]


@st.cache_resource
def connection():
    return sql.connect(server_hostname=host, http_path=os.environ["DATABRICKS_HTTP_PATH"], access_token=token)


@st.cache_resource
def vector_index():
    client = VectorSearchClient(
        workspace_url=f"https://{host}", personal_access_token=token, disable_notice=True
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


def nearest(query_vector, columns, num_results, category_code=None):
    options = {"filters": {"primary_category_code": category_code}} if category_code else {}
    response = vector_index().similarity_search(
        query_vector=json.loads(query_vector), columns=columns, num_results=num_results, **options
    )
    names = [column["name"] for column in response["manifest"]["columns"]]
    rows = response["result"].get("data_array") or []
    if rows and len(rows[0]) == len(names) + 1:
        names.append("score")  # the relevance score is returned after the requested columns
    return pd.DataFrame(rows, columns=names)


@st.cache_data(ttl=3600)
def neighbours(query_vector):
    return nearest(query_vector, NEIGHBOUR_COLUMNS, TIMELINE_POOL)


@st.cache_data(ttl=3600)
def search(query_vector, category_code):
    return nearest(query_vector, RESULT_COLUMNS, TOP_K, category_code)


@st.cache_data(ttl=3600)
def indexed_categories():
    return run(f"""
        SELECT primary_category_code AS category_code,
               first(primary_category_full_name) AS category_full_name
        FROM {gold}.paper_vector_source
        GROUP BY primary_category_code
        ORDER BY category_full_name
    """)


@st.cache_data(ttl=3600)
def indexed_papers_per_year():
    return run(f"""
        SELECT first_submission_year AS year, count(*) AS papers
        FROM {gold}.paper_vector_source
        GROUP BY first_submission_year
    """)


@st.cache_data(ttl=3600)
def category_trend(category_code):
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


st.set_page_config(page_title="Research Navigator", layout="wide")
st.title("Research Navigator")

# 1. Search window
query = " ".join(st.text_input(
    "Describe the research you are looking for",
    placeholder="machine learning, time series, sales prediction",
).split())
if not query:
    st.stop()

query_vector = embed_query(query)
near = neighbours(query_vector)

# 2. Category choice by name: categories of the nearest papers come first
suggested = Counter(
    zip(near["primary_category_code"].head(SUGGESTION_POOL), near["primary_category_full_name"].head(SUGGESTION_POOL))
)
codes_by_label = {
    f"{name} ({count} of the top {SUGGESTION_POOL})": code for (code, name), count in suggested.most_common()
}
for row in indexed_categories().itertuples():
    if row.category_code not in {code for code, _ in suggested}:
        codes_by_label[row.category_full_name] = row.category_code

choice = st.selectbox(
    "Which category are you looking in? Categories of the papers nearest to your query come first.",
    [ALL_CATEGORIES, *codes_by_label],
)
category_code = codes_by_label.get(choice)

# 3. Top 5 articles
results = search(query_vector, category_code)
st.subheader(f"Top {TOP_K} articles")
if results.empty:
    st.info("No indexed articles in this category. Try another category.")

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

# Chart 1: is the category growing? Uses the chosen category, or the category
# most common among the nearest papers when no category is chosen.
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
            + "). Share of all arXiv papers per year; the partial last year is left out."
        )
        complete = trend[~trend["is_partial_year"].astype(bool)].copy()
        complete["share of arXiv papers (%)"] = complete["share_of_year_papers"].astype(float) * 100
        st.line_chart(complete.set_index("year")[["share of arXiv papers (%)"]])

# Chart 2: topic timeline. Reuses the nearest-neighbour call above, so it adds
# no search request. Counts are divided by all indexed papers in each year, so
# a partial year or a larger embedded year does not look like topic growth.
if not near.empty:
    per_year = near.groupby("first_submission_year").size().rename("nearest").reset_index()
    per_year = per_year.merge(
        indexed_papers_per_year(), left_on="first_submission_year", right_on="year"
    )
    per_year["nearest papers per 10,000 indexed"] = per_year["nearest"] / per_year["papers"] * 10_000
    st.subheader("Topic timeline")
    st.caption(
        f"How many of the {TIMELINE_POOL} papers nearest to your query appeared each year, "
        "per 10,000 indexed papers from that year. Covers only the embedded years."
    )
    st.bar_chart(per_year.set_index("year")[["nearest papers per 10,000 indexed"]])
