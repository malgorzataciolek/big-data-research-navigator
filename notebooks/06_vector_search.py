# Databricks notebook source
# MAGIC %md
# MAGIC # Build the Vector Search index
# MAGIC Builds `gold.paper_vector_source`, one row per embedded article with its vector
# MAGIC and the fields the search app displays, then creates or syncs a Databricks
# MAGIC Vector Search **Delta Sync** index on it with self-managed embeddings.
# MAGIC
# MAGIC The source table is merged, not replaced, and has Change Data Feed on, so each
# MAGIC sync only sends new, changed or deleted vectors. Run this notebook after every
# MAGIC `05_embeddings.py` run. Run the install cell first; it restarts Python.

# COMMAND ----------

%pip install databricks-vectorsearch==0.40

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Project catalog")
dbutils.widgets.text("endpoint", "research-navigator", "Vector Search endpoint")

# COMMAND ----------

import datetime
import os

import databricks
import importlib.metadata

# The runtime resolves the databricks package from its own directory, which
# hides the pip-installed databricks.vector_search submodule. Register it.
databricks.__path__.append(
    os.path.join(
        str(importlib.metadata.distribution("databricks-vectorsearch").locate_file("")),
        "databricks",
    )
)

from databricks.vector_search.client import VectorSearchClient
from pyspark.sql import functions as F

catalog = dbutils.widgets.get("catalog").strip()
endpoint_name = dbutils.widgets.get("endpoint").strip()
if not catalog or "/" in catalog or catalog.lower() == "hive_metastore" or "`" in catalog:
    raise ValueError("Set Project catalog to the catalog used in 05_embeddings.py.")
if not endpoint_name:
    raise ValueError("Set the Vector Search endpoint name.")

gold_schema = f"`{catalog}`.gold"
source_table = f"{catalog}.gold.paper_vector_source"
index_name = f"{catalog}.gold.paper_vector_index"

MODEL_NAME = "BAAI/bge-small-en-v1.5"
EMBEDDING_DIM = 384

# COMMAND ----------

embeddings = spark.table(f"{gold_schema}.paper_embeddings").where(F.col("model_name") == MODEL_NAME)
documents = spark.table(f"{gold_schema}.paper_search_documents")

display_columns = [
    "paper_id", "title", "abstract", "primary_category_code", "primary_category_full_name",
    "categories_text", "authors_text", "first_submission_year", "first_submission_date",
    "abs_url", "pdf_url",
]
authors_text = F.concat(
    F.array_join("author_names_preview", ", "),
    F.when(F.col("author_count") > F.size("author_names_preview"), F.lit(" et al.")).otherwise(F.lit("")),
)

vector_source = (
    embeddings.select("paper_id", "embedding_text_hash", "embedding")
    .join(documents.drop("embedding_text_hash"), "paper_id")
    .withColumn("categories_text", F.array_join("category_full_names", "; "))
    .withColumn("authors_text", authors_text)
    .withColumn("first_submission_date", F.col("first_submission_date").cast("string"))
    .withColumn(
        "row_hash",
        F.sha2(F.to_json(F.struct(*display_columns, "embedding_text_hash")), 256),
    )
    .select(*display_columns, "embedding", "row_hash")
)

expected = embeddings.count()
checks = vector_source.agg(
    F.count("*").alias("rows"),
    F.count_distinct("paper_id").alias("unique_ids"),
    F.count_if(F.coalesce(F.size("embedding"), F.lit(0)) != EMBEDDING_DIM).alias("bad_vectors"),
    F.count_if(F.col("primary_category_code").isNull()).alias("missing_category"),
).first()
if (
    not checks.rows
    or checks.rows != expected
    or checks.rows != checks.unique_ids
    or checks.bad_vectors
    or checks.missing_category
):
    raise ValueError(f"Vector source failed validation against {expected:,} embeddings: {checks.asDict()}")
print(f"Vector source: {checks.rows:,} articles validated")

# COMMAND ----------


def column_types(frame):
    return [(field.name, field.dataType.simpleString()) for field in frame.schema.fields]


exists = spark.catalog.tableExists(source_table)
rebuilt = exists and column_types(spark.table(source_table)) != column_types(vector_source)
if rebuilt or not exists:
    vector_source.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        source_table
    )
    spark.sql(f"ALTER TABLE {gold_schema}.paper_vector_source SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    print(f"{'Rebuilt' if rebuilt else 'Created'} {source_table} with Change Data Feed")
else:
    vector_source.createOrReplaceTempView("vector_source_updates")
    try:
        spark.sql(f"""
            MERGE INTO {gold_schema}.paper_vector_source AS target
            USING vector_source_updates AS source
            ON target.paper_id = source.paper_id
            WHEN MATCHED AND target.row_hash <> source.row_hash THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            WHEN NOT MATCHED BY SOURCE THEN DELETE
        """).show()
    finally:
        spark.catalog.dropTempView("vector_source_updates")

stored_rows = spark.table(f"{gold_schema}.paper_vector_source").count()
if stored_rows != checks.rows:
    raise ValueError(f"{source_table} has {stored_rows:,} rows, expected {checks.rows:,}.")

# COMMAND ----------

vsc = VectorSearchClient(disable_notice=True)

endpoints = {item["name"] for item in vsc.list_endpoints().get("endpoints", [])}
if endpoint_name not in endpoints:
    print(f"Creating endpoint {endpoint_name}. This can take several minutes.")
    vsc.create_endpoint(name=endpoint_name, endpoint_type="STANDARD")
vsc.wait_for_endpoint(endpoint_name, verbose=True)

indexes = {item["name"] for item in vsc.list_indexes(endpoint_name).get("vector_indexes", [])}
if rebuilt and index_name in indexes:
    # A rebuilt source table cannot be synced incrementally, so the index starts over.
    vsc.delete_index(endpoint_name=endpoint_name, index_name=index_name)
    indexes.discard(index_name)

if index_name not in indexes:
    print(f"Creating index {index_name}. The first sync embeds nothing; it copies the stored vectors.")
    index = vsc.create_delta_sync_index(
        endpoint_name=endpoint_name,
        source_table_name=source_table,
        index_name=index_name,
        pipeline_type="TRIGGERED",
        primary_key="paper_id",
        embedding_dimension=EMBEDDING_DIM,
        embedding_vector_column="embedding",
    )
else:
    index = vsc.get_index(endpoint_name=endpoint_name, index_name=index_name)
    index.sync()

index.wait_until_ready(verbose=True, timeout=datetime.timedelta(seconds=7200))

# COMMAND ----------

# Check the index: a stored vector must find its own article first.
probe = spark.table(f"{gold_schema}.paper_vector_source").select("paper_id", "embedding").limit(1).first()
result = index.similarity_search(
    query_vector=list(probe.embedding),
    columns=["paper_id", "title", "primary_category_code"],
    num_results=3,
)
rows = result["result"]["data_array"]
if not rows or rows[0][0] != probe.paper_id:
    raise ValueError(f"Index self-check failed for {probe.paper_id}: {rows}")
print(f"Index {index_name} is ready. Self-check found {probe.paper_id} first.")
print(index.describe().get("status", {}))
