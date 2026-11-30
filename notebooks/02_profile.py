# Databricks notebook source
# MAGIC %md
# MAGIC # Profile arXiv Bronze
# MAGIC Run after `01_bronze.py`. Select the same project catalog and review the
# MAGIC output before choosing the cleaning rules for Silver.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "", "Project catalog")

# COMMAND ----------

catalog = dbutils.widgets.get("catalog").strip()
if not catalog or "/" in catalog or catalog.lower() == "hive_metastore":
    raise ValueError("Set Project catalog to the catalog used in 01_bronze.py.")

catalog_sql = "`" + catalog.replace("`", "``") + "`"
# One batch partition of Bronze: the v313 snapshot.
bronze = spark.table(f"{catalog_sql}.bronze.raw_arxiv_papers").where(F.col("_dataset_version") == 313)
bronze.printSchema()

# COMMAND ----------

def has_text(name):
    return F.length(F.trim(F.coalesce(F.col(name), F.lit("")))) > 0


v1_versions = F.filter("versions", lambda item: item["version"] == "v1")
v1 = F.try_element_at(v1_versions, F.lit(1))
created = F.regexp_replace(v1["created"], r"^[A-Za-z]{3},\s*", "")
submission = F.try_to_timestamp(created, F.lit("d MMM yyyy HH:mm:ss z"))
category_count = F.when(
    has_text("categories"), F.size(F.split(F.trim("categories"), r"\s+"))
).otherwise(0)
author_count = F.when(F.col("authors_parsed").isNotNull(), F.size("authors_parsed")).otherwise(0)

bronze.agg(
    F.count("*").alias("records"),
    F.count_distinct(F.when(has_text("id"), F.col("id"))).alias("distinct_nonempty_ids"),
    F.count_if(~has_text("id")).alias("empty_ids"),
    F.count_if(~has_text("title")).alias("empty_titles"),
    F.count_if(~has_text("abstract")).alias("empty_abstracts"),
    F.count_if(~has_text("categories")).alias("empty_categories"),
    F.count_if(has_text("journal-ref")).alias("populated_journal_refs"),
    F.count_if(has_text("doi")).alias("populated_dois"),
    F.count_if(author_count == 0).alias("empty_author_lists"),
    F.sum(author_count).alias("raw_author_positions"),
    F.sum(category_count).alias("raw_category_assignments"),
    F.count_if(submission.isNull()).alias("missing_or_invalid_v1_dates"),
    F.min(submission).alias("earliest_v1"),
    F.max(submission).alias("latest_v1"),
).show(vertical=True, truncate=False)

# COMMAND ----------

by_year = bronze.select(F.year(submission).alias("first_submission_year"))
by_year.groupBy("first_submission_year").count().orderBy(
    F.col("first_submission_year").desc_nulls_last()
).show(15)
