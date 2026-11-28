# Databricks notebook source
# MAGIC %md
# MAGIC # Build and validate arXiv Silver
# MAGIC Run the first Python cell on Serverless and set **Project catalog** to the
# MAGIC catalog used in Bronze. Run the remaining cells in order. The save cell
# MAGIC replaces the three Silver tables for the validated v313 snapshot.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "", "Project catalog")

# COMMAND ----------

catalog = dbutils.widgets.get("catalog").strip()
if not catalog or "/" in catalog or catalog.lower() == "hive_metastore":
    raise ValueError("Set Project catalog to the catalog used in 01_bronze.py.")

catalog_sql = "`" + catalog.replace("`", "``") + "`"
silver_schema = f"{catalog_sql}.silver"
bronze = spark.table(f"{catalog_sql}.bronze.raw_arxiv_papers_v313")
spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

def null_if_blank(column):
    cleaned = F.trim(column)
    return F.when(F.length(cleaned) > 0, cleaned)


v1_versions = F.filter("versions", lambda item: item["version"] == "v1")
v1 = F.try_element_at(v1_versions, F.lit(1))
created = F.regexp_replace(v1["created"], r"^[A-Za-z]{3},\s*", "")
categories = F.filter(F.split("categories", r"\s+"), lambda code: F.length(code) > 0)

source = bronze.select(
    F.col("id").alias("paper_id"),
    null_if_blank("title").alias("title"),
    F.col("abstract").alias("abstract_original"),
    F.try_to_timestamp(created, F.lit("d MMM yyyy HH:mm:ss z")).alias("first_submitted_at"),
    F.expr("try_cast(update_date AS DATE)").alias("metadata_updated_on"),
    null_if_blank("doi").alias("doi"),
    null_if_blank("journal-ref").alias("journal_ref"),
    F.col("_dataset_version").alias("dataset_version"),
    "authors_parsed",
    categories.alias("raw_categories"),
    F.array_distinct(categories).alias("category_codes"),
)

source_metrics = source.agg(
    F.count("*").alias("papers"),
    F.count_distinct("paper_id").alias("distinct_ids"),
    F.count_if(
        null_if_blank("paper_id").isNull()
        | F.col("title").isNull()
        | null_if_blank("abstract_original").isNull()
        | F.col("first_submitted_at").isNull()
    ).alias("incomplete_papers"),
    F.count_if(~F.col("dataset_version").eqNullSafe(313)).alias("wrong_version"),
    F.count_if(F.coalesce(F.size("authors_parsed"), F.lit(0)) <= 0).alias("missing_author_lists"),
    F.count_if(F.coalesce(F.size("category_codes"), F.lit(0)) <= 0).alias("missing_category_lists"),
    F.sum(F.size("authors_parsed")).alias("author_positions"),
    F.sum(F.size("raw_categories")).alias("raw_category_assignments"),
    F.sum(F.size("category_codes")).alias("category_pairs"),
).first().asDict()

expected = {
    "papers": 3_261_651,
    "distinct_ids": 3_261_651,
    "incomplete_papers": 0,
    "wrong_version": 0,
    "missing_author_lists": 0,
    "missing_category_lists": 0,
    "author_positions": 15_563_712,
    "raw_category_assignments": 5_662_455,
}
for check, expected_value in expected.items():
    actual = source_metrics[check]
    if actual != expected_value:
        raise ValueError(f"Bronze check {check} failed. Expected {expected_value}, found {actual}.")

duplicate_categories = source_metrics["raw_category_assignments"] - source_metrics["category_pairs"]
print(f"Bronze v313 validated. Repeated category assignments to remove: {duplicate_categories:,}")

# COMMAND ----------

papers = source.select(
    "paper_id",
    "title",
    "abstract_original",
    "first_submitted_at",
    F.to_date("first_submitted_at").alias("first_submission_date"),
    F.year("first_submitted_at").alias("first_submission_year"),
    "metadata_updated_on",
    "doi",
    "journal_ref",
    "dataset_version",
)

author_positions = source.select(
    "paper_id", F.posexplode("authors_parsed").alias("position", "source_author_parts")
)
paper_authors = author_positions.select(
    "paper_id",
    (F.col("position") + 1).alias("author_position"),
    null_if_blank(F.try_element_at("source_author_parts", F.lit(1))).alias("family_name"),
    null_if_blank(F.try_element_at("source_author_parts", F.lit(2))).alias("given_name"),
    null_if_blank(F.try_element_at("source_author_parts", F.lit(3))).alias("suffix"),
    "source_author_parts",
)

paper_categories = source.select("paper_id", F.explode("category_codes").alias("category_code"))

tables = {
    "papers": (papers, source_metrics["papers"], ("paper_id",)),
    "paper_authors": (paper_authors, source_metrics["author_positions"], ("paper_id", "author_position")),
    "paper_categories": (paper_categories, source_metrics["category_pairs"], ("paper_id", "category_code")),
}

# COMMAND ----------

for name, (frame, _, _) in tables.items():
    target = f"{silver_schema}.{name}"
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
    print(f"Saved {target}")

# COMMAND ----------

stored = {}
for name, (_, expected_rows, keys) in tables.items():
    stored[name] = spark.table(f"{silver_schema}.{name}")
    metrics = stored[name].agg(
        F.count("*").alias("rows"), F.count_distinct(*keys).alias("unique_complete_keys")
    ).first()
    if metrics.rows != expected_rows or metrics.unique_complete_keys != expected_rows:
        raise ValueError(
            f"{name} expected {expected_rows:,} rows and complete unique keys. "
            f"Found {metrics.rows:,} rows and {metrics.unique_complete_keys:,} keys."
        )
    print(f"{name}: {metrics.rows:,} rows and complete unique keys")

related_ids = stored["paper_authors"].select("paper_id").unionByName(
    stored["paper_categories"].select("paper_id")
)
orphans = related_ids.join(stored["papers"].select("paper_id"), "paper_id", "left_anti")
if orphans.limit(1).count():
    raise ValueError("A Silver author or category has no matching paper_id in silver.papers.")

print("Silver quality checks passed. Every author and category has a matching paper.")
