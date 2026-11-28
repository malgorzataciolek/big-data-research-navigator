# Databricks notebook source
# MAGIC %md
# MAGIC # Load arXiv v313 into Bronze
# MAGIC Run the first Python cell on Serverless, enter the same project catalog as
# MAGIC in `00_setup.py`, then run the remaining cells after uploading the three parts.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "", "Project catalog")

# COMMAND ----------

catalog = dbutils.widgets.get("catalog").strip()
if not catalog or "/" in catalog or catalog.lower() == "hive_metastore":
    raise ValueError("Set Project catalog to the catalog used in 00_setup.py.")

catalog_sql = "`" + catalog.replace("`", "``") + "`"
upload_path = f"/Volumes/{catalog}/bronze/raw_files/arxiv/v313"
target_table = f"{catalog_sql}.bronze.raw_arxiv_papers_v313"
expected_records = 3_261_651
part_sizes = {
    "part-01.jsonl": 1_999_999_943,
    "part-02.jsonl": 1_999_997_732,
    "part-03.jsonl": 1_727_488_748,
}
uploaded_parts = {file.name: file for file in dbutils.fs.ls(upload_path)}
for name, expected_size in part_sizes.items():
    if name not in uploaded_parts or uploaded_parts[name].size != expected_size:
        raise ValueError(f"Upload {name} ({expected_size:,} bytes) to {upload_path}.")

files = [uploaded_parts[name].path for name in part_sizes]

# COMMAND ----------

source_schema = """
    id STRING,
    submitter STRING,
    authors STRING,
    title STRING,
    comments STRING,
    `journal-ref` STRING,
    doi STRING,
    `report-no` STRING,
    categories STRING,
    license STRING,
    abstract STRING,
    versions ARRAY<STRUCT<version: STRING, created: STRING>>,
    update_date STRING,
    authors_parsed ARRAY<ARRAY<STRING>>
"""

bronze = (
    spark.read.schema(source_schema)
    .option("mode", "FAILFAST")
    .option("multiLine", "false")
    .json(files)
    .select("*", F.col("_metadata.file_path").alias("_source_file"))
    .withColumn("_dataset_version", F.lit(313))
    .withColumn("_ingested_at", F.current_timestamp())
)
bronze.printSchema()
bronze.select("id", "title", "categories").show(3, truncate=80)

# COMMAND ----------

source_rows = bronze.count()
if source_rows != expected_records:
    raise ValueError(f"Expected {expected_records:,} source records, found {source_rows:,}.")

bronze.write.format("delta").mode("overwrite").saveAsTable(target_table)

stored_rows = spark.table(target_table).count()
if stored_rows != expected_records:
    raise ValueError(f"Expected {expected_records:,} records, found {stored_rows:,} in {target_table}.")

print(f"Verified {stored_rows:,} records in {target_table}")
