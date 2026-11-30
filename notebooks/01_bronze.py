# Databricks notebook source
# MAGIC %md
# MAGIC # Load arXiv v313 into Bronze
# MAGIC Run the first Python cell on Serverless and enter the catalog used in
# MAGIC `00_setup.py`. Upload `data/archive.zip` before running the remaining cells.
# MAGIC
# MAGIC `bronze.raw_arxiv_papers` is partitioned by `_dataset_version`, one partition per
# MAGIC delivered snapshot (batch). A load replaces only its own batch partition, so
# MAGIC reloading v313 is idempotent and a later snapshot would land next to it.
# MAGIC
# MAGIC The ZIP member is one compressed stream, which cannot be split across Spark
# MAGIC workers, so the driver unpacks it to a staging file first. Spark then reads the
# MAGIC staged JSON Lines in parallel. A production feed would land splittable files
# MAGIC (for example many JSON Lines parts) so this step is distributed too.

# COMMAND ----------

from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "", "Project catalog")

# COMMAND ----------

catalog = dbutils.widgets.get("catalog").strip()
if not catalog or "/" in catalog or catalog.lower() == "hive_metastore":
    raise ValueError("Set Project catalog to the catalog used in 00_setup.py.")

catalog_sql = "`" + catalog.replace("`", "``") + "`"
archive_path = Path(f"/Volumes/{catalog}/bronze/raw_files/arxiv/v313/archive.zip")
target_table = f"{catalog_sql}.bronze.raw_arxiv_papers"
dataset_version = 313
if archive_path.stat().st_size != 1_898_951_069:
    raise ValueError(f"The upload at {archive_path} does not match the v313 archive size.")

article_file = "arxiv-metadata-oai-snapshot.json"
expected_records = 3_261_651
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

# COMMAND ----------

# Stage the original JSON Lines bytes for the duration of this load. Reading the
# full ZIP member verifies its CRC. The archive stays in the raw volume.
with ZipFile(archive_path) as archive, TemporaryDirectory(
    prefix="bronze-", dir=archive_path.parent
) as staging:
    if archive.namelist() != [article_file]:
        raise ValueError("Expected one arXiv JSON Lines member in the ZIP archive.")
    member = archive.getinfo(article_file)
    if (member.file_size, member.CRC) != (5_727_486_423, 0xEE97B98A):
        raise ValueError("The archive member does not match the verified v313 snapshot.")

    staged_file = Path(staging) / article_file
    lines = 0
    with archive.open(member) as source, staged_file.open("wb") as destination:
        for block in iter(lambda: source.read(8 * 1024 * 1024), b""):
            destination.write(block)
            lines += block.count(b"\n")
    if lines != expected_records or staged_file.stat().st_size != member.file_size:
        raise ValueError(f"Expected {expected_records:,} JSON lines, found {lines:,}.")

    bronze = spark.sql(
        """
        SELECT *,
               :archive_path AS _source_file,
               CAST(:dataset_version AS INT) AS _dataset_version,
               current_timestamp() AS _ingested_at
        FROM read_files(
            :file_path,
            format => 'json',
            schema => :source_schema,
            multiLine => false,
            mode => 'FAILFAST',
            schemaEvolutionMode => 'none'
        )
        """,
        args={
            "archive_path": str(archive_path),
            "file_path": str(staged_file),
            "source_schema": source_schema,
            "dataset_version": dataset_version,
        },
    )

    # Replace only this batch's partition; other snapshots stay untouched.
    writer = bronze.write.format("delta").mode("overwrite").partitionBy("_dataset_version")
    if spark.catalog.tableExists(target_table):
        writer = writer.option("replaceWhere", f"_dataset_version = {dataset_version}")
    writer.saveAsTable(target_table)

# COMMAND ----------

stored = spark.table(target_table).where(F.col("_dataset_version") == dataset_version)
stored_rows = stored.count()
if stored_rows != expected_records:
    raise ValueError(f"Expected {expected_records:,} records, found {stored_rows:,} in {target_table}.")

print(f"Verified {stored_rows:,} records in {target_table}")
stored.printSchema()
stored.select("id", "title", "categories").show(5, truncate=80)
