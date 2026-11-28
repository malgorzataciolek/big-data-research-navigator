# Databricks notebook source
# MAGIC %md
# MAGIC # Load arXiv v313 into Bronze
# MAGIC Run the first Python cell on Serverless and enter the catalog used in
# MAGIC `00_setup.py`. Upload `data/archive.zip` before running the remaining cells.

# COMMAND ----------

from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

dbutils.widgets.text("catalog", "", "Project catalog")

# COMMAND ----------

catalog = dbutils.widgets.get("catalog").strip()
if not catalog or "/" in catalog or catalog.lower() == "hive_metastore":
    raise ValueError("Set Project catalog to the catalog used in 00_setup.py.")

catalog_sql = "`" + catalog.replace("`", "``") + "`"
archive_path = Path(f"/Volumes/{catalog}/bronze/raw_files/arxiv/v313/archive.zip")
target_table = f"{catalog_sql}.bronze.raw_arxiv_papers_v313"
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
               313 AS _dataset_version,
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
        },
    )

    bronze.createOrReplaceTempView("arxiv_v313_input")
    try:
        spark.sql(f"""
            CREATE OR REPLACE TABLE {target_table}
            USING DELTA AS SELECT * FROM arxiv_v313_input
        """).show()
    finally:
        spark.catalog.dropTempView("arxiv_v313_input")

# COMMAND ----------

stored = spark.table(target_table)
stored_rows = stored.count()
if stored_rows != expected_records:
    raise ValueError(f"Expected {expected_records:,} records, found {stored_rows:,} in {target_table}.")

print(f"Verified {stored_rows:,} records in {target_table}")
stored.printSchema()
stored.select("id", "title", "categories").show(5, truncate=80)
