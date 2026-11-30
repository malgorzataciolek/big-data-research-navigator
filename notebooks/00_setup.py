# Databricks notebook source
# MAGIC %md
# MAGIC # Workspace setup check
# MAGIC Run the first Python cell on Serverless. Choose a writable Unity Catalog
# MAGIC in the project catalog widget, then run the setup cell below.

# COMMAND ----------

spark.sql(
    "SELECT current_catalog() AS active_catalog, current_schema() AS active_schema"
).show(truncate=False)
spark.sql("SHOW CATALOGS").show(n=100, truncate=False)
dbutils.widgets.text("catalog", "", "Project catalog")

# COMMAND ----------

catalog = dbutils.widgets.get("catalog").strip()
if not catalog or "/" in catalog or catalog.lower() == "hive_metastore":
    raise ValueError("Set Project catalog to a writable Unity Catalog name.")

catalog_sql = "`" + catalog.replace("`", "``") + "`"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_sql}.bronze").show()
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_sql}.silver").show()
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_sql}.gold").show()
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog_sql}.bronze.raw_files").show()
# Holds the saved arXiv taxonomy page (03) and the embedding model cache (05).
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog_sql}.silver.silver_exports").show()

upload_path = f"/Volumes/{catalog}/bronze/raw_files/arxiv/v313"
dbutils.fs.mkdirs(upload_path)
print(f"Upload data/archive.zip to {upload_path}/archive.zip")
