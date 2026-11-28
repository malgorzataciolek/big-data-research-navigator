# Databricks notebook source
# MAGIC %md
# MAGIC # Workspace setup check
# MAGIC Run these checks on Databricks serverless compute. They read workspace metadata.

# COMMAND ----------

spark.sql(
    "SELECT current_catalog() AS active_catalog, current_schema() AS active_schema"
).show(truncate=False)

# COMMAND ----------

spark.sql("SHOW CATALOGS").show(n=100, truncate=False)
