# Databricks notebook source
# MAGIC %md
# MAGIC # Embed arXiv search documents
# MAGIC Embeds `gold.paper_search_documents.embedding_text` (cleaned title and abstract)
# MAGIC with the free `BAAI/bge-small-en-v1.5` model (384 dimensions, quantized ONNX
# MAGIC through `fastembed`), distributed over Spark with a pandas UDF.
# MAGIC
# MAGIC The run fits a **time budget** (default 150 minutes of embedding):
# MAGIC
# MAGIC 1. A calibration batch of the newest papers measures real throughput on this compute.
# MAGIC 2. The rest of the budget runs in **chunks of about 10 minutes**, newest papers
# MAGIC    first. Each chunk is sized from the last measured rate with a 10% margin and
# MAGIC    is validated and saved before the next starts, so a cancel or a compute
# MAGIC    limit loses at most one chunk.
# MAGIC 3. A hard deadline in the UDF ends each chunk after 10 minutes at most and the
# MAGIC    run at the budget. Papers it skips stay in the queue for the next chunk or run.
# MAGIC
# MAGIC To save time, the model reads at most `MAX_CHARS` characters per paper (the title
# MAGIC and the start of the abstract, cut at a word boundary), and texts are batched
# MAGIC by length so little work is spent on padding.
# MAGIC
# MAGIC The run is **incremental and resumable**: papers that already have a vector for
# MAGIC their current text are never embedded again. Run the install cell first.

# COMMAND ----------

%pip install fastembed==0.5.1

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Project catalog")
dbutils.widgets.text("archives", "cs", "Primary archives")
dbutils.widgets.text("years", "3", "Most recent years")
dbutils.widgets.text("budget_minutes", "150", "Embedding time budget (minutes)")

# COMMAND ----------

import os
import time
from typing import Iterator

import pandas as pd
from fastembed import TextEmbedding
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, FloatType

catalog = dbutils.widgets.get("catalog").strip()
if not catalog or "/" in catalog or catalog.lower() == "hive_metastore":
    raise ValueError("Set Project catalog to the catalog used in 04_gold.py.")
archives = [code.strip() for code in dbutils.widgets.get("archives").split(",") if code.strip()]
years = int(dbutils.widgets.get("years"))
budget_minutes = float(dbutils.widgets.get("budget_minutes"))
if not archives or years < 1 or budget_minutes < 5:
    raise ValueError("Set at least one archive, years >= 1 and a budget of at least 5 minutes.")

catalog_sql = "`" + catalog.replace("`", "``") + "`"
gold_schema = f"{catalog_sql}.gold"
target = f"{gold_schema}.paper_embeddings"
staging = f"{gold_schema}.paper_embeddings_batch"

MODEL_NAME = "BAAI/bge-small-en-v1.5"
EMBEDDING_DIM = 384
MAX_CHARS = 1_200            # about 250-300 tokens: the title and the start of the abstract
CALIBRATION_PAPERS = 3_000   # first batch, used to measure throughput
CHUNK_MINUTES = 10           # each chunk is saved after at most this long
SAFETY_MARGIN = 0.9          # size each chunk for 90% of its time
PARTITIONS = 64              # embedding tasks; Spark runs as many at once as there are cores
ENCODE_BATCH = 64            # texts per ONNX call; similar lengths after sorting

try:
    spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "512")
except Exception:
    pass  # not settable on every compute type; the default also works

search = spark.table(f"{gold_schema}.paper_search_documents")
latest_year = search.agg(F.max("first_submission_year")).first()[0]
from_year = latest_year - years + 1

# Cut long texts at the last word boundary before MAX_CHARS.
head = F.substring("embedding_text", 1, MAX_CHARS)
head_at_word = F.regexp_extract(head, r"^(.*)\s", 1)
model_input = F.when(F.length("embedding_text") <= MAX_CHARS, F.col("embedding_text")).otherwise(
    F.when(F.length(head_at_word) > 0, head_at_word).otherwise(head)
)

candidates = search.where(
    F.col("is_embeddable")
    & (F.col("first_submission_year") >= from_year)
    & F.split("primary_category_code", r"\.")[0].isin(archives)
).select(
    "paper_id",
    "title",
    "primary_category_code",
    "category_codes",
    "first_submission_year",
    "embedding_text_hash",
    model_input.alias("model_input"),
)

candidate_count = candidates.count()
print(f"Scope: primary archive in {archives}, years {from_year}-{latest_year}: {candidate_count:,} papers.")
candidates.groupBy("first_submission_year").count().orderBy("first_submission_year").show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Token coverage
# MAGIC Counts tokens of the model input on a sample with the model's own tokenizer.

# COMMAND ----------

from tokenizers import Tokenizer

tokenizer = Tokenizer.from_pretrained(MODEL_NAME)
tokenizer.no_truncation()

sample_size = 5_000
sample = (
    candidates.sample(fraction=min(1.0, 1.5 * sample_size / max(candidate_count, 1)), seed=313)
    .limit(sample_size)
    .select("model_input")
    .toPandas()["model_input"]
    .tolist()
)
token_counts = pd.Series([len(encoding.ids) for encoding in tokenizer.encode_batch(sample)])
print(
    f"Model input tokens on {len(token_counts):,} sampled papers: median {token_counts.median():.0f}, "
    f"p95 {token_counts.quantile(0.95):.0f}, max {token_counts.max()}."
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Embed within the budget

# COMMAND ----------

# The Spark workers cannot download the model, but the driver can. Stage the
# model once in a Unity Catalog volume and load it offline in the UDF.
model_cache = f"/Volumes/{catalog}/silver/silver_exports/fastembed_cache"
model_snapshot = "models--qdrant--bge-small-en-v1.5-onnx-q"
if not os.path.isdir(os.path.join(model_cache, model_snapshot)):
    TextEmbedding(MODEL_NAME, threads=1, cache_dir=model_cache)
    print(f"Staged {MODEL_NAME} in {model_cache}")


def make_embedder(deadline):
    @F.pandas_udf(ArrayType(FloatType()))
    def embed_passages(texts: Iterator[pd.Series]) -> Iterator[pd.Series]:
        import time

        from fastembed import TextEmbedding

        model = None
        for chunk in texts:
            # Past the deadline, return NULL quickly; those papers stay queued.
            if time.time() > deadline:
                yield pd.Series([None] * len(chunk), dtype=object)
                continue
            if model is None:
                # One ONNX thread per Spark task, so tasks use separate cores.
                model = TextEmbedding(MODEL_NAME, threads=1, cache_dir=model_cache, local_files_only=True)
            vectors = model.embed(chunk.tolist(), batch_size=ENCODE_BATCH)
            yield pd.Series([vector.astype("float32").tolist() for vector in vectors])

    return embed_passages


def todo():
    if not spark.catalog.tableExists(target):
        return candidates
    done = spark.table(target).where(F.col("model_name") == MODEL_NAME).select(
        "paper_id", "embedding_text_hash"
    )
    return candidates.join(done, ["paper_id", "embedding_text_hash"], "left_anti")


def embed_and_merge(papers, limit, deadline):
    """Embeds the newest `limit` papers still to do, validates them and merges them."""
    started = time.time()
    (
        papers.orderBy(F.desc("first_submission_year"), F.desc("paper_id"))
        .limit(limit)
        .repartition(PARTITIONS)
        .sortWithinPartitions(F.length("model_input"))
        .withColumn("embedding", make_embedder(deadline)("model_input"))
        .withColumn("model_name", F.lit(MODEL_NAME))
        .withColumn("embedding_dim", F.lit(EMBEDDING_DIM))
        .withColumn("embedded_at", F.current_timestamp())
        .drop("model_input")
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(staging)
    )
    elapsed = time.time() - started

    checks = spark.table(staging).agg(
        F.count("*").alias("rows"),
        F.count_distinct("paper_id").alias("unique_ids"),
        F.count_if(F.col("embedding").isNotNull()).alias("embedded"),
        F.count_if(F.col("embedding").isNotNull() & (F.size("embedding") != EMBEDDING_DIM)).alias("wrong_size"),
        F.count_if(F.exists("embedding", lambda value: F.isnan(value))).alias("nan_vectors"),
    ).first()
    if checks.rows != checks.unique_ids or checks.wrong_size or checks.nan_vectors:
        raise ValueError(f"Embedding batch failed validation: {checks.asDict()}")

    embedded = spark.table(staging).where(F.col("embedding").isNotNull())
    if not spark.catalog.tableExists(target):
        embedded.write.format("delta").saveAsTable(target)
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    elif checks.embedded:
        embedded.createOrReplaceTempView("embedding_updates")
        try:
            spark.sql(f"""
                MERGE INTO {target} AS target
                USING embedding_updates AS source
                ON target.paper_id = source.paper_id
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)
        finally:
            spark.catalog.dropTempView("embedding_updates")
    spark.sql(f"DROP TABLE IF EXISTS {staging}")

    skipped = checks.rows - checks.embedded
    print(
        f"Saved {checks.embedded:,} papers embedded in {elapsed / 60:.1f} min"
        + (f"; {skipped:,} skipped at the deadline stay queued." if skipped else ".")
    )
    return checks.embedded, checks.rows, elapsed


run_started = time.time()
deadline = run_started + budget_minutes * 60

calibrated, _, calibration_seconds = embed_and_merge(todo(), CALIBRATION_PAPERS, deadline)
rate = calibrated / calibration_seconds if calibrated else 0
queued = todo().count()
print(
    f"Calibration: {rate:,.1f} papers per second. {queued:,} papers still to embed"
    + (f", about {queued / rate / 60:.0f} min at this rate." if rate else ".")
)

# Chunks of about CHUNK_MINUTES, newest papers first. Each chunk is saved before
# the next starts, so a cancel or a compute limit loses at most one chunk. The
# rate is re-measured after every chunk, so the next chunk size adapts.
chunk = 0
while rate and queued:
    remaining_seconds = deadline - time.time()
    if remaining_seconds < 60:
        break
    chunk_seconds = min(CHUNK_MINUTES * 60, remaining_seconds)
    size = int(rate * chunk_seconds * SAFETY_MARGIN)
    if size < 1:
        break
    chunk += 1
    print(f"Chunk {chunk}: up to {size:,} papers, saved after at most {chunk_seconds / 60:.0f} min.")
    embedded, selected, elapsed = embed_and_merge(todo(), size, time.time() + chunk_seconds)
    if not embedded:
        break
    rate = embedded / elapsed
    queued = max(queued - embedded, 0) if selected == size else 0
    print(
        f"  {(time.time() - run_started) / 60:.0f} of {budget_minutes:.0f} min used, "
        f"{rate:,.1f} papers per second, about {queued:,} papers left in scope."
    )

# COMMAND ----------

stored = spark.table(target).where(F.col("model_name") == MODEL_NAME)
remaining = todo().count()
print(
    f"Run took {(time.time() - run_started) / 60:.0f} min. {target}: {stored.count():,} vectors; "
    f"{remaining:,} papers in scope still without a vector"
    + (" - the next run continues with them." if remaining else ".")
)
stored.groupBy("first_submission_year").count().orderBy("first_submission_year").show()
