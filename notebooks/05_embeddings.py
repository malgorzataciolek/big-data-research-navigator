# Databricks notebook source
# MAGIC %md
# MAGIC # Embed one year of arXiv search documents
# MAGIC Embeds `gold.paper_search_documents.embedding_text` (cleaned title and abstract)
# MAGIC with the free `BAAI/bge-small-en-v1.5` model (384 dimensions, quantized ONNX
# MAGIC through `fastembed`), distributed over Spark with a pandas UDF.
# MAGIC
# MAGIC **One year partition per run.** `gold.paper_search_documents` and
# MAGIC `gold.paper_embeddings` are both partitioned by `first_submission_year`, so the run
# MAGIC reads and writes only the year it embeds (default: the newest). All categories
# MAGIC are embedded unless **Primary archives** lists some.
# MAGIC
# MAGIC 1. **Queue:** the papers of that year without a vector for their current text are
# MAGIC    found once per run and written to `gold.paper_embedding_queue`. Each paper gets
# MAGIC    a **hash bucket** (`xxhash64(paper_id)` modulo 1,024), computed on every worker
# MAGIC    independently, so no step needs a global sort or a single task.
# MAGIC 2. **Time check:** the queue size is compared with the budget, using the speed
# MAGIC    stored in `gold.embedding_runs` by earlier runs, then the calibration chunk.
# MAGIC 3. **Calibration:** the first buckets (about 3,000 papers) measure throughput.
# MAGIC 4. **Chunks of about 10 minutes:** each chunk is the next range of buckets,
# MAGIC    validated and merged into the year's partition before the next starts, so a
# MAGIC    cancel or a compute limit loses at most one chunk. A hard deadline ends each
# MAGIC    chunk after 10 minutes and the run at the budget; skipped papers are queued
# MAGIC    again next run. Each chunk is logged in `gold.embedding_runs`.
# MAGIC
# MAGIC To save time, the model reads at most `MAX_CHARS` characters per paper (the title
# MAGIC and the start of the abstract, cut at a word boundary), and texts are batched
# MAGIC by length so little work is spent on padding. Run the install cell first.

# COMMAND ----------

%pip install fastembed==0.5.1

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Project catalog")
dbutils.widgets.text("year", "", "Year to embed (empty: newest)")
dbutils.widgets.text("archives", "", "Primary archives (empty: all)")
dbutils.widgets.text("budget_minutes", "150", "Embedding time budget (minutes)")

# COMMAND ----------

import math
import os
import time
import uuid
from typing import Iterator

import pandas as pd
from fastembed import TextEmbedding
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, FloatType

catalog = dbutils.widgets.get("catalog").strip()
if not catalog or "/" in catalog or catalog.lower() == "hive_metastore":
    raise ValueError("Set Project catalog to the catalog used in 04_gold.py.")
archives = [code.strip() for code in dbutils.widgets.get("archives").split(",") if code.strip()]
budget_minutes = float(dbutils.widgets.get("budget_minutes"))
if budget_minutes < 5:
    raise ValueError("Set a budget of at least 5 minutes.")

catalog_sql = "`" + catalog.replace("`", "``") + "`"
gold_schema = f"{catalog_sql}.gold"
search_table = f"{gold_schema}.paper_search_documents"
target = f"{gold_schema}.paper_embeddings"
queue_table = f"{gold_schema}.paper_embedding_queue"
staging = f"{gold_schema}.paper_embeddings_batch"
runs_table = f"{gold_schema}.embedding_runs"

MODEL_NAME = "BAAI/bge-small-en-v1.5"
EMBEDDING_DIM = 384
YEAR = "first_submission_year"
MAX_CHARS = 1_200            # about 250-300 tokens: the title and the start of the abstract
BUCKETS = 1_024              # hash buckets per queue; a chunk is a range of buckets
CALIBRATION_PAPERS = 3_000   # size of the first chunk, used to measure throughput
CHUNK_MINUTES = 10           # each chunk is saved after at most this long
SAFETY_MARGIN = 0.9          # size each chunk for 90% of its time
PARTITIONS = 64              # embedding tasks; Spark runs as many at once as there are cores
ENCODE_BATCH = 64            # texts per ONNX call; similar lengths after sorting
run_id = str(uuid.uuid4())

try:
    spark.conf.set("spark.sql.execution.arrow.maxRecordsPerBatch", "512")
except Exception:
    pass  # not settable on every compute type; the default also works


def partition_columns(table):
    return list(spark.sql(f"DESCRIBE DETAIL {table}").first()["partitionColumns"])


if partition_columns(search_table) != [YEAR]:
    raise ValueError(f"{search_table} is not partitioned by year. Run 04_gold.py first.")

# Vectors from earlier runs may sit in an unpartitioned table. Rewrite it once
# partitioned by year; stored vectors are kept and nothing is re-embedded.
if spark.catalog.tableExists(target) and partition_columns(target) != [YEAR]:
    spark.table(target).write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy(
        YEAR
    ).saveAsTable(target)
    spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    print(f"Rewrote {target} partitioned by year")

search = spark.table(search_table)
year_widget = dbutils.widgets.get("year").strip()
year = int(year_widget) if year_widget else search.agg(F.max(YEAR)).first()[0]

# The year filter is on the partition column, so only that year's files are read.
year_documents = search.where(F.col(YEAR) == year)
if archives:
    year_documents = year_documents.where(F.split("primary_category_code", r"\.")[0].isin(archives))

# Cut long texts at the last word boundary before MAX_CHARS.
head = F.substring("embedding_text", 1, MAX_CHARS)
head_at_word = F.regexp_extract(head, r"^(.*)\s", 1)
model_input = F.when(F.length("embedding_text") <= MAX_CHARS, F.col("embedding_text")).otherwise(
    F.when(F.length(head_at_word) > 0, head_at_word).otherwise(head)
)

candidates = year_documents.where("is_embeddable").select(
    "paper_id",
    "title",
    "primary_category_code",
    "category_codes",
    YEAR,
    "embedding_text_hash",
    model_input.alias("model_input"),
)


def still_to_embed():
    """Papers of this year without a vector for their current text. Reads one
    partition of each table."""
    if not spark.catalog.tableExists(target):
        return candidates
    done = spark.table(target).where(
        (F.col(YEAR) == year) & (F.col("model_name") == MODEL_NAME)
    ).select("paper_id", "embedding_text_hash")
    return candidates.join(done, ["paper_id", "embedding_text_hash"], "left_anti")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Queue and time check

# COMMAND ----------

(
    still_to_embed()
    .withColumn("bucket", F.pmod(F.xxhash64("paper_id"), F.lit(BUCKETS)).cast("int"))
    .write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(queue_table)
)
queue = spark.table(queue_table)
queue_size = queue.count()
papers_per_bucket = queue_size / BUCKETS

summary = year_documents.agg(
    F.count("*").alias("papers"), F.count_if("is_embeddable").alias("embeddable")
).first()
print(
    f"Year {year}, {'archives ' + ', '.join(archives) if archives else 'all categories'}: "
    f"{summary.papers:,} papers, {summary.embeddable:,} embeddable, {queue_size:,} still to embed."
)
year_documents.groupBy(F.split("primary_category_code", r"\.")[0].alias("archive")).agg(
    F.count_if("is_embeddable").alias("embeddable")
).orderBy(F.desc("embeddable")).show(50)


def measured_rate():
    """Papers per second over the last 20 logged chunks (embedding and saving)."""
    if not spark.catalog.tableExists(runs_table):
        return None
    recent = spark.table(runs_table).orderBy(F.desc("finished_at")).limit(20).agg(
        F.sum("papers").alias("papers"), F.sum("seconds").alias("seconds")
    ).first()
    return recent.papers / recent.seconds if recent.seconds else None


def time_check(rate, source):
    minutes = queue_size / rate / 60
    if minutes <= budget_minutes:
        verdict = f"FITS: about {minutes:.0f} of {budget_minutes:.0f} min."
    else:
        verdict = (
            f"DOES NOT FIT: about {minutes:.0f} min, {minutes / budget_minutes:.1f}x the budget. "
            f"This run embeds about {queue_size * budget_minutes / minutes:,.0f} papers; "
            f"rerun about {math.ceil(minutes / budget_minutes)} times, or narrow Primary archives."
        )
    print(f"Time check ({source}, {rate:,.1f} papers/s): {verdict}")


earlier_rate = measured_rate()
if queue_size and earlier_rate:
    time_check(earlier_rate, "speed of earlier runs")
elif queue_size:
    print("Time check: no earlier runs logged; the calibration chunk below gives the estimate.")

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
    queue.sample(fraction=min(1.0, 1.5 * sample_size / max(queue_size, 1)), seed=313)
    .limit(sample_size)
    .select("model_input")
    .toPandas()["model_input"]
    .tolist()
)
if sample:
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
            # Past the deadline, return NULL quickly; those papers are queued next run.
            if time.time() > deadline:
                yield pd.Series([None] * len(chunk), dtype=object)
                continue
            if model is None:
                # One ONNX thread per Spark task, so tasks use separate cores.
                model = TextEmbedding(MODEL_NAME, threads=1, cache_dir=model_cache, local_files_only=True)
            vectors = model.embed(chunk.tolist(), batch_size=ENCODE_BATCH)
            yield pd.Series([vector.astype("float32").tolist() for vector in vectors])

    return embed_passages


def log_chunk(chunk_number, papers, seconds):
    spark.createDataFrame(
        [(run_id, year, chunk_number, papers, float(seconds))],
        "run_id STRING, year INT, chunk INT, papers BIGINT, seconds DOUBLE",
    ).withColumn("finished_at", F.current_timestamp()).write.format("delta").mode("append").saveAsTable(runs_table)


def embed_and_merge(chunk_number, first_bucket, bucket_count, deadline):
    """Embeds buckets [first_bucket, first_bucket + bucket_count), validates them,
    merges them into the year's partition and logs the chunk."""
    started = time.time()
    (
        queue.where(F.col("bucket").between(first_bucket, first_bucket + bucket_count - 1))
        .drop("bucket")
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

    checks = spark.table(staging).agg(
        F.count("*").alias("rows"),
        F.count_distinct("paper_id").alias("unique_ids"),
        F.count_if(F.col("embedding").isNotNull()).alias("embedded"),
        F.count_if(F.col("embedding").isNotNull() & (F.size("embedding") != EMBEDDING_DIM)).alias("wrong_size"),
        F.count_if(F.exists("embedding", lambda value: F.isnan(value))).alias("nan_vectors"),
    ).first()
    if checks.rows != checks.unique_ids or checks.wrong_size or checks.nan_vectors:
        raise ValueError(f"Embedding chunk failed validation: {checks.asDict()}")

    embedded = spark.table(staging).where(F.col("embedding").isNotNull())
    if not spark.catalog.tableExists(target):
        embedded.write.format("delta").partitionBy(YEAR).saveAsTable(target)
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    elif checks.embedded:
        embedded.createOrReplaceTempView("embedding_updates")
        try:
            # The year condition limits the merge to one partition of the target.
            spark.sql(f"""
                MERGE INTO {target} AS target
                USING embedding_updates AS source
                ON target.{YEAR} = {year}
                   AND target.{YEAR} = source.{YEAR}
                   AND target.paper_id = source.paper_id
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)
        finally:
            spark.catalog.dropTempView("embedding_updates")
    spark.sql(f"DROP TABLE IF EXISTS {staging}")

    elapsed = time.time() - started  # embedding, checks and saving
    if checks.embedded:
        log_chunk(chunk_number, checks.embedded, elapsed)
    skipped = checks.rows - checks.embedded
    print(
        f"Chunk {chunk_number}: saved {checks.embedded:,} papers in {elapsed / 60:.1f} min"
        + (f"; {skipped:,} skipped at the deadline are queued next run." if skipped else ".")
    )
    return checks.embedded, elapsed


run_started = time.time()
deadline = run_started + budget_minutes * 60
next_bucket, chunk, embedded_total, rate = 0, 0, 0, 0

if queue_size:
    chunk = 1
    calibration_buckets = max(1, math.ceil(CALIBRATION_PAPERS / papers_per_bucket))
    calibrated, seconds = embed_and_merge(chunk, next_bucket, calibration_buckets, deadline)
    next_bucket += calibration_buckets
    embedded_total += calibrated
    rate = calibrated / seconds if calibrated else 0
    if rate:
        time_check(rate, "calibration chunk")

# Chunks of about CHUNK_MINUTES. Each chunk is saved before the next starts, so a
# cancel or a compute limit loses at most one chunk. The rate is re-measured
# after every chunk, so the next chunk size adapts.
while rate and next_bucket < BUCKETS:
    remaining_seconds = deadline - time.time()
    if remaining_seconds < 60:
        break
    chunk_seconds = min(CHUNK_MINUTES * 60, remaining_seconds)
    bucket_count = max(1, int(rate * chunk_seconds * SAFETY_MARGIN / papers_per_bucket))
    chunk += 1
    print(f"Chunk {chunk}: buckets {next_bucket}-{min(next_bucket + bucket_count, BUCKETS) - 1} of {BUCKETS}.")
    embedded, seconds = embed_and_merge(chunk, next_bucket, bucket_count, time.time() + chunk_seconds)
    next_bucket += bucket_count
    embedded_total += embedded
    if not embedded:
        break
    rate = embedded / seconds
    print(
        f"  {(time.time() - run_started) / 60:.0f} of {budget_minutes:.0f} min used, {rate:,.1f} papers/s, "
        f"{max(BUCKETS - next_bucket, 0)} of {BUCKETS} buckets not started."
    )

# COMMAND ----------

# One exact check per run, limited to this year's partition of each table.
remaining = still_to_embed().count()
spark.sql(f"DROP TABLE IF EXISTS {queue_table}")
stored_this_year = spark.table(target).where((F.col(YEAR) == year) & (F.col("model_name") == MODEL_NAME)).count()
print(
    f"Run took {(time.time() - run_started) / 60:.0f} min and embedded {embedded_total:,} papers. "
    f"Year {year}: {stored_this_year:,} vectors stored, {remaining:,} papers still without a vector"
    + (" - the next run continues with them." if remaining else ".")
)
spark.table(runs_table).groupBy("year").agg(
    F.sum("papers").alias("papers_embedded"), F.round(F.sum("seconds") / 60, 1).alias("minutes")
).orderBy("year").show()
