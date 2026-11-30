# Databricks notebook source
# MAGIC %md
# MAGIC # Build and validate arXiv Gold
# MAGIC Run the first Python cell on Serverless and set **Project catalog** to the
# MAGIC catalog used in Silver. Run `03_silver_and_quality.py` first, including the
# MAGIC category taxonomy cells.
# MAGIC
# MAGIC Gold reads only Silver, and every Silver table it reads is partitioned by
# MAGIC `first_submission_year`. It writes the three tables the search app uses:
# MAGIC
# MAGIC | Table | Grain | Layout |
# MAGIC | --- | --- | --- |
# MAGIC | `gold.paper_search_documents` | one row per article, with the cleaned text to embed | partitioned by `first_submission_year`, Change Data Feed on |
# MAGIC | `gold.category_yearly_trends` | one row per category and year (gaps filled with 0) | small, unpartitioned |
# MAGIC | `gold.dim_category` | one row per canonical category code | small, unpartitioned |
# MAGIC
# MAGIC **Two modes** (widget **Years to refresh**):
# MAGIC
# MAGIC * **Full** (empty): builds every year. Run it once first.
# MAGIC * **Incremental** (for example `2025`): simulates a new year arriving. Only those
# MAGIC   year partitions of the Silver tables are read. `paper_search_documents` is merged
# MAGIC   only inside those partitions, `category_yearly_trends` replaces only the rows of
# MAGIC   those years (`replaceWhere`), and `dim_category` is recomputed from the small
# MAGIC   stored trend table. When a partial year becomes complete, refresh it together
# MAGIC   with the new year.
# MAGIC
# MAGIC Each table is validated before it is written.

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "", "Project catalog")
dbutils.widgets.text("refresh_years", "", "Years to refresh (empty: all)")

# COMMAND ----------

catalog = dbutils.widgets.get("catalog").strip()
if not catalog or "/" in catalog or catalog.lower() == "hive_metastore":
    raise ValueError("Set Project catalog to the catalog used in 03_silver_and_quality.py.")

catalog_sql = "`" + catalog.replace("`", "``") + "`"
gold_schema = f"{catalog_sql}.gold"
search_target = f"{gold_schema}.paper_search_documents"
trends_target = f"{gold_schema}.category_yearly_trends"
YEAR = "first_submission_year"
spark.conf.set("spark.sql.session.timeZone", "UTC")

refresh_years = sorted({int(year) for year in dbutils.widgets.get("refresh_years").replace(" ", "").split(",") if year})
incremental = bool(refresh_years)
years_sql = ", ".join(str(year) for year in refresh_years)
if incremental and not (spark.catalog.tableExists(search_target) and spark.catalog.tableExists(trends_target)):
    raise ValueError("Incremental mode needs existing Gold tables. Run once with Years to refresh empty.")


def silver(name):
    """A Silver table, limited to the years in scope. The filter is on the partition
    column, so Delta reads only those year partitions."""
    table = spark.table(f"{catalog_sql}.silver.{name}")
    return table.where(F.col(YEAR).isin(refresh_years)) if incremental else table


papers = silver("papers")
silver_authors = silver("paper_authors")
paper_categories = silver("paper_categories")
taxonomy = spark.table(f"{catalog_sql}.silver.category_taxonomy")
print(f"Mode: {'incremental, years ' + years_sql if incremental else 'full, all years'}")

RECENT_YEARS = 3            # trend window: the last 3 complete years vs the 3 before
MIN_RECENT_PAPERS = 30      # fewer listings in the recent window means "inactive"
GROWING_INDEX = 1.2         # recent share of arXiv / prior share at or above this: growing
DECLINING_INDEX = 0.8       # at or below this: declining
AUTHOR_PREVIEW = 10         # author names stored on each search document
MIN_ABSTRACT_CHARS = 50     # shorter cleaned abstracts are not embedded
LEGACY_GROUP = "Unlisted (legacy code)"

# The snapshot end comes from the newest year partition only.
all_papers = spark.table(f"{catalog_sql}.silver.papers")
latest_year = all_papers.agg(F.max(YEAR)).first()[0]
snapshot_date = all_papers.where(F.col(YEAR) == latest_year).agg(F.max("first_submission_date")).first()[0]
last_complete_year = (
    snapshot_date.year if (snapshot_date.month, snapshot_date.day) == (12, 31) else snapshot_date.year - 1
)
recent_start = last_complete_year - RECENT_YEARS + 1
prior_start = recent_start - RECENT_YEARS
print(
    f"Snapshot ends {snapshot_date}. Trend window {recent_start}-{last_complete_year} "
    f"compared with {prior_start}-{recent_start - 1}."
)


def null_if_blank(column):
    cleaned = F.trim(column)
    return F.when(F.length(cleaned) > 0, cleaned)


def clean_text(column):
    return null_if_blank(F.regexp_replace(column, r"\s+", " "))


# Rules applied in order to turn LaTeX-heavy arXiv text into plain text for
# embeddings. Display columns keep the original wording.
EMBEDDING_TEXT_RULES = [
    (r"https?://\S+|www\.\S+", " "),                         # URLs
    (r"\\(?:cite[a-zA-Z]*|ref|eqref|label)\{[^}]*\}", " "),   # citations and references
    (r"\\(?:[`'^\"~=.]|[Hcvukrdt](?=\{))\{?([A-Za-z])\}?", "$1"),  # accents: \'e, \H{o} -> e, o
    (r"\\\\", " "),                                          # LaTeX line breaks
    (r"\\[a-zA-Z]+\{([^{}]*)\}", " $1 "),                    # \emph{x}, \mathrm{x} -> x
    (r"\\([a-zA-Z]+)", " $1 "),                              # \alpha -> alpha
    (r"[{}$~]", " "),                                        # math delimiters and braces
]


def embedding_clean(column):
    text = column
    for pattern, replacement in EMBEDDING_TEXT_RULES:
        text = F.regexp_replace(text, pattern, replacement)
    return clean_text(text)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Categories
# MAGIC Alias codes (for example `cs.NA`) are merged into their canonical code
# MAGIC (`math.NA`). Codes missing from the taxonomy keep their code as the name.
# MAGIC The taxonomy has about 155 rows, so it is broadcast to every worker.

# COMMAND ----------

alias_map = F.broadcast(
    taxonomy.select("category_code", F.coalesce("alias_of", "category_code").alias("canonical_code"))
)


def to_canonical(frame, column="category_code"):
    return (
        frame.join(alias_map.withColumnRenamed("category_code", column), column, "left")
        .withColumn(column, F.coalesce("canonical_code", column))
        .drop("canonical_code")
    )


listings = to_canonical(paper_categories.select("paper_id", YEAR, "category_code")).distinct()
primary = to_canonical(papers.select("paper_id", YEAR, "primary_category_code"), "primary_category_code")

year_totals = papers.groupBy(F.col(YEAR).alias("year")).agg(F.count("*").alias("year_paper_count"))
listing_counts = listings.groupBy("category_code", F.col(YEAR).alias("year")).agg(
    F.count("*").alias("paper_count")
)
primary_counts = primary.groupBy(
    F.col("primary_category_code").alias("category_code"), F.col(YEAR).alias("year")
).agg(F.count("*").alias("primary_paper_count"))

listed = F.broadcast(taxonomy.where(F.col("alias_of").isNull()).select(
    "category_code", "category_full_name", "category_name", "group_name",
    "archive_id", "archive_name", "description", F.lit(True).alias("is_listed"),
))
alias_codes = F.broadcast(taxonomy.where(F.col("alias_of").isNotNull()).groupBy(
    F.col("alias_of").alias("category_code")
).agg(F.array_sort(F.collect_list("category_code")).alias("alias_codes")))


def names_for(codes):
    """Names for category codes: from the taxonomy, or the code itself for legacy codes."""
    return (
        codes.select("category_code").distinct()
        .join(listed, "category_code", "left")
        .join(alias_codes, "category_code", "left")
        .select(
            "category_code",
            F.coalesce("category_full_name", "category_code").alias("category_full_name"),
            F.coalesce("category_name", "category_code").alias("category_name"),
            F.coalesce("group_name", F.lit(LEGACY_GROUP)).alias("group_name"),
            F.coalesce("archive_id", F.split("category_code", r"\.")[0]).alias("archive_id"),
            F.coalesce("archive_name", F.lit(LEGACY_GROUP)).alias("archive_name"),
            "description",
            F.coalesce("alias_codes", F.array().cast("array<string>")).alias("alias_codes"),
            F.coalesce("is_listed", F.lit(False)).alias("is_listed"),
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Category trends
# MAGIC Only the years in scope are computed. In incremental mode, each category's first
# MAGIC year and the previous year's count come from the stored trend table, so older
# MAGIC years are not read from Silver again.

# COMMAND ----------

first_years = listing_counts.groupBy("category_code").agg(F.min("year").alias("first_year"))
if incremental:
    stored_trends = spark.table(trends_target)
    first_years = (
        first_years.unionByName(
            stored_trends.where(F.col("paper_count") > 0)
            .groupBy("category_code").agg(F.min("year").alias("first_year"))
        )
        .groupBy("category_code").agg(F.min("first_year").alias("first_year"))
    )

current_counts = (
    first_years.crossJoin(F.broadcast(year_totals))
    .where(F.col("year") >= F.col("first_year"))
    .join(listing_counts, ["category_code", "year"], "left")
    .join(primary_counts, ["category_code", "year"], "left")
    .fillna(0, ["paper_count", "primary_paper_count"])
)

# Previous-year counts: from this run, plus the stored rows of the other years.
all_counts = current_counts.select("category_code", "year", "paper_count")
if incremental:
    all_counts = all_counts.unionByName(
        stored_trends.where(~F.col("year").isin(refresh_years)).select("category_code", "year", "paper_count")
    )
previous_counts = all_counts.select(
    "category_code",
    (F.col("year") + 1).alias("year"),
    F.col("paper_count").alias("previous_year_paper_count"),
)

category_yearly_trends = (
    current_counts.join(
        names_for(current_counts).select("category_code", "category_full_name", "group_name"), "category_code"
    )
    .join(previous_counts, ["category_code", "year"], "left")
    .fillna(0, ["previous_year_paper_count"])
    .withColumn("share_of_year_papers", F.col("paper_count") / F.col("year_paper_count"))
    .withColumn(
        "yoy_growth",
        F.when(
            F.col("previous_year_paper_count") > 0,
            F.col("paper_count") / F.col("previous_year_paper_count") - 1,
        ),
    )
    .withColumn("is_partial_year", F.col("year") > last_complete_year)
    .select(
        "category_code", "category_full_name", "group_name", "year",
        "paper_count", "primary_paper_count", "year_paper_count", "share_of_year_papers",
        "previous_year_paper_count", "yoy_growth", "is_partial_year",
    )
)


def build_dim_category(trends):
    """Names plus lifetime totals and a trend label, computed from the stored trend
    table (a few thousand rows), so no paper-level data is read. The label compares
    the category's share of all arXiv papers, so overall arXiv growth is removed."""
    in_recent = F.col("year").between(recent_start, last_complete_year)
    in_prior = F.col("year").between(prior_start, recent_start - 1)
    window_totals = trends.select("year", "year_paper_count").distinct().agg(
        F.sum(F.when(in_recent, F.col("year_paper_count"))).alias("recent_total"),
        F.sum(F.when(in_prior, F.col("year_paper_count"))).alias("prior_total"),
    )
    category_stats = (
        trends.groupBy("category_code")
        .agg(
            F.sum("paper_count").alias("total_paper_count"),
            F.sum("primary_paper_count").alias("primary_paper_count"),
            F.min(F.when(F.col("paper_count") > 0, F.col("year"))).alias("first_year"),
            F.max(F.when(F.col("paper_count") > 0, F.col("year"))).alias("last_year"),
            F.sum(F.when(in_recent, F.col("paper_count")).otherwise(0)).alias("recent_paper_count"),
            F.sum(F.when(in_prior, F.col("paper_count")).otherwise(0)).alias("prior_paper_count"),
        )
        .crossJoin(window_totals)
        .withColumn(
            "share_growth_index",
            F.when(
                F.col("prior_paper_count") > 0,
                (F.col("recent_paper_count") / F.col("recent_total"))
                / (F.col("prior_paper_count") / F.col("prior_total")),
            ),
        )
        .withColumn(
            "trend_status",
            F.when(F.col("recent_paper_count") < MIN_RECENT_PAPERS, "inactive")
            .when(F.col("prior_paper_count") == 0, "new")
            .when(F.col("share_growth_index") >= GROWING_INDEX, "growing")
            .when(F.col("share_growth_index") <= DECLINING_INDEX, "declining")
            .otherwise("stable"),
        )
        .drop("recent_total", "prior_total")
    )
    codes = trends.select("category_code").union(listed.select("category_code"))
    return (
        names_for(codes).join(category_stats, "category_code", "left")
        .fillna(0, ["total_paper_count", "primary_paper_count", "recent_paper_count", "prior_paper_count"])
        .withColumn("trend_status", F.coalesce("trend_status", F.lit("inactive")))
        .withColumn("trend_window", F.lit(f"{recent_start}-{last_complete_year} vs {prior_start}-{recent_start - 1}"))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Search documents
# MAGIC `embedding_text` is the exact string to embed: the cleaned title and abstract
# MAGIC with URLs, citations and LaTeX markup removed. Categories are left out so the
# MAGIC vectors describe content only; they stay available as filter columns.
# MAGIC `embedding_text_hash` changes only when that text changes, so the embedding
# MAGIC job skips unchanged rows. Withdrawn papers, very short abstracts and exact
# MAGIC duplicate texts get an `exclusion_reason` and are not embedded. All joins are
# MAGIC on `paper_id` and `first_submission_year`, so they stay inside year partitions.

# COMMAND ----------

names_by_code = F.broadcast(names_for(listings).select("category_code", "category_full_name"))

paper_category_lists = (
    listings.join(names_by_code, "category_code")
    .groupBy("paper_id", YEAR)
    .agg(F.array_sort(F.collect_list(F.struct("category_code", "category_full_name"))).alias("categories"))
)

author_name = F.concat_ws(" ", "given_name", "family_name", "suffix")
author_previews = (
    silver_authors.groupBy("paper_id", YEAR)
    .agg(
        F.count("*").alias("author_count"),
        F.array_sort(F.collect_list(F.struct("author_position", clean_text(author_name).alias("author_name")))).alias("authors"),
    )
    .select(
        "paper_id",
        YEAR,
        "author_count",
        F.slice(
            F.filter(F.transform("authors", lambda a: a["author_name"]), lambda name: name.isNotNull()),
            1,
            AUTHOR_PREVIEW,
        ).alias("author_names_preview"),
    )
)

primary_names = primary.join(
    names_by_code.withColumnRenamed("category_code", "primary_category_code")
    .withColumnRenamed("category_full_name", "primary_category_full_name"),
    "primary_category_code",
    "left",
)

base = (
    papers.select(
        "paper_id",
        clean_text("title").alias("title"),
        clean_text("abstract_original").alias("abstract"),
        "first_submitted_at",
        "first_submission_date",
        YEAR,
        "doi",
        "journal_ref",
        "license",
        clean_text("comments").alias("comments"),
        "version_count",
        "latest_version_at",
    )
    .join(primary_names, ["paper_id", YEAR], "left")
    .join(paper_category_lists, ["paper_id", YEAR], "left")
    .join(author_previews, ["paper_id", YEAR], "left")
)

category_full_names = F.array_union(
    F.array("primary_category_full_name"), F.col("categories.category_full_name")
)
clean_title = embedding_clean("title")
clean_abstract = embedding_clean("abstract")
withdrawn = F.coalesce("abstract", F.lit("")).rlike(
    r"(?i)\b(this|the) (paper|article|manuscript|submission|preprint|work) (has been|was|is) withdrawn"
    r"|withdrawn by the author|^\s*withdrawn\b"
) | F.coalesce("comments", F.lit("")).rlike(r"(?i)\b(paper|article|submission) (has been |is )?withdrawn")

search_columns = [
    "paper_id", "title", "abstract", "primary_category_code", "primary_category_full_name",
    "category_codes", "category_full_names", "author_count", "author_names_preview",
    "first_submitted_at", "first_submission_date", YEAR,
    "latest_version_at", "version_count", "doi", "journal_ref", "license", "comments",
    "abs_url", "pdf_url", "embedding_text", "exclusion_reason", "is_embeddable",
]
first_with_text = Window.partitionBy("embedding_text_hash").orderBy("first_submitted_at", "paper_id")

documents = (
    base.withColumn("category_codes", F.col("categories.category_code"))
    .withColumn("category_full_names", category_full_names)
    .withColumn("abs_url", F.concat(F.lit("https://arxiv.org/abs/"), "paper_id"))
    .withColumn("pdf_url", F.concat(F.lit("https://arxiv.org/pdf/"), "paper_id"))
    .withColumn("clean_abstract", clean_abstract)
    .withColumn("embedding_text", F.concat_ws(". ", clean_title, F.col("clean_abstract")))
    .withColumn("embedding_text_hash", F.sha2("embedding_text", 256))
)

# In incremental mode, a text is also a duplicate when it already exists in
# another year of the stored table. Only the hash column is read.
if incremental:
    hashes_in_other_years = (
        spark.table(search_target)
        .where(~F.col(YEAR).isin(refresh_years))
        .select("embedding_text_hash")
        .distinct()
        .withColumn("text_in_other_year", F.lit(True))
    )
    documents = documents.join(hashes_in_other_years, "embedding_text_hash", "left")
else:
    documents = documents.withColumn("text_in_other_year", F.lit(None).cast("boolean"))

paper_search_documents = (
    documents.withColumn(
        "exclusion_reason",
        F.when(withdrawn, "withdrawn")
        .when(F.coalesce(F.length("clean_abstract"), F.lit(0)) < MIN_ABSTRACT_CHARS, "short_abstract")
        .when(
            (F.row_number().over(first_with_text) > 1) | F.coalesce("text_in_other_year", F.lit(False)),
            "duplicate_text",
        ),
    )
    .withColumn("is_embeddable", F.col("exclusion_reason").isNull())
    .select(*search_columns, "embedding_text_hash")
    .withColumn("embedding_text_chars", F.length("embedding_text"))
    .withColumn("record_hash", F.sha2(F.to_json(F.struct(*search_columns)), 256))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate, then write
# MAGIC The search and trend tables are checked before they are written, so a failed
# MAGIC check leaves the stored tables unchanged.

# COMMAND ----------


def validate(name, frame, keys, bad_rows=None):
    checks = [F.count("*").alias("rows"), F.count_distinct(*keys).alias("unique_keys")]
    checks += [F.count_if(condition).alias(label) for label, condition in (bad_rows or {}).items()]
    metrics = frame.agg(*checks).first().asDict()
    problems = {label: metrics[label] for label in (bad_rows or {}) if metrics[label]}
    if not metrics["rows"] or metrics["unique_keys"] != metrics["rows"] or problems:
        raise ValueError(f"{name} failed validation: {metrics}")
    print(f"{name}: {metrics['rows']:,} rows, complete unique keys")
    return metrics["rows"]


silver_paper_count = papers.count()
expected_rows = {
    "paper_search_documents": validate(
        "paper_search_documents",
        paper_search_documents,
        ["paper_id"],
        {
            "missing_text": F.col("title").isNull() | F.col("abstract").isNull(),
            "empty_embeddable_text": F.col("is_embeddable") & (F.length("embedding_text") == 0),
            "missing_primary": F.col("primary_category_full_name").isNull(),
            "missing_categories": F.coalesce(F.size("category_codes"), F.lit(0)) <= 0,
            "primary_not_listed": ~F.array_contains("category_codes", F.col("primary_category_code")),
        },
    ),
    "category_yearly_trends": validate(
        "category_yearly_trends",
        category_yearly_trends,
        ["category_code", "year"],
        {
            "bad_share": (F.col("share_of_year_papers") < 0) | (F.col("share_of_year_papers") > 1),
            "primary_above_listings": F.col("primary_paper_count") > F.col("paper_count"),
        },
    ),
}
if expected_rows["paper_search_documents"] != silver_paper_count:
    raise ValueError(
        f"paper_search_documents has {expected_rows['paper_search_documents']:,} rows, "
        f"Silver has {silver_paper_count:,} in scope."
    )
print("Gold checks passed before writing.")

# COMMAND ----------

# category_yearly_trends: full mode replaces the table; incremental mode replaces
# only the rows of the refreshed years and keeps the others.
trends_writer = category_yearly_trends.write.format("delta").mode("overwrite")
if incremental:
    trends_writer = trends_writer.option("replaceWhere", f"year IN ({years_sql})")
else:
    trends_writer = trends_writer.option("overwriteSchema", "true")
trends_writer.saveAsTable(trends_target)
print(f"Saved {trends_target}" + (f" for years {years_sql}" if incremental else ""))

# dim_category is recomputed from the stored trend table after every run, because
# a new year changes the totals and the trend window of every category.
dim_category = build_dim_category(spark.table(trends_target))
expected_rows["dim_category"] = validate("dim_category", dim_category, ["category_code"])
dim_category.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{gold_schema}.dim_category"
)
print(f"Saved {gold_schema}.dim_category")

# Partitioned by first_submission_year, so the embedding notebook reads only
# the year it embeds. The table is created once; later runs MERGE instead of
# replacing it, so Change Data Feed records only rows that changed. In
# incremental mode the MERGE matches and deletes only inside the refreshed year
# partitions.
if not spark.catalog.tableExists(search_target):
    paper_search_documents.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).partitionBy(YEAR).saveAsTable(search_target)
    spark.sql(f"ALTER TABLE {search_target} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    print(f"Created {search_target} partitioned by {YEAR} with Change Data Feed")
else:
    year_condition = f"AND target.{YEAR} IN ({years_sql})" if incremental else ""
    paper_search_documents.createOrReplaceTempView("gold_search_updates")
    try:
        spark.sql(f"""
            MERGE INTO {search_target} AS target
            USING gold_search_updates AS source
            ON target.{YEAR} = source.{YEAR}
               AND target.paper_id = source.paper_id
               {year_condition}
            WHEN MATCHED AND target.record_hash <> source.record_hash THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            WHEN NOT MATCHED BY SOURCE {year_condition} THEN DELETE
        """).show()
    finally:
        spark.catalog.dropTempView("gold_search_updates")
    print(f"Merged {search_target}" + (f" for years {years_sql}" if incremental else ""))

# COMMAND ----------

# Row counts after writing. Year-sliced tables are counted only in the years
# this run wrote.
year_columns = {"paper_search_documents": YEAR, "category_yearly_trends": "year"}
for name, rows in expected_rows.items():
    stored = spark.table(f"{gold_schema}.{name}")
    if incremental and name in year_columns:
        stored = stored.where(F.col(year_columns[name]).isin(refresh_years))
    stored_rows = stored.count()
    if stored_rows != rows:
        raise ValueError(f"{name} expected {rows:,} rows after writing, found {stored_rows:,}.")

print("Gold tables saved and row counts verified.")

# Author tables from earlier versions of this notebook are no longer built:
# arXiv has no author IDs, and the app does not use them.
for obsolete in ("paper_authors", "dim_author", "author_yearly_activity", "author_category_activity"):
    spark.sql(f"DROP TABLE IF EXISTS {gold_schema}.{obsolete}")

# COMMAND ----------

written = spark.table(search_target)
if incremental:
    written = written.where(F.col(YEAR).isin(refresh_years))

spark.table(f"{gold_schema}.dim_category").groupBy("trend_status").count().orderBy("trend_status").show()
written.groupBy("exclusion_reason").count().show()
written.select(
    F.percentile_approx("embedding_text_chars", [0.5, 0.95, 0.99]).alias("chars_p50_p95_p99"),
    F.max("embedding_text_chars").alias("chars_max"),
).show(truncate=False)
