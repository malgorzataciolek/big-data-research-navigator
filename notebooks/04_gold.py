# Databricks notebook source
# MAGIC %md
# MAGIC # Build and validate arXiv Gold
# MAGIC Run the first Python cell on Serverless and set **Project catalog** to the
# MAGIC catalog used in Silver. Run `03_silver_and_quality.py` first, including the
# MAGIC category taxonomy cells. Gold serves two uses:
# MAGIC
# MAGIC * **Search:** `gold.paper_search_documents` holds one row per article with the
# MAGIC   text to embed (title, categories, abstract). It is updated with `MERGE` and has
# MAGIC   Change Data Feed on, so a vector index can sync only changed rows.
# MAGIC * **Charts:** category and author dimensions plus pre-aggregated activity tables.
# MAGIC
# MAGIC | Table | Grain |
# MAGIC | --- | --- |
# MAGIC | `gold.paper_search_documents` | one row per article |
# MAGIC | `gold.dim_category` | one row per canonical category code |
# MAGIC | `gold.category_yearly_trends` | one row per category and year (gaps filled with 0) |
# MAGIC | `gold.paper_authors` | one row per author position, with a normalised `author_key` |
# MAGIC | `gold.dim_author` | one row per `author_key` |
# MAGIC | `gold.author_yearly_activity` | one row per author and year |
# MAGIC | `gold.author_category_activity` | one row per author and category |
# MAGIC
# MAGIC Every table is validated before anything is written.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

dbutils.widgets.text("catalog", "", "Project catalog")

# COMMAND ----------

catalog = dbutils.widgets.get("catalog").strip()
if not catalog or "/" in catalog or catalog.lower() == "hive_metastore":
    raise ValueError("Set Project catalog to the catalog used in 03_silver_and_quality.py.")

catalog_sql = "`" + catalog.replace("`", "``") + "`"
gold_schema = f"{catalog_sql}.gold"
spark.conf.set("spark.sql.session.timeZone", "UTC")

bronze = spark.table(f"{catalog_sql}.bronze.raw_arxiv_papers_v313")
papers = spark.table(f"{catalog_sql}.silver.papers")
silver_authors = spark.table(f"{catalog_sql}.silver.paper_authors")
paper_categories = spark.table(f"{catalog_sql}.silver.paper_categories")
taxonomy = spark.table(f"{catalog_sql}.silver.category_taxonomy")

RECENT_YEARS = 3            # trend window: the last 3 complete years vs the 3 before
MIN_RECENT_PAPERS = 30      # fewer listings in the recent window means "inactive"
GROWING_INDEX = 1.2         # recent share of arXiv / prior share at or above this: growing
DECLINING_INDEX = 0.8       # at or below this: declining
LARGE_COLLABORATION = 50    # papers with more authors are flagged for author charts
AUTHOR_PREVIEW = 10         # author names stored on each search document
MIN_ABSTRACT_CHARS = 50     # shorter cleaned abstracts are not embedded
LEGACY_GROUP = "Unlisted (legacy code)"

snapshot_date = papers.agg(F.max("first_submission_date")).first()[0]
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


paper_years = papers.select("paper_id", F.col("first_submission_year").alias("year"))
listings = to_canonical(paper_categories).distinct()

# arXiv lists the primary category first. Silver keeps the codes as a set, so
# the order is read from Bronze.
primary = to_canonical(
    bronze.select(
        F.col("id").alias("paper_id"),
        F.try_element_at(F.split(F.trim("categories"), r"\s+"), F.lit(1)).alias("category_code"),
    )
).withColumnRenamed("category_code", "primary_category_code")

year_totals = paper_years.groupBy("year").agg(F.count("*").alias("year_paper_count"))

listing_counts = listings.join(paper_years, "paper_id").groupBy("category_code", "year").agg(
    F.count("*").alias("paper_count")
)
primary_counts = (
    primary.join(paper_years, "paper_id")
    .groupBy(F.col("primary_category_code").alias("category_code"), "year")
    .agg(F.count("*").alias("primary_paper_count"))
)

listed = taxonomy.where(F.col("alias_of").isNull()).select(
    "category_code", "category_full_name", "category_name", "group_name",
    "archive_id", "archive_name", "description", F.lit(True).alias("is_listed"),
)
alias_codes = taxonomy.where(F.col("alias_of").isNotNull()).groupBy(
    F.col("alias_of").alias("category_code")
).agg(F.array_sort(F.collect_list("category_code")).alias("alias_codes"))

observed_codes = listing_counts.select("category_code").union(
    primary_counts.select("category_code")
).distinct()
category_names = (
    observed_codes.join(listed, "category_code", "full_outer")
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

# category_yearly_trends: a dense year grid from each category's first year, so
# charts show zero years instead of gaps.
first_years = listing_counts.groupBy("category_code").agg(F.min("year").alias("first_year"))
by_category = Window.partitionBy("category_code").orderBy("year")

category_yearly_trends = (
    first_years.crossJoin(year_totals)
    .where(F.col("year") >= F.col("first_year"))
    .join(listing_counts, ["category_code", "year"], "left")
    .join(primary_counts, ["category_code", "year"], "left")
    .join(category_names.select("category_code", "category_full_name", "group_name"), "category_code")
    .fillna(0, ["paper_count", "primary_paper_count"])
    .withColumn("share_of_year_papers", F.col("paper_count") / F.col("year_paper_count"))
    .withColumn("previous_year_paper_count", F.coalesce(F.lag("paper_count").over(by_category), F.lit(0)))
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

# dim_category: names plus lifetime totals and a trend label. The label compares
# the category's share of all arXiv papers, so overall arXiv growth is removed.
window_totals = year_totals.agg(
    F.sum(F.when(F.col("year").between(recent_start, last_complete_year), F.col("year_paper_count"))).alias("recent_total"),
    F.sum(F.when(F.col("year").between(prior_start, recent_start - 1), F.col("year_paper_count"))).alias("prior_total"),
)
in_recent = F.col("year").between(recent_start, last_complete_year)
in_prior = F.col("year").between(prior_start, recent_start - 1)

category_stats = (
    category_yearly_trends.groupBy("category_code")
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

dim_category = category_names.join(category_stats, "category_code", "left").fillna(
    0, ["total_paper_count", "primary_paper_count", "recent_paper_count", "prior_paper_count"]
).withColumn(
    "trend_status", F.coalesce("trend_status", F.lit("inactive"))
).withColumn(
    "trend_window", F.lit(f"{recent_start}-{last_complete_year} vs {prior_start}-{recent_start - 1}")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Authors
# MAGIC `author_key` is the lower-cased name with punctuation and spaces collapsed,
# MAGIC so `C.-P. Yuan` and `C. -P. Yuan` match. arXiv has no author IDs, so
# MAGIC different people with the same name share one key.

# COMMAND ----------

author_name = F.concat_ws(" ", "given_name", "family_name", "suffix")
author_key = F.trim(F.regexp_replace(F.lower(author_name), r"[^\p{L}\p{N}]+", " "))

paper_authors = (
    silver_authors.select(
        "paper_id",
        "author_position",
        author_key.alias("author_key"),
        clean_text(author_name).alias("author_name"),
    )
    .where(F.length("author_key") > 0)
    .withColumn("is_first_author", F.col("author_position") == 1)
)

paper_author_counts = silver_authors.groupBy("paper_id").agg(F.count("*").alias("author_count"))

# One row per author and paper, even if a name repeats in an author list.
author_papers = (
    paper_authors.groupBy("author_key", "paper_id")
    .agg(F.min("author_position").alias("author_position"))
    .join(paper_years, "paper_id")
    .join(paper_author_counts, "paper_id")
)

author_yearly_activity = author_papers.groupBy("author_key", "year").agg(
    F.count("*").alias("paper_count"),
    F.count_if(F.col("author_position") == 1).alias("first_author_paper_count"),
)

author_category_activity = (
    author_papers.join(listings, "paper_id")
    .groupBy("author_key", "category_code")
    .agg(
        F.count("*").alias("paper_count"),
        F.min("year").alias("first_year"),
        F.max("year").alias("last_year"),
        F.count_if(F.col("year").between(recent_start, last_complete_year)).alias("recent_paper_count"),
    )
    .join(F.broadcast(category_names.select("category_code", "category_full_name", "group_name")), "category_code")
)

top_fields = (
    author_category_activity.withColumn(
        "field_rank",
        F.row_number().over(
            Window.partitionBy("author_key").orderBy(F.desc("paper_count"), "category_code")
        ),
    )
    .where(F.col("field_rank") <= 3)
    .groupBy("author_key")
    .agg(
        F.array_sort(
            F.collect_list(F.struct("field_rank", "category_code", "category_full_name", "paper_count"))
        ).alias("top_categories")
    )
    .withColumn("main_category_code", F.col("top_categories")[0]["category_code"])
    .withColumn("main_category_full_name", F.col("top_categories")[0]["category_full_name"])
)

# The display name is the most frequent spelling for the key.
display_names = (
    paper_authors.groupBy("author_key", "author_name").count()
    .groupBy("author_key")
    .agg(F.max(F.struct("count", "author_name"))["author_name"].alias("author_name"))
)

dim_author = (
    author_papers.groupBy("author_key")
    .agg(
        F.count("*").alias("paper_count"),
        F.count_if(F.col("author_position") == 1).alias("first_author_paper_count"),
        F.min("year").alias("first_year"),
        F.max("year").alias("last_year"),
        F.count_distinct("year").alias("active_year_count"),
        F.count_if(F.col("year").between(recent_start, last_complete_year)).alias("recent_paper_count"),
        F.count_if(F.col("author_count") > LARGE_COLLABORATION).alias("large_collaboration_paper_count"),
    )
    .join(display_names, "author_key")
    .join(top_fields, "author_key", "left")
    .select(
        "author_key", "author_name", "paper_count", "first_author_paper_count",
        "first_year", "last_year", "active_year_count", "recent_paper_count",
        "large_collaboration_paper_count", "main_category_code",
        "main_category_full_name", "top_categories",
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Search documents
# MAGIC `embedding_text` is the exact string to embed: the cleaned title and abstract
# MAGIC with URLs, citations and LaTeX markup removed. Categories are left out so the
# MAGIC vectors describe content only; they stay available as filter columns.
# MAGIC `embedding_text_hash` changes only when that text changes, so the embedding
# MAGIC job skips unchanged rows. Withdrawn papers, very short abstracts and exact
# MAGIC duplicate texts get an `exclusion_reason` and are not embedded.

# COMMAND ----------

names_by_code = F.broadcast(category_names.select("category_code", "category_full_name"))

paper_category_lists = (
    listings.join(names_by_code, "category_code")
    .groupBy("paper_id")
    .agg(F.array_sort(F.collect_list(F.struct("category_code", "category_full_name"))).alias("categories"))
)

author_previews = (
    paper_authors.groupBy("paper_id")
    .agg(F.array_sort(F.collect_list(F.struct("author_position", "author_name"))).alias("authors"))
    .select(
        "paper_id",
        F.slice(F.transform("authors", lambda a: a["author_name"]), 1, AUTHOR_PREVIEW).alias("author_names_preview"),
    )
)

bronze_details = bronze.select(
    F.col("id").alias("paper_id"),
    F.size("versions").alias("version_count"),
    F.try_to_timestamp(
        F.regexp_replace(F.try_element_at("versions", F.lit(-1))["created"], r"^[A-Za-z]{3},\s*", ""),
        F.lit("d MMM yyyy HH:mm:ss z"),
    ).alias("latest_version_at"),
    null_if_blank("license").alias("license"),
    clean_text("comments").alias("comments"),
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
        "first_submission_year",
        "doi",
        "journal_ref",
    )
    .join(primary_names, "paper_id", "left")
    .join(paper_category_lists, "paper_id", "left")
    .join(paper_author_counts, "paper_id", "left")
    .join(author_previews, "paper_id", "left")
    .join(bronze_details, "paper_id", "left")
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
    "first_submitted_at", "first_submission_date", "first_submission_year",
    "latest_version_at", "version_count", "doi", "journal_ref", "license", "comments",
    "abs_url", "pdf_url", "embedding_text", "exclusion_reason", "is_embeddable",
]
first_with_text = Window.partitionBy("embedding_text_hash").orderBy("first_submitted_at", "paper_id")

paper_search_documents = (
    base.withColumn("category_codes", F.col("categories.category_code"))
    .withColumn("category_full_names", category_full_names)
    .withColumn("abs_url", F.concat(F.lit("https://arxiv.org/abs/"), "paper_id"))
    .withColumn("pdf_url", F.concat(F.lit("https://arxiv.org/pdf/"), "paper_id"))
    .withColumn("clean_abstract", clean_abstract)
    .withColumn("embedding_text", F.concat_ws(". ", clean_title, F.col("clean_abstract")))
    .withColumn("embedding_text_hash", F.sha2("embedding_text", 256))
    .withColumn(
        "exclusion_reason",
        F.when(withdrawn, "withdrawn")
        .when(F.coalesce(F.length("clean_abstract"), F.lit(0)) < MIN_ABSTRACT_CHARS, "short_abstract")
        .when(F.row_number().over(first_with_text) > 1, "duplicate_text"),
    )
    .withColumn("is_embeddable", F.col("exclusion_reason").isNull())
    .select(*search_columns, "embedding_text_hash")
    .withColumn("embedding_text_chars", F.length("embedding_text"))
    .withColumn("record_hash", F.sha2(F.to_json(F.struct(*search_columns)), 256))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate, then write
# MAGIC All checks run on the prepared data before the first write, so a failed check
# MAGIC leaves the existing Gold tables unchanged.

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
    "dim_category": validate("dim_category", dim_category, ["category_code"]),
    "category_yearly_trends": validate(
        "category_yearly_trends",
        category_yearly_trends,
        ["category_code", "year"],
        {
            "bad_share": (F.col("share_of_year_papers") < 0) | (F.col("share_of_year_papers") > 1),
            "primary_above_listings": F.col("primary_paper_count") > F.col("paper_count"),
        },
    ),
    "paper_authors": validate("paper_authors", paper_authors, ["paper_id", "author_position"]),
    "dim_author": validate(
        "dim_author", dim_author, ["author_key"],
        {"missing_main_category": F.col("main_category_code").isNull()},
    ),
    "author_yearly_activity": validate(
        "author_yearly_activity", author_yearly_activity, ["author_key", "year"]
    ),
    "author_category_activity": validate(
        "author_category_activity", author_category_activity, ["author_key", "category_code"]
    ),
}

if expected_rows["paper_search_documents"] != silver_paper_count:
    raise ValueError(
        f"paper_search_documents has {expected_rows['paper_search_documents']:,} rows, "
        f"Silver has {silver_paper_count:,}."
    )

author_totals = [
    frame.agg(F.sum("paper_count")).first()[0] for frame in (dim_author, author_yearly_activity)
]
if author_totals[0] != author_totals[1]:
    raise ValueError(f"Author paper counts disagree: dim_author {author_totals[0]:,}, yearly {author_totals[1]:,}.")

print("Gold checks passed before writing.")

# COMMAND ----------

overwrite_tables = {
    "dim_category": dim_category,
    "category_yearly_trends": category_yearly_trends,
    "paper_authors": paper_authors,
    "dim_author": dim_author,
    "author_yearly_activity": author_yearly_activity,
    "author_category_activity": author_category_activity,
}
for name, frame in overwrite_tables.items():
    target = f"{gold_schema}.{name}"
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
    print(f"Saved {target}")

# The search table is merged instead of replaced, so Change Data Feed records
# only rows that changed and a vector index sync stays incremental.
search_target = f"{gold_schema}.paper_search_documents"
def column_types(frame):
    return [(field.name, field.dataType.simpleString()) for field in frame.schema.fields]


schema_changed = spark.catalog.tableExists(search_target) and (
    column_types(spark.table(search_target)) != column_types(paper_search_documents)
)
if schema_changed:
    print(f"{search_target} has a different schema. Rebuilding it once.")
if schema_changed or not spark.catalog.tableExists(search_target):
    paper_search_documents.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(search_target)
    spark.sql(f"ALTER TABLE {search_target} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    print(f"Created {search_target} with Change Data Feed")
else:
    paper_search_documents.createOrReplaceTempView("gold_search_updates")
    try:
        spark.sql(f"""
            MERGE INTO {search_target} AS target
            USING gold_search_updates AS source
            ON target.paper_id = source.paper_id
            WHEN MATCHED AND target.record_hash <> source.record_hash THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            WHEN NOT MATCHED BY SOURCE THEN DELETE
        """).show()
    finally:
        spark.catalog.dropTempView("gold_search_updates")
    print(f"Merged {search_target}")

# COMMAND ----------

for name, rows in expected_rows.items():
    stored_rows = spark.table(f"{gold_schema}.{name}").count()
    if stored_rows != rows:
        raise ValueError(f"{name} expected {rows:,} rows after writing, found {stored_rows:,}.")

print("Gold tables saved and row counts verified.")

# COMMAND ----------

spark.table(f"{gold_schema}.dim_category").groupBy("trend_status").count().orderBy("trend_status").show()

spark.table(f"{gold_schema}.paper_search_documents").groupBy("exclusion_reason").count().show()

spark.table(f"{gold_schema}.paper_search_documents").where("abstract LIKE '%$%'").select(
    "paper_id", "abstract", "embedding_text"
).show(3, truncate=160, vertical=True)

spark.table(f"{gold_schema}.paper_search_documents").select(
    F.percentile_approx("embedding_text_chars", [0.5, 0.95, 0.99]).alias("chars_p50_p95_p99"),
    F.max("embedding_text_chars").alias("chars_max"),
).show(truncate=False)
