# Databricks notebook source
# MAGIC %md
# MAGIC # Build and validate arXiv Silver
# MAGIC Run the first Python cell on Serverless and set **Project catalog** to the
# MAGIC catalog used in Bronze. Run the remaining cells in order.
# MAGIC
# MAGIC Silver reads one Bronze batch partition (`_dataset_version = 313`) and writes
# MAGIC three tables, **all partitioned by `first_submission_year`**: `papers`,
# MAGIC `paper_authors` and `paper_categories`. Every later step filters on that column,
# MAGIC so it reads only the years it processes.
# MAGIC
# MAGIC **Two modes** (widget **Years to refresh**):
# MAGIC
# MAGIC * **Full** (empty): writes every year of the batch and checks the totals against
# MAGIC   the verified v313 snapshot.
# MAGIC * **Incremental** (for example `2025`): writes only those year partitions with
# MAGIC   `replaceWhere` and leaves the other years untouched. This simulates a new year
# MAGIC   arriving. The checks then compare what was written with the Bronze rows of
# MAGIC   those years.
# MAGIC
# MAGIC Bronze is partitioned by batch, not by year, because the year is only known after
# MAGIC parsing the `v1` date here. So Silver reads the whole batch once and is the step
# MAGIC that creates the year partitions.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "", "Project catalog")
dbutils.widgets.text("refresh_years", "", "Years to refresh (empty: all)")

# COMMAND ----------

catalog = dbutils.widgets.get("catalog").strip()
if not catalog or "/" in catalog or catalog.lower() == "hive_metastore":
    raise ValueError("Set Project catalog to the catalog used in 01_bronze.py.")

catalog_sql = "`" + catalog.replace("`", "``") + "`"
silver_schema = f"{catalog_sql}.silver"
DATASET_VERSION = 313
YEAR = "first_submission_year"
spark.conf.set("spark.sql.session.timeZone", "UTC")

refresh_years = sorted({int(year) for year in dbutils.widgets.get("refresh_years").replace(" ", "").split(",") if year})
incremental = bool(refresh_years)
years_sql = ", ".join(str(year) for year in refresh_years)

# One batch partition of Bronze.
bronze = spark.table(f"{catalog_sql}.bronze.raw_arxiv_papers").where(F.col("_dataset_version") == DATASET_VERSION)
print(f"Mode: {'incremental, years ' + years_sql if incremental else 'full, all years'}")

# COMMAND ----------

def null_if_blank(column):
    cleaned = F.trim(column)
    return F.when(F.length(cleaned) > 0, cleaned)


def parse_version_time(version):
    return F.try_to_timestamp(
        F.regexp_replace(version["created"], r"^[A-Za-z]{3},\s*", ""), F.lit("d MMM yyyy HH:mm:ss z")
    )


v1 = F.try_element_at(F.filter("versions", lambda item: item["version"] == "v1"), F.lit(1))
categories = F.filter(F.split("categories", r"\s+"), lambda code: F.length(code) > 0)

source = bronze.select(
    F.col("id").alias("paper_id"),
    null_if_blank("title").alias("title"),
    F.col("abstract").alias("abstract_original"),
    parse_version_time(v1).alias("first_submitted_at"),
    F.expr("try_cast(update_date AS DATE)").alias("metadata_updated_on"),
    null_if_blank("doi").alias("doi"),
    null_if_blank("journal-ref").alias("journal_ref"),
    null_if_blank("license").alias("license"),
    F.trim(F.regexp_replace("comments", r"\s+", " ")).alias("comments"),
    F.size("versions").alias("version_count"),
    parse_version_time(F.try_element_at("versions", F.lit(-1))).alias("latest_version_at"),
    F.col("_dataset_version").alias("dataset_version"),
    "authors_parsed",
    categories.alias("raw_categories"),
    F.array_distinct(categories).alias("category_codes"),
).withColumn(YEAR, F.year("first_submitted_at"))

if incremental:
    source = source.where(F.col(YEAR).isin(refresh_years))

source_metrics = source.agg(
    F.count("*").alias("papers"),
    F.count_distinct("paper_id").alias("distinct_ids"),
    F.count_if(
        null_if_blank("paper_id").isNull()
        | F.col("title").isNull()
        | null_if_blank("abstract_original").isNull()
        | F.col("first_submitted_at").isNull()
    ).alias("incomplete_papers"),
    F.count_if(F.coalesce(F.size("authors_parsed"), F.lit(0)) <= 0).alias("missing_author_lists"),
    F.count_if(F.coalesce(F.size("category_codes"), F.lit(0)) <= 0).alias("missing_category_lists"),
    F.sum(F.size("authors_parsed")).alias("author_positions"),
    F.sum(F.size("raw_categories")).alias("raw_category_assignments"),
    F.sum(F.size("category_codes")).alias("category_pairs"),
).first().asDict()

# Every batch must be complete and unique. Full mode also checks the verified
# v313 totals; incremental mode only covers some years, so those do not apply.
expected = {"incomplete_papers": 0, "missing_author_lists": 0, "missing_category_lists": 0}
if incremental:
    expected["distinct_ids"] = source_metrics["papers"]
else:
    expected.update({
        "papers": 3_261_651,
        "distinct_ids": 3_261_651,
        "author_positions": 15_563_712,
        "raw_category_assignments": 5_662_455,
    })
if not source_metrics["papers"]:
    raise ValueError("Bronze has no papers in scope.")
for check, expected_value in expected.items():
    actual = source_metrics[check]
    if actual != expected_value:
        raise ValueError(f"Bronze check {check} failed. Expected {expected_value}, found {actual}.")

duplicate_categories = source_metrics["raw_category_assignments"] - source_metrics["category_pairs"]
print(
    f"Bronze v{DATASET_VERSION} validated for {source_metrics['papers']:,} papers. "
    f"Repeated category assignments to remove: {duplicate_categories:,}"
)

# COMMAND ----------

# arXiv lists the primary category first, so it is kept here before the codes
# become a set. Gold then never needs to read Bronze.
papers = source.select(
    "paper_id",
    "title",
    "abstract_original",
    "first_submitted_at",
    F.to_date("first_submitted_at").alias("first_submission_date"),
    YEAR,
    F.try_element_at("raw_categories", F.lit(1)).alias("primary_category_code"),
    "metadata_updated_on",
    "doi",
    "journal_ref",
    "license",
    F.when(F.length("comments") > 0, F.col("comments")).alias("comments"),
    "version_count",
    "latest_version_at",
    "dataset_version",
)

author_positions = source.select(
    "paper_id", YEAR, F.posexplode("authors_parsed").alias("position", "source_author_parts")
)
paper_authors = author_positions.select(
    "paper_id",
    YEAR,
    (F.col("position") + 1).alias("author_position"),
    null_if_blank(F.try_element_at("source_author_parts", F.lit(1))).alias("family_name"),
    null_if_blank(F.try_element_at("source_author_parts", F.lit(2))).alias("given_name"),
    null_if_blank(F.try_element_at("source_author_parts", F.lit(3))).alias("suffix"),
    "source_author_parts",
)

paper_categories = source.select("paper_id", YEAR, F.explode("category_codes").alias("category_code"))

tables = {
    "papers": (papers, source_metrics["papers"], ("paper_id",)),
    "paper_authors": (paper_authors, source_metrics["author_positions"], ("paper_id", "author_position")),
    "paper_categories": (paper_categories, source_metrics["category_pairs"], ("paper_id", "category_code")),
}

# COMMAND ----------

# Full mode replaces each table; incremental mode replaces only the year
# partitions in scope.
for name, (frame, _, _) in tables.items():
    target = f"{silver_schema}.{name}"
    writer = frame.write.format("delta").mode("overwrite").partitionBy(YEAR)
    if incremental:
        writer = writer.option("replaceWhere", f"{YEAR} IN ({years_sql})")
    else:
        writer = writer.option("overwriteSchema", "true")
    writer.saveAsTable(target)
    print(f"Saved {target}" + (f" for years {years_sql}" if incremental else ""))

# COMMAND ----------

# Checks on the stored tables, limited to the year partitions this run wrote.
def stored_in_scope(name):
    table = spark.table(f"{silver_schema}.{name}")
    return table.where(F.col(YEAR).isin(refresh_years)) if incremental else table


stored = {}
for name, (_, expected_rows, keys) in tables.items():
    stored[name] = stored_in_scope(name)
    metrics = stored[name].agg(
        F.count("*").alias("rows"), F.count_distinct(*keys).alias("unique_complete_keys")
    ).first()
    if metrics.rows != expected_rows or metrics.unique_complete_keys != expected_rows:
        raise ValueError(
            f"{name} expected {expected_rows:,} rows and complete unique keys. "
            f"Found {metrics.rows:,} rows and {metrics.unique_complete_keys:,} keys."
        )
    print(f"{name}: {metrics.rows:,} rows and complete unique keys")

# Authors and categories must belong to a paper of the same year partition.
related = stored["paper_authors"].select("paper_id", YEAR).unionByName(
    stored["paper_categories"].select("paper_id", YEAR)
)
orphans = related.join(stored["papers"].select("paper_id", YEAR), ["paper_id", YEAR], "left_anti")
if orphans.limit(1).count():
    raise ValueError("A Silver author or category has no matching paper in the same year partition.")

missing_primary = stored["papers"].where(F.col("primary_category_code").isNull()).limit(1).count()
if missing_primary:
    raise ValueError("A Silver paper has no primary category.")

print("Silver quality checks passed. Every author and category has a matching paper.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Category taxonomy reference
# MAGIC Parses the official arXiv taxonomy page (https://arxiv.org/category_taxonomy),
# MAGIC saved as HTML in a Unity Catalog Volume, into `silver.category_taxonomy`: one
# MAGIC row per category code (for example `cs.AI` → "Computer Science - Artificial
# MAGIC Intelligence"). Join it to `silver.paper_categories` on `category_code`.
# MAGIC The page lists current categories only, so legacy codes from older papers
# MAGIC (such as `cmp-lg`, `alg-geom` or `chao-dyn`) are reported below
# MAGIC without failing the run.

# COMMAND ----------

import re
from html.parser import HTMLParser

taxonomy_url = "https://arxiv.org/category_taxonomy"


class TaxonomyParser(HTMLParser):
    """Reads group (h2), archive (h3), category (h4) and description (p) blocks."""

    def __init__(self):
        super().__init__()
        self.rows, self.group, self.archive, self.pending = [], None, None, None
        self.in_list, self.in_span, self.tag = False, False, None
        self.text, self.span = [], []

    def handle_starttag(self, tag, attrs):
        if dict(attrs).get("id") == "category_taxonomy_list":
            self.in_list = True
        if not self.in_list:
            return
        if tag in ("h2", "h3", "h4") or (tag == "p" and self.pending):
            self.tag, self.text, self.span = tag, [], []
            if tag == "h2":
                self.archive = None
        elif tag == "span" and self.tag:
            self.in_span = True

    def handle_endtag(self, tag):
        if tag == "span":
            self.in_span = False
        if tag != self.tag:
            return
        text = " ".join("".join(self.text).split())
        span = " ".join("".join(self.span).split()).strip("()")
        if tag == "h2":
            self.group = text
        elif tag == "h3":
            self.archive = (span, text[: len(text) - len(span) - 2].strip())
        elif tag == "h4":
            code = text.split(" ", 1)[0]
            self.pending = {
                "category_code": code,
                "category_name": span,
                "group_name": self.group,
                "archive_id": self.archive[0] if self.archive else code.split(".")[0],
                "archive_name": self.archive[1] if self.archive else self.group,
            }
        elif tag == "p":
            self.pending["description"] = text or None
            self.rows.append(self.pending)
            self.pending = None
        self.tag = None

    def handle_data(self, data):
        if self.tag:
            self.text.append(data)
            if self.in_span:
                self.span.append(data)


taxonomy_file = f"/Volumes/{catalog}/silver/silver_exports/Category Taxonomy.html"
with open(taxonomy_file, encoding="utf-8") as taxonomy_page:
    taxonomy_html = taxonomy_page.read()

parser = TaxonomyParser()
parser.feed(taxonomy_html)

alias_pattern = re.compile(r"\b([\w-]+(?:\.[A-Za-z]{2})?) is an alias for ([\w-]+(?:\.[A-Za-z]{2})?)\.")
for row in parser.rows:
    prefix, name = row["archive_name"], row["category_name"]
    row["category_full_name"] = name if name == prefix else f"{prefix} - {name}"
    alias = alias_pattern.search(row["description"] or "")
    row["alias_of"] = alias.group(2) if alias and alias.group(1) == row["category_code"] else None

taxonomy_codes = [row["category_code"] for row in parser.rows]
if len(taxonomy_codes) < 150 or len(set(taxonomy_codes)) != len(taxonomy_codes):
    raise ValueError(
        f"Taxonomy scrape found {len(taxonomy_codes)} codes ({len(set(taxonomy_codes))} unique). "
        "The arXiv page layout may have changed."
    )
if any(not row["category_name"] or not row["group_name"] for row in parser.rows):
    raise ValueError("Taxonomy scrape produced a category without a name or group.")

taxonomy_columns = [
    "category_code", "category_full_name", "category_name", "group_name",
    "archive_id", "archive_name", "alias_of", "description",
]
category_taxonomy = (
    spark.createDataFrame(
        [tuple(row[column] for column in taxonomy_columns) for row in parser.rows],
        "category_code STRING, category_full_name STRING, category_name STRING, "
        "group_name STRING, archive_id STRING, archive_name STRING, alias_of STRING, "
        "description STRING",
    )
    .withColumn("source_url", F.lit(taxonomy_url))
    .withColumn("scraped_at", F.current_timestamp())
)

taxonomy_target = f"{silver_schema}.category_taxonomy"
category_taxonomy.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable(taxonomy_target)
print(f"Saved {taxonomy_target} with {len(taxonomy_codes)} categories")

# COMMAND ----------

# Coverage of the years this run wrote.
stored_taxonomy = spark.table(taxonomy_target)
unmatched = (
    stored["paper_categories"]
    .join(F.broadcast(stored_taxonomy.select("category_code")), "category_code", "left_anti")
    .groupBy("category_code")
    .count()
    .orderBy(F.desc("count"))
)
coverage = stored["paper_categories"].count()
unmatched_pairs = unmatched.agg(F.coalesce(F.sum("count"), F.lit(0)).alias("n")).first().n
print(
    f"Taxonomy covers {coverage - unmatched_pairs:,} of {coverage:,} paper-category pairs "
    f"({(coverage - unmatched_pairs) / coverage:.2%}). Codes without a description:"
)
unmatched.show(50, truncate=False)
