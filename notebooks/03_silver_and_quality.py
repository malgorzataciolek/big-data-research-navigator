# Databricks notebook source
# MAGIC %md
# MAGIC # Build and validate arXiv Silver
# MAGIC Run the first Python cell on Serverless and set **Project catalog** to the
# MAGIC catalog used in Bronze. Run the remaining cells in order. The save cell
# MAGIC replaces the three Silver tables for the validated v313 snapshot.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "", "Project catalog")

# COMMAND ----------

catalog = dbutils.widgets.get("catalog").strip()
if not catalog or "/" in catalog or catalog.lower() == "hive_metastore":
    raise ValueError("Set Project catalog to the catalog used in 01_bronze.py.")

catalog_sql = "`" + catalog.replace("`", "``") + "`"
silver_schema = f"{catalog_sql}.silver"
bronze = spark.table(f"{catalog_sql}.bronze.raw_arxiv_papers_v313")
spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

def null_if_blank(column):
    cleaned = F.trim(column)
    return F.when(F.length(cleaned) > 0, cleaned)


v1_versions = F.filter("versions", lambda item: item["version"] == "v1")
v1 = F.try_element_at(v1_versions, F.lit(1))
created = F.regexp_replace(v1["created"], r"^[A-Za-z]{3},\s*", "")
categories = F.filter(F.split("categories", r"\s+"), lambda code: F.length(code) > 0)

source = bronze.select(
    F.col("id").alias("paper_id"),
    null_if_blank("title").alias("title"),
    F.col("abstract").alias("abstract_original"),
    F.try_to_timestamp(created, F.lit("d MMM yyyy HH:mm:ss z")).alias("first_submitted_at"),
    F.expr("try_cast(update_date AS DATE)").alias("metadata_updated_on"),
    null_if_blank("doi").alias("doi"),
    null_if_blank("journal-ref").alias("journal_ref"),
    F.col("_dataset_version").alias("dataset_version"),
    "authors_parsed",
    categories.alias("raw_categories"),
    F.array_distinct(categories).alias("category_codes"),
)

source_metrics = source.agg(
    F.count("*").alias("papers"),
    F.count_distinct("paper_id").alias("distinct_ids"),
    F.count_if(
        null_if_blank("paper_id").isNull()
        | F.col("title").isNull()
        | null_if_blank("abstract_original").isNull()
        | F.col("first_submitted_at").isNull()
    ).alias("incomplete_papers"),
    F.count_if(~F.col("dataset_version").eqNullSafe(313)).alias("wrong_version"),
    F.count_if(F.coalesce(F.size("authors_parsed"), F.lit(0)) <= 0).alias("missing_author_lists"),
    F.count_if(F.coalesce(F.size("category_codes"), F.lit(0)) <= 0).alias("missing_category_lists"),
    F.sum(F.size("authors_parsed")).alias("author_positions"),
    F.sum(F.size("raw_categories")).alias("raw_category_assignments"),
    F.sum(F.size("category_codes")).alias("category_pairs"),
).first().asDict()

expected = {
    "papers": 3_261_651,
    "distinct_ids": 3_261_651,
    "incomplete_papers": 0,
    "wrong_version": 0,
    "missing_author_lists": 0,
    "missing_category_lists": 0,
    "author_positions": 15_563_712,
    "raw_category_assignments": 5_662_455,
}
for check, expected_value in expected.items():
    actual = source_metrics[check]
    if actual != expected_value:
        raise ValueError(f"Bronze check {check} failed. Expected {expected_value}, found {actual}.")

duplicate_categories = source_metrics["raw_category_assignments"] - source_metrics["category_pairs"]
print(f"Bronze v313 validated. Repeated category assignments to remove: {duplicate_categories:,}")

# COMMAND ----------

papers = source.select(
    "paper_id",
    "title",
    "abstract_original",
    "first_submitted_at",
    F.to_date("first_submitted_at").alias("first_submission_date"),
    F.year("first_submitted_at").alias("first_submission_year"),
    "metadata_updated_on",
    "doi",
    "journal_ref",
    "dataset_version",
)

author_positions = source.select(
    "paper_id", F.posexplode("authors_parsed").alias("position", "source_author_parts")
)
paper_authors = author_positions.select(
    "paper_id",
    (F.col("position") + 1).alias("author_position"),
    null_if_blank(F.try_element_at("source_author_parts", F.lit(1))).alias("family_name"),
    null_if_blank(F.try_element_at("source_author_parts", F.lit(2))).alias("given_name"),
    null_if_blank(F.try_element_at("source_author_parts", F.lit(3))).alias("suffix"),
    "source_author_parts",
)

paper_categories = source.select("paper_id", F.explode("category_codes").alias("category_code"))

tables = {
    "papers": (papers, source_metrics["papers"], ("paper_id",)),
    "paper_authors": (paper_authors, source_metrics["author_positions"], ("paper_id", "author_position")),
    "paper_categories": (paper_categories, source_metrics["category_pairs"], ("paper_id", "category_code")),
}

# COMMAND ----------

for name, (frame, _, _) in tables.items():
    target = f"{silver_schema}.{name}"
    writer = frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if name == "papers":
        writer = writer.partitionBy("first_submission_year")
    writer.saveAsTable(target)
    print(f"Saved {target}")

# COMMAND ----------

stored = {}
for name, (_, expected_rows, keys) in tables.items():
    stored[name] = spark.table(f"{silver_schema}.{name}")
    metrics = stored[name].agg(
        F.count("*").alias("rows"), F.count_distinct(*keys).alias("unique_complete_keys")
    ).first()
    if metrics.rows != expected_rows or metrics.unique_complete_keys != expected_rows:
        raise ValueError(
            f"{name} expected {expected_rows:,} rows and complete unique keys. "
            f"Found {metrics.rows:,} rows and {metrics.unique_complete_keys:,} keys."
        )
    print(f"{name}: {metrics.rows:,} rows and complete unique keys")

related_ids = stored["paper_authors"].select("paper_id").unionByName(
    stored["paper_categories"].select("paper_id")
)
orphans = related_ids.join(stored["papers"].select("paper_id"), "paper_id", "left_anti")
if orphans.limit(1).count():
    raise ValueError("A Silver author or category has no matching paper_id in silver.papers.")

print("Silver quality checks passed. Every author and category has a matching paper.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Category taxonomy reference
# MAGIC Scrapes the official arXiv taxonomy page into `silver.category_taxonomy`, one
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


taxonomy_file = "/Volumes/workspace/silver/silver_exports/Category Taxonomy.html"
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

stored_taxonomy = spark.table(taxonomy_target)
unmatched = (
    stored["paper_categories"]
    .join(stored_taxonomy.select("category_code"), "category_code", "left_anti")
    .groupBy("category_code")
    .count()
    .orderBy(F.desc("count"))
)
coverage = stored["paper_categories"].agg(F.count("*").alias("pairs")).first().pairs
unmatched_pairs = unmatched.agg(F.coalesce(F.sum("count"), F.lit(0)).alias("n")).first().n
print(
    f"Taxonomy covers {coverage - unmatched_pairs:,} of {coverage:,} paper-category pairs "
    f"({(coverage - unmatched_pairs) / coverage:.2%}). Codes without a description:"
)
unmatched.show(50, truncate=False)

stored["paper_categories"].join(stored_taxonomy, "category_code", "left").select(
    "paper_id", "category_code", "category_full_name", "group_name"
).show(5, truncate=False)