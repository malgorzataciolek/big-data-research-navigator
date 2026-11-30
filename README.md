# Research Navigator

Research Navigator uses arXiv metadata to help students find preprints and explore research trends. A user describes a research topic, picks a category by name and gets the five most relevant articles by semantic search, with charts on how the category develops.

The project is built on the Kaggle arXiv v313 snapshot (3,261,651 articles) on Databricks Free Edition. It is designed as a **partitioned, incremental big data pipeline**: each layer reads and writes only the partition it processes, so the work per run grows with the new data, not with the whole history.

## Data flow

```text
arXiv ZIP -> Volume -> Bronze (partition per snapshot batch)
          -> Silver (partition per first submission year) <- saved arXiv taxonomy page
          -> Gold search documents and trends (partition per year; small aggregates)
          -> embeddings (partition per year) -> Vector Search source (partition per year)
          -> Vector Search index -> Streamlit app
```

`data/archive.zip` is the original 1.90 GB Kaggle archive, tracked with Git LFS. It contains one JSON Lines file. The source notes record the snapshot identity, checksums and profiling results. [Source verification](docs/source-verification.md)

## Pipeline design: partitions and incremental runs

### Idea

arXiv grows every day. A pipeline that recomputes everything on each update gets slower with every year of history. The standard big data design is to **partition data by a key that new data arrives in** and to process **only the new partition**. Delta Lake then skips the files of every other partition (partition pruning), so a run reads one partition instead of the whole table.

This project has one static snapshot, so it **simulates** that design. Bronze is partitioned by snapshot batch, as deliveries arrive. Every later layer is partitioned by first submission year, and **the newest year plays the role of the year that has just arrived**. Each notebook has a widget that limits it to that year.

### Partition keys

| Layer | Table | Partition column | Why this key |
| --- | --- | --- | --- |
| Bronze | `bronze.raw_arxiv_papers` | `_dataset_version` | New data arrives as a snapshot batch. The year is unknown before parsing. |
| Silver | `silver.papers`, `silver.paper_authors`, `silver.paper_categories` | `first_submission_year` | Silver parses the `v1` date, so it is the step that creates the year partitions. All three tables share the key, so joins stay inside a year. |
| Gold | `gold.paper_search_documents` | `first_submission_year` | Read one year at a time by the embedding job and the app's monthly chart. |
| Gold | `gold.paper_embeddings` | `first_submission_year` | Embedded and merged one year at a time. |
| Gold | `gold.paper_vector_source` | `first_submission_year` | Merged one year at a time. Its Change Data Feed drives the index sync. |

Small tables are **not** partitioned: `gold.category_yearly_trends` (a few thousand rows), `gold.dim_category` (about 200 rows), `silver.category_taxonomy` (155 rows) and the run log `gold.embedding_runs`. Partitioning them would only create many tiny files. They are read whole or broadcast to every worker.

### A new year, end to end

| Step | Notebook and widget | Reads | Writes |
| --- | --- | --- | --- |
| 1 | `01_bronze.py` | the delivered ZIP | its batch partition of Bronze, replaced with `replaceWhere` |
| 2 | `03_silver_and_quality.py`, **Years to refresh** = `2025` | the Bronze batch | the `2025` partitions of the three Silver tables, replaced with `replaceWhere` |
| 3 | `04_gold.py`, **Years to refresh** = `2025` | the `2025` partitions of Silver | `MERGE` into the `2025` partition of `paper_search_documents`; `replaceWhere` on the `2025` rows of `category_yearly_trends`; `dim_category` recomputed from the small trend table |
| 4 | `05_embeddings.py`, **Year to embed** = `2025` | the `2025` partitions of the search and embeddings tables | `MERGE` into the `2025` partition of `paper_embeddings`, in saved 10-minute chunks |
| 5 | `06_vector_search.py`, **Year to sync** = `2025` | the `2025` partitions of the embeddings and search tables | `MERGE` into the `2025` partition of `paper_vector_source`; the index sync reads only those changes through Change Data Feed |
| 6 | the app, year `2025` | the index with a year filter, small tables, one partition for the monthly chart | nothing |

Every `MERGE` names the year in its match condition, so Delta rewrites files only in that partition, and its `WHEN NOT MATCHED BY SOURCE … DELETE` is limited to that partition. When a partial year becomes complete (for example 2024 at the end of the year), refresh it together with the new one: `2024,2025`.

### Limits of the simulation

The design scales, but some parts behave differently here than in a production feed:

* **One batch holds every year.** The v313 snapshot is a full copy of arXiv, so Silver reads the whole Bronze batch even when it refreshes one year. In a real feed each batch contains only new and changed records, and Silver would read only the newest batch partition.
* **The ZIP is unpacked on the driver.** A ZIP member is one compressed stream and cannot be split across workers, so `01_bronze.py` stages it on one machine before Spark reads it in parallel. A production feed would land splittable files.
* **The Vector Search index has no partitions.** An index is a search structure, not a Delta table. It holds all years, and the app restricts each search to one year with a filter inside the index. One index per year would make cross-year search impossible and multiply endpoints, of which Free Edition allows few.
* **Embedding is limited by compute, not by the design.** On Free Edition one run embeds what fits in its time budget (150 minutes by default) and the next run continues. With more compute, the same notebook embeds every year without changes.

## Run on Databricks Free Edition

The verified Bronze and Silver run used **Serverless** compute and the `workspace` catalog. The notebooks and original ZIP were uploaded manually through the workspace interface.

1. In the local repository, use `data/archive.zip`. If the clone only contains the Git LFS pointer, run `git lfs pull --include="data/archive.zip"` in that clone.
2. In Databricks, open **Workspace → Import** and select each of the seven `.py` files in `notebooks/`. These files open as Databricks notebooks.
3. In `00_setup.py`, run the first Python cell, set **Project catalog** to `workspace`, then run the setup cell. It creates the `bronze`, `silver` and `gold` schemas and the `bronze.raw_files` and `silver.silver_exports` Volumes.
4. Upload the original `archive.zip` to `/Volumes/workspace/bronze/raw_files/arxiv/v313/archive.zip`. Save https://arxiv.org/category_taxonomy as HTML and upload it as `/Volumes/workspace/silver/silver_exports/Category Taxonomy.html`; the notebooks read it from the Volume instead of downloading it.
5. **Initial full build:** run `01_bronze.py`, `02_profile.py`, `03_silver_and_quality.py` and `04_gold.py` with **Years to refresh** empty. In each notebook, run the first Python cell to create the widgets, set **Project catalog**, then run the remaining cells in order.
6. **Embed and index the newest year:** run `05_embeddings.py` and `06_vector_search.py` with their year widgets empty. `05_embeddings.py` installs `fastembed` and needs internet access once to download the model into the Volume. Rerun `05_embeddings.py` until it reports 0 papers remaining, then run `06_vector_search.py` again.
7. **Simulate a new year:** run `03_silver_and_quality.py` and `04_gold.py` with **Years to refresh** set to that year, then `05_embeddings.py` and `06_vector_search.py` with the same year.

### What each notebook produces

| Notebook | Output |
| --- | --- |
| [`00_setup.py`](notebooks/00_setup.py) | Schemas `bronze`, `silver` and `gold`, and the Volumes for the ZIP, the taxonomy page and the model cache. |
| [`01_bronze.py`](notebooks/01_bronze.py) | Checks the ZIP size and member CRC, stages the JSON Lines, reads them with Spark SQL `read_files` and replaces the `_dataset_version = 313` partition of `bronze.raw_arxiv_papers`. Verifies 3,261,651 rows. |
| [`02_profile.py`](notebooks/02_profile.py) | Profiles the v313 batch: schema, distinct IDs, missing fields, author positions, category assignments and parsed `v1` dates per year. |
| [`03_silver_and_quality.py`](notebooks/03_silver_and_quality.py) | Builds the three Silver tables partitioned by year, in full or incremental mode, with checks on counts, keys and relationships. Parses the saved taxonomy page into `silver.category_taxonomy`. |
| [`04_gold.py`](notebooks/04_gold.py) | Builds `gold.paper_search_documents`, `gold.category_yearly_trends` and `gold.dim_category` from Silver only, in full or incremental mode. Validates before writing and verifies row counts after. |
| [`05_embeddings.py`](notebooks/05_embeddings.py) | Embeds one year partition into `gold.paper_embeddings` in saved 10-minute chunks within a time budget, and logs each chunk in `gold.embedding_runs`. |
| [`06_vector_search.py`](notebooks/06_vector_search.py) | Merges one year into `gold.paper_vector_source` and syncs the Vector Search index `gold.paper_vector_index`. Checks that a stored vector finds its own article. |

## Bronze dataset

`bronze.raw_arxiv_papers` is partitioned by `_dataset_version`. The v313 partition contains **3,261,651 rows** at the source-record grain. It keeps all **14 source columns** and adds three ingestion columns. A reload replaces only its own batch partition, so it is idempotent and other snapshots are untouched. The temporary extracted file is removed after the load and the original ZIP stays in the Volume.

| Column | Spark type | Description |
| --- | --- | --- |
| `id` | STRING | arXiv identifier. |
| `submitter` | STRING | Name supplied for the submitter. |
| `authors` | STRING | Source author list as text. |
| `title` | STRING | Source title. |
| `comments` | STRING | Optional source notes. |
| `journal-ref` | STRING | Optional journal reference as free text. |
| `doi` | STRING | Optional DOI. |
| `report-no` | STRING | Optional report number. |
| `categories` | STRING | Space-delimited arXiv category codes, primary category first. |
| `license` | STRING | License value in the individual arXiv record. |
| `abstract` | STRING | Source abstract. |
| `versions` | `ARRAY<STRUCT<version: STRING, created: STRING>>` | Version history with original creation strings. |
| `update_date` | STRING | Source metadata update date. |
| `authors_parsed` | `ARRAY<ARRAY<STRING>>` | Author components in source order. |
| `_source_file` | STRING | Path to the original ZIP in the Volume. |
| `_dataset_version` | INTEGER | Kaggle snapshot version. Partition column. |
| `_ingested_at` | TIMESTAMP | Spark ingestion time, set on each run. |

### Example Bronze row

The example uses source record `0704.0001`. The abstract is shortened for display and the ingestion timestamp is a placeholder.

```json
{
  "id": "0704.0001",
  "submitter": "Pavel Nadolsky",
  "authors": "C. Bal\\'azs, E. L. Berger, P. M. Nadolsky, C.-P. Yuan",
  "title": "Calculation of prompt diphoton production cross sections at Tevatron and\n  LHC energies",
  "comments": "37 pages, 15 figures; published version",
  "journal-ref": "Phys.Rev.D76:013009,2007",
  "doi": "10.1103/PhysRevD.76.013009",
  "report-no": "ANL-HEP-PR-07-12",
  "categories": "hep-ph",
  "license": null,
  "abstract": "  A fully differential calculation in perturbative quantum chromodynamics is\npresented ...",
  "versions": [
    {"version": "v1", "created": "Mon, 2 Apr 2007 19:18:42 GMT"},
    {"version": "v2", "created": "Tue, 24 Jul 2007 20:10:27 GMT"}
  ],
  "update_date": "2008-11-26",
  "authors_parsed": [["Balázs", "C.", ""], ["Berger", "E. L.", ""], ["Nadolsky", "P. M.", ""], ["Yuan", "C. -P.", ""]],
  "_source_file": "/Volumes/workspace/bronze/raw_files/arxiv/v313/archive.zip",
  "_dataset_version": 313,
  "_ingested_at": "<run timestamp>"
}
```

## Silver datasets

All three paper tables are partitioned by `first_submission_year` and carry that column, so later steps filter and join inside one year.

| Table | Grain | Logical key | Rows (v313) |
| --- | --- | --- | ---: |
| `silver.papers` | One row per article | `paper_id` | 3,261,651 |
| `silver.paper_authors` | One row per author position in an article | `paper_id`, `author_position` | 15,563,712 |
| `silver.paper_categories` | One row per article and category | `paper_id`, `category_code` | 5,662,455 |
| `silver.category_taxonomy` | One row per category on the arXiv taxonomy page | `category_code` | 155 (page saved on 2026-11-28) |

The row counts were verified in the earlier unpartitioned run, and the full mode checks the same totals. [Silver handover](docs/silver-handover.md)

`03_silver_and_quality.py` has two modes, set with **Years to refresh**:

| Mode | Widget | Checks | Writes |
| --- | --- | --- | --- |
| Full | empty | the verified v313 totals, plus complete and unique keys and no orphan rows | every year partition of the three tables |
| Incremental | for example `2025` | written rows equal the Bronze rows of those years, unique keys, no orphan rows within the same year | only those year partitions, with `replaceWhere` |

### `silver.papers`

Silver keeps the original arXiv ID and abstract. It trims the title, DOI, journal reference, license and comments, and stores blank optional text as `NULL`. It parses the `v1` and latest version times in UTC and derives the submission date and year. It keeps the **primary category**, the first code of the source `categories` text, before the codes become a set, so Gold never has to read Bronze.

| Column | Spark type | Description |
| --- | --- | --- |
| `paper_id` | STRING | Source arXiv ID. |
| `title` | STRING | Title with surrounding spaces trimmed. |
| `abstract_original` | STRING | Original abstract for text mining. |
| `first_submitted_at` | TIMESTAMP | Creation time from the `v1` version, parsed in UTC. |
| `first_submission_date` | DATE | UTC calendar date of the first submission. |
| `first_submission_year` | INTEGER | Year of the first submission. Partition column. |
| `primary_category_code` | STRING | First category code in the source order. |
| `metadata_updated_on` | DATE | Parsed source metadata update date. |
| `doi`, `journal_ref`, `license`, `comments` | STRING | Optional source metadata. |
| `version_count` | INTEGER | Number of versions. |
| `latest_version_at` | TIMESTAMP | Creation time of the latest version, parsed in UTC. |
| `dataset_version` | INTEGER | Kaggle snapshot version. |

### `silver.paper_authors`

Silver expands `authors_parsed` in source order and assigns positions starting at 1. It trims name components, converts empty or absent components to `NULL` and keeps the full original array. Gold uses this table only for the author list shown with each search result. arXiv has no author IDs, so the project does not build author profiles: different people with the same name could not be told apart.

| Column | Spark type | Description |
| --- | --- | --- |
| `paper_id` | STRING | Article ID linked to `papers`. |
| `first_submission_year` | INTEGER | Year of the article. Partition column. |
| `author_position` | INTEGER | Position in the article's source author list. |
| `family_name`, `given_name`, `suffix` | STRING | First, second and third source components. |
| `source_author_parts` | `ARRAY<STRING>` | Unchanged source components, including any additional parts. |

### `silver.paper_categories`

Silver splits the source category text on whitespace and keeps unique category codes within each article. All 5,662,455 source assignments were already unique within their article.

| Column | Spark type | Description |
| --- | --- | --- |
| `paper_id` | STRING | Article ID linked to `papers`. |
| `first_submission_year` | INTEGER | Year of the article. Partition column. |
| `category_code` | STRING | arXiv category code with the source spelling and case preserved. |

### `silver.category_taxonomy`

Parsed from the arXiv taxonomy page saved in the Volume. The page lists current categories only, so old codes such as `cmp-lg` or `alg-geom` have no row, and the notebook reports them. Six codes are aliases of another code, for example `cs.NA` of `math.NA`.

| Column | Spark type | Description |
| --- | --- | --- |
| `category_code` | STRING | arXiv category code, for example `cs.AI`. |
| `category_full_name` | STRING | Field and category name, for example `Computer Science - Artificial Intelligence`. |
| `category_name` | STRING | Category name only. |
| `group_name` | STRING | Top-level group, for example `Physics`. |
| `archive_id` | STRING | Archive code, for example `astro-ph`. |
| `archive_name` | STRING | Archive name, or the group name when the group has one archive. |
| `alias_of` | STRING | Canonical code when this code is an alias, otherwise `NULL`. |
| `description` | STRING | Scope text from the taxonomy page. |
| `source_url` | STRING | Page the rows come from. |
| `scraped_at` | TIMESTAMP | Time of parsing. |

## Gold datasets

Gold reads only Silver and contains only the tables the app uses. Gold row counts have not been verified in this README.

| Table | Grain | Logical key | Layout | Used for |
| --- | --- | --- | --- | --- |
| `gold.paper_search_documents` | One row per article | `paper_id` | partitioned by year, Change Data Feed | text to embed, search results, monthly chart |
| `gold.category_yearly_trends` | One row per category and year | `category_code`, `year` | small | trend chart, category list per year |
| `gold.dim_category` | One row per canonical category | `category_code` | small | category names, trend label |

Category codes are canonical: aliases such as `cs.NA` are merged into `math.NA`, and codes missing from the taxonomy keep their code as the name, with the group `Unlisted (legacy code)`.

`04_gold.py` has two modes, set with **Years to refresh**:

| Mode | Widget | Reads | Writes |
| --- | --- | --- | --- |
| Full | empty | all year partitions of Silver | all three tables |
| Incremental | for example `2025` | only those year partitions of the three Silver tables | `paper_search_documents` merged inside those partitions, `category_yearly_trends` replaced in those years with `replaceWhere`, `dim_category` recomputed from the stored trend table |

Incremental mode needs the tables from one full run. A paper in a refreshed year whose cleaned text already exists in another year is marked `duplicate_text`; only the hash column of the other years is read for this check.

### `gold.paper_search_documents`

Created once, partitioned by `first_submission_year`, with Change Data Feed enabled. Later runs update it with a `MERGE` on `first_submission_year` and `paper_id`. Unchanged rows (same `record_hash`) are not rewritten. If its schema changes, drop the table and run `04_gold.py` in full mode.

`embedding_text` is the cleaned title and abstract joined with `. `. Cleaning removes URLs, citations and references, converts LaTeX accents and commands to plain letters and words (`\alpha` → `alpha`, `Erd\H{o}s` → `Erdos`), drops math delimiters and braces, and collapses whitespace. Categories are not embedded, so vectors describe content only. Articles are excluded from embedding when they are withdrawn, have a cleaned abstract under 50 characters, or repeat the exact text of an earlier article.

| Column | Spark type | Description |
| --- | --- | --- |
| `paper_id` | STRING | arXiv ID. |
| `title`, `abstract` | STRING | Title and abstract with whitespace collapsed. |
| `primary_category_code`, `primary_category_full_name` | STRING | Canonical primary category. |
| `category_codes`, `category_full_names` | `ARRAY<STRING>` | All canonical categories. Names list the primary category first. |
| `author_count` | BIGINT | Number of authors. |
| `author_names_preview` | `ARRAY<STRING>` | First 10 author names in source order. |
| `first_submitted_at`, `first_submission_date`, `first_submission_year` | TIMESTAMP, DATE, INTEGER | First submission. The year is the partition column. |
| `latest_version_at`, `version_count` | TIMESTAMP, INTEGER | Latest version time and number of versions. |
| `doi`, `journal_ref`, `license`, `comments` | STRING | Optional source metadata. |
| `abs_url`, `pdf_url` | STRING | arXiv links. |
| `embedding_text` | STRING | Cleaned title and abstract to embed. |
| `exclusion_reason` | STRING | `withdrawn`, `short_abstract`, `duplicate_text`, or `NULL` when the article can be embedded. |
| `is_embeddable` | BOOLEAN | `TRUE` when `exclusion_reason` is `NULL`. |
| `embedding_text_chars` | INTEGER | Length of `embedding_text`. |
| `embedding_text_hash` | STRING | SHA-256 of `embedding_text`, to detect text changes. |
| `record_hash` | STRING | SHA-256 of all published columns, used by the `MERGE`. |

### `gold.category_yearly_trends`

One row per category and year, with zero rows for years without papers after the category's first year. `paper_count` counts all listings (primary or cross-listed), `primary_paper_count` counts primary categories, and `share_of_year_papers` divides by all papers of that year. `previous_year_paper_count` and `yoy_growth` compare with the previous year. `is_partial_year` marks years after the last complete year of the snapshot. In incremental mode, each category's first year and the previous year's count come from the stored table, so older years are not read from Silver again.

### Trend label in `gold.dim_category`

`dim_category` is recomputed from the stored trend table after every run, because a new year changes every category's totals and trend window. `trend_status` compares the category's share of all arXiv papers in the last three complete years with the three years before, so overall arXiv growth does not make every category look like it's growing. A year is complete when the snapshot reaches 31 December.

| Status | Rule |
| --- | --- |
| `inactive` | Fewer than 30 papers in the recent window. |
| `new` | No papers in the earlier window. |
| `growing` | Share grew by 20% or more. |
| `declining` | Share fell by 20% or more. |
| `stable` | Anything else. |

## Embeddings

[`05_embeddings.py`](notebooks/05_embeddings.py) embeds `embedding_text` with [`BAAI/bge-small-en-v1.5`](https://huggingface.co/BAAI/bge-small-en-v1.5): free, MIT licence, 384 dimensions. `fastembed` runs its quantized ONNX version on CPU in a Spark pandas UDF, so the work is spread across the cluster. The driver stages the model once in the `silver.silver_exports` Volume and the workers load it offline.

| Widget | Default | Meaning |
| --- | --- | --- |
| Year to embed | empty (newest year) | First submission year partition to embed. |
| Primary archives | empty (all categories) | Optional archives of the primary category, for example `cs,stat`. |
| Embedding time budget (minutes) | `150` | Maximum embedding time for the run. |

A run reads only the chosen year's partitions of `gold.paper_search_documents` and `gold.paper_embeddings`:

1. **Queue:** the papers of the year without a vector for their current `embedding_text_hash` are found once per run (an anti-join of two year partitions) and written to `gold.paper_embedding_queue`. Each paper gets a **hash bucket**, `xxhash64(paper_id)` modulo 1,024. Every worker computes the bucket for its own rows, so no step needs a global sort. A global row number would force all queued rows through a single task.
2. **Time check:** the queue size is compared with the budget, first with the speed logged by earlier runs in `gold.embedding_runs`, then with the calibration chunk. It prints `FITS` or `DOES NOT FIT` with the expected time and the number of runs needed.
3. **Calibration:** the first buckets, about 3,000 papers, measure throughput on the current compute.
4. **10-minute chunks:** each chunk is the next range of buckets, sized for 90% of 10 minutes at the last measured rate. It is validated in a staging table, merged into the year's partition of `gold.paper_embeddings` and logged before the next chunk starts. A cancel or a compute limit loses at most the chunk in progress.
5. **Hard deadline:** when a chunk reaches 10 minutes or the run reaches the budget, the UDF returns `NULL` instead of embedding. Those papers are not merged and are queued again in the next run.
6. **Shorter input:** the model reads at most 1,200 characters (about 250–300 tokens): the title and the start of the abstract, cut at a word boundary.
7. **Length-sorted batches:** rows are sorted by length within each partition so batches of 64 have similar lengths and little padding.

At the end, one exact check counts the papers of the year still without a vector, and the queue table is dropped.

`gold.paper_embeddings`, partitioned by `first_submission_year`, with Change Data Feed:

| Column | Spark type | Description |
| --- | --- | --- |
| `paper_id` | STRING | arXiv ID linked to `paper_search_documents`. |
| `title` | STRING | Title for display. |
| `primary_category_code`, `category_codes`, `first_submission_year` | STRING, `ARRAY<STRING>`, INTEGER | Filter columns. The year is the partition column. |
| `embedding_text_hash` | STRING | Hash of the text that was embedded. |
| `embedding` | `ARRAY<FLOAT>` | Normalised 384-dimension vector. |
| `model_name`, `embedding_dim` | STRING, INTEGER | Model used. |
| `embedded_at` | TIMESTAMP | Time of embedding. |

`gold.embedding_runs` has one row per saved chunk: `run_id`, `year`, `chunk`, `papers`, `seconds` (embedding, checks and saving) and `finished_at`. The time check and the app's year list read this small table instead of the vectors.

Queries must be embedded with the same model. For short queries, BGE recommends the prefix `Represent this sentence for searching relevant passages: `, which `fastembed` adds through `query_embed`.

## Vector Search index

[`06_vector_search.py`](notebooks/06_vector_search.py) maintains `gold.paper_vector_source`, one row per embedded article with its vector and the fields the app displays, and a Databricks Vector Search **Delta Sync** index on it with self-managed embeddings.

| Object | Name |
| --- | --- |
| Source table | `<catalog>.gold.paper_vector_source`, partitioned by `first_submission_year`, Change Data Feed on |
| Endpoint | `research-navigator` (widget), type `STANDARD` |
| Index | `<catalog>.gold.paper_vector_index`, primary key `paper_id`, vector column `embedding`, 384 dimensions, triggered sync |

A run takes one year (widget **Year to sync**; empty means the newest year in `gold.embedding_runs`). It reads that year's partitions of `gold.paper_embeddings` and `gold.paper_search_documents`, validates the rows against the year's vectors and merges them into the same partition of the source. The triggered sync reads the source's Change Data Feed, so only that year's changed rows reach the index. The run ends by checking that a stored vector of the year finds its own article first, with the same year filter the app uses.

Only on the first run, or when the source table's schema or partitioning changes, is the source built from all embedded years and the index recreated.

## Search app

[`app/app.py`](app/app.py) is a Streamlit app:

1. **Year to search:** the embedded years, newest first, from `gold.embedding_runs`.
2. **Search window:** describe the research, for example `machine learning, time series, sales prediction`.
3. **Category choice by name:** the primary categories of the 50 papers from that year nearest to the query come first, followed by the other primary categories of that year from `gold.category_yearly_trends`, and **All categories**.
4. **Top 5 articles:** title with an arXiv link, primary category, submission date, relevance score, authors, PDF link, abstract and all categories.
5. **Category trend chart:** share of all arXiv papers per complete year for the chosen category, or for the most common nearby category when none is chosen, with its `trend_status`.
6. **Monthly chart:** papers per month in the selected year for the same category, counting primary and cross-listed papers.

The query is embedded on your machine with the same `BAAI/bge-small-en-v1.5` model, using its retrieval instruction, and sent to the Vector Search index with a filter on `first_submission_year`, plus the category when one is chosen. The app never scans a large table:

| Element | Reads |
| --- | --- |
| Search and category suggestions | Vector Search index, filtered to one year |
| Year list | `gold.embedding_runs`, one row per saved chunk |
| Category list | `gold.category_yearly_trends`, a few hundred rows per year |
| Trend chart | `gold.category_yearly_trends` and `gold.dim_category`, a few dozen rows per category. The table is pre-aggregated in batch by `04_gold.py` and refreshed one year at a time. |
| Monthly chart | a live aggregation on `gold.paper_search_documents` filtered on the partition column, so the warehouse reads one year instead of all 3.26 million articles |

### Run it as a Databricks App

A Streamlit app cannot run inside a notebook. On Databricks it runs as a **Databricks App** with its own small compute, using [`app/app.yaml`](app/app.yaml). The app signs in as its own service principal, so it needs no personal token.

1. **Upload the app files:** in **Workspace**, create a folder such as `research-navigator-app` and import `app/app.py`, `app/app.yaml` and `app/requirements.txt` into it as files.
2. **Create the app:** open **Compute → Apps → Create app → Create a custom app** and name it, for example `research-navigator`.
3. **Add the warehouse:** under **App resources**, add your **SQL warehouse** with the permission **Can use** and the resource key `sql-warehouse`. `app.yaml` reads the warehouse ID from that key.
4. **Grant data access to the app's service principal** (its name is on the app's **Authorization** tab). Run this in the SQL editor, with the service principal's application ID:

   ```sql
   GRANT USE CATALOG ON CATALOG workspace TO `<application-id>`;
   GRANT USE SCHEMA, SELECT ON SCHEMA workspace.gold TO `<application-id>`;
   ```

   In **Catalog Explorer**, also open `workspace.gold.paper_vector_index` → **Permissions** and give the service principal `SELECT`. If the endpoint `research-navigator` has its own permissions, give it **Can use** there.
5. **Deploy:** on the app page click **Deploy** and choose the folder from step 1. The first start installs `requirements.txt` and, on the first search, downloads the embedding model from Hugging Face.

If the app fails, the **Logs** tab on the app page shows the error.

Run it locally:

```bash
pip install -r app/requirements.txt
export DATABRICKS_SERVER_HOSTNAME=<workspace host, e.g. dbc-xxxx.cloud.databricks.com>
export DATABRICKS_HTTP_PATH=<SQL warehouse HTTP path, from Connection details>
export DATABRICKS_TOKEN=<personal access token>
export RESEARCH_NAVIGATOR_CATALOG=workspace
export RESEARCH_NAVIGATOR_ENDPOINT=research-navigator
streamlit run app/app.py
```

On Windows PowerShell, set each variable with `$env:NAME = "value"` instead of `export`. The token is read from the environment only; do not commit it.
