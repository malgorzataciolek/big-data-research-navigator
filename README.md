# Research Navigator

Research Navigator uses arXiv metadata to help students find preprints and explore research trends. This repository contains the verified Bronze and Silver workflow for the Kaggle arXiv v313 snapshot, and a Gold layer prepared for semantic search and trend charts.

## Data flow

```text
Original arXiv ZIP -> Unity Catalog Volume -> Bronze Delta -> profiling -> Silver Delta -> Gold Delta
                                                     arXiv category taxonomy page -> Silver Delta
```

`data/archive.zip` is the original 1.90 GB Kaggle archive, tracked with Git LFS. It contains one JSON Lines file. The source notes record the snapshot identity, checksums and profiling results. [Source verification](docs/source-verification.md)

## Run on Databricks Free Edition

The verified run used **Serverless** compute and the `workspace` catalog. The notebooks and original ZIP were both uploaded manually through the workspace interface.

1. In the local repository, use `data/archive.zip`. If the clone only contains the Git LFS pointer, run `git lfs pull --include="data/archive.zip"` in that clone.
2. In Databricks, open **Workspace → Import** and select each of the seven `.py` files in `notebooks/`. These files open as Databricks notebooks.
3. In `00_setup.py`, run the first Python cell, set **Project catalog** to `workspace`, then run the setup cell.
4. In **Catalog Explorer**, open **workspace → bronze → raw_files** and navigate into **arxiv → v313**. Upload the original `archive.zip` to this directory. The file path is `/Volumes/workspace/bronze/raw_files/arxiv/v313/archive.zip`.
5. Run `01_bronze.py`, `02_profile.py`, `03_silver_and_quality.py`, `04_gold.py`, `05_embeddings.py` and `06_vector_search.py` in that order. The taxonomy cells in `03_silver_and_quality.py` download https://arxiv.org/category_taxonomy and `05_embeddings.py` installs `fastembed` and downloads the model from Hugging Face, so the workspace needs outbound internet access. In each notebook, run the first Python cell to create the widget, set **Project catalog** to the same catalog, then run the remaining cells in order.

### What each notebook produces

| Notebook | Output |
| --- | --- |
| [`00_setup.py`](notebooks/00_setup.py) | Lists visible catalogs, creates schemas `bronze`, `silver` and `gold`, creates the `bronze.raw_files` Volume and prints the ZIP upload path. |
| [`01_bronze.py`](notebooks/01_bronze.py) | Checks the ZIP and member CRC, streams the extracted JSON Lines into a temporary file and reads it with Spark SQL `read_files`. Writes `workspace.bronze.raw_arxiv_papers_v313` as Delta and verifies 3,261,651 rows. |
| [`02_profile.py`](notebooks/02_profile.py) | Prints the Bronze schema, quality metrics and first submission counts by year. The report covers distinct IDs, missing fields, author positions, category assignments and parsed `v1` dates. |
| [`03_silver_and_quality.py`](notebooks/03_silver_and_quality.py) | Builds the three Silver Delta tables. Checks row counts, complete and unique keys, and the author and category relationships. The successful run printed `Silver quality checks passed`. Then scrapes the arXiv category taxonomy into `silver.category_taxonomy` and reports which category codes it does not cover. |
| [`04_gold.py`](notebooks/04_gold.py) | Builds seven Gold tables for search and charts from Bronze and Silver. Validates every table before the first write, merges the search table and verifies row counts after writing. |
| [`05_embeddings.py`](notebooks/05_embeddings.py) | Embeds the cleaned text of the papers in scope into `gold.paper_embeddings`, one batch per run. Reports token coverage, throughput and the papers still to embed. |
| [`06_vector_search.py`](notebooks/06_vector_search.py) | Builds `gold.paper_vector_source` and creates or syncs the Vector Search index `gold.paper_vector_index`. Checks that a stored vector finds its own article. |

## Bronze dataset

`workspace.bronze.raw_arxiv_papers_v313` contains **3,261,651 rows** at the source-record grain. It retains all **14 source columns** and adds three ingestion columns. The temporary extracted file is removed after the load and the original ZIP stays in the Volume.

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
| `categories` | STRING | Space-delimited arXiv category codes. |
| `license` | STRING | License value in the individual arXiv record. |
| `abstract` | STRING | Source abstract. |
| `versions` | `ARRAY<STRUCT<version: STRING, created: STRING>>` | Version history with original creation strings. |
| `update_date` | STRING | Source metadata update date. |
| `authors_parsed` | `ARRAY<ARRAY<STRING>>` | Author components in source order. |
| `_source_file` | STRING | Path to the original ZIP in the Volume. |
| `_dataset_version` | INTEGER | Kaggle snapshot version. |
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

| Table | Grain | Logical key | Verified rows |
| --- | --- | --- | ---: |
| `workspace.silver.papers` | One row per article | `paper_id` | 3,261,651 |
| `workspace.silver.paper_authors` | One row per author position in an article | `paper_id`, `author_position` | 15,563,712 |
| `workspace.silver.paper_categories` | One row per article and category | `paper_id`, `category_code` | 5,662,455 |
| `workspace.silver.category_taxonomy` | One row per category on the arXiv taxonomy page | `category_code` | Not yet verified (155 on 2026-11-28) |

The saved tables passed checks for complete and unique keys, expected row counts and matching article IDs in both relationship tables. The validated Parquet export mirrors these three tables in separate directories. The handover includes a category-filtered text-mining query. [Silver handover](docs/silver-handover.md)

### `silver.papers`

Silver preserves the original arXiv ID and abstract. It trims surrounding spaces from the title, DOI and journal reference, and represents blank optional text as `NULL`. It parses the `v1` timestamp in UTC and derives the submission date and year. The metadata update string is cast to a date, with invalid values becoming `NULL`. All 3,261,651 source articles were retained.

| Column | Spark type | Description |
| --- | --- | --- |
| `paper_id` | STRING | Source arXiv ID. |
| `title` | STRING | Title with surrounding spaces trimmed. |
| `abstract_original` | STRING | Original abstract for text mining. |
| `first_submitted_at` | TIMESTAMP | Creation time from the `v1` version, parsed in UTC. |
| `first_submission_date` | DATE | UTC calendar date of the first submission. |
| `first_submission_year` | INTEGER | Year of the first submission. |
| `metadata_updated_on` | DATE | Parsed source metadata update date. |
| `doi` | STRING | Optional DOI. |
| `journal_ref` | STRING | Optional journal reference as free text. |
| `dataset_version` | INTEGER | Kaggle snapshot version. |

Example from the Parquet export, with the abstract shortened for display.

```json
{
  "paper_id": "0704.0001",
  "title": "Calculation of prompt diphoton production cross sections at Tevatron and\n  LHC energies",
  "abstract_original": "  A fully differential calculation in perturbative quantum chromodynamics is\npresented ...",
  "first_submitted_at": "2007-04-02 19:18:42",
  "first_submission_date": "2007-04-02",
  "first_submission_year": 2007,
  "metadata_updated_on": "2008-11-26",
  "doi": "10.1103/PhysRevD.76.013009",
  "journal_ref": "Phys.Rev.D76:013009,2007",
  "dataset_version": 313
}
```

### `silver.paper_authors`

Silver expands `authors_parsed` in source order and assigns positions starting at 1. It trims name components, converts empty or absent components to `NULL` and retains the full original array.

| Column | Spark type | Description |
| --- | --- | --- |
| `paper_id` | STRING | Article ID linked to `papers`. |
| `author_position` | INTEGER | Position in the article's source author list. |
| `family_name` | STRING | First source component. |
| `given_name` | STRING | Second source component. |
| `suffix` | STRING | Third source component. |
| `source_author_parts` | `ARRAY<STRING>` | Unchanged source components, including any additional parts. |

Example of the first author for the same article.

```json
{
  "paper_id": "0704.0001",
  "author_position": 1,
  "family_name": "Balázs",
  "given_name": "C.",
  "suffix": null,
  "source_author_parts": ["Balázs", "C.", ""]
}
```

### `silver.paper_categories`

Silver splits the source category text on whitespace and keeps unique category codes within each article. All 5,662,455 source assignments were already unique within their article and were retained.

| Column | Spark type | Description |
| --- | --- | --- |
| `paper_id` | STRING | Article ID linked to `papers`. |
| `category_code` | STRING | arXiv category code with the source spelling and case preserved. |

Example of a category for the same article.

```json
{"paper_id": "0704.0001", "category_code": "hep-ph"}
```

### `silver.category_taxonomy`

Scraped from https://arxiv.org/category_taxonomy on each run. The page lists current categories only, so old codes such as `cmp-lg` or `alg-geom` have no row. Six codes are aliases of another code, for example `cs.NA` of `math.NA`.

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
| `source_url` | STRING | Page the row was scraped from. |
| `scraped_at` | TIMESTAMP | Time of the scrape. |

## Gold datasets

Gold has not been run yet, so row counts are not verified. It reads Silver and also reads Bronze for the primary category (the first code in the source `categories` text), the version history, the license and the comments.

| Table | Grain | Logical key | Used for |
| --- | --- | --- | --- |
| `gold.paper_search_documents` | One row per article | `paper_id` | Embeddings, vector index and search results |
| `gold.dim_category` | One row per canonical category | `category_code` | Category names and the growing or declining label |
| `gold.category_yearly_trends` | One row per category and year | `category_code`, `year` | Category trend charts |
| `gold.paper_authors` | One row per author position in an article | `paper_id`, `author_position` | Authors of each search result |
| `gold.dim_author` | One row per normalised author name | `author_key` | Author profile and main fields |
| `gold.author_yearly_activity` | One row per author and year | `author_key`, `year` | Author activity charts |
| `gold.author_category_activity` | One row per author and category | `author_key`, `category_code` | Author field charts |

The design is a small star: `paper_search_documents` is the central table, the two dimensions describe categories and authors, `paper_authors` links articles to authors and the activity tables are pre-aggregated for charts. Category codes are canonical: aliases such as `cs.NA` are merged into `math.NA`, and codes missing from the taxonomy keep their code as the name with the group `Unlisted (legacy code)`.

### `gold.paper_search_documents`

The table covers all articles and is updated with `MERGE` on `paper_id`, with Change Data Feed enabled, so downstream jobs see only rows that changed.

`embedding_text` is the cleaned title and abstract joined with `. `. Cleaning removes URLs, citations and references, converts LaTeX accents and commands to plain letters and words (`\alpha` → `alpha`, `Erd\H{o}s` → `Erdos`), drops math delimiters and braces, and collapses whitespace. Categories are not embedded, so vectors describe content only. Articles are excluded from embedding when they are withdrawn, have a cleaned abstract under 50 characters, or repeat the exact text of an earlier article.

| Column | Spark type | Description |
| --- | --- | --- |
| `paper_id` | STRING | arXiv ID. |
| `title`, `abstract` | STRING | Title and abstract with whitespace collapsed. |
| `primary_category_code`, `primary_category_full_name` | STRING | Primary category from the source order. |
| `category_codes`, `category_full_names` | `ARRAY<STRING>` | All canonical categories. Names list the primary category first. |
| `author_count` | BIGINT | Number of authors. |
| `author_names_preview` | `ARRAY<STRING>` | First 10 author names in source order. |
| `first_submitted_at`, `first_submission_date`, `first_submission_year` | TIMESTAMP, DATE, INTEGER | First submission from Silver. |
| `latest_version_at`, `version_count` | TIMESTAMP, INTEGER | Latest version time and number of versions. |
| `doi`, `journal_ref`, `license`, `comments` | STRING | Optional source metadata. |
| `abs_url`, `pdf_url` | STRING | arXiv links. |
| `embedding_text` | STRING | Cleaned title and abstract to embed. |
| `exclusion_reason` | STRING | `withdrawn`, `short_abstract`, `duplicate_text`, or `NULL` when the article can be embedded. |
| `is_embeddable` | BOOLEAN | `TRUE` when `exclusion_reason` is `NULL`. |
| `embedding_text_chars` | INTEGER | Length of `embedding_text`. |
| `embedding_text_hash` | STRING | SHA-256 of `embedding_text`, to detect text changes. |
| `record_hash` | STRING | SHA-256 of all published columns, used by the `MERGE`. |

### Trend label in `gold.dim_category`

`trend_status` compares the category's share of all arXiv papers in the last three complete years with the three years before, so overall arXiv growth does not make every category look like it's growing. A year is complete when the snapshot reaches 31 December.

| Status | Rule |
| --- | --- |
| `inactive` | Fewer than 30 papers in the recent window. |
| `new` | No papers in the earlier window. |
| `growing` | Share grew by 20% or more. |
| `declining` | Share fell by 20% or more. |
| `stable` | Anything else. |

### Author keys

arXiv has no author IDs. `author_key` is the lower-cased name with punctuation and spaces collapsed, so `C.-P. Yuan` and `C. -P. Yuan` match, but different people with the same name share a key. `dim_author.large_collaboration_paper_count` counts papers with more than 50 authors, which inflate counts for members of large experiments.

## Embeddings

[`05_embeddings.py`](notebooks/05_embeddings.py) embeds `embedding_text` with [`BAAI/bge-small-en-v1.5`](https://huggingface.co/BAAI/bge-small-en-v1.5): free, MIT licence, 384 dimensions. `fastembed` runs its quantized ONNX version on CPU in a Spark pandas UDF, so the work is spread across the cluster. The driver stages the model once in a Unity Catalog Volume and the workers load it offline.

| Widget | Default | Meaning |
| --- | --- | --- |
| Primary archives | `cs` | Archives of the primary category to embed. |
| Most recent years | `3` | First submission years counted back from the latest year in the snapshot. |
| Embedding time budget (minutes) | `150` | Maximum embedding time for the run. |

Optimizations that keep the run within the budget:

1. **Calibration:** the newest 3,000 papers are embedded first to measure throughput on the current compute.
2. **10-minute chunks:** the rest of the budget runs in chunks, newest papers first. Each chunk is sized for 90% of 10 minutes at the last measured rate, then validated and merged before the next chunk starts. A cancel or a compute limit loses at most the chunk in progress, and the rate is re-measured after every chunk.
3. **Hard deadline:** when a chunk reaches 10 minutes or the run reaches the budget, the UDF returns `NULL` instead of embedding. Those papers are not merged and stay queued for the next chunk or run.
4. **Shorter input:** the model reads at most 1,200 characters (about 250–300 tokens): the title and the start of the abstract, cut at a word boundary. Shorter input makes each text much cheaper to embed, with little loss for retrieval.
5. **Length-sorted batches:** rows are sorted by length within each partition so batches of 64 have similar lengths and little padding.

Each batch is validated in a staging table and merged into `gold.paper_embeddings`, which has Change Data Feed enabled. Papers that already have a vector for their current `embedding_text_hash` are never embedded again, so a later run continues with the remaining papers or with a widened scope.

| Column | Spark type | Description |
| --- | --- | --- |
| `paper_id` | STRING | arXiv ID linked to `paper_search_documents`. |
| `title` | STRING | Title for display. |
| `primary_category_code`, `category_codes`, `first_submission_year` | STRING, `ARRAY<STRING>`, INTEGER | Filter columns for search. |
| `embedding_text_hash` | STRING | Hash of the text that was embedded. |
| `embedding` | `ARRAY<FLOAT>` | Normalised 384-dimension vector. |
| `model_name`, `embedding_dim` | STRING, INTEGER | Model used. |
| `embedded_at` | TIMESTAMP | Time of embedding. |

Queries must be embedded with the same model. For short queries, BGE recommends the prefix `Represent this sentence for searching relevant passages: `, which `fastembed` adds through `query_embed`.

## Vector Search index

[`06_vector_search.py`](notebooks/06_vector_search.py) builds `gold.paper_vector_source`, one row per embedded article with its vector and the fields the app displays, and creates a Databricks Vector Search **Delta Sync** index on it with self-managed embeddings.

| Object | Name |
| --- | --- |
| Source table | `<catalog>.gold.paper_vector_source` (merged on `paper_id`, Change Data Feed on) |
| Endpoint | `research-navigator` (widget), type `STANDARD` |
| Index | `<catalog>.gold.paper_vector_index`, primary key `paper_id`, vector column `embedding`, 384 dimensions, triggered sync |

Run it after every `05_embeddings.py` run. Each run validates the source against `gold.paper_embeddings`, merges only changed rows, syncs the index and checks that a stored vector finds its own article first. If the source table schema changes, the table and index are rebuilt once.

## Search app

[`app/app.py`](app/app.py) is a Streamlit app:

1. **Search window:** describe the research, for example `machine learning, time series, sales prediction`.
2. **Category choice by name:** the primary categories of the 50 papers nearest to the query come first, followed by all other indexed categories and **All categories**. The filter uses the article's primary category.
3. **Top 5 articles:** title with an arXiv link, primary category, submission date, relevance score, authors, PDF link, abstract and all categories.
4. **Category trend chart:** share of all arXiv papers per complete year for the chosen category, or for the most common nearby category when none is chosen, with its `trend_status`.
5. **Topic timeline chart:** how many of the 200 papers nearest to the query appeared each year, per 10,000 indexed papers from that year. It reuses the nearest-paper request from step 2, so it adds no search call. It covers only the embedded years.

The query is embedded on your machine with the same `BAAI/bge-small-en-v1.5` model, using its retrieval instruction, and sent to the Vector Search index. The index returns the 5 results with their display fields. A SQL warehouse serves the category list and the trend tables, which are small.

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
