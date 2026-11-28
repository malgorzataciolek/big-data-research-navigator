# Research Navigator

Research Navigator uses arXiv metadata to help students find preprints and explore research trends. This repository contains the verified Bronze and Silver workflow for the Kaggle arXiv v313 snapshot.

## Data flow

```text
Original arXiv ZIP -> Unity Catalog Volume -> Bronze Delta -> profiling -> Silver Delta
```

`data/archive.zip` is the original 1.90 GB Kaggle archive, tracked with Git LFS. It contains one JSON Lines file. The source notes record the snapshot identity, checksums and profiling results. [Source verification](docs/source-verification.md)

## Run on Databricks Free Edition

The verified run used **Serverless** compute and the `workspace` catalog. The notebooks and original ZIP were both uploaded manually through the workspace interface.

1. In the local repository, use `data/archive.zip`. If the clone only contains the Git LFS pointer, run `git lfs pull --include="data/archive.zip"` in that clone.
2. In Databricks, open **Workspace → Import** and select each of the four `.py` files in `notebooks/`. These files open as Databricks notebooks.
3. In `00_setup.py`, run the first Python cell, set **Project catalog** to `workspace`, then run the setup cell.
4. In **Catalog Explorer**, open **workspace → bronze → raw_files** and navigate into **arxiv → v313**. Upload the original `archive.zip` to this directory. The file path is `/Volumes/workspace/bronze/raw_files/arxiv/v313/archive.zip`.
5. Run `01_bronze.py`, `02_profile.py` and `03_silver_and_quality.py` in that order. In each notebook, run the first Python cell to create the widget, set **Project catalog** to the same catalog, then run the remaining cells in order.

### What each notebook produces

| Notebook | Output |
| --- | --- |
| [`00_setup.py`](notebooks/00_setup.py) | Lists visible catalogs, creates schemas `bronze` and `silver`, creates the `bronze.raw_files` Volume and prints the ZIP upload path. |
| [`01_bronze.py`](notebooks/01_bronze.py) | Checks the ZIP and member CRC, streams the extracted JSON Lines into a temporary file and reads it with Spark SQL `read_files`. Writes `workspace.bronze.raw_arxiv_papers_v313` as Delta and verifies 3,261,651 rows. |
| [`02_profile.py`](notebooks/02_profile.py) | Prints the Bronze schema, quality metrics and first submission counts by year. The report covers distinct IDs, missing fields, author positions, category assignments and parsed `v1` dates. |
| [`03_silver_and_quality.py`](notebooks/03_silver_and_quality.py) | Builds the three Silver Delta tables. Checks row counts, complete and unique keys, and the author and category relationships. The successful run printed `Silver quality checks passed`. |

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
