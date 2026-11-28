# Research Navigator

Research Navigator helps students discover preprints and explore research trends by arXiv category. The data engineering pipeline ingests a versioned arXiv snapshot and prepares Silver tables for the team's Gold layer.

## Data flow

```text
Kaggle arXiv v313 ZIP -> Unity Catalog Volume -> JSON Lines -> Bronze Delta -> profiling -> Silver Delta
```

`data/archive.zip` is the original Kaggle download. Git LFS tracks the 1.90 GB archive. The Bronze notebook streams its single JSON Lines member into a temporary directory in the Volume, validates the CRC and record count, and uses Spark SQL `read_files` and `CREATE OR REPLACE TABLE` to load it. The extracted file is removed after the load. The ZIP stays in the Volume.

- **Bronze** preserves the source fields and adds the load time, path and Kaggle version. The versioned Delta table is overwritten on each successful run so it contains a single copy of the snapshot.
- **Silver** applies the rules established during profiling. The notebook prepares `papers` (one row per paper), `paper_authors` (one row per author position), and `paper_categories` (one row per paper and category). See the [Silver handover](docs/silver-handover.md) for keys, columns and a text-mining query.

The source version, file checksum, schema and profiling results are recorded in the [source verification notes](docs/source-verification.md).

## Notebooks

The `.py` files in `notebooks/` use the Databricks source notebook format. Open them as notebooks in Databricks and review their source in Git.

| Notebook | Purpose | Status |
| --- | --- | --- |
| `00_setup.py` | Find the project catalog, create schemas and prepare the upload directory. | Ready for a workspace run |
| `01_bronze.py` | Verify and extract the ZIP, then load the JSON Lines snapshot with Spark SQL. | Ready for a workspace run |
| `02_profile.py` | Measure missing values, distinct IDs, first submission dates and author/category coverage. | Ready for a workspace run |
| `03_silver_and_quality.py` | Build the typed Silver tables and validate their keys, counts and relationships. | Ready for a workspace run |
| `04_benchmarks.py` | Compare equivalent JSON Lines and Delta operations and measure joins at several input sizes. | Planned |

## Run on Databricks Free Edition

1. In your Git clone, make the original archive available through Git LFS.

   ```powershell
   git lfs pull --include="data/archive.zip"
   ```

2. Open `00_setup.py`, `01_bronze.py` and `02_profile.py` in a Databricks Git folder or import them through **Workspace > Import**. Use **Serverless**.
3. In `00_setup.py`, run the first Python cell to list catalogs. Set **Project catalog** to a writable Unity Catalog name, then run the remaining cell to prepare `/Volumes/<catalog>/bronze/raw_files/arxiv/v313`.
4. In PowerShell, sign in with the Databricks CLI using the workspace URL. Run the uploader with the catalog chosen in the notebook. The same ZIP can also be uploaded through Catalog Explorer.

   ```powershell
   databricks auth login --host 'https://YOUR-WORKSPACE' --profile research-navigator
   uv run --with 'databricks-sdk>=0.72' python .\scripts\upload_arxiv_archive.py YOUR_CATALOG
   ```

5. In `01_bronze.py`, set **Project catalog** to the same catalog and run the load. The saved table `<catalog>.bronze.raw_arxiv_papers_v313` should contain **3,261,651** records.
6. Run `02_profile.py` with the same catalog. Use its aggregates to define the Silver cleaning and validation rules.
7. Import and run `03_silver_and_quality.py` on Serverless with the same **Project catalog**. The first code cell creates the widget. After setting it, run the remaining cells in order and check for `Silver quality checks passed` before handing off the tables.

Work in a shared workspace when possible. One teammate can upload and ingest the snapshot, and the teammate responsible for Gold can read the team's Silver tables once access is configured. With separate Free Edition workspaces, each teammate can run the same notebooks with their own catalog and the original ZIP.

`scripts/prepare_arxiv_upload.py` reproduces the earlier split-file experiment from the extracted snapshot. The ZIP workflow uses `scripts/upload_arxiv_archive.py`. Generated data files, course materials and credentials stay local.
