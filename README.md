# Research Navigator

Research Navigator helps students discover preprints and explore research trends by arXiv category. The data engineering pipeline ingests a versioned arXiv snapshot and prepares Silver tables for the team's Gold layer.

## Data flow

```text
Kaggle arXiv v313 JSON Lines -> Unity Catalog Volume -> Bronze Delta -> profiling -> Silver Delta
```

The validated local snapshot is 5.73 GB. For browser upload to Databricks Free Edition, `scripts/prepare_arxiv_upload.py` copies its complete lines into three upload files under the local `data/` directory. The original stays intact. The script checks the combined size, CRC32 and record count before publishing the upload files locally.

- **Bronze** preserves the source fields and adds the load time, path and Kaggle version. The versioned Delta table is overwritten on each successful run so it contains a single copy of the snapshot.
- **Silver** applies the rules established during profiling. The planned tables are `papers` (one row per paper), `paper_authors` (one row per author position), and `paper_categories` (one row per paper and category).

The source version, file checksum, schema and profiling results are recorded in the [source verification notes](docs/source-verification.md).

## Notebooks

The `.py` files in `notebooks/` use the Databricks source notebook format. Open them as notebooks in Databricks and review their source in Git.

| Notebook | Purpose | Status |
| --- | --- | --- |
| `00_setup.py` | Find the project catalog, create schemas and prepare the upload directory. | Ready for a workspace run |
| `01_bronze.py` | Check the browser uploads, read JSON Lines with Spark and write the Bronze snapshot. | Ready for a workspace run |
| `02_profile.py` | Measure missing values, duplicate keys, version history and author/category coverage. | Planned |
| `03_silver_and_quality.py` | Build the typed Silver tables and validate their keys, counts and relationships. | Planned |
| `04_benchmarks.py` | Compare equivalent JSON Lines and Delta operations and measure joins at several input sizes. | Planned |

## Run on Databricks Free Edition

1. Use the existing `data/arxiv-v313-upload/` directory if the files have already been prepared. To regenerate the upload files from the extracted Kaggle snapshot, run this from the repository in PowerShell.

   ```powershell
   python .\scripts\prepare_arxiv_upload.py ..\arxiv-metadata-oai-snapshot.json .\data\arxiv-v313-upload
   ```

2. Import `notebooks/00_setup.py` and `notebooks/01_bronze.py` through **Workspace > Import** or open them in a Databricks Git folder. Use **Serverless** for both notebooks.
3. In `00_setup.py`, run the first Python cell to display the visible catalogs. Enter a writable Unity Catalog name in the **Project catalog** widget, then run the remaining cell. It prints the upload directory.
4. In **Catalog Explorer > Add data > Upload files to a volume**, upload only `part-01.jsonl`, `part-02.jsonl` and `part-03.jsonl` to the printed directory `/Volumes/<catalog>/bronze/raw_files/arxiv/v313`.
5. In `01_bronze.py`, run the first Python cell to create the catalog widget. Enter the same project catalog and run the remaining cells. The output should report **3,261,651** rows in `<catalog>.bronze.raw_arxiv_papers_v313`.

Work in a shared workspace when possible. One teammate can prepare and ingest the snapshot, and the teammate responsible for Gold can read the team's Silver tables once access is configured. With separate Free Edition workspaces, each teammate can run the same notebooks with their own catalog and a copy of the upload files.

Keep source snapshots, upload parts, course materials and credentials out of version control.
