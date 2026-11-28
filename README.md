# Research Navigator

Research Navigator uses historical publication metadata to help students explore academic literature and citation relationships. The data engineering pipeline ingests a versioned source snapshot and prepares Silver tables for the team's Gold layer.

## Data flow

```text
Kaggle CSV -> Unity Catalog Volume -> Bronze Delta -> profiling -> Silver Delta
```

Download and extract the source locally. Keep the original CSV outside the repository and upload it to a managed Unity Catalog Volume. Use an available catalog in the team's workspace and record its name before configuring the ingestion notebook.

- **Bronze** preserves the source columns and adds ingestion metadata. Verify the file identity and row count, and use a repeatable batch load for the snapshot.
- **Silver** applies the rules established during profiling. The planned tables are `papers` (one row per paper), `paper_authors` (one row per author position on a paper), and `paper_references` (one row per directed citation pair).

The source version, file checksum, schema and CSV checks are recorded in the [source verification notes](docs/source-verification.md).

## Notebooks

The `.py` files in `notebooks/` use the Databricks source notebook format. Open them as notebooks in Databricks and review their source in Git.

| Notebook | Purpose | Status |
| --- | --- | --- |
| `00_setup.py` | Check the active catalog and which catalogs are visible from Spark. | Ready for a workspace run |
| `01_bronze.py` | Verify CSV parsing on a small sample and load the full snapshot into Bronze Delta. | Planned |
| `02_profile.py` | Measure missing values, duplicate keys, parsing issues and citation coverage. | Planned |
| `03_silver_and_quality.py` | Build the typed Silver tables and validate their keys, counts and relationships. | Planned |
| `04_benchmarks.py` | Compare equivalent CSV and Delta operations and measure joins at several input sizes. | Planned |

## First workspace check

Open `notebooks/00_setup.py` in a Databricks Git folder or import the local source file through the Workspace UI. Run it on Databricks Free Edition serverless compute. Confirm that Spark returns the current catalog and schema and lists the catalogs visible to your user. Then select the project catalog and verify that you can create or use a managed Volume there.

Keep raw data, course materials, credentials and generated data files outside the public repository.
