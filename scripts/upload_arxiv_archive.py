from argparse import ArgumentParser
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound


ARCHIVE_BYTES = 1_898_951_069


def main() -> None:
    parser = ArgumentParser(description="Upload the original arXiv ZIP to Databricks.")
    parser.add_argument("catalog", help="The Unity Catalog name selected in 00_setup.py.")
    parser.add_argument("--profile", default="research-navigator", help="Local Databricks auth profile.")
    args = parser.parse_args()

    source = Path(__file__).resolve().parents[1] / "data" / "archive.zip"
    if source.stat().st_size != ARCHIVE_BYTES:
        raise ValueError("Expected the original Kaggle ZIP. Run git lfs pull if you have a pointer file.")

    catalog = args.catalog.strip()
    if not catalog or "/" in catalog or catalog.lower() == "hive_metastore":
        raise ValueError("Set catalog to the Unity Catalog name selected in 00_setup.py.")
    target = f"/Volumes/{catalog}/bronze/raw_files/arxiv/v313/archive.zip"
    client = WorkspaceClient(profile=args.profile)

    try:
        existing = client.files.get_metadata(target)
    except NotFound:
        client.files.upload_from(target, str(source), overwrite=False)
        existing = client.files.get_metadata(target)

    if existing.content_length != ARCHIVE_BYTES:
        raise ValueError(f"The file at {target} does not match the expected archive size.")
    print(f"Original v313 archive available at {target}")


if __name__ == "__main__":
    main()
