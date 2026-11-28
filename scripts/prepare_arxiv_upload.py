from argparse import ArgumentParser
from pathlib import Path
from tempfile import TemporaryDirectory
from zlib import crc32


EXPECTED_BYTES = 5_727_486_423
EXPECTED_RECORDS = 3_261_651
EXPECTED_CRC32 = 0xEE97B98A
MAX_PART_BYTES = 2_000_000_000


def prepare_upload(source: Path, destination: Path) -> None:
    if destination.exists():
        raise FileExistsError(f"Upload directory already exists: {destination}")
    if source.stat().st_size != EXPECTED_BYTES:
        raise ValueError("The input size does not match the verified arXiv v313 snapshot.")

    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".arxiv-upload-", dir=destination.parent) as scratch:
        staging = Path(scratch) / "parts"
        staging.mkdir()
        records = total_bytes = checksum = part_number = 0
        with source.open("rb", buffering=2**20) as snapshot:
            line = snapshot.readline()
            while line:
                part_number += 1
                part = staging / f"part-{part_number:02}.jsonl"
                part_bytes = 0
                with part.open("xb", buffering=2**20) as output:
                    while line and part_bytes + len(line) <= MAX_PART_BYTES:
                        output.write(line)
                        part_bytes += len(line)
                        records += 1
                        checksum = crc32(line, checksum)
                        line = snapshot.readline()
                if not part_bytes:
                    raise ValueError("A JSON line exceeds the upload part size.")
                total_bytes += part_bytes
                print(f"Prepared {part.name} ({part_bytes:,} bytes)", flush=True)

        if (total_bytes, records, checksum, part_number) != (
            EXPECTED_BYTES, EXPECTED_RECORDS, EXPECTED_CRC32, 3
        ):
            raise ValueError("The prepared parts do not match the verified v313 snapshot.")

        staging.rename(destination)
    print(f"Verified {records:,} records and CRC32 {checksum:08x} in {destination}")


if __name__ == "__main__":
    parser = ArgumentParser(description="Prepare arXiv v313 for browser upload to Databricks.")
    parser.add_argument("source", type=Path, help="The extracted arXiv v313 JSON Lines snapshot.")
    parser.add_argument("destination", type=Path, help="A new directory for the upload parts.")
    args = parser.parse_args()
    prepare_upload(args.source, args.destination)
