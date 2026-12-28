
from pathlib import Path
from datetime import datetime, timezone
import json
import shutil
import uuid


# --------------------------------------------------
# 1. PROJECT CONFIGURATION
# --------------------------------------------------

ROOT = Path(__file__).resolve().parents[1]

SOURCE_DIR = ROOT / "data" / "source"
BRONZE_DIR = ROOT / "data" / "bronze"

TABLES = [
    "customers",
    "products",
    "stores",
    "orders",
    "sales_details"
]


# --------------------------------------------------
# 2. CREATE BRONZE BATCH
# --------------------------------------------------

def main():

    print("=" * 60)
    print("BRIGHTCART - BRONZE INGESTION")
    print("=" * 60)

    # Check source folder
    if not SOURCE_DIR.exists():
        raise FileNotFoundError(
            f"Source folder not found: {SOURCE_DIR}"
        )

    manifest_path = SOURCE_DIR / "_manifest.json"

    if not manifest_path.exists():
        raise FileNotFoundError(
            "Source manifest not found."
        )

    with open(manifest_path, "r", encoding="utf-8") as file:
        manifest = json.load(file)

    expected_counts = manifest["row_counts"]

    # Create unique batch ID
    batch_id = (
        "batch_"
        + datetime.now().strftime("%Y%m%d_%H%M%S")
        + "_"
        + uuid.uuid4().hex[:6]
    )

    batch_path = BRONZE_DIR / batch_id

    batch_path.mkdir(parents=True, exist_ok=False)

    print(f"\nBatch ID: {batch_id}")

    # Copy original files without modifying them
    print("\nCOPYING SOURCE FILES")

    copied_files = []

    for table in TABLES:

        source_file = SOURCE_DIR / f"{table}.csv"

        if not source_file.exists():
            raise FileNotFoundError(
                f"Missing source file: {source_file}"
            )

        destination = batch_path / source_file.name

        shutil.copy2(source_file, destination)

        copied_files.append(source_file.name)

        print(f"Copied: {source_file.name}")

    # Copy manifest
    shutil.copy2(
        manifest_path,
        batch_path / "_manifest.json"
    )

    copied_files.append("_manifest.json")

    # Create ingestion metadata
    metadata = {
        "batch_id": batch_id,
        "stage": "BRONZE",
        "status": "SUCCESS",
        "ingested_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "source_directory": "data/source",
        "batch_directory": str(
            batch_path.relative_to(ROOT)
        ),
        "seed": manifest.get("seed"),
        "row_counts": expected_counts,
        "files_copied": copied_files
    }

    metadata_path = batch_path / "ingestion_metadata.json"

    with open(
        metadata_path,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            metadata,
            file,
            indent=4
        )

    print("\n" + "=" * 60)
    print("BRONZE INGESTION COMPLETED")
    print("=" * 60)

    print(f"Batch ID: {batch_id}")
    print(f"Batch folder: {batch_path}")
    print(f"Files copied: {len(copied_files)}")
    print("Metadata file: ingestion_metadata.json")


# --------------------------------------------------
# 3. EXECUTION
# --------------------------------------------------

if __name__ == "__main__":
    main()
