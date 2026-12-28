
from pathlib import Path
from datetime import datetime
import json
import subprocess
import sys

from db import get_connection
from audit_logger import log_pipeline_run


# ============================================================
# PROJECT CONFIGURATION
# ============================================================

ROOT = Path(__file__).resolve().parents[1]
PYTHON_DIR = ROOT / "python"

PIPELINE_NAME = "BrightCart Retail Pipeline"

STAGES = [
    ("GENERATE", "generate_data.py"),
    ("INGESTION", "ingestion.py"),
    ("BRONZE", "bronze.py"),
    ("SILVER", "process_layers.py"),
    ("GOLD", "silver_to_gold.py"),
    ("DATA_QUALITY", "data_quality.py")
]


# ============================================================
# HELPER FUNCTIONS
# ============================================================

def read_json(path):

    if not path.exists():
        raise FileNotFoundError(f"File not found: {path}")

    with open(path, "r", encoding="utf-8") as file:
        return json.load(file)


def get_staging_count():

    conn = get_connection()

    try:
        with conn.cursor() as cur:

            tables = [
                "customers",
                "orders",
                "products",
                "stores",
                "sales_details"
            ]

            total = 0

            for table in tables:
                cur.execute(
                    f'SELECT COUNT(*) FROM staging."{table}"'
                )
                total += cur.fetchone()[0]

            return total

    finally:
        conn.close()


def get_gold_count():

    conn = get_connection()

    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM gold.fact_sales"
            )
            return cur.fetchone()[0]

    finally:
        conn.close()


def get_latest_bronze_batch():

    bronze_dir = ROOT / "data" / "bronze"

    if not bronze_dir.exists():
        raise FileNotFoundError("Bronze directory not found.")

    batches = [
        folder for folder in bronze_dir.iterdir()
        if folder.is_dir() and folder.name.startswith("batch_")
    ]

    if not batches:
        raise FileNotFoundError("No Bronze batch found.")

    return max(
        batches,
        key=lambda folder: folder.stat().st_mtime
    )


# ============================================================
# COLLECT STAGE ROW COUNTS
# ============================================================

def get_stage_counts(stage):

    if stage == "GENERATE":

        manifest = read_json(
            ROOT / "data" / "source" / "_manifest.json"
        )

        total = sum(manifest["row_counts"].values())

        return total, total

    elif stage == "INGESTION":

        manifest = read_json(
            ROOT / "data" / "source" / "_manifest.json"
        )

        source_total = sum(manifest["row_counts"].values())
        target_total = get_staging_count()

        return source_total, target_total

    elif stage == "BRONZE":

        batch = get_latest_bronze_batch()

        manifest = read_json(batch / "_manifest.json")

        total = sum(manifest["row_counts"].values())

        return total, total

    elif stage == "SILVER":

        summary = read_json(
            ROOT / "reports" / "layer_summary.json"
        )

        source_total = sum(
            summary["source_row_counts"].values()
        )

        target_total = sum(
            summary["silver_row_counts"].values()
        )

        return source_total, target_total

    elif stage == "GOLD":

        summary = read_json(
            ROOT / "reports" / "layer_summary.json"
        )

        source_total = summary["silver_row_counts"]["sales_details"]
        target_total = get_gold_count()

        return source_total, target_total

    elif stage == "DATA_QUALITY":

        total = get_gold_count()

        return total, total

    return 0, 0


# ============================================================
# EXECUTE AND AUDIT ONE STAGE
# ============================================================

def execute_stage(stage_name, script_name):

    script_path = PYTHON_DIR / script_name

    if not script_path.exists():
        raise FileNotFoundError(
            f"Script not found: {script_path}"
        )

    start_time = datetime.now()

    print("\n" + "=" * 65)
    print(f"STARTING STAGE: {stage_name}")
    print("=" * 65)

    try:

        subprocess.run(
            [sys.executable, str(script_path)],
            cwd=str(ROOT),
            check=True
        )

        source_rows, target_rows = get_stage_counts(stage_name)

        end_time = datetime.now()

        log_pipeline_run(
            pipeline_name=PIPELINE_NAME,
            layer_name=stage_name,
            start_time=start_time,
            end_time=end_time,
            source_rows=source_rows,
            target_rows=target_rows,
            status="SUCCESS",
            error_message=None
        )

        print(f"\n{stage_name}: SUCCESS")
        print(f"Source rows: {source_rows:,}")
        print(f"Target rows: {target_rows:,}")

    except Exception as error:

        end_time = datetime.now()

        try:

            log_pipeline_run(
                pipeline_name=PIPELINE_NAME,
                layer_name=stage_name,
                start_time=start_time,
                end_time=end_time,
                source_rows=0,
                target_rows=0,
                status="FAILED",
                error_message=str(error)[:4000]
            )

        except Exception as audit_error:

            print("Audit logging failed:", audit_error)

        print(f"\nSTAGE FAILED: {stage_name}")
        print("Error:", error)

        raise


# ============================================================
# MAIN PIPELINE
# ============================================================

def run_pipeline():

    pipeline_start = datetime.now()

    print("\n" + "*" * 65)
    print("BRIGHTCART RETAIL DATA ENGINEERING PIPELINE")
    print("*" * 65)

    try:

        for stage_name, script_name in STAGES:

            execute_stage(stage_name, script_name)

        pipeline_end = datetime.now()

        print("\n" + "*" * 65)
        print("BRIGHTCART PIPELINE COMPLETED SUCCESSFULLY")
        print("*" * 65)

        print("Start:", pipeline_start)
        print("End:", pipeline_end)
        print("Duration:", pipeline_end - pipeline_start)

    except Exception as error:

        print("\n" + "!" * 65)
        print("PIPELINE FAILED")
        print("!" * 65)

        print("Reason:", error)

        sys.exit(1)


# ============================================================
# PROGRAM ENTRY POINT
# ============================================================

if __name__ == "__main__":
    run_pipeline()
