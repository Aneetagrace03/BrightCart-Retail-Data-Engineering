
from pathlib import Path
from datetime import datetime
import json
import subprocess
import sys
import traceback

from db import get_connection
from audit_logger import log_pipeline_run


# ============================================================
# PROJECT CONFIGURATION
# ============================================================

ROOT = Path(__file__).resolve().parents[1]
PYTHON_DIR = ROOT / "python"
LOG_DIR = ROOT / "logs"

PIPELINE_NAME = "BrightCart Retail Pipeline"

# Current verified execution mode.
# Incremental loading will be enabled only after implementation
# and testing in silver_to_gold.py.

LOAD_TYPE = "FULL"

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

def write_log(log_file, message):
    """Write a message to the pipeline log file."""

    with open(log_file, "a", encoding="utf-8") as file:
        file.write(message + "\n")


def read_json(path):
    """Read a JSON file."""

    if not path.exists():
        raise FileNotFoundError(f"File not found: {path}")

    with open(path, "r", encoding="utf-8") as file:
        return json.load(file)


def get_staging_count():
    """Return the total records in staging tables."""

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
    """Return the number of Gold fact records."""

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
    """Find the latest Bronze batch."""

    bronze_dir = ROOT / "data" / "bronze"

    if not bronze_dir.exists():
        raise FileNotFoundError(
            "Bronze directory not found."
        )

    batches = [
        folder
        for folder in bronze_dir.iterdir()
        if folder.is_dir()
        and folder.name.startswith("batch_")
    ]

    if not batches:
        raise FileNotFoundError(
            "No Bronze batch found."
        )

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

        source_total = sum(
            manifest["row_counts"].values()
        )

        target_total = get_staging_count()

        return source_total, target_total

    elif stage == "BRONZE":

        batch = get_latest_bronze_batch()

        manifest = read_json(
            batch / "_manifest.json"
        )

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

        source_total = summary[
            "silver_row_counts"
        ]["sales_details"]

        target_total = get_gold_count()

        return source_total, target_total

    elif stage == "DATA_QUALITY":

        total = get_gold_count()

        return total, total

    return 0, 0


# ============================================================
# EXECUTE AND AUDIT ONE STAGE
# ============================================================

def execute_stage(stage_name, script_name, log_file):

    script_path = PYTHON_DIR / script_name

    if not script_path.exists():
        raise FileNotFoundError(
            f"Script not found: {script_path}"
        )

    start_time = datetime.now()

    message = (
        "\n" + "=" * 65 +
        f"\nSTARTING STAGE: {stage_name}" +
        "\n" + "=" * 65
    )

    print(message)
    write_log(log_file, message)

    try:

        # Execute the stage and save its output in the run log.
        with open(log_file, "a", encoding="utf-8") as log:

            subprocess.run(
                [sys.executable, str(script_path)],
                cwd=str(ROOT),
                stdout=log,
                stderr=subprocess.STDOUT,
                text=True,
                check=True
            )

        # Collect actual source and target counts.
        source_rows, target_rows = get_stage_counts(
            stage_name
        )

        end_time = datetime.now()

        # Record successful stage execution.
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

        result = (
            f"\n{stage_name}: SUCCESS\n"
            f"Source rows: {source_rows:,}\n"
            f"Target rows: {target_rows:,}\n"
        )

        print(result)
        write_log(log_file, result)

    except Exception as error:

        end_time = datetime.now()

        error_details = traceback.format_exc()

        write_log(
            log_file,
            f"\nSTAGE FAILED: {stage_name}\n{error_details}"
        )

        # Record the failed stage in PostgreSQL.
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

            write_log(
                log_file,
                f"Audit logging failed: {audit_error}"
            )

        print(f"\nSTAGE FAILED: {stage_name}")
        print("Error:", error)

        raise


# ============================================================
# MAIN PIPELINE
# ============================================================

def run_pipeline():

    LOG_DIR.mkdir(parents=True, exist_ok=True)

    pipeline_start = datetime.now()

    # Create a separate log file for every pipeline run.
    timestamp = pipeline_start.strftime(
        "%Y%m%d_%H%M%S_%f"
    )

    log_file = LOG_DIR / (
        f"brightcart_pipeline_{timestamp}.log"
    )

    header = (
        "\n" + "*" * 65 +
        "\nBRIGHTCART RETAIL DATA ENGINEERING PIPELINE" +
        f"\nLoad type: {LOAD_TYPE}" +
        f"\nStart time: {pipeline_start}" +
        "\n" + "*" * 65 + "\n"
    )

    print(header)
    write_log(log_file, header)

    try:

        for stage_name, script_name in STAGES:

            execute_stage(
                stage_name,
                script_name,
                log_file
            )

        pipeline_end = datetime.now()

        duration = pipeline_end - pipeline_start

        success_message = (
            "\n" + "*" * 65 +
            "\nBRIGHTCART PIPELINE COMPLETED SUCCESSFULLY" +
            f"\nStart: {pipeline_start}" +
            f"\nEnd: {pipeline_end}" +
            f"\nDuration: {duration}" +
            f"\nLog file: {log_file}" +
            "\n" + "*" * 65
        )

        print(success_message)
        write_log(log_file, success_message)

    except Exception as error:

        failure_message = (
            "\n" + "!" * 65 +
            "\nBRIGHTCART PIPELINE FAILED" +
            f"\nReason: {error}" +
            f"\nLog file: {log_file}" +
            "\n" + "!" * 65
        )

        print(failure_message)
        write_log(log_file, failure_message)

        sys.exit(1)


# ============================================================
# PROGRAM ENTRY POINT
# ============================================================

if __name__ == "__main__":
    run_pipeline()
