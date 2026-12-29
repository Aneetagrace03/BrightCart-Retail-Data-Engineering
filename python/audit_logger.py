
from db import get_connection


def log_pipeline_run(
    pipeline_name,
    layer_name,
    start_time,
    end_time,
    source_rows,
    target_rows,
    status,
    error_message=None
):
    conn = get_connection()

    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO audit.pipeline_runs (
                    pipeline_name,
                    layer_name,
                    start_time,
                    end_time,
                    source_rows,
                    target_rows,
                    status,
                    error_message
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
            """, (
                pipeline_name,
                layer_name,
                start_time,
                end_time,
                source_rows,
                target_rows,
                status,
                error_message
            ))

        conn.commit()
        print("Audit record saved successfully.")

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()
