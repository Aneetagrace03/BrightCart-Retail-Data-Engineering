from db import get_connection
from datetime import datetime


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
    cur = conn.cursor()

    try:
        cur.execute("""
            INSERT INTO audit.pipeline_log (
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
        cur.close()
        conn.close()


if __name__ == "__main__":
    start = datetime.now()

    log_pipeline_run(
        pipeline_name="BrightCart Retail Pipeline",
        layer_name="GOLD",
        start_time=start,
        end_time=datetime.now(),
        source_rows=986995,
        target_rows=986995,
        status="SUCCESS"
    )