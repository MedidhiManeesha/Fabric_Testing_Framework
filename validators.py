import csv
import io
from test_script import get_adls_client, get_audit_sql_connection, ADLS_CONTAINER


def get_watermark(process_id: str) -> str | None:
    if not process_id or not process_id.strip().isdigit():
        return None
    with get_audit_sql_connection() as conn:
        cur = conn.cursor()
        cur.execute(
            "SELECT LAST_WATERMARK FROM dbo.PROCESS_METADATA WHERE PROCESS_ID = ?",
            (int(process_id.strip()),),
        )
        row = cur.fetchone()
        return str(row[0]) if row and row[0] is not None else None


def reset_watermark(process_id: str):
    """Clears LAST_WATERMARK before an INIT case so INIT vs INCR comparison is repeatable."""
    if process_id and process_id.strip().isdigit():
        with get_audit_sql_connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE dbo.PROCESS_METADATA SET LAST_WATERMARK = NULL WHERE PROCESS_ID = ?",
                (int(process_id.strip()),),
            )
            conn.commit()


def get_run_log_summary(run_id: str) -> tuple[int, int]:
    """Returns (log_row_count, total_rows_copied) from PIPELINE_RUN_LOG for a given RUN_ID."""
    with get_audit_sql_connection() as conn:
        cur = conn.cursor()
        cur.execute(
            "SELECT COUNT(*), ISNULL(SUM(ROWS_COPIED), 0) FROM dbo.PIPELINE_RUN_LOG WHERE RUN_ID = ?",
            (run_id,),
        )
        row = cur.fetchone()
        return int(row[0]), int(row[1])


def get_error_log_count(run_id: str) -> int:
    """Returns count of logged errors in ERROR_LOG for negative scenarios."""
    with get_audit_sql_connection() as conn:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM dbo.ERROR_LOG WHERE RUN_ID = ?", (run_id,))
        return int(cur.fetchone()[0])


def count_adls_csv_rows(target_folder: str, run_id: str) -> int:
    """Counts data rows (excluding header) across landed CSV files for a specific RUN_ID."""
    fs = get_adls_client().get_file_system_client(ADLS_CONTAINER)
    run_path = f"{target_folder}/{run_id}"
    total_rows = 0
    try:
        for item in fs.get_paths(path=run_path):
            if not item.is_directory and item.name.endswith(".csv"):
                raw = fs.get_file_client(item.name).download_file().readall().decode("utf-8")
                rows = list(csv.reader(io.StringIO(raw)))
                if len(rows) > 1:
                    total_rows += len(rows) - 1
    except Exception:
        return 0
    return total_rows


def cleanup_adls_run_folder(target_folder: str, run_id: str):
    """Deletes temporary test files after a PASSED test to keep storage clean."""
    fs = get_adls_client().get_file_system_client(ADLS_CONTAINER)
    run_path = f"{target_folder}/{run_id}"
    try:
        fs.delete_directory(run_path)
    except Exception:
        pass
