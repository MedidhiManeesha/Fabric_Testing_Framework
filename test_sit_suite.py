import json
import time
import pytest
import pandas as pd
from pathlib import Path
from test_script import (
    WORKSPACE_ID,
    PIPELINE_ID,
    TARGET_FOLDER,
    FABRIC_HOST,
    check_sign_ins,
    call_fabric,
    error_hint,
)
from validators import (
    get_watermark,
    reset_watermark,
    get_run_log_summary,
    get_error_log_count,
    count_adls_csv_rows,
    cleanup_adls_run_folder,
)

TEST_CASES = json.loads(Path("config/test_cases.json").read_text())
REPORT_ROWS = []


@pytest.fixture(scope="module", autouse=True)
def verify_auth_once():
    check_sign_ins()


@pytest.mark.parametrize("tc", TEST_CASES, ids=lambda x: x["test_case_id"])
def test_fabric_parameter_scenarios(tc):
    tc_id = tc["test_case_id"]
    pid = tc["process_ids"]
    folder = tc.get("target_folder", TARGET_FOLDER)

    # 1. BEFORE STATE: Reset watermark for positive INIT runs
    if tc["load_type"] == "INIT" and tc["expected_status"] == "Completed":
        reset_watermark(pid)
    wm_before = get_watermark(pid)

    # 2. TRIGGER & POLL PIPELINE
    url = f"https://{FABRIC_HOST}/v1/workspaces/{WORKSPACE_ID}/items/{PIPELINE_ID}/jobs/instances?jobType=Pipeline"
    resp = call_fabric("POST", url, json={"executionData": {"parameters": tc["parameters"]}})
    assert resp.status_code == 202, f"Trigger failed: {resp.text}"

    status_url = resp.headers["Location"]
    run_id = status_url.rstrip("/").split("/")[-1]
    actual_status = "Unknown"
    failure_reason = ""

    while True:
        time.sleep(5)
        job = call_fabric("GET", status_url).json()
        actual_status = job.get("status")
        if actual_status in ["Completed", "Failed", "Cancelled"]:
            failure_reason = str(job.get("failureReason", ""))
            break

    # 3. AFTER STATE: Query SQL audit tables & ADLS landing files
    wm_after = get_watermark(pid)
    log_count, sql_rows = get_run_log_summary(run_id)
    adls_rows = count_adls_csv_rows(folder, run_id)
    error_count = get_error_log_count(run_id)

    # 4. RUN ASSERTIONS
    failures = []
    if actual_status != tc["expected_status"]:
        failures.append(f"Status: expected '{tc['expected_status']}', got '{actual_status}'")
    if adls_rows != tc["expected_rows"]:
        failures.append(f"ADLS rows: expected {tc['expected_rows']}, got {adls_rows}")
    if not tc.get("skip_sql_check") and tc["expected_status"] == "Completed" and sql_rows != tc["expected_rows"]:
        failures.append(f"SQL logged rows: expected {tc['expected_rows']}, got {sql_rows}")
    if tc.get("check_watermark_advance") and (not wm_after or wm_after == wm_before):
        failures.append(f"Watermark did not advance (before={wm_before}, after={wm_after})")
    if tc.get("check_error_log") and error_count == 0:
        failures.append("Expected row in dbo.ERROR_LOG for negative case, found 0")

    verdict = "PASS" if not failures else "FAIL"

    # Clean up ADLS test folder only if test passed (keep failed files for debugging)
    if verdict == "PASS" and adls_rows > 0:
        cleanup_adls_run_folder(folder, run_id)

    REPORT_ROWS.append({
        "Test_Case_ID": tc_id,
        "Description": tc["description"],
        "Load_Type": tc["load_type"],
        "Process_ID": pid,
        "Fabric_Run_ID": run_id,
        "Expected_Status": tc["expected_status"],
        "Actual_Status": actual_status,
        "Expected_Rows": tc["expected_rows"],
        "SQL_Logged_Rows": sql_rows,
        "ADLS_CSV_Rows": adls_rows,
        "Watermark_Before": wm_before,
        "Watermark_After": wm_after,
        "Error_Log_Count": error_count,
        "Verdict": verdict,
        "Details": " | ".join(failures) if failures else failure_reason,
    })

    assert not failures, error_hint(" ; ".join(failures))


def teardown_module(module):
    Path("reports").mkdir(exist_ok=True)
    report_path = Path("reports/sit_results.csv")
    pd.DataFrame(REPORT_ROWS).to_csv(report_path, index=False)
    print(f"\nReport generated: {report_path.resolve()}")
