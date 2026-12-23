import os
import json
import time
import struct
import requests
from pathlib import Path
from dotenv import load_dotenv
from mssql_python import connect
from azure.identity import (
    DeviceCodeCredential,
    AuthenticationRecord,
    TokenCachePersistenceOptions,
)
from azure.storage.filedatalake import DataLakeServiceClient

# 1. Load environment config 
env_file = os.getenv("ENV_FILE", ".env.personal")
load_dotenv(env_file)

WORKSPACE_ID = os.environ["WORKSPACE_ID"]
PIPELINE_ID = os.environ["PIPELINE_ID"]
AUDIT_SQL_SERVER = os.environ["AUDIT_SQL_SERVER"]
AUDIT_SQL_DB = os.environ["AUDIT_SQL_DB"]
ADLS_ACCOUNT_NAME = os.environ["ADLS_ACCOUNT_NAME"]
ADLS_CONTAINER = os.getenv("ADLS_CONTAINER", "landing")
TARGET_FOLDER = os.environ["TARGET_FOLDER"]
PARAM_PAYLOAD = json.loads(os.environ["PARAM_PAYLOAD"])

# Clean hostnames
FABRIC_HOST = "api.fabric" + ".microsoft.com"
SQL_HOST = "database" + ".windows.net"
ADLS_URL = f"https://{ADLS_ACCOUNT_NAME}.dfs.core.windows.net"

AUTH_RECORD_PATH = Path(".auth_record.json")


def get_cached_credential() -> DeviceCodeCredential:
    """Reuses cached Windows Credential Manager tokens so you only sign in once."""
    cache_options = TokenCachePersistenceOptions(name="fabric_sit_framework_cache")
    auth_record = None

    if AUTH_RECORD_PATH.exists():
        auth_record = AuthenticationRecord.deserialize(AUTH_RECORD_PATH.read_text())

    cred = DeviceCodeCredential(
        cache_persistence_options=cache_options,
        authentication_record=auth_record,
    )

    if auth_record is None:
        # Triggers device login once and saves the session record for future runs
        record = cred.authenticate(scopes=[f"https://{FABRIC_HOST}/.default"])
        AUTH_RECORD_PATH.write_text(record.serialize())

    return cred


cred = get_cached_credential()


def get_adls_client() -> DataLakeServiceClient:
    return DataLakeServiceClient(account_url=ADLS_URL, credential=cred)


def get_audit_sql_connection():
    """Connects to Azure SQL / Fabric SQL using the cached Entra ID token (no browser popup or ODBC 18 needed)."""
    raw_token = cred.get_token(f"https://{SQL_HOST}/.default").token.encode("UTF-16-LE")
    token_struct = struct.pack(f"<I{len(raw_token)}s", len(raw_token), raw_token)
    conn_str = (
        f"Server={AUDIT_SQL_SERVER};"
        f"Database={AUDIT_SQL_DB};"
        f"Encrypt=yes;TrustServerCertificate=no;"
    )
    return connect(conn_str, attrs_before={1256: token_struct})


def inspect_environment_state(stage_label: str, run_id: str = None):
    print(f"\n{'='*15} {stage_label} ({env_file}) {'='*15}")

    # 1. Check ADLS Landing Folder Files
    try:
        fs_client = get_adls_client().get_file_system_client(ADLS_CONTAINER)
        paths = [p.name for p in fs_client.get_paths(path=TARGET_FOLDER) if not p.is_directory]
        print(f"ADLS '{ADLS_CONTAINER}/{TARGET_FOLDER}' | Total Files: {len(paths)}")
        for p in paths[-5:]:
            print(f"  File -> {p}")
    except Exception as e:
        print(f"ADLS Folder '{TARGET_FOLDER}' check info: {e}")

    # 2. Check SQL Audit Log (after pipeline finishes)
    if run_id:
        try:
            with get_audit_sql_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(
                    "SELECT RUN_ID, PROCESS_ID, STATUS, ROWS_COPIED FROM dbo.PIPELINE_RUN_LOG WHERE RUN_ID = ?",
                    (run_id,),
                )
                rows = cursor.fetchall()
                print(f"{AUDIT_SQL_DB} Log Rows for RUN_ID '{run_id}': {len(rows)}")
                for row in rows:
                    print(f"  Log -> {tuple(row)}")
        except Exception as e:
            print(f"Audit DB check info: {e}")


def test_pipeline_end_to_end():
    # --- 1. BEFORE STATE ---
    inspect_environment_state("BEFORE PIPELINE RUN")

    # --- 2. TRIGGER & POLL FABRIC PIPELINE ---
    fabric_token = cred.get_token(f"https://{FABRIC_HOST}/.default").token
    headers = {"Authorization": f"Bearer {fabric_token}", "Content-Type": "application/json"}
    url = f"https://{FABRIC_HOST}/v1/workspaces/{WORKSPACE_ID}/items/{PIPELINE_ID}/jobs/instances?jobType=Pipeline"

    resp = requests.post(url, headers=headers, json={"executionData": {"parameters": PARAM_PAYLOAD}})
    assert resp.status_code == 202, f"Failed to trigger pipeline: {resp.text}"

    status_url = resp.headers["Location"]
    run_id = status_url.rstrip("/").split("/")[-1]
    print(f"Triggered Fabric Run ID: {run_id}")

    while True:
        time.sleep(5)
        job = requests.get(status_url, headers=headers).json()
        state = job.get("status")
        print(f"Pipeline Status: {state}")
        if state in ["Completed", "Failed", "Cancelled"]:
            assert state == "Completed", f"Pipeline failed: {job.get('failureReason')}"
            break

    # --- 3. AFTER STATE ---
    inspect_environment_state("AFTER PIPELINE RUN", run_id=run_id)
