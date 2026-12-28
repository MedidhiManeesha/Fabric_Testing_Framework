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

# Two sign-ins: one account runs Fabric pipelines, the other reads ADLS and SQL
FABRIC_USERNAME = os.environ["FABRIC_USERNAME"]
FABRIC_TENANT_ID = os.getenv("FABRIC_TENANT_ID")
DATA_USERNAME = os.environ["DATA_USERNAME"]
DATA_TENANT_ID = os.getenv("DATA_TENANT_ID")

# Clean hostnames
FABRIC_HOST = "api.fabric" + ".microsoft.com"
SQL_HOST = "database" + ".windows.net"
ADLS_URL = f"https://{ADLS_ACCOUNT_NAME}.dfs.core.windows.net"

FABRIC_SCOPE = f"https://{FABRIC_HOST}/.default"
SQL_SCOPE = f"https://{SQL_HOST}/.default"
STORAGE_SCOPE = "https://storage.azure.com/.default"


def get_cached_credential(label: str, username: str, tenant_id: str | None, scope: str) -> DeviceCodeCredential:
    """Signs in one account, reusing its own cached session so you only sign in once per account."""
    record_path = Path(f".auth_record.{label}.json")
    auth_record = None

    if record_path.exists():
        auth_record = AuthenticationRecord.deserialize(record_path.read_text())
        if auth_record.username.lower() != username.lower():
            auth_record = None  # Saved session belongs to another account, so sign in again

    def show_prompt(verification_uri, user_code, _expires_on):
        print(
            f"\n[{label}] Sign in as {username}: open {verification_uri} and enter code {user_code}"
            "\n  Use a private browser window so the other account is not picked up.",
            flush=True,
        )

    options = {"tenant_id": tenant_id} if tenant_id else {}
    credential = DeviceCodeCredential(
        cache_persistence_options=TokenCachePersistenceOptions(name=f"fabric_sit_framework_cache_{label}"),
        authentication_record=auth_record,
        prompt_callback=show_prompt,
        **options,
    )

    if auth_record is None:
        # Triggers device login once and saves the session record for future runs
        record = credential.authenticate(scopes=[scope])
        if record.username.lower() != username.lower():
            raise RuntimeError(f"[{label}] Expected sign-in as {username}, but got {record.username}")
        record_path.write_text(record.serialize())

    return credential


fabric_cred = get_cached_credential("fabric", FABRIC_USERNAME, FABRIC_TENANT_ID, FABRIC_SCOPE)
data_cred = get_cached_credential("data", DATA_USERNAME, DATA_TENANT_ID, STORAGE_SCOPE)


def get_adls_client() -> DataLakeServiceClient:
    return DataLakeServiceClient(account_url=ADLS_URL, credential=data_cred)


def get_audit_sql_connection():
    """Connects to Azure SQL / Fabric SQL using the data account's cached Entra ID token (no browser popup or ODBC 18 needed)."""
    raw_token = data_cred.get_token(SQL_SCOPE).token.encode("UTF-16-LE")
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
    fabric_token = fabric_cred.get_token(FABRIC_SCOPE).token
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
