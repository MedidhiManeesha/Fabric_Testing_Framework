import os
import json
import base64
import time
import struct
import requests
from pathlib import Path
from dotenv import load_dotenv
from mssql_python import connect
from azure.core.credentials import AccessToken
from azure.core.exceptions import ClientAuthenticationError
from azure.identity import AzureCliCredential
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

# Two accounts: one runs Fabric pipelines, the other reads ADLS and SQL.
# Both come from 'az login'. The optional config dirs keep two CLI sessions apart;
# when empty, the normal Azure CLI session is used.
FABRIC_USERNAME = os.environ["FABRIC_USERNAME"]
FABRIC_TENANT_ID = os.getenv("FABRIC_TENANT_ID")
FABRIC_AZURE_CONFIG_DIR = os.getenv("FABRIC_AZURE_CONFIG_DIR")
DATA_USERNAME = os.environ["DATA_USERNAME"]
DATA_TENANT_ID = os.getenv("DATA_TENANT_ID")
DATA_AZURE_CONFIG_DIR = os.getenv("DATA_AZURE_CONFIG_DIR")

# Clean hostnames
FABRIC_HOST = "api.fabric" + ".microsoft.com"
SQL_HOST = "database" + ".windows.net"
ADLS_URL = f"https://{ADLS_ACCOUNT_NAME}.dfs.core.windows.net"

FABRIC_SCOPE = f"https://{FABRIC_HOST}/.default"
SQL_SCOPE = f"https://{SQL_HOST}/.default"
STORAGE_SCOPE = "https://storage.azure.com/.default"


SSL_HINT = (
    "TLS certificate check failed, probably due to proxy inspection. Set REQUESTS_CA_BUNDLE to a PEM file "
    "containing the public root CAs plus your company's root CA (ask IT for it). Do not disable verification."
)


def error_hint(error) -> str:
    """Returns the error text, with a fix appended for common access and TLS problems."""
    text = str(error)
    lowered = text.lower()
    if "certificate_verify_failed" in lowered or "certificate verif" in lowered:
        return f"{text}\n  Fix: {SSL_HINT}"
    if "authorizationpermissionmismatch" in lowered or "authorizationfailure" in lowered:
        return f"{text}\n  Fix: {DATA_USERNAME} needs Storage Blob Data Reader, and network access to the storage account."
    if "login failed for user" in lowered or "permission was denied" in lowered:
        return f"{text}\n  Fix: {DATA_USERNAME} needs a database user in {AUDIT_SQL_DB} with SELECT on dbo.PIPELINE_RUN_LOG."
    return text


class CliAccount:
    """Gets tokens for one account from its existing 'az login' session."""

    def __init__(self, label: str, username: str, tenant_id: str | None, config_dir: str | None):
        self.label = label
        self.username = username
        self.tenant_id = tenant_id
        self.config_dir = str(Path(config_dir).expanduser().resolve()) if config_dir else None
        self._cli = AzureCliCredential(tenant_id=tenant_id or "", process_timeout=60)
        self._tokens: dict[str, AccessToken] = {}  # One token per scope, never shared between resources

    def get_token(self, *scopes: str, **kwargs) -> AccessToken:
        scope = scopes[0]
        token = self._tokens.get(scope)
        if token is None or token.expires_on - time.time() < 300:
            token = self._request_token(scope, **kwargs)
            self._check_account(token)
            self._tokens[scope] = token
        return token

    def _request_token(self, scope: str, **kwargs) -> AccessToken:
        # The Azure CLI picks its session from AZURE_CONFIG_DIR, so set it only for this call
        previous = os.environ.get("AZURE_CONFIG_DIR")
        if self.config_dir:
            os.environ["AZURE_CONFIG_DIR"] = self.config_dir
        try:
            return self._cli.get_token(scope, **kwargs)
        except ClientAuthenticationError as e:
            raise RuntimeError(f"[{self.label}] No token for {scope}: {self._explain(str(e))}") from e
        finally:
            if self.config_dir:
                if previous is None:
                    os.environ.pop("AZURE_CONFIG_DIR", None)
                else:
                    os.environ["AZURE_CONFIG_DIR"] = previous

    def _explain(self, text: str) -> str:
        lowered = text.lower()
        if "not found on path" in lowered:
            return f"{text}\n  Fix: install Azure CLI, then open a new terminal."
        if "certificate" in lowered:
            return error_hint(text)
        if "az login" in lowered or "aadsts" in lowered:
            return f"{text}\n  Fix: sign in as {self.username} with: {self._login_command()}"
        return text

    def _login_command(self) -> str:
        prefix = f'$env:AZURE_CONFIG_DIR="{self.config_dir}"; ' if self.config_dir else ""
        tenant = f" --tenant {self.tenant_id}" if self.tenant_id else ""
        return f"{prefix}az login{tenant} --allow-no-subscriptions"

    def _check_account(self, token: AccessToken):
        """Stops if the CLI session belongs to a different user than the env file says."""
        payload = token.token.split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        names = {
            claims[key].split("#")[-1].lower()  # Guests can appear as 'live.com#user@example.com'
            for key in ("upn", "unique_name", "preferred_username", "email")
            if claims.get(key)
        }
        if self.username.lower() not in names:
            found = ", ".join(sorted(names)) or "an account with no username"
            fix = self._login_command()
            if not self.config_dir:
                fix += (
                    f"\n  If the other account must stay signed in, first set {self.label.upper()}_AZURE_CONFIG_DIR "
                    "in the env file to give this one its own session."
                )
            raise RuntimeError(
                f"[{self.label}] Expected {self.username}, but Azure CLI is signed in as {found}.\n  Fix: {fix}"
            )


fabric_cred = CliAccount("fabric", FABRIC_USERNAME, FABRIC_TENANT_ID, FABRIC_AZURE_CONFIG_DIR)
data_cred = CliAccount("data", DATA_USERNAME, DATA_TENANT_ID, DATA_AZURE_CONFIG_DIR)


def check_sign_ins():
    """Gets a token for every resource up front, so sign-in problems show before a pipeline starts."""
    for account, scope in ((fabric_cred, FABRIC_SCOPE), (data_cred, STORAGE_SCOPE), (data_cred, SQL_SCOPE)):
        account.get_token(scope)
        print(f"[{account.label}] {account.username}: token OK for {scope}")


def call_fabric(method: str, url: str, **kwargs) -> requests.Response:
    headers = {"Authorization": f"Bearer {fabric_cred.get_token(FABRIC_SCOPE).token}"}
    try:
        resp = requests.request(method, url, headers=headers, **kwargs)
    except requests.exceptions.SSLError as e:
        raise RuntimeError(f"Fabric API: {e}\n  Fix: {SSL_HINT}") from e
    assert resp.status_code not in (401, 403), (
        f"Fabric refused {FABRIC_USERNAME} (HTTP {resp.status_code}). "
        f"Check their role on workspace {WORKSPACE_ID}: {resp.text}"
    )
    return resp


def get_adls_client() -> DataLakeServiceClient:
    return DataLakeServiceClient(account_url=ADLS_URL, credential=data_cred)


def get_audit_sql_connection():
    """Connects to Azure SQL / Fabric SQL using the data account's Azure CLI token (no browser popup or ODBC 18 needed)."""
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
        print(f"ADLS Folder '{TARGET_FOLDER}' check info: {error_hint(e)}")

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
            print(f"Audit DB check info: {error_hint(e)}")


def test_pipeline_end_to_end():
    check_sign_ins()

    # --- 1. BEFORE STATE ---
    inspect_environment_state("BEFORE PIPELINE RUN")

    # --- 2. TRIGGER & POLL FABRIC PIPELINE ---
    url = f"https://{FABRIC_HOST}/v1/workspaces/{WORKSPACE_ID}/items/{PIPELINE_ID}/jobs/instances?jobType=Pipeline"

    resp = call_fabric("POST", url, json={"executionData": {"parameters": PARAM_PAYLOAD}})
    assert resp.status_code == 202, f"Failed to trigger pipeline: {resp.text}"

    status_url = resp.headers["Location"]
    run_id = status_url.rstrip("/").split("/")[-1]
    print(f"Triggered Fabric Run ID: {run_id}")

    while True:
        time.sleep(5)
        job = call_fabric("GET", status_url).json()
        state = job.get("status")
        print(f"Pipeline Status: {state}")
        if state in ["Completed", "Failed", "Cancelled"]:
            assert state == "Completed", f"Pipeline failed: {job.get('failureReason')}"
            break

    # --- 3. AFTER STATE ---
    inspect_environment_state("AFTER PIPELINE RUN", run_id=run_id)
