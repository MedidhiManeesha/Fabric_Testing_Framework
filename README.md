1. Required Packages

pip install pytest requests azure-identity azure-storage-file-datalake mssql-python python-dotenv

Azure CLI is also required: https://learn.microsoft.com/cli/azure/install-azure-cli

2. Sign in with Azure CLI

Account for Fabric pipelines:

az login --allow-no-subscriptions

Account for ADLS and SQL, if it is a different one (folder must match DATA_AZURE_CONFIG_DIR):

$env:AZURE_CONFIG_DIR="$HOME\.azure-sit-data"
az login --allow-no-subscriptions
Remove-Item Env:AZURE_CONFIG_DIR

Add --tenant <tenant id> if the account belongs to more than one tenant.

3. Run the script (this starts a real pipeline run)

$env:ENV_FILE=".env.client"
pytest test_script.py -v -s
