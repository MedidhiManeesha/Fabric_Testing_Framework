1. Required Packages

pip install pytest requests azure-identity azure-storage-file-datalake mssql-python python-dotenv

2. Run the script

$env:ENV_FILE=".env.client"
pytest test_script.py -v -s
