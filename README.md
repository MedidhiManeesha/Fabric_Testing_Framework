=====================================================================================================
                         1. DATABASE & STORED PROCEDURES (datamanagement_db)
=====================================================================================================
  [Source Tables]                  [Control & Metadata]                  [Audit & Error Logs]
  - src_customers (5 rows)         - PROCESS_METADATA                    - PIPELINE_RUN_LOG
  - src_orders (7 rows)              (Stores source query, filter,         (Logs RUN_ID, STATUS,
                                      WATERMARK_COLUMN, LAST_WATERMARK,     ROWS_COPIED, watermarks)
                                      TARGET_CONTAINER, TARGET_FOLDER)   - ERROR_LOG
                                                                           (Logs invalid IDs & copy
  [Stored Procedures]                                                       failure messages)
  1. usp_validate_process_ids  --> Checks if p_process_ids exist & are active (throws error if invalid/blank)
  2. usp_get_process_list      --> Builds dynamic SQL query & computes (WATERMARK_LOW, WATERMARK_HIGH]
  3. usp_log_success           --> Inserts SUCCEEDED row in PIPELINE_RUN_LOG & updates LAST_WATERMARK
  4. usp_log_failure           --> Inserts error details into ERROR_LOG
=====================================================================================================
                                       ^                       |
            (Reads metadata, logs,     |                       | (Fabric executes SPs &
             & updates watermarks)     |                       |  copies data to ADLS)
                                       |                       v
=====================================================================================================
                         2. MICROSOFT FABRIC PIPELINE (acquire_sql / acquire_adls)
=====================================================================================================
  Inputs: p_process_ids, p_load_type (INIT/INCR), p_parent_run_id
    │
    ├─► [Set Variable: RUNID] (Inherits p_parent_run_id OR uses pipeline().RunId)
    ├─► [SP: Validate] ──(Fail)──► [SP: usp_log_failure] ──► [Fail Activity] (Stops & marks Failed)
    │         │
    │     (Success)
    │         ▼
    ├─► [Lookup: GetList] (Calls usp_get_process_list -> gets queries, target paths, watermarks)
    └─► [ForEach Process (Parallel)]
              │
              ▼
        [Copy Data: CopyCsv] ──► Writes CSV to ADLS: landing/<TARGET_FOLDER>/<RUNID>/<FILE_NAME>
              │
              ├──(Success)──► [SP: usp_log_success] (Logs rows copied + advances LAST_WATERMARK)
              └──(Failure)──► [SP: usp_log_failure] ──► [Fail Activity]
=====================================================================================================
          ^                                      |                                   ^

          | (1. Triggers via REST API            | (2. Reads landed CSVs             | (3. Resets watermarks
          |     & polls status)                  |     & deletes on PASS)            |     & checks logs)
          |                                      v                                   |
=====================================================================================================
                         3. PYTHON TEST RUNNER & VALIDATION (VS Code / Pytest)
=====================================================================================================
  [Inputs: .env.personal / .env.client + config/test_cases.json]
    │
    ├─► Step A (Auth): CliAccount ('az login' cached tokens for Fabric API, ADLS Storage, & SQL DB)
    ├─► Step B (Before Run): Resets LAST_WATERMARK = NULL (for INIT tests) & snapshots watermark
    ├─► Step C (Execute): POST to Fabric Job Scheduler REST API -> captures RUNID -> polls until done
    ├─► Step D (After Run - Multi-Layer Assertions via validators.py):
    │     1. Status Check:   Actual Fabric status == Expected_Status (Completed vs Failed)
    │     2. ADLS Check:     Downloads CSV from landing/<folder>/<RUNID>/ -> counts exact data rows
    │     3. SQL Audit Check: Queries PIPELINE_RUN_LOG (ROWS_COPIED) & ERROR_LOG (for negative tests)
    │     4. Watermark Check: Confirms LAST_WATERMARK moved forward after INIT/delta runs
    └─► Step E (Cleanup & Report): Deletes ADLS test folder if PASS -> writes reports/sit_results.csv
=====================================================================================================
