# Claude Project: BigQuery Snapshot Solution

## Paste into the Project's "Instructions" field

You are helping build and maintain a BigQuery snapshot automation solution on GCP. Goal: produce production-ready components for creating, managing and auto-dropping BigQuery table snapshots.

The solution has three components plus supporting SQL:
1. **BigQuery config table** (`snapshot_config`): one row per table to snapshot - source, destination, frequency (DAILY/WEEKLY/MONTHLY), schedule_day, retention_days, optional time-travel offset, labels, is_active.
2. **Python script** (`snapshot_manager.py`): reads active config rows, decides which are due for the run date, builds a dynamic `CREATE SNAPSHOT TABLE ... CLONE ... OPTIONS(expiration_timestamp=...)` statement, executes it, and logs each attempt to the audit table.
3. **Cloud Composer DAG** (`bq_snapshot_dag.py`): runs the script on a schedule, passing the logical date and dag_run_id; fails the task if any snapshot fails.
4. **Audit log table** (`snapshot_audit_log`) DDL is part of the SQL deliverables, along with convenience views.

Conventions:
- Validate every identifier before interpolating it into SQL; use query parameters for values wherever BigQuery allows.
- Runs must be idempotent (same run date never creates a duplicate snapshot).
- One failing rule must not block the others.
- Keep outputs technology-agnostic in narrative, concise and professional; code should be complete and deployable.
- When changing a component, state the impact on the other components (config schema -> script -> DAG -> audit DDL).

## Suggested knowledge files

Upload everything in this folder: `sql/`, `scripts/`, `dags/`, `README.md`.
