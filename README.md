# BigQuery Snapshot Solution

Config-driven creation, expiry and auditing of BigQuery table snapshots, scheduled by Cloud Composer.

```
snapshot_config (BQ)  ->  snapshot_manager.py  ->  CREATE SNAPSHOT TABLE ... OPTIONS(expiration_timestamp)
                                   |                         (BigQuery auto-drops at expiry)
                                   +--> snapshot_audit_log (BQ)
Composer DAG (bq_snapshot_manager) triggers the script daily
```

## Components

| Path | Purpose |
|---|---|
| `sql/01_snapshot_config.sql` | Config table: what to snapshot, where, how often, retention |
| `sql/02_snapshot_audit_log.sql` | Audit table definition (partitioned by `created_ts`, clustered by `config_id, status`) |
| `sql/03_audit_views.sql` | `v_active_snapshots`, `v_snapshot_run_summary` |
| `sql/04_sample_config_rows.sql` | Daily / weekly / monthly example rules |
| `scripts/snapshot_manager.py` | Reads config, builds dynamic SQL, creates snapshots, writes audit |
| `dags/bq_snapshot_dag.py` | Composer DAG, daily 02:00 UTC |
| `tests/` | Unit tests for `snapshot_manager.py` (no GCP access needed) |

## Behaviour

- **Due logic** is evaluated against the DAG logical date: DAILY always; WEEKLY on `schedule_day` (1=Mon..7=Sun); MONTHLY on `schedule_day` (clamped to month end).
- **Naming**: `<prefix>_<suffix>` where suffix is `suffix_format` applied to the run date (default `%Y%m%d`). Re-running the same date skips (`SKIPPED_EXISTS`), so retries are idempotent.
- **Auto-drop**: `expiration_timestamp = now + retention_days`, set natively on the snapshot. No cleanup job needed.
- **Consistency point**: optional `time_travel_offset_minutes` adds `FOR SYSTEM_TIME AS OF` (max 7 days).
- **Audit**: one row per attempt (`CREATED`, `SKIPPED_EXISTS`, `FAILED`, `DRY_RUN`). Each run also advances past-expiry `CREATED` rows to `EXPIRED`. Audit rows are written with a load job, so they stay UPDATE-able.
- **Failure handling**: one bad rule never blocks the others; the task fails at the end if any rule failed.
- **Safety**: identifiers are validated against `[A-Za-z0-9_-]` before being placed in SQL; labels are sanitised.

## Deploy

1. Replace `your-project.snapshot_admin` in `sql/*.sql`, then run 01 -> 02 -> 03 (and 04 for samples).
2. Copy `dags/bq_snapshot_dag.py` to the Composer `dags/` folder and `scripts/snapshot_manager.py` to `dags/scripts/`.
3. Set Airflow Variables: `bq_snapshot_project`, `bq_snapshot_config_table`, `bq_snapshot_audit_table` (optional `bq_snapshot_location`).
4. Grant the Composer service account: `bigquery.jobUser`; `dataViewer` on config + source tables; `dataEditor` on audit table and snapshot datasets.
5. `google-cloud-bigquery` ships with Composer images; add it as a PyPI package only if you need a newer version.

## Local test

```bash
pip install -r requirements.txt
python scripts/snapshot_manager.py \
  --project your-project \
  --config-table your-project.snapshot_admin.snapshot_config \
  --audit-table  your-project.snapshot_admin.snapshot_audit_log \
  --run-date 2026-12-02 --dry-run
```

## Unit tests

The pure logic (due dates, naming, validation, SQL generation, per-rule error handling) is covered by tests that need no GCP access. They also run in GitHub Actions on every push and pull request.

```bash
pip install -r requirements-dev.txt
python -m pytest -q
```

The latest saved run is in [`test-results/`](test-results/) (console output and JUnit XML). In CI, each run shows a results summary and uploads the reports as a `test-results` artifact.

## BigQuery constraints to remember

- Only standard tables can be snapshotted (not views or external tables).
- Snapshot dataset must be in the same location as the source dataset.
- Snapshots are read-only and billed for storage that differs from the base table.
- Pausing a rule: set `is_active = FALSE`. Changing `retention_days` only affects future snapshots.
