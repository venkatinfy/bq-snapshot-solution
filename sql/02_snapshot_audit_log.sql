-- =============================================================================
-- 02_snapshot_audit_log.sql
-- Audit table: one row per snapshot attempt made by snapshot_manager.py.
-- Rows are inserted by the script; status is later advanced to EXPIRED once the
-- expiration_ts has passed (BigQuery drops the snapshot itself).
-- =============================================================================

CREATE TABLE IF NOT EXISTS `your-project.snapshot_admin.snapshot_audit_log` (
  audit_id             STRING    NOT NULL OPTIONS (description = 'UUID for this audit row'),
  run_id               STRING    NOT NULL OPTIONS (description = 'UUID shared by every row written in one script execution'),
  dag_run_id           STRING             OPTIONS (description = 'Airflow dag_run_id when launched from Composer'),
  config_id            STRING    NOT NULL OPTIONS (description = 'FK to snapshot_config.config_id'),

  source_table_fqn     STRING    NOT NULL OPTIONS (description = 'project.dataset.table of the base table'),
  snapshot_table_fqn   STRING    NOT NULL OPTIONS (description = 'project.dataset.table of the snapshot'),

  snapshot_ts          TIMESTAMP          OPTIONS (description = 'Point in time the snapshot data reflects'),
  snapshot_created_ts  TIMESTAMP          OPTIONS (description = 'When the CREATE SNAPSHOT job finished'),
  expiration_ts        TIMESTAMP          OPTIONS (description = 'expiration_timestamp set on the snapshot (auto-drop time)'),
  retention_days       INT64              OPTIONS (description = 'Retention applied at creation'),

  status               STRING    NOT NULL OPTIONS (description = 'CREATED | SKIPPED_EXISTS | FAILED | EXPIRED | DRY_RUN'),
  error_message        STRING             OPTIONS (description = 'Failure detail when status = FAILED'),
  executed_sql         STRING             OPTIONS (description = 'Generated CREATE SNAPSHOT TABLE statement'),
  bq_job_id            STRING             OPTIONS (description = 'BigQuery job id of the snapshot statement'),
  triggered_by         STRING             OPTIONS (description = 'composer | manual | other caller identity'),

  created_ts           TIMESTAMP NOT NULL OPTIONS (description = 'Audit row creation time (partition column)'),
  status_updated_ts    TIMESTAMP          OPTIONS (description = 'Last status transition time')
)
-- Partitioned by day so audit queries can prune by date; clustered by rule and
-- status because most lookups filter on those (e.g. failures for one rule).
-- The script writes rows with a load job, not streaming inserts, so the
-- EXPIRED UPDATE in mark_expired() can touch them immediately.
PARTITION BY DATE(created_ts)
CLUSTER BY config_id, status
OPTIONS (
  description = 'Audit trail of BigQuery snapshot creation, expiry and failures',
  require_partition_filter = FALSE
);
