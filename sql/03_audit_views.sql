-- =============================================================================
-- 03_audit_views.sql
-- Convenience views over the audit log, for dashboards and on-call checks.
-- =============================================================================

-- Snapshots that should currently exist (created, not yet past expiration).
-- Uses expiration_ts directly, so it is accurate even before the script has
-- advanced the row to EXPIRED.
CREATE OR REPLACE VIEW `your-project.snapshot_admin.v_active_snapshots` AS
SELECT
  config_id,
  snapshot_table_fqn,
  source_table_fqn,
  snapshot_ts,
  expiration_ts,
  TIMESTAMP_DIFF(expiration_ts, CURRENT_TIMESTAMP(), HOUR) AS hours_until_expiry
FROM `your-project.snapshot_admin.snapshot_audit_log`
WHERE status = 'CREATED'
  AND expiration_ts > CURRENT_TIMESTAMP();

-- Daily outcome summary per rule. A non-zero `failed` means the rule needs a
-- look; last_error shows one of that day's error messages.
CREATE OR REPLACE VIEW `your-project.snapshot_admin.v_snapshot_run_summary` AS
SELECT
  DATE(created_ts) AS run_date,
  config_id,
  COUNTIF(status = 'CREATED')         AS created,
  COUNTIF(status = 'SKIPPED_EXISTS')  AS skipped_existing,
  COUNTIF(status = 'FAILED')          AS failed,
  MAX(error_message)                  AS last_error
FROM `your-project.snapshot_admin.snapshot_audit_log`
GROUP BY run_date, config_id;
