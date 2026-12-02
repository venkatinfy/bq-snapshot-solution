-- =============================================================================
-- 04_sample_config_rows.sql
-- Example rules. Adjust projects / datasets before running.
-- Snapshot names come out as <snapshot_name_prefix>_<run date in suffix_format>,
-- e.g. orders_20261202 or customer_dim_202612.
-- =============================================================================

INSERT INTO `your-project.snapshot_admin.snapshot_config`
  (config_id, source_project, source_dataset, source_table,
   snapshot_project, snapshot_dataset, snapshot_name_prefix, suffix_format,
   frequency, schedule_day, retention_days, time_travel_offset_minutes,
   labels, owner, description, is_active, created_ts, updated_ts)
VALUES
  -- Daily snapshot kept for 14 days
  ('sales-orders-daily', 'your-project', 'sales', 'orders',
   NULL, 'sales_snapshots', 'orders', NULL,
   'DAILY', NULL, 14, NULL,
   [STRUCT('team' AS key, 'data-platform' AS value), STRUCT('tier' AS key, 'gold' AS value)],
   'data-platform', 'Daily recovery point for orders', TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

  -- Weekly snapshot (Sunday) kept for 90 days
  ('finance-ledger-weekly', 'your-project', 'finance', 'gl_ledger',
   NULL, 'finance_snapshots', 'gl_ledger', '%Y%m%d',
   'WEEKLY', 7, 90, NULL,
   [STRUCT('team' AS key, 'finance' AS value)],
   'finance-data', 'Weekly ledger recovery point', TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()),

  -- Month-end style snapshot (1st of month), taken as of 60 minutes ago, kept ~13 months
  ('customer-dim-monthly', 'your-project', 'mdm', 'customer_dim',
   NULL, 'mdm_snapshots', 'customer_dim', '%Y%m',
   'MONTHLY', 1, 400, 60,
   [STRUCT('team' AS key, 'mdm' AS value)],
   'mdm', 'Monthly customer dimension history', TRUE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP());
