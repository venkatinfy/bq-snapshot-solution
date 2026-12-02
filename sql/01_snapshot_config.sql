-- =============================================================================
-- 01_snapshot_config.sql
-- Control table: one row per table that should be snapshotted on a schedule.
-- Replace `your-project.snapshot_admin` with your admin project / dataset.
--
-- Run order: 01 (this file) -> 02 audit table -> 03 views -> 04 sample rules.
-- snapshot_manager.py reads every row WHERE is_active, checks whether the rule
-- is due on the run date, then builds a CREATE SNAPSHOT TABLE statement from it.
-- Identifier columns are validated by the script (letters, digits, _ and -).
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS `your-project.snapshot_admin`
OPTIONS (location = 'US', description = 'Snapshot automation control + audit objects');

CREATE TABLE IF NOT EXISTS `your-project.snapshot_admin.snapshot_config` (
  config_id                   STRING    NOT NULL OPTIONS (description = 'Unique, stable id for the rule (lowercase letters, digits, _ and -)'),

  -- Source (must be a standard BigQuery table; views / external tables cannot be snapshotted)
  source_project              STRING    NOT NULL OPTIONS (description = 'Project holding the base table'),
  source_dataset              STRING    NOT NULL OPTIONS (description = 'Dataset holding the base table'),
  source_table                STRING    NOT NULL OPTIONS (description = 'Base table to snapshot'),

  -- Destination (must be in the same location/region as the source dataset)
  snapshot_project            STRING             OPTIONS (description = 'Destination project. NULL = source_project'),
  snapshot_dataset            STRING    NOT NULL OPTIONS (description = 'Destination dataset for the snapshot tables'),
  snapshot_name_prefix        STRING             OPTIONS (description = 'Snapshot table name prefix. NULL = source_table'),
  suffix_format               STRING             OPTIONS (description = 'Python strftime suffix appended to the prefix. NULL = %Y%m%d'),

  -- Scheduling (evaluated against the DAG logical date)
  frequency                   STRING    NOT NULL OPTIONS (description = 'DAILY | WEEKLY | MONTHLY'),
  schedule_day                INT64              OPTIONS (description = 'WEEKLY: 1=Mon..7=Sun. MONTHLY: day of month (clamped to month end). Ignored for DAILY'),

  -- Retention / consistency point
  retention_days              INT64     NOT NULL OPTIONS (description = 'Days until BigQuery auto-drops the snapshot (expiration_timestamp)'),
  time_travel_offset_minutes  INT64              OPTIONS (description = 'Snapshot the table as of N minutes ago (max 7 days). NULL = now'),

  -- Metadata
  labels                      ARRAY<STRUCT<key STRING, value STRING>> OPTIONS (description = 'Labels applied to every snapshot created by this rule'),
  owner                       STRING             OPTIONS (description = 'Owning team or person'),
  description                 STRING             OPTIONS (description = 'Why this snapshot exists'),
  is_active                   BOOL      NOT NULL OPTIONS (description = 'FALSE pauses the rule without deleting it'),
  created_ts                  TIMESTAMP NOT NULL OPTIONS (description = 'Row creation time'),
  updated_ts                  TIMESTAMP          OPTIONS (description = 'Last modification time'),

  -- BigQuery does not enforce keys; keep config_id unique yourself.
  PRIMARY KEY (config_id) NOT ENFORCED
)
OPTIONS (description = 'Snapshot rules read by snapshot_manager.py');
