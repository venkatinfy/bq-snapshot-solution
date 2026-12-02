#!/usr/bin/env python3
"""BigQuery snapshot manager.

Reads active rules from the snapshot config table, builds a dynamic
CREATE SNAPSHOT TABLE statement for every rule that is due on the run date,
sets expiration_timestamp (BigQuery auto-drops the snapshot at that time) and
records every attempt in the snapshot audit table.

Usage (standalone):
    python snapshot_manager.py \
        --project your-project \
        --config-table your-project.snapshot_admin.snapshot_config \
        --audit-table  your-project.snapshot_admin.snapshot_audit_log \
        --run-date 2026-12-02 [--config-id sales-orders-daily] [--dry-run]

Exit code is non-zero when any snapshot fails, so schedulers mark the run failed.
"""
from __future__ import annotations

import argparse
import calendar
import json
import logging
import re
import sys
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from google.api_core.exceptions import NotFound
from google.cloud import bigquery

LOG = logging.getLogger("snapshot_manager")

# Allowed characters for a single BigQuery identifier part (project, dataset or
# table). Anything outside this set is rejected before it reaches dynamic SQL,
# which is what keeps the backtick-quoted identifiers safe from injection.
_IDENT = re.compile(r"^[A-Za-z0-9_\-]+$")
# Characters NOT allowed in a BigQuery label key/value (lowercase, digits, _ and -).
_LABEL = re.compile(r"[^a-z0-9_\-]")
# BigQuery time travel only reaches back 7 days, so offsets beyond that would fail.
MAX_TIME_TRAVEL_MINUTES = 7 * 24 * 60
# Frequencies understood by is_due().
VALID_FREQUENCIES = {"DAILY", "WEEKLY", "MONTHLY"}


# --------------------------------------------------------------------------- #
# Models
# --------------------------------------------------------------------------- #
@dataclass
class SnapshotConfig:
    """One snapshot rule, i.e. one row of the snapshot_config table.

    Optional fields fall back to sensible defaults at use time:
    snapshot_project -> source_project, snapshot_name_prefix -> source_table,
    suffix_format -> "%Y%m%d", schedule_day -> 1.
    """

    config_id: str
    source_project: str
    source_dataset: str
    source_table: str
    snapshot_dataset: str
    frequency: str
    retention_days: int
    snapshot_project: Optional[str] = None
    snapshot_name_prefix: Optional[str] = None
    suffix_format: Optional[str] = None
    schedule_day: Optional[int] = None
    time_travel_offset_minutes: Optional[int] = None
    labels: Dict[str, str] = field(default_factory=dict)
    description: Optional[str] = None

    @classmethod
    def from_row(cls, row: bigquery.table.Row) -> "SnapshotConfig":
        """Build a config from a BigQuery result row.

        ``labels`` is stored as ARRAY<STRUCT<key, value>> in BigQuery and is
        turned into a plain dict here. ``frequency`` defaults to DAILY.
        """
        labels = {i["key"]: i["value"] for i in (row["labels"] or [])}
        return cls(
            config_id=row["config_id"],
            source_project=row["source_project"],
            source_dataset=row["source_dataset"],
            source_table=row["source_table"],
            snapshot_dataset=row["snapshot_dataset"],
            frequency=(row["frequency"] or "DAILY").upper(),
            retention_days=int(row["retention_days"]),
            snapshot_project=row["snapshot_project"],
            snapshot_name_prefix=row["snapshot_name_prefix"],
            suffix_format=row["suffix_format"],
            schedule_day=row["schedule_day"],
            time_travel_offset_minutes=row["time_travel_offset_minutes"],
            labels=labels,
            description=row["description"],
        )

    @property
    def source_fqn(self) -> str:
        """Fully qualified source table name: project.dataset.table."""
        return f"{self.source_project}.{self.source_dataset}.{self.source_table}"


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _check_ident(value: str, what: str) -> str:
    """Return ``value`` if it is a safe identifier part, else raise ValueError."""
    if not value or not _IDENT.match(value):
        raise ValueError(f"Invalid {what}: {value!r}")
    return value


def _check_fqn(value: str, what: str) -> str:
    """Validate a ``project.dataset.table`` name; every part must pass _check_ident."""
    parts = value.split(".")
    if len(parts) != 3:
        raise ValueError(f"{what} must be project.dataset.table, got {value!r}")
    for p in parts:
        _check_ident(p, what)
    return value


def _sanitize_label(value: str) -> str:
    """Coerce a value into a valid BigQuery label (lowercase, safe chars, max 63)."""
    return _LABEL.sub("_", str(value).lower())[:63]


def _ts_literal(ts: datetime) -> str:
    """Format a datetime as a UTC literal usable inside TIMESTAMP '...'."""
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f+00")


def _sql_string(value: str) -> str:
    """Quote a value as a BigQuery string literal (JSON escaping is valid BigQuery)."""
    return json.dumps(value)


def is_due(cfg: SnapshotConfig, run_date: date) -> bool:
    """Decide whether a rule should produce a snapshot on ``run_date``.

    DAILY   -> every day.
    WEEKLY  -> when the ISO weekday (1=Mon .. 7=Sun) equals schedule_day (default Mon).
    MONTHLY -> on day ``schedule_day`` of the month (default 1st). If the month is
               shorter (e.g. day 31 in February) the last day of the month is used.
    """
    if cfg.frequency == "DAILY":
        return True
    if cfg.frequency == "WEEKLY":
        return run_date.isoweekday() == (cfg.schedule_day or 1)
    if cfg.frequency == "MONTHLY":
        last_day = calendar.monthrange(run_date.year, run_date.month)[1]
        return run_date.day == min(cfg.schedule_day or 1, last_day)
    return False


def validate(cfg: SnapshotConfig) -> None:
    """Raise ValueError if the rule has unsafe identifiers or out-of-range values."""
    _check_ident(cfg.config_id, "config_id")
    _check_ident(cfg.source_project, "source_project")
    _check_ident(cfg.source_dataset, "source_dataset")
    _check_ident(cfg.source_table, "source_table")
    _check_ident(cfg.snapshot_dataset, "snapshot_dataset")
    if cfg.snapshot_project:
        _check_ident(cfg.snapshot_project, "snapshot_project")
    if cfg.frequency not in VALID_FREQUENCIES:
        raise ValueError(f"frequency must be one of {sorted(VALID_FREQUENCIES)}")
    if cfg.retention_days is None or cfg.retention_days < 1:
        raise ValueError("retention_days must be >= 1")
    if cfg.time_travel_offset_minutes is not None and not (
        0 <= cfg.time_travel_offset_minutes <= MAX_TIME_TRAVEL_MINUTES
    ):
        raise ValueError("time_travel_offset_minutes must be between 0 and 10080 (7 days)")


def snapshot_table_id(cfg: SnapshotConfig, run_date: date) -> str:
    """Return the target snapshot table, e.g. ``proj.snapshots.orders_20261202``.

    The name is ``<prefix>_<run_date formatted with suffix_format>``, so a re-run
    on the same date targets the same table (and is skipped if it already exists).
    """
    project = cfg.snapshot_project or cfg.source_project
    prefix = cfg.snapshot_name_prefix or cfg.source_table
    suffix = datetime(run_date.year, run_date.month, run_date.day).strftime(cfg.suffix_format or "%Y%m%d")
    name = f"{prefix}_{suffix}"
    _check_ident(name, "snapshot table name")
    return f"{project}.{cfg.snapshot_dataset}.{name}"


def build_snapshot_sql(
    cfg: SnapshotConfig, snapshot_fqn: str, snapshot_ts: Optional[datetime], expiration_ts: datetime
) -> str:
    """Build the dynamic CREATE SNAPSHOT TABLE statement for one rule.

    * ``snapshot_ts`` (optional) adds FOR SYSTEM_TIME AS OF for a time-travel snapshot.
    * ``expiration_ts`` is set as expiration_timestamp, so BigQuery drops the
      snapshot automatically when retention runs out (no cleanup job needed).
    * Labels from the rule are added, plus ``snapshot_config`` and ``managed_by``
      so snapshots can be traced back to the rule that created them.

    Identifiers are validated by the caller; string values are quoted with
    _sql_string so they cannot break out of the literal.
    """
    labels = {_sanitize_label(k): _sanitize_label(v) for k, v in cfg.labels.items()}
    labels["snapshot_config"] = _sanitize_label(cfg.config_id)
    labels["managed_by"] = "snapshot_manager"
    label_sql = ", ".join(f"({_sql_string(k)}, {_sql_string(v)})" for k, v in sorted(labels.items()))
    desc = cfg.description or f"Snapshot of {cfg.source_fqn} created by snapshot_manager"

    time_travel = ""
    if snapshot_ts is not None:
        time_travel = f"\nFOR SYSTEM_TIME AS OF TIMESTAMP '{_ts_literal(snapshot_ts)}'"

    return (
        f"CREATE SNAPSHOT TABLE `{snapshot_fqn}`\n"
        f"CLONE `{cfg.source_fqn}`{time_travel}\n"
        f"OPTIONS (\n"
        f"  expiration_timestamp = TIMESTAMP '{_ts_literal(expiration_ts)}',\n"
        f"  description = {_sql_string(desc)},\n"
        f"  labels = [{label_sql}]\n"
        f")"
    )


# --------------------------------------------------------------------------- #
# Core
# --------------------------------------------------------------------------- #
def load_configs(client: bigquery.Client, config_table: str, config_id: Optional[str]) -> List[bigquery.table.Row]:
    """Read active rules (optionally one ``config_id``) ordered by config_id.

    config_id is passed as a query parameter, never interpolated into the SQL.
    """
    _check_fqn(config_table, "config table")
    sql = f"SELECT * FROM `{config_table}` WHERE is_active"
    params = []
    if config_id:
        sql += " AND config_id = @config_id"
        params.append(bigquery.ScalarQueryParameter("config_id", "STRING", config_id))
    sql += " ORDER BY config_id"
    job = client.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=params))
    return list(job.result())


def table_exists(client: bigquery.Client, fqn: str) -> bool:
    """True if the table exists. Errors other than NotFound propagate to the caller."""
    try:
        client.get_table(fqn)
        return True
    except NotFound:
        return False


def process_config(
    client: bigquery.Client,
    cfg: SnapshotConfig,
    run_date: date,
    run_id: str,
    dag_run_id: Optional[str],
    triggered_by: str,
    dry_run: bool,
) -> Dict[str, Any]:
    """Create the snapshot for one due rule and return its audit row.

    Status values written to the audit row:
    DRY_RUN        - SQL built and logged only.
    SKIPPED_EXISTS - the snapshot for this date already exists (idempotent re-run).
    CREATED        - snapshot created; bq_job_id and snapshot_created_ts are set.
    FAILED         - any error (including the existence check); error_message is set.
    Exceptions are caught so one failing rule never stops the others.
    """
    now = datetime.now(timezone.utc)
    snapshot_fqn = snapshot_table_id(cfg, run_date)
    snapshot_ts = (
        now - timedelta(minutes=cfg.time_travel_offset_minutes)
        if cfg.time_travel_offset_minutes
        else None
    )
    # Retention is measured from the moment the snapshot is taken.
    expiration_ts = now + timedelta(days=cfg.retention_days)
    sql = build_snapshot_sql(cfg, snapshot_fqn, snapshot_ts, expiration_ts)

    # Audit row; keys match the columns of the snapshot_audit_log table.
    audit = {
        "audit_id": str(uuid.uuid4()),
        "run_id": run_id,
        "dag_run_id": dag_run_id,
        "config_id": cfg.config_id,
        "source_table_fqn": cfg.source_fqn,
        "snapshot_table_fqn": snapshot_fqn,
        "snapshot_ts": (snapshot_ts or now).isoformat(),
        "snapshot_created_ts": None,
        "expiration_ts": expiration_ts.isoformat(),
        "retention_days": cfg.retention_days,
        "status": None,
        "error_message": None,
        "executed_sql": sql,
        "bq_job_id": None,
        "triggered_by": triggered_by,
        "created_ts": now.isoformat(),
        "status_updated_ts": now.isoformat(),
    }

    if dry_run:
        LOG.info("[%s] DRY RUN:\n%s", cfg.config_id, sql)
        audit["status"] = "DRY_RUN"
        return audit

    try:
        if table_exists(client, snapshot_fqn):
            LOG.info("[%s] %s already exists - skipping", cfg.config_id, snapshot_fqn)
            audit["status"] = "SKIPPED_EXISTS"
            # Nothing new was created, so this row carries no expiry of its own.
            audit["expiration_ts"] = None
            return audit

        job = client.query(
            sql,
            job_config=bigquery.QueryJobConfig(labels={"managed_by": "snapshot_manager"}),
        )
        job.result()
        audit["status"] = "CREATED"
        audit["bq_job_id"] = job.job_id
        audit["snapshot_created_ts"] = datetime.now(timezone.utc).isoformat()
        LOG.info("[%s] created %s (expires %s)", cfg.config_id, snapshot_fqn, expiration_ts.isoformat())
    except Exception as exc:  # noqa: BLE001 - record any failure, keep processing other rules
        LOG.exception("[%s] failed to create %s", cfg.config_id, snapshot_fqn)
        audit["status"] = "FAILED"
        audit["error_message"] = str(exc)[:4000]
        audit["bq_job_id"] = getattr(getattr(exc, "query_job", None), "job_id", None)
    return audit


def write_audit(client: bigquery.Client, audit_table: str, rows: List[Dict[str, Any]]) -> None:
    """Append audit rows with a load job (no streaming buffer, so rows stay UPDATE-able)."""
    if not rows:
        return
    _check_fqn(audit_table, "audit table")
    job = client.load_table_from_json(
        rows,
        audit_table,
        job_config=bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            schema=client.get_table(audit_table).schema,
        ),
    )
    job.result()
    LOG.info("Wrote %d audit row(s) to %s", len(rows), audit_table)


def mark_expired(client: bigquery.Client, audit_table: str) -> int:
    """Advance CREATED rows past their expiration to EXPIRED (BigQuery has dropped them)."""
    _check_fqn(audit_table, "audit table")
    job = client.query(
        f"""
        UPDATE `{audit_table}`
        SET status = 'EXPIRED', status_updated_ts = CURRENT_TIMESTAMP()
        WHERE status = 'CREATED' AND expiration_ts < CURRENT_TIMESTAMP()
        """
    )
    job.result()
    n = job.num_dml_affected_rows or 0
    LOG.info("Marked %d audit row(s) as EXPIRED", n)
    return n


def run(
    project: str,
    config_table: str,
    audit_table: str,
    run_date: Optional[date] = None,
    config_id: Optional[str] = None,
    dag_run_id: Optional[str] = None,
    triggered_by: str = "manual",
    dry_run: bool = False,
    location: Optional[str] = None,
) -> Dict[str, Any]:
    """Process all active rules once and return a summary dict.

    Steps: load rules -> validate and check each is due -> create snapshots ->
    write audit rows (always, via ``finally``, unless dry_run) -> mark rows whose
    snapshot has passed its expiry as EXPIRED.

    Returns ``{"run_id", "created", "skipped", "failed", "marked_expired"}``.
    Callers (CLI, Airflow DAG) treat ``failed > 0`` as a failed run.
    """
    run_date = run_date or datetime.now(timezone.utc).date()
    run_id = str(uuid.uuid4())
    client = bigquery.Client(project=project, location=location)

    rows = load_configs(client, config_table, config_id)
    LOG.info("Run %s: %d active rule(s), run_date=%s, dry_run=%s", run_id, len(rows), run_date, dry_run)

    audit_rows: List[Dict[str, Any]] = []
    try:
        for row in rows:
            cfg_id = row["config_id"]
            try:
                cfg = SnapshotConfig.from_row(row)
                validate(cfg)
                if not is_due(cfg, run_date):
                    LOG.info("[%s] not due on %s (%s)", cfg.config_id, run_date, cfg.frequency)
                    continue
                audit_rows.append(
                    process_config(client, cfg, run_date, run_id, dag_run_id, triggered_by, dry_run)
                )
            except Exception as exc:  # noqa: BLE001 - bad config row must not stop the batch
                # Record the bad rule as FAILED so it shows up in the audit views.
                LOG.exception("[%s] invalid configuration", cfg_id)
                now = datetime.now(timezone.utc).isoformat()
                audit_rows.append(
                    {
                        "audit_id": str(uuid.uuid4()),
                        "run_id": run_id,
                        "dag_run_id": dag_run_id,
                        "config_id": cfg_id,
                        "source_table_fqn": f"{row['source_project']}.{row['source_dataset']}.{row['source_table']}",
                        "snapshot_table_fqn": "",
                        "status": "FAILED",
                        "error_message": f"Config error: {exc}"[:4000],
                        "triggered_by": triggered_by,
                        "created_ts": now,
                        "status_updated_ts": now,
                    }
                )
    finally:
        # Write whatever was processed, even if the loop itself blew up.
        if not dry_run:
            write_audit(client, audit_table, audit_rows)

    expired = 0 if dry_run else mark_expired(client, audit_table)
    summary = {
        "run_id": run_id,
        "created": sum(r["status"] == "CREATED" for r in audit_rows),
        "skipped": sum(r["status"] == "SKIPPED_EXISTS" for r in audit_rows),
        "failed": sum(r["status"] == "FAILED" for r in audit_rows),
        "marked_expired": expired,
    }
    LOG.info("Summary: %s", summary)
    return summary


def main(argv: Optional[List[str]] = None) -> int:
    """Command-line entry point. Returns 1 if any snapshot failed, else 0."""
    p = argparse.ArgumentParser(description="Create and track BigQuery snapshots from a config table")
    p.add_argument("--project", required=True, help="Project used to run BigQuery jobs")
    p.add_argument("--config-table", required=True, help="project.dataset.snapshot_config")
    p.add_argument("--audit-table", required=True, help="project.dataset.snapshot_audit_log")
    p.add_argument("--run-date", help="Logical date YYYY-MM-DD (default: today UTC)")
    p.add_argument("--config-id", help="Only process this rule")
    p.add_argument("--dag-run-id", help="Airflow dag_run_id for audit")
    p.add_argument("--triggered-by", default="manual")
    p.add_argument("--location", help="BigQuery location, e.g. US")
    p.add_argument("--dry-run", action="store_true", help="Print SQL, create nothing, write no audit")
    args = p.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    summary = run(
        project=args.project,
        config_table=args.config_table,
        audit_table=args.audit_table,
        run_date=date.fromisoformat(args.run_date) if args.run_date else None,
        config_id=args.config_id,
        dag_run_id=args.dag_run_id,
        triggered_by=args.triggered_by,
        dry_run=args.dry_run,
        location=args.location,
    )
    return 1 if summary["failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
