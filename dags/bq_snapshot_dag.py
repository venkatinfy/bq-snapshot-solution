"""Cloud Composer DAG: runs snapshot_manager.py on a schedule.

Deploy:
    <composer-bucket>/dags/bq_snapshot_dag.py
    <composer-bucket>/dags/scripts/snapshot_manager.py

Configure via Airflow Variables (all optional except the two tables + project):
    bq_snapshot_project        project used to run BigQuery jobs
    bq_snapshot_config_table   project.dataset.snapshot_config
    bq_snapshot_audit_table    project.dataset.snapshot_audit_log
    bq_snapshot_location       BigQuery location (e.g. US)

The Composer service account needs: bigquery.jobUser, bigquery.dataViewer on the
config table, bigquery.dataEditor on the audit table, bigquery.dataViewer on the
source tables and bigquery.dataEditor on the snapshot datasets.
"""
from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator

SCRIPTS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "scripts")


def _run_snapshots(run_date: str, dag_run_id: str, **_):
    if SCRIPTS_DIR not in sys.path:
        sys.path.insert(0, SCRIPTS_DIR)
    from datetime import date

    import snapshot_manager

    summary = snapshot_manager.run(
        project=Variable.get("bq_snapshot_project"),
        config_table=Variable.get("bq_snapshot_config_table"),
        audit_table=Variable.get("bq_snapshot_audit_table"),
        location=Variable.get("bq_snapshot_location", default_var=None),
        run_date=date.fromisoformat(run_date),
        dag_run_id=dag_run_id,
        triggered_by="composer",
    )
    if summary["failed"]:
        raise RuntimeError(f"{summary['failed']} snapshot(s) failed - see snapshot_audit_log: {summary}")
    return summary


default_args = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}

with DAG(
    dag_id="bq_snapshot_manager",
    description="Create BigQuery snapshots from config table with auto-expiry and audit logging",
    default_args=default_args,
    schedule="0 2 * * *",  # daily 02:00 UTC; rules decide which tables are due
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["bigquery", "snapshot", "backup"],
) as dag:
    PythonOperator(
        task_id="run_snapshot_manager",
        python_callable=_run_snapshots,
        op_kwargs={"run_date": "{{ ds }}", "dag_run_id": "{{ run_id }}"},
        execution_timeout=timedelta(hours=2),
    )
