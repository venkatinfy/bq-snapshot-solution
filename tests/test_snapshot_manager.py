"""Unit tests for the pure logic in snapshot_manager (no BigQuery calls).

BigQuery is never contacted: process_config tests pass a mock client, and
the rest exercise pure functions. Run with ``python -m pytest``.
"""
from datetime import date, datetime, timezone
from unittest import mock

import pytest
from google.api_core.exceptions import Forbidden, NotFound

import snapshot_manager as sm


def make_cfg(**overrides):
    """A valid DAILY rule; pass keyword overrides to vary a single field."""
    base = dict(
        config_id="sales-orders-daily",
        source_project="src-proj",
        source_dataset="sales",
        source_table="orders",
        snapshot_dataset="sales_snapshots",
        frequency="DAILY",
        retention_days=14,
    )
    base.update(overrides)
    return sm.SnapshotConfig(**base)


# --- is_due ---------------------------------------------------------------- #
def test_daily_always_due():
    assert sm.is_due(make_cfg(), date(2026, 12, 2))


@pytest.mark.parametrize("d,expected", [(date(2026, 12, 6), True), (date(2026, 12, 5), False)])
def test_weekly_due_on_schedule_day(d, expected):
    # 2026-12-06 is a Sunday (isoweekday 7)
    assert sm.is_due(make_cfg(frequency="WEEKLY", schedule_day=7), d) is expected


def test_weekly_defaults_to_monday():
    assert sm.is_due(make_cfg(frequency="WEEKLY"), date(2026, 11, 30))


def test_monthly_clamps_to_month_end():
    cfg = make_cfg(frequency="MONTHLY", schedule_day=31)
    assert sm.is_due(cfg, date(2026, 2, 28))
    assert not sm.is_due(cfg, date(2026, 2, 27))
    assert sm.is_due(cfg, date(2026, 1, 31))


# --- validate -------------------------------------------------------------- #
@pytest.mark.parametrize(
    "overrides",
    [
        {"source_table": "orders`; DROP TABLE x; --"},
        {"source_dataset": "sales.other"},
        {"snapshot_project": "bad project"},
        {"frequency": "HOURLY"},
        {"retention_days": 0},
        {"time_travel_offset_minutes": 7 * 24 * 60 + 1},
    ],
)
def test_validate_rejects_bad_rows(overrides):
    # Covers SQL injection attempts, dotted names, bad frequency and out-of-range values.
    with pytest.raises(ValueError):
        sm.validate(make_cfg(**overrides))


def test_validate_accepts_good_row():
    sm.validate(make_cfg(time_travel_offset_minutes=60, snapshot_project="snap-proj"))


# --- naming ---------------------------------------------------------------- #
def test_snapshot_table_id_defaults():
    assert sm.snapshot_table_id(make_cfg(), date(2026, 12, 2)) == "src-proj.sales_snapshots.orders_20261202"


def test_snapshot_table_id_custom():
    cfg = make_cfg(snapshot_project="snap-proj", snapshot_name_prefix="cust", suffix_format="%Y%m")
    assert sm.snapshot_table_id(cfg, date(2026, 12, 2)) == "snap-proj.sales_snapshots.cust_202612"


def test_snapshot_table_id_rejects_unsafe_suffix():
    with pytest.raises(ValueError):
        sm.snapshot_table_id(make_cfg(suffix_format="%Y %m"), date(2026, 12, 2))


# --- SQL ------------------------------------------------------------------- #
def test_build_sql_with_time_travel_and_labels():
    cfg = make_cfg(labels={"Team": "Data Platform", "tier": "gold"}, description='say "hi"')
    snap_ts = datetime(2026, 12, 2, 1, 0, tzinfo=timezone.utc)
    exp_ts = datetime(2026, 12, 16, 2, 0, tzinfo=timezone.utc)
    sql = sm.build_snapshot_sql(cfg, "p.d.orders_20261202", snap_ts, exp_ts)

    assert sql.startswith("CREATE SNAPSHOT TABLE `p.d.orders_20261202`\nCLONE `src-proj.sales.orders`")
    assert "FOR SYSTEM_TIME AS OF TIMESTAMP '2026-12-02 01:00:00.000000+00'" in sql
    assert "expiration_timestamp = TIMESTAMP '2026-12-16 02:00:00.000000+00'" in sql
    assert '("team", "data_platform")' in sql
    assert '("managed_by", "snapshot_manager")' in sql
    assert '("snapshot_config", "sales-orders-daily")' in sql
    assert 'description = "say \\"hi\\""' in sql


def test_build_sql_without_time_travel():
    sql = sm.build_snapshot_sql(make_cfg(), "p.d.t", None, datetime(2026, 12, 16, tzinfo=timezone.utc))
    assert "FOR SYSTEM_TIME" not in sql


# --- process_config -------------------------------------------------------- #
def _process(client, **kw):
    """Run process_config for the default rule on 2026-12-02 with ``client``."""
    return sm.process_config(client, make_cfg(), date(2026, 12, 2), "run-1", "dag-1", "test", kw.get("dry_run", False))


def test_dry_run_touches_nothing():
    client = mock.Mock()
    audit = _process(client, dry_run=True)
    assert audit["status"] == "DRY_RUN"
    client.get_table.assert_not_called()
    client.query.assert_not_called()


def test_existing_snapshot_is_skipped():
    # A bare Mock's get_table() succeeds, i.e. the snapshot already exists.
    client = mock.Mock()
    audit = _process(client)
    assert audit["status"] == "SKIPPED_EXISTS"
    client.query.assert_not_called()


def test_creates_snapshot_when_missing():
    client = mock.Mock()
    client.get_table.side_effect = NotFound("missing")
    client.query.return_value.job_id = "job-123"
    audit = _process(client)
    assert audit["status"] == "CREATED"
    assert audit["bq_job_id"] == "job-123"


def test_existence_check_error_is_recorded_as_failed():
    # Errors other than NotFound (e.g. permissions) must not abort the run.
    client = mock.Mock()
    client.get_table.side_effect = Forbidden("no access")
    audit = _process(client)
    assert audit["status"] == "FAILED"
    assert "no access" in audit["error_message"]


def test_create_error_is_recorded_as_failed():
    client = mock.Mock()
    client.get_table.side_effect = NotFound("missing")
    client.query.return_value.result.side_effect = RuntimeError("boom")
    audit = _process(client)
    assert audit["status"] == "FAILED"
    assert "boom" in audit["error_message"]
