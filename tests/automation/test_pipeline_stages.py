"""Offline unit tests for pipeline stage CLI, failure blocking, and CI/CD hygiene."""

import json
import subprocess
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
AUTO_DIR = REPO_ROOT / "aws_dbt_snowflake_project" / "automation"
if str(AUTO_DIR) not in sys.path:
    sys.path.insert(0, str(AUTO_DIR))

import pipeline  # noqa: E402


def test_cdc_failure_blocks_dbt():
    called = []
    with (
        patch.object(pipeline, "verify_prerequisites", return_value=["python", "-m", "dbt"]),
        patch.object(pipeline, "capture_snowflake_cdc", side_effect=RuntimeError("CDC failed")),
        patch.object(pipeline, "run_dbt_stage", side_effect=lambda *a, **kw: called.append(a)),
    ):
        with pytest.raises(RuntimeError, match="CDC failed"):
            pipeline.run_pipeline(skip_cdc_capture=False, target="dev", skip_lock=True)

    assert called == []


def test_run_pipeline_does_not_duplicate_gold_test_or_use_full_refresh():
    seen = []
    with (
        patch.object(pipeline, "verify_prerequisites", return_value=["python", "-m", "dbt"]),
        patch.object(pipeline, "capture_snowflake_cdc", return_value={"procedure_called": False}),
        patch.object(pipeline, "run_dbt_stage", side_effect=lambda cmd, args, target, **kw: seen.append(args)),
        patch.object(pipeline, "log_reconciliation_snapshot", return_value={"reconciliation": {}, "duplicates": {}}),
    ):
        pipeline.run_pipeline(skip_cdc_capture=False, target="dev", skip_lock=True)

    assert seen == [
        ["debug"],
        ["compile"],
        ["run", "--select", "bronze"],
        ["run", "--select", "silver"],
        ["test", "--select", "silver"],
        ["run", "--select", "gold"],
        ["test", "--select", "obt"],
    ]
    assert all("--full-refresh" not in args for args in seen)


def test_downstream_failure_stops_and_skip_cdc_retry_works():
    executed = []

    def fail_silver(dbt_cmd, args, target, **kw):
        executed.append(" ".join(args))
        if args == ["run", "--select", "silver"]:
            raise subprocess.CalledProcessError(1, args)

    with (
        patch.object(pipeline, "verify_prerequisites", return_value=["python", "-m", "dbt"]),
        patch.object(pipeline, "capture_snowflake_cdc", return_value={"procedure_called": True}),
        patch.object(pipeline, "run_dbt_stage", side_effect=fail_silver),
        patch.object(pipeline, "log_reconciliation_snapshot"),
    ):
        with pytest.raises(subprocess.CalledProcessError):
            pipeline.run_pipeline(skip_cdc_capture=False, target="dev", skip_lock=True)

    assert executed == ["debug", "compile", "run --select bronze", "run --select silver"]

    retry_executed = []
    with (
        patch.object(pipeline, "verify_prerequisites", return_value=["python", "-m", "dbt"]),
        patch.object(pipeline, "capture_snowflake_cdc", side_effect=AssertionError("should be skipped")),
        patch.object(pipeline, "run_dbt_stage", side_effect=lambda cmd, args, target, **kw: retry_executed.append(" ".join(args))),
        patch.object(pipeline, "log_reconciliation_snapshot", return_value={"reconciliation": {}, "duplicates": {}}),
    ):
        pipeline.run_pipeline(skip_cdc_capture=True, target="dev", skip_lock=True)

    assert "test --select obt" in retry_executed


def test_execute_single_stage_records_status_and_summary(tmp_path):
    status_file = tmp_path / "pipeline_status.json"
    summary_file = tmp_path / "summary.md"

    with patch.object(
        pipeline,
        "capture_snowflake_cdc",
        return_value={
            "procedure_called": True,
            "procedure_result": "CDC capture complete | hosts=0, listings=0, bookings=10",
            "pending_before": {"hosts": False, "listings": False, "bookings": True},
            "pending_after": {"hosts": False, "listings": False, "bookings": False},
            "before_counts": {"hosts": 0, "listings": 0, "bookings": 5000},
            "after_counts": {"hosts": 0, "listings": 0, "bookings": 5010},
            "captured_deltas": {"hosts": 0, "listings": 0, "bookings": 10},
        },
    ):
        pipeline.execute_single_stage(
            stage="capture-cdc",
            target="dev",
            status_file=status_file,
        )

    pipeline.execute_single_stage(
        stage="summary",
        status_file=status_file,
        summary_file=summary_file,
        run_id="12345",
        commit_sha="abc123",
        trigger="workflow_dispatch",
        final_status="success",
    )

    status_data = json.loads(status_file.read_text(encoding="utf-8"))
    assert status_data["stages"][0]["stage"] == "capture-cdc"
    assert status_data["stages"][0]["status"] == "success"
    assert status_data["cdc"]["captured_deltas"]["bookings"] == 10

    md = summary_file.read_text(encoding="utf-8")
    assert "12345" in md
    assert "abc123" in md
    assert "capture-cdc" in md
    assert "bookings" in md


def test_workflow_yaml_and_security_hygiene():
    ci_path = REPO_ROOT / ".github" / "workflows" / "ci.yml"
    dp_path = REPO_ROOT / ".github" / "workflows" / "data_pipeline.yml"
    example_path = REPO_ROOT / "aws_dbt_snowflake_project" / "profiles.yml.example"

    ci = yaml.safe_load(ci_path.read_text(encoding="utf-8"))
    dp = yaml.safe_load(dp_path.read_text(encoding="utf-8"))
    example_text = example_path.read_text(encoding="utf-8")

    # CI must not access Snowflake secrets
    assert "secrets." not in ci_path.read_text(encoding="utf-8")
    assert ci["permissions"]["contents"] == "read"

    # Data pipeline must be manual-only initially with concurrency protection
    assert dp["concurrency"]["cancel-in-progress"] is False
    assert dp["permissions"]["contents"] == "read"
    assert "push" not in dp.get(True, dp.get("on", {}))

    # Auth template uses placeholders only
    assert "<SNOWFLAKE_ACCOUNT>" in example_text
    assert "<SNOWFLAKE_USER>" in example_text
    assert "private_key_path" in example_text
