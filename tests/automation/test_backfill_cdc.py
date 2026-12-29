"""Offline unit tests for idempotent historical CDC backfill."""

import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
AUTO_DIR = REPO_ROOT / "aws_dbt_snowflake_project" / "automation"
if str(AUTO_DIR) not in sys.path:
    sys.path.insert(0, str(AUTO_DIR))

import pipeline  # noqa: E402


def _mock_env(mock_cursor):
    mock_conn = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
    fake_cfg = {"database": "AIRBNB", "schema": "AIRBNB_SNOW_SCHEMA"}
    return (
        patch.object(pipeline, "load_profile_config", return_value=(fake_cfg, "dev", Path("profiles.yml"))),
        patch.object(pipeline, "get_snowflake_connection", return_value=mock_conn),
    )


def test_backfill_dry_run_executes_no_insert():
    cur = MagicMock()
    cur.fetchone.side_effect = [
        (0,),    # hosts before
        (200,),  # hosts eligible
        (0,),    # listings before
        (500,),  # listings eligible
    ]
    p1, p2 = _mock_env(cur)
    with p1, p2:
        res = pipeline.backfill_historical_cdc(target="dev", dry_run=True)

    assert res["dry_run"] is True
    assert res["eligible"] == {"hosts": 200, "listings": 500}
    assert res["inserted"] == {"hosts": 0, "listings": 0}
    sqls = [c.args[0] for c in cur.execute.call_args_list]
    assert not any("INSERT INTO" in s for s in sqls)
    assert not any("BEGIN TRANSACTION" in s for s in sqls)


def test_backfill_processes_hosts_before_listings_with_guards():
    cur = MagicMock()
    cur.fetchone.side_effect = [
        (0,),    # hosts before
        (200,),  # hosts eligible
        (0,),    # listings before
        (500,),  # listings eligible
        (200,),  # hosts after
        (500,),  # listings after
    ]
    cur.rowcount = 200
    p1, p2 = _mock_env(cur)
    with p1, p2:
        res = pipeline.backfill_historical_cdc(target="dev", dry_run=False)

    assert res["dry_run"] is False
    sqls = [c.args[0] for c in cur.execute.call_args_list]
    inserts = [s for s in sqls if "INSERT INTO" in s]
    assert len(inserts) == 2
    assert "HOSTS_CDC" in inserts[0]
    assert "LISTINGS_CDC" in inserts[1]
    for ins in inserts:
        assert "NOT EXISTS" in ins
        assert "_STREAM" in ins
        assert "'BACKFILL:'" in ins
        assert "IS_DELETED" in ins.upper()
    assert "BEGIN TRANSACTION" in sqls
    assert "COMMIT" in sqls


def test_backfill_idempotent_when_no_eligible_rows():
    cur = MagicMock()
    cur.fetchone.side_effect = [
        (200,),  # hosts before
        (0,),    # hosts eligible (already backfilled / deleted / pending)
        (500,),  # listings before
        (0,),    # listings eligible
    ]
    p1, p2 = _mock_env(cur)
    with p1, p2:
        res = pipeline.backfill_historical_cdc(target="dev", dry_run=False)

    assert res["inserted"] == {"hosts": 0, "listings": 0}
    assert res["after_counts"] == {"hosts": 200, "listings": 500}
    sqls = [c.args[0] for c in cur.execute.call_args_list]
    assert not any("INSERT INTO" in s for s in sqls)
    assert "COMMIT" in sqls


def test_backfill_rolls_back_on_error():
    cur = MagicMock()
    cur.fetchone.side_effect = [
        (0,),    # hosts before
        (200,),  # hosts eligible
        (0,),    # listings before
        (500,),  # listings eligible
    ]

    def fail_on_insert(sql, *args):
        if "INSERT INTO" in sql:
            raise RuntimeError("simulated warehouse error")

    cur.execute.side_effect = fail_on_insert
    p1, p2 = _mock_env(cur)
    with p1, p2:
        with pytest.raises(RuntimeError, match="simulated warehouse error"):
            pipeline.backfill_historical_cdc(target="dev", dry_run=False)

    sqls = [c.args[0] for c in cur.execute.call_args_list]
    assert "ROLLBACK" in sqls
    assert "COMMIT" not in sqls
