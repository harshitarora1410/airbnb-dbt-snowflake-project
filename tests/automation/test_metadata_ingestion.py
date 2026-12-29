"""Unit tests for metadata_ingestion (no live Snowflake credentials required)."""

import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
MODULE_DIR = REPO_ROOT / "aws_dbt_snowflake_project" / "automation" / "ingestion"
sys.path.insert(0, str(MODULE_DIR))

import metadata_ingestion as mi  # noqa: E402


CONTROL_COLUMNS = [
    "SOURCE_NAME",
    "SOURCE_PATH",
    "TARGET_TABLE",
    "LOAD_TYPE",
    "WATERMARK_COLUMN",
    "LAST_WATERMARK",
    "IS_ACTIVE",
    "LOAD_ORDER",
    "UPDATED_AT",
]


def make_record(**overrides):
    record = {
        "SOURCE_NAME": "HOSTS",
        "SOURCE_PATH": "s3://snowbucketharshit1410/source/hosts.csv",
        "TARGET_TABLE": "HOSTS",
        "LOAD_TYPE": "FULL",
        "WATERMARK_COLUMN": None,
        "LAST_WATERMARK": None,
        "IS_ACTIVE": True,
        "LOAD_ORDER": 1,
        "UPDATED_AT": None,
    }
    record.update(overrides)
    return record


@pytest.fixture
def fake_profiles_dir(tmp_path):
    profiles = {
        "aws_dbt_snowflake_project": {
            "target": "dev",
            "outputs": {
                "dev": {
                    "type": "snowflake",
                    "account": "FAKE_ACCOUNT",
                    "user": "FAKE_USER",
                    "password": "SUPER_SECRET_PASSWORD",
                    "role": "ACCOUNTADMIN",
                    "warehouse": "COMPUTE_WH",
                    "database": "AIRBNB",
                    "schema": "AIRBNB_SNOW_SCHEMA",
                    "threads": 1,
                    "private_key_path": None,
                }
            },
        }
    }
    path = tmp_path / "profiles.yml"
    path.write_text(yaml.safe_dump(profiles), encoding="utf-8")
    return tmp_path


# ---------------------------------------------------------
# get_snowflake_connection
# ---------------------------------------------------------

def test_get_connection_loads_profile_and_strips_dbt_fields(fake_profiles_dir, monkeypatch):
    monkeypatch.setenv("DBT_PROFILES_DIR", str(fake_profiles_dir))
    with patch.object(mi.snowflake.connector, "connect") as connect:
        connect.return_value = MagicMock(name="connection")
        conn = mi.get_snowflake_connection()

    assert conn is connect.return_value
    kwargs = connect.call_args.kwargs
    assert kwargs["account"] == "FAKE_ACCOUNT"
    assert kwargs["database"] == "AIRBNB"
    assert kwargs["schema"] == "AIRBNB_SNOW_SCHEMA"
    assert "type" not in kwargs
    assert "threads" not in kwargs
    assert "private_key_path" not in kwargs


def test_get_connection_translates_private_key_fields(fake_profiles_dir, monkeypatch):
    profiles = {
        "aws_dbt_snowflake_project": {
            "target": "dev",
            "outputs": {
                "dev": {
                    "type": "snowflake",
                    "account": "FAKE_ACCOUNT",
                    "private_key_path": "/tmp/rsa_key.p8",
                    "private_key_passphrase": "KEY_SECRET",
                }
            },
        }
    }
    (fake_profiles_dir / "profiles.yml").write_text(
        yaml.safe_dump(profiles), encoding="utf-8"
    )
    monkeypatch.setenv("DBT_PROFILES_DIR", str(fake_profiles_dir))
    with patch.object(mi.snowflake.connector, "connect") as connect:
        connect.return_value = MagicMock(name="connection")
        mi.get_snowflake_connection()

    kwargs = connect.call_args.kwargs
    assert kwargs["private_key_file"] == "/tmp/rsa_key.p8"
    assert kwargs["private_key_file_pwd"] == "KEY_SECRET"
    assert "private_key_path" not in kwargs


def test_get_connection_can_execute_simple_query(fake_profiles_dir, monkeypatch):
    monkeypatch.setenv("DBT_PROFILES_DIR", str(fake_profiles_dir))
    fake_conn = MagicMock()
    fake_conn.cursor.return_value.execute.return_value = None
    fake_conn.cursor.return_value.fetchone.return_value = (1,)
    with patch.object(mi.snowflake.connector, "connect", return_value=fake_conn):
        conn = mi.get_snowflake_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        assert cursor.fetchone() == (1,)
        cursor.close()


def test_get_connection_missing_profiles_file(tmp_path, monkeypatch):
    monkeypatch.setenv("DBT_PROFILES_DIR", str(tmp_path / "missing"))
    with pytest.raises(FileNotFoundError, match="profiles.yml"):
        mi.get_snowflake_connection()


@pytest.mark.parametrize(
    "profiles,message",
    [
        ({}, "was not found in profiles.yml"),
        ({"aws_dbt_snowflake_project": {"outputs": {"dev": {}}}}, "No target configured"),
        (
            {"aws_dbt_snowflake_project": {"target": "prod", "outputs": {"dev": {}}}},
            "Target 'prod' was not found",
        ),
    ],
)
def test_get_connection_invalid_profile_config(fake_profiles_dir, monkeypatch, profiles, message):
    (fake_profiles_dir / "profiles.yml").write_text(
        yaml.safe_dump(profiles), encoding="utf-8"
    )
    monkeypatch.setenv("DBT_PROFILES_DIR", str(fake_profiles_dir))
    with pytest.raises(ValueError, match=message):
        mi.get_snowflake_connection()


def test_get_connection_failure_hides_credentials(fake_profiles_dir, monkeypatch):
    monkeypatch.setenv("DBT_PROFILES_DIR", str(fake_profiles_dir))
    with patch.object(
        mi.snowflake.connector,
        "connect",
        side_effect=RuntimeError("auth failed for SUPER_SECRET_PASSWORD"),
    ):
        with pytest.raises(ConnectionError, match="Failed to establish Snowflake connection") as exc:
            mi.get_snowflake_connection()

    assert "SUPER_SECRET_PASSWORD" not in str(exc.value)
    assert isinstance(exc.value.__cause__, RuntimeError)


# ---------------------------------------------------------
# fetch_active_datasets
# ---------------------------------------------------------

def test_fetch_active_datasets_returns_dictionaries_and_closes_cursor():
    cursor = MagicMock()
    cursor.description = [(name,) for name in CONTROL_COLUMNS]
    cursor.fetchall.return_value = [
        ("HOSTS", "s3://h", "HOSTS", "INCREMENTAL", "CREATED_AT", None, True, 1, None),
        ("LISTINGS", "s3://l", "LISTINGS", "INCREMENTAL", "CREATED_AT", None, True, 2, None),
        ("BOOKINGS", "s3://b", "BOOKINGS", "INCREMENTAL", "CREATED_AT", None, True, 3, None),
    ]
    connection = MagicMock()
    connection.cursor.return_value = cursor

    datasets = mi.fetch_active_datasets(connection)

    assert [d["SOURCE_NAME"] for d in datasets] == ["HOSTS", "LISTINGS", "BOOKINGS"]
    assert all(set(d.keys()) == set(CONTROL_COLUMNS) for d in datasets)
    assert datasets[0]["LOAD_ORDER"] == 1
    assert datasets[0]["IS_ACTIVE"] is True
    query = cursor.execute.call_args.args[0]
    assert "WHERE IS_ACTIVE = TRUE" in query
    assert mi.CONTROL_TABLE in query
    cursor.close.assert_called_once()


def test_fetch_active_datasets_normalizes_lowercase_column_names():
    cursor = MagicMock()
    cursor.description = [(name.lower(),) for name in CONTROL_COLUMNS]
    cursor.fetchall.return_value = []
    connection = MagicMock()
    connection.cursor.return_value = cursor

    datasets = mi.fetch_active_datasets(connection)

    assert datasets == []
    cursor.close.assert_called_once()


def test_fetch_active_datasets_closes_cursor_on_query_failure():
    cursor = MagicMock()
    cursor.execute.side_effect = RuntimeError("SQL compilation error")
    connection = MagicMock()
    connection.cursor.return_value = cursor

    with pytest.raises(RuntimeError, match="SQL compilation error"):
        mi.fetch_active_datasets(connection)

    cursor.close.assert_called_once()


def test_fetch_active_datasets_closes_cursor_on_fetch_failure():
    cursor = MagicMock()
    cursor.description = [(name,) for name in CONTROL_COLUMNS]
    cursor.fetchall.side_effect = RuntimeError("fetch failed")
    connection = MagicMock()
    connection.cursor.return_value = cursor

    with pytest.raises(RuntimeError, match="fetch failed"):
        mi.fetch_active_datasets(connection)

    cursor.close.assert_called_once()


# ---------------------------------------------------------
# validate_metadata
# ---------------------------------------------------------

def test_validate_empty_list():
    assert mi.validate_metadata([]) is True


def test_validate_valid_full_load_accepts_null_last_watermark():
    assert mi.validate_metadata([make_record(LOAD_TYPE="FULL", LAST_WATERMARK=None)]) is True


def test_validate_valid_incremental_with_watermark_and_null_last_watermark():
    record = make_record(
        LOAD_TYPE="INCREMENTAL",
        WATERMARK_COLUMN="CREATED_AT",
        LAST_WATERMARK=None,
    )
    assert mi.validate_metadata([record]) is True


def test_validate_populated_last_watermark_accepted():
    record = make_record(
        LOAD_TYPE="INCREMENTAL",
        WATERMARK_COLUMN="CREATED_AT",
        LAST_WATERMARK="2026-01-01 00:00:00",
    )
    assert mi.validate_metadata([record]) is True


@pytest.mark.parametrize(
    "field",
    ["SOURCE_NAME", "SOURCE_PATH", "TARGET_TABLE", "LOAD_TYPE"],
)
def test_validate_missing_required_field(field):
    record = make_record()
    del record[field]
    with pytest.raises(ValueError, match="missing fields"):
        mi.validate_metadata([record])


@pytest.mark.parametrize(
    "field",
    ["SOURCE_NAME", "SOURCE_PATH", "TARGET_TABLE", "LOAD_TYPE", "LOAD_ORDER"],
)
def test_validate_empty_required_value(field):
    record = make_record(**{field: "  " if field != "LOAD_ORDER" else None})
    with pytest.raises(ValueError, match=f"{field} cannot be empty"):
        mi.validate_metadata([record])


def test_validate_unsupported_load_type():
    record = make_record(LOAD_TYPE="UPSERT")
    with pytest.raises(ValueError, match="unsupported LOAD_TYPE"):
        mi.validate_metadata([record])


def test_validate_incremental_without_watermark_column():
    record = make_record(LOAD_TYPE="INCREMENTAL", WATERMARK_COLUMN=None)
    with pytest.raises(ValueError, match="WATERMARK_COLUMN is required"):
        mi.validate_metadata([record])


@pytest.mark.parametrize("load_order", [0, -1, "1", True, 1.5])
def test_validate_invalid_load_order(load_order):
    record = make_record(LOAD_ORDER=load_order)
    with pytest.raises(ValueError, match="LOAD_ORDER must be a positive integer"):
        mi.validate_metadata([record])


def test_validate_inactive_dataset_rejected():
    record = make_record(IS_ACTIVE=False)
    with pytest.raises(ValueError, match="inactive dataset returned"):
        mi.validate_metadata([record])


def test_validate_reports_all_errors_and_does_not_mutate_input():
    records = [
        make_record(SOURCE_NAME="BAD_1", LOAD_TYPE="INVALID", WATERMARK_COLUMN=None),
        make_record(SOURCE_NAME="BAD_2", LOAD_ORDER=0),
    ]
    original = [dict(r) for r in records]

    with pytest.raises(ValueError) as exc:
        mi.validate_metadata(records)

    message = str(exc.value)
    assert "BAD_1: unsupported LOAD_TYPE" in message
    assert "BAD_2: LOAD_ORDER must be a positive integer" in message
    assert records == original


def test_validate_real_shaped_incremental_records_with_null_watermark_fails():
    live_shaped = [
        make_record(
            SOURCE_NAME="HOSTS", LOAD_TYPE="INCREMENTAL", WATERMARK_COLUMN=None, LOAD_ORDER=1
        ),
        make_record(
            SOURCE_NAME="LISTINGS", LOAD_TYPE="INCREMENTAL", WATERMARK_COLUMN=None, LOAD_ORDER=2
        ),
        make_record(
            SOURCE_NAME="BOOKINGS", LOAD_TYPE="INCREMENTAL", WATERMARK_COLUMN=None, LOAD_ORDER=3
        ),
    ]
    with pytest.raises(ValueError) as exc:
        mi.validate_metadata(live_shaped)

    for name in ("HOSTS", "LISTINGS", "BOOKINGS"):
        assert f"{name}: WATERMARK_COLUMN is required" in str(exc.value)


# ---------------------------------------------------------
# get_execution_order
# ---------------------------------------------------------

def test_execution_order_ascending_and_deterministic_ties():
    datasets = [
        make_record(SOURCE_NAME="BOOKINGS", LOAD_ORDER=3),
        make_record(SOURCE_NAME="LISTINGS", LOAD_ORDER=2),
        make_record(SOURCE_NAME="HOSTS", LOAD_ORDER=1),
        make_record(SOURCE_NAME="ZETA", LOAD_ORDER=2),
        make_record(SOURCE_NAME="ALPHA", LOAD_ORDER=2),
    ]
    original_order = [d["SOURCE_NAME"] for d in datasets]

    ordered = mi.get_execution_order(datasets)

    assert [d["SOURCE_NAME"] for d in ordered] == [
        "HOSTS", "ALPHA", "LISTINGS", "ZETA", "BOOKINGS"
    ]
    assert [d["SOURCE_NAME"] for d in datasets] == original_order
