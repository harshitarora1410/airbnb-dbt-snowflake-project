"""
Metadata-driven ingestion configuration reader.

Responsibilities:
1. Connect to Snowflake using the existing dbt profile.
2. Fetch active datasets from INGEST_CONTROL.
3. Validate the returned metadata.
4. Return datasets in LOAD_ORDER.

This module does NOT perform S3 ingestion, CDC processing, or dbt execution.
"""

import os
from pathlib import Path
from typing import Any

import snowflake.connector
import yaml

PROFILE_NAME = "aws_dbt_snowflake_project"

CONTROL_TABLE = "AIRBNB.AIRBNB_SNOW_SCHEMA.INGEST_CONTROL"

SUPPORTED_LOAD_TYPES = {"FULL", "INCREMENTAL"}

REQUIRED_FIELDS = {
    "SOURCE_NAME",
    "SOURCE_PATH",
    "TARGET_TABLE",
    "LOAD_TYPE",
    "IS_ACTIVE",
    "LOAD_ORDER",
}


def get_snowflake_connection(
    profile_name: str = PROFILE_NAME,
    target_name: str | None = None,
):
    """
    Connect to Snowflake using the existing dbt profiles.yml.

    DBT_PROFILES_DIR can optionally point to a custom profile directory.
    """

    profiles_dir = Path(
        os.getenv("DBT_PROFILES_DIR", Path.home() / ".dbt")
    )

    profiles_path = profiles_dir / "profiles.yml"

    if not profiles_path.exists():
        raise FileNotFoundError(
            f"dbt profiles.yml not found at: {profiles_path}"
        )

    with profiles_path.open("r", encoding="utf-8") as file:
        profiles = yaml.safe_load(file)

    if profile_name not in profiles:
        raise ValueError(
            f"Profile '{profile_name}' was not found in profiles.yml."
        )

    profile = profiles[profile_name]
    target_name = target_name or profile.get("target")

    if not target_name:
        raise ValueError(
            f"No target configured for profile '{profile_name}'."
        )

    outputs = profile.get("outputs", {})

    if target_name not in outputs:
        raise ValueError(
            f"Target '{target_name}' was not found in profile "
            f"'{profile_name}'."
        )

    config = outputs[target_name].copy()
    config.pop("type", None)
    config.pop("threads", None)

    if "private_key_path" in config:
        config["private_key_file"] = config.pop("private_key_path")

    if "private_key_passphrase" in config:
        config["private_key_file_pwd"] = config.pop(
            "private_key_passphrase"
        )

    config = {
        key: value
        for key, value in config.items()
        if value is not None
    }

    try:
        return snowflake.connector.connect(**config)
    except Exception as error:
        raise ConnectionError(
            "Failed to establish Snowflake connection."
        ) from error


def fetch_active_datasets(connection) -> list[dict[str, Any]]:
    """
    Fetch active dataset configurations from INGEST_CONTROL.

    Returns a list of dictionaries with uppercase column names.
    """

    query = f"""
        SELECT
            SOURCE_NAME,
            SOURCE_PATH,
            TARGET_TABLE,
            LOAD_TYPE,
            WATERMARK_COLUMN,
            LAST_WATERMARK,
            IS_ACTIVE,
            LOAD_ORDER,
            UPDATED_AT
        FROM {CONTROL_TABLE}
        WHERE IS_ACTIVE = TRUE
        ORDER BY LOAD_ORDER, SOURCE_NAME
    """

    cursor = connection.cursor()

    try:
        cursor.execute(query)

        column_names = [
            column[0].upper()
            for column in cursor.description
        ]

        rows = cursor.fetchall()

        return [
            dict(zip(column_names, row))
            for row in rows
        ]
    finally:
        cursor.close()


def validate_metadata(
    datasets: list[dict[str, Any]]
) -> bool:
    """
    Validate active dataset configurations.

    Raises ValueError if required fields are missing or invalid.
    Returns True when all records pass validation.
    """

    if not datasets:
        return True

    errors = []

    for index, dataset in enumerate(datasets, start=1):
        dataset = {
            str(key).upper(): value
            for key, value in dataset.items()
        }

        source_name = dataset.get("SOURCE_NAME")
        missing_fields = REQUIRED_FIELDS - dataset.keys()

        if missing_fields:
            errors.append(
                f"Record {index}: missing fields "
                f"{sorted(missing_fields)}"
            )
            continue

        for field in (
            "SOURCE_NAME",
            "SOURCE_PATH",
            "TARGET_TABLE",
            "LOAD_TYPE",
            "LOAD_ORDER",
        ):
            value = dataset.get(field)

            if value is None or (
                isinstance(value, str) and not value.strip()
            ):
                errors.append(
                    f"{source_name}: {field} cannot be empty."
                )

        load_type = str(dataset["LOAD_TYPE"]).strip().upper()

        if load_type not in SUPPORTED_LOAD_TYPES:
            errors.append(
                f"{source_name}: unsupported LOAD_TYPE "
                f"'{dataset['LOAD_TYPE']}'. "
                f"Supported values: {sorted(SUPPORTED_LOAD_TYPES)}"
            )

        if (
            load_type == "INCREMENTAL"
            and not dataset.get("WATERMARK_COLUMN")
        ):
            errors.append(
                f"{source_name}: WATERMARK_COLUMN is required "
                "for incremental loading."
            )

        load_order = dataset.get("LOAD_ORDER")

        if (
            isinstance(load_order, bool)
            or not isinstance(load_order, int)
            or load_order < 1
        ):
            errors.append(
                f"{source_name}: LOAD_ORDER must be a positive integer."
            )

        if dataset.get("IS_ACTIVE") is not True:
            errors.append(
                f"{source_name}: inactive dataset returned "
                "by active-dataset query."
            )

    if errors:
        error_message = "\n".join(f"- {error}" for error in errors)
        raise ValueError(
            f"Metadata validation failed:\n{error_message}"
        )

    return True


def get_execution_order(
    datasets: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """
    Return datasets sorted by LOAD_ORDER.

    SOURCE_NAME provides deterministic ordering if two datasets
    have the same LOAD_ORDER.
    """

    return sorted(
        datasets,
        key=lambda dataset: (
            dataset["LOAD_ORDER"],
            dataset["SOURCE_NAME"],
        ),
    )
