"""Reusable Snowflake connection helpers backed by dbt profiles.yml."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import snowflake.connector
import yaml

DEFAULT_PROFILE_NAME = "aws_dbt_snowflake_project"
DEFAULT_PROJECT_ROOT = Path(__file__).resolve().parent.parent


def find_profiles_file(project_root: Path | None = None) -> Path:
    """Resolve profiles.yml using DBT_PROFILES_DIR, project root, or ~/.dbt."""
    candidates: list[Path] = []
    env_dir = os.getenv("DBT_PROFILES_DIR")
    if env_dir:
        candidates.append(Path(env_dir) / "profiles.yml")
    root = project_root or DEFAULT_PROJECT_ROOT
    candidates.append(root / "profiles.yml")
    candidates.append(Path.home() / ".dbt" / "profiles.yml")

    for path in candidates:
        if path.exists():
            return path

    searched = ", ".join(str(p) for p in candidates)
    raise FileNotFoundError(
        f"dbt profiles.yml not found. Searched: {searched}"
    )


def load_profile_config(
    profile_name: str = DEFAULT_PROFILE_NAME,
    target_name: str | None = None,
    project_root: Path | None = None,
) -> tuple[dict[str, Any], str, Path]:
    """Load a dbt profile target configuration without logging secrets."""
    profiles_path = find_profiles_file(project_root=project_root)

    with profiles_path.open("r", encoding="utf-8") as handle:
        profiles = yaml.safe_load(handle)

    if not isinstance(profiles, dict) or profile_name not in profiles:
        raise ValueError(
            f"Profile '{profile_name}' was not found in {profiles_path}."
        )

    profile = profiles[profile_name]
    resolved_target = target_name or profile.get("target")
    if not resolved_target:
        raise ValueError(
            f"No target configured for profile '{profile_name}'."
        )

    outputs = profile.get("outputs", {})
    if resolved_target not in outputs:
        raise ValueError(
            f"Target '{resolved_target}' was not found in profile "
            f"'{profile_name}'."
        )

    cfg = dict(outputs[resolved_target])
    return cfg, resolved_target, profiles_path


def build_connector_kwargs(profile_cfg: dict[str, Any]) -> dict[str, Any]:
    """Translate a dbt Snowflake output config into connector kwargs."""
    config = dict(profile_cfg)
    config.pop("type", None)
    config.pop("threads", None)

    if "private_key_path" in config:
        config["private_key_file"] = config.pop("private_key_path")

    if "private_key_passphrase" in config:
        config["private_key_file_pwd"] = config.pop(
            "private_key_passphrase"
        )

    return {key: value for key, value in config.items() if value is not None}


def get_snowflake_connection(
    profile_name: str = DEFAULT_PROFILE_NAME,
    target_name: str | None = None,
    project_root: Path | None = None,
):
    """Open a Snowflake connection using the existing dbt profiles.yml."""
    cfg, _, _ = load_profile_config(
        profile_name=profile_name,
        target_name=target_name,
        project_root=project_root,
    )
    conn_kwargs = build_connector_kwargs(cfg)
    try:
        return snowflake.connector.connect(**conn_kwargs)
    except Exception as error:
        raise ConnectionError(
            "Failed to establish Snowflake connection."
        ) from error
