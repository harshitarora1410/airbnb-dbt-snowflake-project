import argparse
import shutil
import subprocess
import sys
from pathlib import Path

import snowflake.connector
import yaml

# Locate directories
DBT_PROJECT = Path(__file__).resolve().parents[1]
PROFILES_FILE = DBT_PROJECT / "profiles.yml"


def resolve_dbt_executable() -> str:
    """Locate dbt executable next to sys.executable (Windows/Linux/macOS) or on PATH."""
    exe_dir = Path(sys.executable).parent
    for candidate in ("dbt.exe", "dbt"):
        path = exe_dir / candidate
        if path.exists():
            return str(path)
    found = shutil.which("dbt")
    if found:
        return found
    raise FileNotFoundError("Could not locate dbt executable in virtual environment or PATH.")


def capture_snowflake_cdc(profile_name: str = "aws_dbt_snowflake_project", target: str = "dev") -> None:
    """Invoke Snowflake CDC stream capture procedure before running dbt models."""
    if not PROFILES_FILE.exists():
        print(f"Skipping CDC capture: {PROFILES_FILE} not found.")
        return

    with PROFILES_FILE.open("r", encoding="utf-8") as f:
        profiles = yaml.safe_load(f)

    cfg = profiles[profile_name]["outputs"][target]
    database = cfg["database"]
    schema = cfg["schema"]
    procedure_fqn = f"{database}.{schema}.SP_CAPTURE_AIRBNB_CDC()"

    print(f"\nStarting Snowflake CDC stream capture: CALL {procedure_fqn}...")
    conn = snowflake.connector.connect(
        account=cfg["account"],
        user=cfg["user"],
        password=cfg["password"],
        role=cfg["role"],
        warehouse=cfg["warehouse"],
        database=database,
        schema=schema,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(f"CALL {procedure_fqn}")
            result = cur.fetchone()
            print(f"CDC capture result: {result[0] if result else 'OK'}")
    finally:
        conn.close()


def run_dbt_commands(skip_cdc_capture: bool = False, target: str = "dev") -> None:
    if not skip_cdc_capture:
        capture_snowflake_cdc(target=target)

    dbt_executable = resolve_dbt_executable()
    commands = [
        ["debug"],
        ["compile"],
        ["run"],
        ["test"],
    ]

    for cmd in commands:
        label = " ".join(cmd)
        print(f"\nStarting dbt {label}...")
        subprocess.run(
            [dbt_executable, *cmd, "--target", target],
            cwd=DBT_PROJECT,
            check=True,
        )
        print(f"dbt {label} completed successfully!")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Airbnb Snowflake CDC + dbt pipeline.")
    parser.add_argument(
        "--skip-cdc-capture",
        action="store_true",
        help="Skip CALL SP_CAPTURE_AIRBNB_CDC() (use when Snowflake Tasks already drain streams).",
    )
    parser.add_argument(
        "--target",
        default="dev",
        help="dbt target name (default: dev).",
    )
    args = parser.parse_args()
    run_dbt_commands(skip_cdc_capture=args.skip_cdc_capture, target=args.target)
