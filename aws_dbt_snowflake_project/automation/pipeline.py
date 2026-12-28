"""Orchestrate Snowflake CDC stream capture and gated dbt medallion runs."""

from __future__ import annotations

import argparse
import logging
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parent
REPO_ROOT = PROJECT_ROOT.parent
LOG_DIR = REPO_ROOT / "logs"

if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from snowflake_utils import (  # noqa: E402
    DEFAULT_PROFILE_NAME,
    get_snowflake_connection,
    load_profile_config,
)

CDC_ENTITIES: tuple[tuple[str, str, str], ...] = (
    ("hosts", "HOSTS_STREAM", "HOSTS_CDC"),
    ("listings", "LISTINGS_STREAM", "LISTINGS_CDC"),
    ("bookings", "BOOKINGS_STREAM", "BOOKINGS_CDC"),
)

CDC_PROCEDURE_NAME = "SP_CAPTURE_AIRBNB_CDC"

logger = logging.getLogger("airbnb_pipeline")


def configure_logging() -> Path:
    """Configure timestamped console and file logging."""
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    run_stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    log_path = LOG_DIR / f"pipeline_{run_stamp}.log"

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-7s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
    )

    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    logger.propagate = False

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)

    file_handler = logging.FileHandler(log_path, encoding="utf-8")
    file_handler.setFormatter(formatter)

    logger.addHandler(stream_handler)
    logger.addHandler(file_handler)
    return log_path


def resolve_dbt_invocation() -> list[str]:
    """Locate a working dbt CLI invocation in the active Python environment."""
    candidates = [
        [sys.executable, "-m", "dbt"],
        [sys.executable, "-m", "dbt.cli.main"],
    ]
    for cmd in candidates:
        try:
            result = subprocess.run(
                [*cmd, "--version"],
                cwd=PROJECT_ROOT,
                capture_output=True,
                text=True,
            )
        except FileNotFoundError:
            continue
        if result.returncode == 0:
            return cmd
    raise RuntimeError(
        "dbt is not available in the selected Python environment. "
        "Install dependencies with: uv sync"
    )


def verify_prerequisites() -> list[str]:
    """Verify project layout and dbt availability before running."""
    if not PROJECT_ROOT.exists():
        raise FileNotFoundError(f"Project root not found: {PROJECT_ROOT}")
    dbt_project = PROJECT_ROOT / "dbt_project.yml"
    if not dbt_project.exists():
        raise FileNotFoundError(
            f"dbt_project.yml not found at: {dbt_project}. "
            "Ensure the dbt project files are present."
        )
    return resolve_dbt_invocation()


def check_streams_have_data(
    cursor: Any,
    database: str,
    schema: str,
) -> dict[str, bool]:
    """Query SYSTEM$STREAM_HAS_DATA for all configured CDC streams."""
    select_exprs = [
        f"SYSTEM$STREAM_HAS_DATA('{database}.{schema}.{stream_name}') AS {entity}"
        for entity, stream_name, _ in CDC_ENTITIES
    ]
    cursor.execute(f"SELECT {', '.join(select_exprs)}")
    row = cursor.fetchone()
    return {
        entity: bool(row[idx])
        for idx, (entity, _, _) in enumerate(CDC_ENTITIES)
    }


def fetch_cdc_table_counts(
    cursor: Any,
    database: str,
    schema: str,
) -> dict[str, int]:
    """Fetch current row counts from all durable *_CDC tables."""
    counts: dict[str, int] = {}
    for entity, _, cdc_table in CDC_ENTITIES:
        cursor.execute(f"SELECT COUNT(*) FROM {database}.{schema}.{cdc_table}")
        row = cursor.fetchone()
        counts[entity] = int(row[0]) if row else 0
    return counts


def capture_snowflake_cdc(
    profile_name: str = DEFAULT_PROFILE_NAME,
    target: str = "dev",
) -> dict[str, Any]:
    """Check streams, execute SP_CAPTURE_AIRBNB_CDC if needed, and verify counts."""
    logger.info("[STAGE] Snowflake CDC capture")
    cfg, resolved_target, profiles_path = load_profile_config(
        profile_name=profile_name,
        target_name=target,
        project_root=PROJECT_ROOT,
    )
    database = cfg["database"]
    schema = cfg["schema"]
    procedure_fqn = f"{database}.{schema}.{CDC_PROCEDURE_NAME}()"

    logger.info(
        "Using profiles.yml=%s target=%s database=%s schema=%s",
        profiles_path,
        resolved_target,
        database,
        schema,
    )

    conn = get_snowflake_connection(
        profile_name=profile_name,
        target_name=resolved_target,
        project_root=PROJECT_ROOT,
    )
    try:
        with conn.cursor() as cur:
            pending_before = check_streams_have_data(cur, database, schema)
            before_counts = fetch_cdc_table_counts(cur, database, schema)

            logger.info("Pending stream data before capture: %s", pending_before)
            logger.info("Durable CDC counts before capture: %s", before_counts)

            if not any(pending_before.values()):
                logger.info(
                    "No pending changes detected in HOSTS/LISTINGS/BOOKINGS streams. "
                    "Skipping %s.",
                    procedure_fqn,
                )
                return {
                    "procedure_called": False,
                    "procedure_result": "SKIPPED (no pending stream data)",
                    "pending_before": pending_before,
                    "pending_after": pending_before,
                    "before_counts": before_counts,
                    "after_counts": before_counts,
                    "captured_deltas": {entity: 0 for entity, _, _ in CDC_ENTITIES},
                }

            logger.info("Calling %s ...", procedure_fqn)
            cur.execute(f"CALL {procedure_fqn}")
            result_row = cur.fetchone()
            procedure_result = str(result_row[0]) if result_row else "OK"
            logger.info("CDC procedure result: %s", procedure_result)

            after_counts = fetch_cdc_table_counts(cur, database, schema)
            pending_after = check_streams_have_data(cur, database, schema)
            captured_deltas = {
                entity: after_counts[entity] - before_counts[entity]
                for entity, _, _ in CDC_ENTITIES
            }

            logger.info("Durable CDC counts after capture: %s", after_counts)
            logger.info("Captured CDC record deltas: %s", captured_deltas)
            logger.info("Pending stream data after capture: %s", pending_after)

            negative_deltas = {k: v for k, v in captured_deltas.items() if v < 0}
            if negative_deltas:
                raise RuntimeError(
                    f"Unexpected decrease in durable CDC table counts: {negative_deltas}"
                )

            if any(pending_after.values()):
                logger.warning(
                    "One or more streams still report pending data after capture "
                    "(new data may have arrived concurrently): %s",
                    pending_after,
                )

            return {
                "procedure_called": True,
                "procedure_result": procedure_result,
                "pending_before": pending_before,
                "pending_after": pending_after,
                "before_counts": before_counts,
                "after_counts": after_counts,
                "captured_deltas": captured_deltas,
            }
    finally:
        conn.close()


def log_reconciliation_snapshot(
    profile_name: str = DEFAULT_PROFILE_NAME,
    target: str = "dev",
) -> None:
    """Log read-only cross-layer row counts and duplicate PK checks for validation."""
    cfg, resolved_target, _ = load_profile_config(
        profile_name=profile_name,
        target_name=target,
        project_root=PROJECT_ROOT,
    )
    database = cfg["database"]
    schema = cfg["schema"]
    bronze_schema = f"{schema}_BRONZE"
    silver_schema = f"{schema}_SILVER"
    gold_schema = f"{schema}_GOLD"

    conn = get_snowflake_connection(
        profile_name=profile_name,
        target_name=resolved_target,
        project_root=PROJECT_ROOT,
    )
    try:
        with conn.cursor() as cur:
            layer_queries = [
                ("raw_hosts", f"SELECT COUNT(*), COUNT(*), 0 FROM {database}.{schema}.HOSTS"),
                ("hosts_cdc", f"SELECT COUNT(*), COUNT_IF(NOT is_deleted), COUNT_IF(is_deleted) FROM {database}.{schema}.HOSTS_CDC"),
                ("bronze_hosts", f"SELECT COUNT(*), COUNT_IF(NOT is_deleted), COUNT_IF(is_deleted) FROM {database}.{bronze_schema}.BRONZE_HOSTS"),
                ("silver_hosts", f"SELECT COUNT(*), COUNT_IF(NOT is_deleted), COUNT_IF(is_deleted) FROM {database}.{silver_schema}.SILVER_HOSTS"),
                ("raw_listings", f"SELECT COUNT(*), COUNT(*), 0 FROM {database}.{schema}.LISTINGS"),
                ("listings_cdc", f"SELECT COUNT(*), COUNT_IF(NOT is_deleted), COUNT_IF(is_deleted) FROM {database}.{schema}.LISTINGS_CDC"),
                ("bronze_listings", f"SELECT COUNT(*), COUNT_IF(NOT is_deleted), COUNT_IF(is_deleted) FROM {database}.{bronze_schema}.BRONZE_LISTINGS"),
                ("silver_listings", f"SELECT COUNT(*), COUNT_IF(NOT is_deleted), COUNT_IF(is_deleted) FROM {database}.{silver_schema}.SILVER_LISTINGS"),
                ("raw_bookings", f"SELECT COUNT(*), COUNT(*), 0 FROM {database}.{schema}.BOOKINGS"),
                ("bookings_cdc", f"SELECT COUNT(*), COUNT_IF(NOT is_deleted), COUNT_IF(is_deleted) FROM {database}.{schema}.BOOKINGS_CDC"),
                ("bronze_bookings", f"SELECT COUNT(*), COUNT_IF(NOT is_deleted), COUNT_IF(is_deleted) FROM {database}.{bronze_schema}.BRONZE_BOOKINGS"),
                ("silver_bookings", f"SELECT COUNT(*), COUNT_IF(NOT is_deleted), COUNT_IF(is_deleted) FROM {database}.{silver_schema}.SILVER_BOOKINGS"),
                ("gold_obt", f"SELECT COUNT(*), COUNT(*), 0 FROM {database}.{gold_schema}.OBT"),
            ]
            logger.info("[VALIDATION] Cross-layer row count snapshot:")
            for label, sql in layer_queries:
                cur.execute(sql)
                total, active, deleted = cur.fetchone()
                logger.info(
                    "  %-16s total=%s active=%s deleted=%s",
                    label,
                    total,
                    active,
                    deleted,
                )

            dup_checks = [
                ("bronze_hosts", f"SELECT COUNT(*) FROM (SELECT host_id FROM {database}.{bronze_schema}.BRONZE_HOSTS GROUP BY 1 HAVING COUNT(*) > 1)"),
                ("silver_hosts", f"SELECT COUNT(*) FROM (SELECT host_id FROM {database}.{silver_schema}.SILVER_HOSTS GROUP BY 1 HAVING COUNT(*) > 1)"),
                ("bronze_listings", f"SELECT COUNT(*) FROM (SELECT listing_id FROM {database}.{bronze_schema}.BRONZE_LISTINGS GROUP BY 1 HAVING COUNT(*) > 1)"),
                ("silver_listings", f"SELECT COUNT(*) FROM (SELECT listing_id FROM {database}.{silver_schema}.SILVER_LISTINGS GROUP BY 1 HAVING COUNT(*) > 1)"),
                ("bronze_bookings", f"SELECT COUNT(*) FROM (SELECT booking_id FROM {database}.{bronze_schema}.BRONZE_BOOKINGS GROUP BY 1 HAVING COUNT(*) > 1)"),
                ("silver_bookings", f"SELECT COUNT(*) FROM (SELECT booking_id FROM {database}.{silver_schema}.SILVER_BOOKINGS GROUP BY 1 HAVING COUNT(*) > 1)"),
                ("gold_obt", f"SELECT COUNT(*) FROM (SELECT booking_id FROM {database}.{gold_schema}.OBT GROUP BY 1 HAVING COUNT(*) > 1)"),
            ]
            dup_issues: list[str] = []
            for label, sql in dup_checks:
                cur.execute(sql)
                dup_count = int(cur.fetchone()[0])
                if dup_count > 0:
                    dup_issues.append(f"{label}={dup_count}")

            if dup_issues:
                raise RuntimeError(
                    f"Duplicate primary keys detected: {', '.join(dup_issues)}"
                )
            logger.info("[VALIDATION] Duplicate primary key check passed (0 duplicates across all layers).")
    finally:
        conn.close()


def run_dbt_stage(dbt_cmd: list[str], args: list[str], target: str) -> None:
    """Execute a single dbt CLI stage with logging."""
    label = " ".join(args)
    logger.info("[STAGE] dbt %s", label)
    subprocess.run(
        [*dbt_cmd, *args, "--target", target],
        cwd=PROJECT_ROOT,
        check=True,
    )
    logger.info("[OK] dbt %s", label)


def run_pipeline(
    skip_cdc_capture: bool = False,
    target: str = "dev",
    skip_reconciliation: bool = False,
) -> None:
    """Run CDC capture followed by gated dbt stages and final OBT validation."""
    logger.info("Project root: %s", PROJECT_ROOT)
    logger.info("Python interpreter: %s", sys.executable)
    dbt_cmd = verify_prerequisites()
    logger.info("dbt command: %s", " ".join(dbt_cmd))

    # Stage 1: CDC Capture (must succeed before downstream dbt executes)
    if not skip_cdc_capture:
        capture_snowflake_cdc(target=target)
    else:
        logger.info("[STAGE] Snowflake CDC capture skipped (--skip-cdc-capture)")

    # Stage 2: Gated dbt execution in strict dependency order (no --full-refresh)
    dbt_stages: list[list[str]] = [
        ["debug"],
        ["compile"],
        ["run", "--select", "bronze"],
        ["run", "--select", "silver"],
        ["test", "--select", "silver"],
        ["run", "--select", "gold"],
        ["test", "--select", "gold"],
        ["test", "--select", "obt"],
    ]

    for stage_args in dbt_stages:
        run_dbt_stage(dbt_cmd, stage_args, target=target)

    # Stage 3: Final OBT & cross-layer reconciliation check
    if not skip_reconciliation:
        logger.info("[STAGE] Final OBT reconciliation")
        log_reconciliation_snapshot(target=target)
        logger.info("[OK] Final OBT reconciliation")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run Airbnb Snowflake CDC capture + gated dbt pipeline."
    )
    parser.add_argument(
        "--skip-cdc-capture",
        action="store_true",
        help="Skip Snowflake CDC capture (use when retrying dbt after a successful CDC capture or when Tasks manage streams).",
    )
    parser.add_argument(
        "--skip-reconciliation",
        action="store_true",
        help="Skip read-only Snowflake cross-layer reconciliation query after dbt tests.",
    )
    parser.add_argument(
        "--target",
        default="dev",
        help="dbt target name (default: dev).",
    )
    args = parser.parse_args()

    log_path = configure_logging()
    started_at = datetime.now(timezone.utc)
    logger.info("Pipeline started (log file: %s)", log_path)

    try:
        run_pipeline(
            skip_cdc_capture=args.skip_cdc_capture,
            target=args.target,
            skip_reconciliation=args.skip_reconciliation,
        )
    except (
        FileNotFoundError,
        RuntimeError,
        subprocess.CalledProcessError,
        KeyError,
        ValueError,
        ConnectionError,
    ) as error:
        logger.error("[FAILED] Pipeline stopped: %s", error)
        return 1
    except Exception as error:
        logger.error("[FAILED] Pipeline stopped: %s: %s", type(error).__name__, error)
        return 1

    elapsed = (datetime.now(timezone.utc) - started_at).total_seconds()
    logger.info("[SUCCESS] Pipeline completed successfully in %.2fs.", elapsed)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
