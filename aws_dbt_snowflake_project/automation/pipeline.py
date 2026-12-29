"""Orchestrate Snowflake CDC stream capture and gated dbt medallion runs."""

from __future__ import annotations

import argparse
import json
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
from pipeline_lock import (  # noqa: E402
    DEFAULT_HEARTBEAT_SECONDS,
    DEFAULT_LEASE_SECONDS,
    LockHeartbeat,
    LockLease,
    LockLostError,
    acquire_lock,
    generate_owner_id,
    release_lock,
    renew_lock,
)

CDC_ENTITIES: tuple[tuple[str, str, str], ...] = (
    ("hosts", "HOSTS_STREAM", "HOSTS_CDC"),
    ("listings", "LISTINGS_STREAM", "LISTINGS_CDC"),
    ("bookings", "BOOKINGS_STREAM", "BOOKINGS_CDC"),
)

CDC_PROCEDURE_NAME = "SP_CAPTURE_AIRBNB_CDC"

STAGE_CHOICES: tuple[str, ...] = (
    "all",
    "validate-connection",
    "acquire-lock",
    "validate-dbt",
    "check-snowpipe",
    "inspect-streams",
    "backfill-cdc",
    "capture-cdc",
    "verify-cdc",
    "run-bronze",
    "test-bronze",
    "run-silver",
    "test-silver",
    "run-gold",
    "test-obt",
    "reconcile",
    "release-lock",
    "summary",
)

BACKFILL_SPECS: tuple[dict[str, Any], ...] = (
    {
        "entity": "hosts",
        "raw_table": "HOSTS",
        "cdc_table": "HOSTS_CDC",
        "stream_name": "HOSTS_STREAM",
        "pk_col": "host_id",
        "columns": (
            "host_id",
            "host_name",
            "host_since",
            "is_superhost",
            "response_rate",
            "created_at",
        ),
    },
    {
        "entity": "listings",
        "raw_table": "LISTINGS",
        "cdc_table": "LISTINGS_CDC",
        "stream_name": "LISTINGS_STREAM",
        "pk_col": "listing_id",
        "columns": (
            "listing_id",
            "host_id",
            "property_type",
            "room_type",
            "city",
            "country",
            "accommodates",
            "bedrooms",
            "bathrooms",
            "price_per_night",
            "created_at",
        ),
    },
)

logger = logging.getLogger("airbnb_pipeline")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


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


def load_status(status_file: Path | None) -> dict[str, Any]:
    """Load persisted sanitized pipeline status JSON if present."""
    if status_file and status_file.exists():
        return json.loads(status_file.read_text(encoding="utf-8"))
    return {
        "started_at": utc_now_iso(),
        "completed_at": None,
        "stages": [],
        "cdc": {},
        "reconciliation": {},
        "duplicates": {},
    }


def save_status(status_file: Path | None, data: dict[str, Any]) -> None:
    """Persist sanitized pipeline status JSON (contains no credentials)."""
    if not status_file:
        return
    status_file.parent.mkdir(parents=True, exist_ok=True)
    status_file.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")


def record_stage_result(
    status_file: Path | None,
    stage: str,
    status: str,
    duration_seconds: float,
    error: str | None = None,
) -> None:
    """Append stage execution metadata to the sanitized status file."""
    if not status_file:
        return
    data = load_status(status_file)
    entry: dict[str, Any] = {
        "stage": stage,
        "status": status,
        "duration_seconds": round(duration_seconds, 2),
        "timestamp": utc_now_iso(),
    }
    if error:
        entry["error"] = error
    data["stages"].append(entry)
    data["completed_at"] = entry["timestamp"]
    save_status(status_file, data)


def update_status_section(
    status_file: Path | None,
    section: str,
    payload: dict[str, Any],
) -> None:
    """Merge a sanitized data section into the status JSON file."""
    if not status_file:
        return
    data = load_status(status_file)
    existing = data.get(section)
    if isinstance(existing, dict):
        existing.update(payload)
        data[section] = existing
    else:
        data[section] = payload
    save_status(status_file, data)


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


def validate_snowflake_connection(
    profile_name: str = DEFAULT_PROFILE_NAME,
    target: str = "dev",
) -> dict[str, str]:
    """Run a lightweight read-only query to verify Snowflake connectivity."""
    logger.info("[STAGE] Validate Snowflake connection")
    cfg, resolved_target, profiles_path = load_profile_config(
        profile_name=profile_name,
        target_name=target,
        project_root=PROJECT_ROOT,
    )
    logger.info(
        "Loaded profile=%s target=%s database=%s schema=%s (source=%s)",
        profile_name,
        resolved_target,
        cfg.get("database"),
        cfg.get("schema"),
        profiles_path,
    )
    conn = get_snowflake_connection(
        profile_name=profile_name,
        target_name=resolved_target,
        project_root=PROJECT_ROOT,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA(), CURRENT_ROLE()")
            db, sch, role = cur.fetchone()
            logger.info(
                "Snowflake connection OK (database=%s, schema=%s, role=%s)",
                db,
                sch,
                role,
            )
            return {"database": str(db), "schema": str(sch), "role": str(role)}
    finally:
        conn.close()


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


def inspect_snowflake_streams(
    profile_name: str = DEFAULT_PROFILE_NAME,
    target: str = "dev",
) -> dict[str, Any]:
    """Read-only inspection of CDC stream health and durable CDC table counts."""
    logger.info("[STAGE] Inspect Snowflake CDC streams")
    cfg, resolved_target, _ = load_profile_config(
        profile_name=profile_name,
        target_name=target,
        project_root=PROJECT_ROOT,
    )
    database = cfg["database"]
    schema = cfg["schema"]

    conn = get_snowflake_connection(
        profile_name=profile_name,
        target_name=resolved_target,
        project_root=PROJECT_ROOT,
    )
    try:
        with conn.cursor() as cur:
            pending = check_streams_have_data(cur, database, schema)
            cdc_counts = fetch_cdc_table_counts(cur, database, schema)
            logger.info("Pending stream data: %s", pending)
            logger.info("Durable CDC counts: %s", cdc_counts)
            return {"pending_before": pending, "before_counts": cdc_counts}
    finally:
        conn.close()


def check_snowpipe_file_loaded(
    expected_file: str,
    profile_name: str = DEFAULT_PROFILE_NAME,
    target: str = "dev",
    lookback_hours: int = 24,
) -> dict[str, Any]:
    """Verify via COPY_HISTORY that an expected file was loaded by Snowpipe."""
    logger.info("[STAGE] Check Snowpipe ingestion readiness for file=%s", expected_file)
    if not expected_file.strip():
        raise ValueError("expected_file must not be empty when running check-snowpipe.")

    cfg, resolved_target, _ = load_profile_config(
        profile_name=profile_name,
        target_name=target,
        project_root=PROJECT_ROOT,
    )
    database = cfg["database"]
    schema = cfg["schema"]
    table_fqn = f"{database}.{schema}.BOOKINGS"

    conn = get_snowflake_connection(
        profile_name=profile_name,
        target_name=resolved_target,
        project_root=PROJECT_ROOT,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT FILE_NAME, STATUS, ROW_COUNT, ROW_PARSED, LAST_LOAD_TIME
                FROM TABLE(
                    {database}.INFORMATION_SCHEMA.COPY_HISTORY(
                        TABLE_NAME => '{table_fqn}',
                        START_TIME => DATEADD('hour', -{int(lookback_hours)}, CURRENT_TIMESTAMP())
                    )
                )
                WHERE FILE_NAME ILIKE %s
                ORDER BY LAST_LOAD_TIME DESC
                LIMIT 5
                """,
                (f"%{expected_file}%",),
            )
            rows = cur.fetchall()
            if not rows:
                raise RuntimeError(
                    f"Expected file '{expected_file}' not found in COPY_HISTORY "
                    f"for {table_fqn} within the last {lookback_hours}h."
                )
            file_name, status, row_count, row_parsed, load_time = rows[0]
            logger.info(
                "COPY_HISTORY match: file=%s status=%s row_count=%s row_parsed=%s last_load_time=%s",
                file_name,
                status,
                row_count,
                row_parsed,
                load_time,
            )
            if str(status).upper() not in {"LOADED", "PARTIALLY_LOADED"}:
                raise RuntimeError(
                    f"Snowpipe load status for '{file_name}' is '{status}'."
                )
            return {
                "file_name": str(file_name),
                "status": str(status),
                "row_count": int(row_count or 0),
            }
    finally:
        conn.close()


def backfill_historical_cdc(
    profile_name: str = DEFAULT_PROFILE_NAME,
    target: str = "dev",
    dry_run: bool = False,
) -> dict[str, Any]:
    """Idempotently backfill historical HOSTS then LISTINGS into durable *_CDC tables.

    Guards against duplicating existing CDC rows, resurrecting soft-deleted records,
    and superseding pending stream events.
    """
    logger.info("[STAGE] Historical CDC backfill (dry_run=%s)", dry_run)
    cfg, resolved_target, _ = load_profile_config(
        profile_name=profile_name,
        target_name=target,
        project_root=PROJECT_ROOT,
    )
    database = cfg["database"]
    schema = cfg["schema"]
    conn = get_snowflake_connection(
        profile_name=profile_name,
        target_name=resolved_target,
        project_root=PROJECT_ROOT,
    )
    eligible: dict[str, int] = {}
    before_counts: dict[str, int] = {}
    after_counts: dict[str, int] = {}
    inserted: dict[str, int] = {}

    try:
        with conn.cursor() as cur:
            for spec in BACKFILL_SPECS:
                entity = spec["entity"]
                raw_fqn = f"{database}.{schema}.{spec['raw_table']}"
                cdc_fqn = f"{database}.{schema}.{spec['cdc_table']}"
                stream_fqn = f"{database}.{schema}.{spec['stream_name']}"
                pk = spec["pk_col"]

                cur.execute(f"SELECT COUNT(*) FROM {cdc_fqn}")
                before_counts[entity] = int(cur.fetchone()[0])

                cur.execute(
                    f"""
                    SELECT COUNT(*)
                    FROM {raw_fqn} r
                    WHERE NOT EXISTS (
                        SELECT 1 FROM {cdc_fqn} c WHERE c.{pk} = r.{pk}
                    )
                    AND NOT EXISTS (
                        SELECT 1 FROM {stream_fqn} s WHERE s.{pk} = r.{pk}
                    )
                    """
                )
                eligible[entity] = int(cur.fetchone()[0])

            logger.info("Backfill CDC counts before: %s", before_counts)
            logger.info("Backfill eligible counts:   %s", eligible)

            if dry_run:
                logger.info("[DRY-RUN] No rows inserted into *_CDC tables.")
                return {
                    "dry_run": True,
                    "eligible": eligible,
                    "before_counts": before_counts,
                    "after_counts": before_counts,
                    "inserted": {s["entity"]: 0 for s in BACKFILL_SPECS},
                }

            cur.execute("BEGIN TRANSACTION")
            try:
                for spec in BACKFILL_SPECS:
                    entity = spec["entity"]
                    raw_fqn = f"{database}.{schema}.{spec['raw_table']}"
                    cdc_fqn = f"{database}.{schema}.{spec['cdc_table']}"
                    stream_fqn = f"{database}.{schema}.{spec['stream_name']}"
                    pk = spec["pk_col"]
                    cols_sql = ", ".join(spec["columns"])
                    select_cols_sql = ", ".join(f"r.{c}" for c in spec["columns"])

                    if eligible[entity] == 0:
                        logger.info("No eligible historical rows for %s; skipping INSERT.", entity)
                        inserted[entity] = 0
                        after_counts[entity] = before_counts[entity]
                        continue

                    cur.execute(
                        f"""
                        INSERT INTO {cdc_fqn} (
                            {cols_sql},
                            cdc_operation,
                            is_deleted,
                            cdc_event_ts,
                            cdc_seq,
                            cdc_row_id
                        )
                        SELECT
                            {select_cols_sql},
                            'INSERT' AS cdc_operation,
                            FALSE AS is_deleted,
                            CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ AS cdc_event_ts,
                            {database}.{schema}.CDC_EVENT_SEQ.NEXTVAL AS cdc_seq,
                            'BACKFILL:' || r.{pk}::STRING AS cdc_row_id
                        FROM {raw_fqn} r
                        WHERE NOT EXISTS (
                            SELECT 1 FROM {cdc_fqn} c WHERE c.{pk} = r.{pk}
                        )
                        AND NOT EXISTS (
                            SELECT 1 FROM {stream_fqn} s WHERE s.{pk} = r.{pk}
                        )
                        ORDER BY r.{pk}
                        """
                    )
                    inserted[entity] = int(cur.rowcount or 0)
                    cur.execute(f"SELECT COUNT(*) FROM {cdc_fqn}")
                    after_counts[entity] = int(cur.fetchone()[0])

                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise

            logger.info("Backfill inserted deltas:   %s", inserted)
            logger.info("Backfill CDC counts after:  %s", after_counts)
            return {
                "dry_run": False,
                "eligible": eligible,
                "before_counts": before_counts,
                "after_counts": after_counts,
                "inserted": inserted,
            }
    finally:
        conn.close()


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


def verify_durable_cdc_records(
    profile_name: str = DEFAULT_PROFILE_NAME,
    target: str = "dev",
) -> dict[str, Any]:
    """Verify durable CDC tables are readable and report current counts."""
    logger.info("[STAGE] Verify durable CDC records")
    cfg, resolved_target, _ = load_profile_config(
        profile_name=profile_name,
        target_name=target,
        project_root=PROJECT_ROOT,
    )
    database = cfg["database"]
    schema = cfg["schema"]

    conn = get_snowflake_connection(
        profile_name=profile_name,
        target_name=resolved_target,
        project_root=PROJECT_ROOT,
    )
    try:
        with conn.cursor() as cur:
            after_counts = fetch_cdc_table_counts(cur, database, schema)
            pending_after = check_streams_have_data(cur, database, schema)
            logger.info("Verified durable CDC counts: %s", after_counts)
            logger.info("Stream status after verification: %s", pending_after)
            return {"after_counts": after_counts, "pending_after": pending_after}
    finally:
        conn.close()


def log_reconciliation_snapshot(
    profile_name: str = DEFAULT_PROFILE_NAME,
    target: str = "dev",
) -> dict[str, Any]:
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
            reconciliation: dict[str, dict[str, Any]] = {}
            logger.info("[VALIDATION] Cross-layer row count snapshot:")
            for label, sql in layer_queries:
                cur.execute(sql)
                total, active, deleted = cur.fetchone()
                reconciliation[label] = {
                    "total": int(total),
                    "active": int(active) if active is not None else 0,
                    "deleted": int(deleted) if deleted is not None else 0,
                }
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
            duplicates: dict[str, int] = {}
            dup_issues: list[str] = []
            for label, sql in dup_checks:
                cur.execute(sql)
                dup_count = int(cur.fetchone()[0])
                duplicates[label] = dup_count
                if dup_count > 0:
                    dup_issues.append(f"{label}={dup_count}")

            if dup_issues:
                raise RuntimeError(
                    f"Duplicate primary keys detected: {', '.join(dup_issues)}"
                )
            logger.info("[VALIDATION] Duplicate primary key check passed (0 duplicates across all layers).")
            return {"reconciliation": reconciliation, "duplicates": duplicates}
    finally:
        conn.close()


def run_dbt_stage(
    dbt_cmd: list[str],
    args: list[str],
    target: str,
    heartbeat: LockHeartbeat | None = None,
) -> None:
    """Execute a single dbt CLI stage, terminating it immediately if lock ownership is lost."""
    label = " ".join(args)
    logger.info("[STAGE] dbt %s", label)
    if heartbeat and heartbeat.lost_event.is_set():
        raise LockLostError(
            f"Aborting dbt {label}: pipeline lock was lost ({heartbeat.last_error})."
        )
    proc = subprocess.Popen(
        [*dbt_cmd, *args, "--target", target],
        cwd=PROJECT_ROOT,
    )
    while True:
        rc = proc.poll()
        if rc is not None:
            if rc != 0:
                raise subprocess.CalledProcessError(rc, [*dbt_cmd, *args, "--target", target])
            break
        if heartbeat and heartbeat.lost_event.wait(timeout=0.5):
            logger.error("[LOCK LOST] Terminating active dbt %s process...", label)
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
            raise LockLostError(
                f"Pipeline lock lost during dbt {label}: {heartbeat.last_error}"
            )
    logger.info("[OK] dbt %s", label)


def render_markdown_summary(
    status_data: dict[str, Any],
    run_id: str = "local",
    commit_sha: str = "local",
    trigger: str = "manual",
    final_status: str = "unknown",
) -> str:
    """Render a sanitized Markdown execution report suitable for GITHUB_STEP_SUMMARY."""
    lines = [
        "## Airbnb Data Pipeline Execution Summary",
        "",
        f"- **Run ID:** `{run_id}`",
        f"- **Commit SHA:** `{commit_sha}`",
        f"- **Trigger:** `{trigger}`",
        f"- **Started At:** `{status_data.get('started_at', 'n/a')}`",
        f"- **Completed At:** `{status_data.get('completed_at', utc_now_iso())}`",
        f"- **Final Status:** `{final_status}`",
        "",
    ]

    stages = status_data.get("stages", [])
    if stages:
        lines.extend([
            "### Stage Execution",
            "",
            "| Stage | Status | Duration (s) | Timestamp | Notes |",
            "| :--- | :--- | ---: | :--- | :--- |",
        ])
        for s in stages:
            note = str(s.get("error", "")).replace("\n", " ")[:120]
            lines.append(
                f"| `{s.get('stage')}` | `{s.get('status')}` | "
                f"{s.get('duration_seconds', 0):.2f} | `{s.get('timestamp', '')}` | {note} |"
            )
        lines.append("")

    cdc = status_data.get("cdc", {})
    if cdc:
        lines.extend([
            "### Snowflake CDC Capture",
            "",
            f"- **Procedure Result:** `{cdc.get('procedure_result', 'n/a')}`",
            f"- **Pending Before:** `{cdc.get('pending_before', {})}`",
            f"- **Before Counts:** `{cdc.get('before_counts', {})}`",
            f"- **After Counts:** `{cdc.get('after_counts', {})}`",
            f"- **Captured Deltas:** `{cdc.get('captured_deltas', {})}`",
            f"- **Pending After:** `{cdc.get('pending_after', {})}`",
            "",
        ])

    recon = status_data.get("reconciliation", {})
    if recon:
        lines.extend([
            "### Cross-Layer Reconciliation",
            "",
            "| Layer | Total | Active | Deleted |",
            "| :--- | ---: | ---: | ---: |",
        ])
        for layer, counts in recon.items():
            lines.append(
                f"| `{layer}` | {counts.get('total', 0)} | "
                f"{counts.get('active', 0)} | {counts.get('deleted', 0)} |"
            )
        lines.append("")

    dups = status_data.get("duplicates", {})
    if dups:
        total_dups = sum(int(v) for v in dups.values())
        lines.extend([
            "### Duplicate Primary Key Check",
            "",
            f"- **Total Duplicates Detected:** `{total_dups}`",
            f"- **Breakdown:** `{dups}`",
            "",
        ])

    return "\n".join(lines)


def write_summary(
    status_file: Path | None,
    summary_file: Path | None,
    run_id: str,
    commit_sha: str,
    trigger: str,
    final_status: str,
) -> None:
    """Write the Markdown summary to summary_file (if provided) and log it."""
    data = load_status(status_file)
    markdown = render_markdown_summary(
        status_data=data,
        run_id=run_id,
        commit_sha=commit_sha,
        trigger=trigger,
        final_status=final_status,
    )
    if summary_file:
        summary_file.parent.mkdir(parents=True, exist_ok=True)
        with summary_file.open("a", encoding="utf-8") as handle:
            handle.write(markdown + "\n")
        logger.info("Execution summary written to %s", summary_file)
    else:
        logger.info("\n%s", markdown)


def _open_conn(target: str):
    return get_snowflake_connection(
        profile_name=DEFAULT_PROFILE_NAME,
        target_name=target,
        project_root=PROJECT_ROOT,
    )


def _acquire_stage_lock(
    target: str,
    owner_id: str,
    lease_seconds: int,
    lock_file: Path | None,
) -> LockLease:
    cfg, resolved_target, _ = load_profile_config(
        profile_name=DEFAULT_PROFILE_NAME,
        target_name=target,
        project_root=PROJECT_ROOT,
    )
    conn = _open_conn(resolved_target)
    try:
        lease = acquire_lock(
            conn,
            database=cfg["database"],
            schema=cfg["schema"],
            owner_id=owner_id,
            lease_seconds=lease_seconds,
        )
        if lock_file:
            lease.save(lock_file)
        logger.info(
            "[LOCK] Acquired lock '%s' (owner=%s, fencing_seq=%s, expires_at=%s)",
            lease.lock_name,
            lease.owner_id,
            lease.fencing_seq,
            lease.expires_at,
        )
        return lease
    finally:
        conn.close()


def _renew_stage_lock(target: str, lock_file: Path) -> LockLease:
    lease = LockLease.load(lock_file)
    cfg, resolved_target, _ = load_profile_config(
        profile_name=DEFAULT_PROFILE_NAME,
        target_name=target,
        project_root=PROJECT_ROOT,
    )
    conn = _open_conn(resolved_target)
    try:
        renew_lock(conn, cfg["database"], cfg["schema"], lease)
        return lease
    finally:
        conn.close()


def _release_stage_lock(target: str, lease: LockLease) -> bool:
    cfg, resolved_target, _ = load_profile_config(
        profile_name=DEFAULT_PROFILE_NAME,
        target_name=target,
        project_root=PROJECT_ROOT,
    )
    conn = _open_conn(resolved_target)
    try:
        released = release_lock(conn, cfg["database"], cfg["schema"], lease)
        logger.info(
            "[LOCK] Release lock '%s' (owner=%s, fencing_seq=%s): released=%s",
            lease.lock_name,
            lease.owner_id,
            lease.fencing_seq,
            released,
        )
        return released
    finally:
        conn.close()


def execute_single_stage(
    stage: str,
    target: str = "dev",
    skip_cdc_capture: bool = False,
    expected_file: str = "",
    status_file: Path | None = None,
    summary_file: Path | None = None,
    run_id: str = "local",
    commit_sha: str = "local",
    trigger: str = "manual",
    final_status: str = "success",
    owner_id: str | None = None,
    lock_file: Path | None = None,
    lease_seconds: int = DEFAULT_LEASE_SECONDS,
    dry_run: bool = False,
) -> None:
    """Execute one named pipeline stage and persist sanitized status metadata."""
    started = datetime.now(timezone.utc)
    if stage == "summary":
        write_summary(
            status_file=status_file,
            summary_file=summary_file,
            run_id=run_id,
            commit_sha=commit_sha,
            trigger=trigger,
            final_status=final_status,
        )
        return

    try:
        if stage == "acquire-lock":
            _acquire_stage_lock(
                target=target,
                owner_id=generate_owner_id(owner_id),
                lease_seconds=lease_seconds,
                lock_file=lock_file,
            )
            elapsed = (datetime.now(timezone.utc) - started).total_seconds()
            record_stage_result(status_file, stage, "success", elapsed)
            return

        if stage == "release-lock":
            if lock_file and lock_file.exists():
                lease = LockLease.load(lock_file)
                _release_stage_lock(target=target, lease=lease)
            elapsed = (datetime.now(timezone.utc) - started).total_seconds()
            record_stage_result(status_file, stage, "success", elapsed)
            return

        # Renew lease before running any work stage when a lock file is active
        heartbeat: LockHeartbeat | None = None
        if lock_file and lock_file.exists() and stage != "validate-connection":
            lease = _renew_stage_lock(target=target, lock_file=lock_file)
            cfg, resolved_target, _ = load_profile_config(
                profile_name=DEFAULT_PROFILE_NAME,
                target_name=target,
                project_root=PROJECT_ROOT,
            )
            heartbeat = LockHeartbeat(
                connection_factory=lambda: _open_conn(resolved_target),
                database=cfg["database"],
                schema=cfg["schema"],
                lease=lease,
                interval_seconds=DEFAULT_HEARTBEAT_SECONDS,
            )
            heartbeat.start()

        try:
            if stage == "validate-connection":
                validate_snowflake_connection(target=target)
            elif stage == "validate-dbt":
                dbt_cmd = verify_prerequisites()
                run_dbt_stage(dbt_cmd, ["debug"], target=target, heartbeat=heartbeat)
                run_dbt_stage(dbt_cmd, ["compile"], target=target, heartbeat=heartbeat)
            elif stage == "check-snowpipe":
                check_snowpipe_file_loaded(expected_file=expected_file, target=target)
            elif stage == "inspect-streams":
                result = inspect_snowflake_streams(target=target)
                update_status_section(status_file, "cdc", result)
            elif stage == "backfill-cdc":
                result = backfill_historical_cdc(target=target, dry_run=dry_run)
                update_status_section(status_file, "backfill", result)
            elif stage == "capture-cdc":
                if skip_cdc_capture:
                    logger.info("[STAGE] Snowflake CDC capture skipped (--skip-cdc-capture)")
                else:
                    result = capture_snowflake_cdc(target=target)
                    update_status_section(status_file, "cdc", result)
            elif stage == "verify-cdc":
                result = verify_durable_cdc_records(target=target)
                update_status_section(status_file, "cdc", result)
            elif stage == "run-bronze":
                dbt_cmd = verify_prerequisites()
                run_dbt_stage(dbt_cmd, ["run", "--select", "bronze"], target=target, heartbeat=heartbeat)
            elif stage == "test-bronze":
                dbt_cmd = verify_prerequisites()
                run_dbt_stage(dbt_cmd, ["test", "--select", "bronze"], target=target, heartbeat=heartbeat)
            elif stage == "run-silver":
                dbt_cmd = verify_prerequisites()
                run_dbt_stage(dbt_cmd, ["run", "--select", "silver"], target=target, heartbeat=heartbeat)
            elif stage == "test-silver":
                dbt_cmd = verify_prerequisites()
                run_dbt_stage(dbt_cmd, ["test", "--select", "silver"], target=target, heartbeat=heartbeat)
            elif stage == "run-gold":
                dbt_cmd = verify_prerequisites()
                run_dbt_stage(dbt_cmd, ["run", "--select", "gold"], target=target, heartbeat=heartbeat)
            elif stage == "test-obt":
                dbt_cmd = verify_prerequisites()
                run_dbt_stage(dbt_cmd, ["test", "--select", "obt"], target=target, heartbeat=heartbeat)
            elif stage == "reconcile":
                logger.info("[STAGE] Final OBT reconciliation")
                result = log_reconciliation_snapshot(target=target)
                update_status_section(status_file, "reconciliation", result["reconciliation"])
                update_status_section(status_file, "duplicates", result["duplicates"])
                logger.info("[OK] Final OBT reconciliation")
            else:
                raise ValueError(f"Unsupported stage: {stage}")
        finally:
            if heartbeat is not None:
                heartbeat.stop()
    except Exception as exc:
        elapsed = (datetime.now(timezone.utc) - started).total_seconds()
        record_stage_result(status_file, stage, "failed", elapsed, error=str(exc))
        raise

    elapsed = (datetime.now(timezone.utc) - started).total_seconds()
    record_stage_result(status_file, stage, "success", elapsed)


def run_pipeline(
    skip_cdc_capture: bool = False,
    target: str = "dev",
    skip_reconciliation: bool = False,
    status_file: Path | None = None,
    skip_lock: bool = False,
    owner_id: str | None = None,
    lease_seconds: int = DEFAULT_LEASE_SECONDS,
    heartbeat_seconds: int = DEFAULT_HEARTBEAT_SECONDS,
) -> None:
    """Run CDC capture followed by gated dbt stages under shared pipeline lock."""
    logger.info("Project root: %s", PROJECT_ROOT)
    logger.info("Python interpreter: %s", sys.executable)
    dbt_cmd = verify_prerequisites()
    logger.info("dbt command: %s", " ".join(dbt_cmd))

    lease: LockLease | None = None
    heartbeat: LockHeartbeat | None = None
    if not skip_lock:
        resolved_owner = generate_owner_id(owner_id)
        lease = _acquire_stage_lock(
            target=target,
            owner_id=resolved_owner,
            lease_seconds=lease_seconds,
            lock_file=None,
        )
        cfg, resolved_target, _ = load_profile_config(
            profile_name=DEFAULT_PROFILE_NAME,
            target_name=target,
            project_root=PROJECT_ROOT,
        )
        heartbeat = LockHeartbeat(
            connection_factory=lambda: _open_conn(resolved_target),
            database=cfg["database"],
            schema=cfg["schema"],
            lease=lease,
            interval_seconds=heartbeat_seconds,
        )
        heartbeat.start()

    try:
        # Stage 1: CDC Capture (must succeed before downstream dbt executes)
        if not skip_cdc_capture:
            cdc_result = capture_snowflake_cdc(target=target)
            update_status_section(status_file, "cdc", cdc_result)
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
            ["test", "--select", "obt"],
        ]

        for stage_args in dbt_stages:
            run_dbt_stage(dbt_cmd, stage_args, target=target, heartbeat=heartbeat)

        # Stage 3: Final OBT & cross-layer reconciliation check
        if not skip_reconciliation:
            logger.info("[STAGE] Final OBT reconciliation")
            recon = log_reconciliation_snapshot(target=target)
            update_status_section(status_file, "reconciliation", recon["reconciliation"])
            update_status_section(status_file, "duplicates", recon["duplicates"])
            logger.info("[OK] Final OBT reconciliation")
    finally:
        if heartbeat is not None:
            heartbeat.stop()
        if lease is not None:
            try:
                _release_stage_lock(target=target, lease=lease)
            except Exception as exc:
                logger.error("[LOCK] Failed to release lock '%s': %s", lease.lock_name, exc)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run Airbnb Snowflake CDC capture + gated dbt pipeline."
    )
    parser.add_argument(
        "--stage",
        choices=STAGE_CHOICES,
        default="all",
        help="Run a single pipeline stage or 'all' (default: all).",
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
        "--expected-file",
        default="",
        help="Optional Snowpipe file name to verify when running --stage check-snowpipe.",
    )
    parser.add_argument(
        "--status-file",
        default=None,
        help="Optional path to sanitized JSON status file for CI/CD summaries.",
    )
    parser.add_argument(
        "--summary-file",
        default=None,
        help="Optional Markdown summary output path (e.g. GITHUB_STEP_SUMMARY).",
    )
    parser.add_argument("--run-id", default="local", help="Pipeline run identifier for summaries.")
    parser.add_argument("--commit-sha", default="local", help="Git commit SHA for summaries.")
    parser.add_argument("--trigger", default="manual", help="Trigger source for summaries.")
    parser.add_argument("--final-status", default="success", help="Final status label for summaries.")
    parser.add_argument(
        "--skip-lock",
        action="store_true",
        help="Skip shared Snowflake pipeline lock (debug/unit testing only).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview eligible rows without inserting (used with --stage backfill-cdc).",
    )
    parser.add_argument(
        "--owner-id",
        default=None,
        help="Explicit lock owner ID (defaults to github-<run_id>-<attempt> or local-<host>-<uuid>).",
    )
    parser.add_argument(
        "--lock-file",
        default=None,
        help="Path to JSON file storing the acquired LockLease across CI/CD stages.",
    )
    parser.add_argument(
        "--lease-seconds",
        type=int,
        default=DEFAULT_LEASE_SECONDS,
        help=f"Lock lease duration in seconds (default: {DEFAULT_LEASE_SECONDS}).",
    )
    parser.add_argument(
        "--heartbeat-seconds",
        type=int,
        default=DEFAULT_HEARTBEAT_SECONDS,
        help=f"Lock heartbeat renewal interval in seconds (default: {DEFAULT_HEARTBEAT_SECONDS}).",
    )
    parser.add_argument(
        "--target",
        default="dev",
        help="dbt target name (default: dev).",
    )
    args = parser.parse_args()

    log_path = configure_logging()
    started_at = datetime.now(timezone.utc)
    logger.info("Pipeline started (stage=%s, log file: %s)", args.stage, log_path)

    status_path = Path(args.status_file) if args.status_file else None
    summary_path = Path(args.summary_file) if args.summary_file else None
    lock_path = Path(args.lock_file) if args.lock_file else None

    try:
        if args.stage == "all":
            run_pipeline(
                skip_cdc_capture=args.skip_cdc_capture,
                target=args.target,
                skip_reconciliation=args.skip_reconciliation,
                status_file=status_path,
                skip_lock=args.skip_lock,
                owner_id=args.owner_id,
                lease_seconds=args.lease_seconds,
                heartbeat_seconds=args.heartbeat_seconds,
            )
        else:
            execute_single_stage(
                stage=args.stage,
                target=args.target,
                skip_cdc_capture=args.skip_cdc_capture,
                expected_file=args.expected_file,
                status_file=status_path,
                summary_file=summary_path,
                run_id=args.run_id,
                commit_sha=args.commit_sha,
                trigger=args.trigger,
                final_status=args.final_status,
                owner_id=args.owner_id,
                lock_file=lock_path,
                lease_seconds=args.lease_seconds,
                dry_run=args.dry_run,
            )
    except (
        FileNotFoundError,
        RuntimeError,
        subprocess.CalledProcessError,
        KeyError,
        ValueError,
        ConnectionError,
    ) as error:
        logger.error("[FAILED] Pipeline stopped (stage=%s): %s", args.stage, error)
        return 1
    except Exception as error:
        logger.error(
            "[FAILED] Pipeline stopped (stage=%s): %s: %s",
            args.stage,
            type(error).__name__,
            error,
        )
        return 1

    elapsed = (datetime.now(timezone.utc) - started_at).total_seconds()
    logger.info("[SUCCESS] Stage '%s' completed successfully in %.2fs.", args.stage, elapsed)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
