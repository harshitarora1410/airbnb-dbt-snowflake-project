"""Shared Snowflake advisory lock with fenced tokens and UTC lease heartbeats."""

from __future__ import annotations

import json
import logging
import os
import socket
import threading
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Callable

DEFAULT_LOCK_NAME = "AIRBNB_MAIN_PIPELINE"
DEFAULT_LEASE_SECONDS = 1800  # 30 minutes
DEFAULT_HEARTBEAT_SECONDS = 60

logger = logging.getLogger("airbnb_pipeline")


class LockError(RuntimeError):
    """Base error for pipeline lock failures."""


class LockUnavailableError(LockError):
    """Raised when the shared lock is already held or in an expired non-released state."""


class LockLostError(LockError):
    """Raised when lease renewal fails or ownership/fencing token no longer matches."""


@dataclass(frozen=True)
class LockLease:
    """Immutable representation of an acquired pipeline lock lease."""

    lock_name: str
    owner_id: str
    fencing_seq: int
    lease_seconds: int
    acquired_at: str | None = None
    expires_at: str | None = None

    def save(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(asdict(self), indent=2), encoding="utf-8")

    @classmethod
    def load(cls, path: Path) -> "LockLease":
        data = json.loads(path.read_text(encoding="utf-8"))
        return cls(
            lock_name=str(data["lock_name"]),
            owner_id=str(data["owner_id"]),
            fencing_seq=int(data["fencing_seq"]),
            lease_seconds=int(data["lease_seconds"]),
            acquired_at=data.get("acquired_at"),
            expires_at=data.get("expires_at"),
        )


def generate_owner_id(prefix: str | None = None) -> str:
    """Generate a deterministic (CI) or unique (local) lock owner ID."""
    if prefix:
        return prefix
    gh_run = os.getenv("GITHUB_RUN_ID")
    if gh_run:
        attempt = os.getenv("GITHUB_RUN_ATTEMPT", "1")
        return f"github-{gh_run}-{attempt}"
    host = socket.gethostname()
    return f"local-{host}-{uuid.uuid4().hex[:12]}"


def lock_table_fqn(database: str, schema: str) -> str:
    return f"{database}.{schema}.PIPELINE_LOCK"


def acquire_lock(
    connection: Any,
    database: str,
    schema: str,
    owner_id: str,
    lock_name: str = DEFAULT_LOCK_NAME,
    lease_seconds: int = DEFAULT_LEASE_SECONDS,
) -> LockLease:
    """Atomically acquire the single pre-seeded lock row (fail-closed if held or expired)."""
    if not owner_id.strip():
        raise ValueError("owner_id must not be empty.")
    if lease_seconds < 30:
        raise ValueError("lease_seconds must be at least 30.")

    table = lock_table_fqn(database, schema)
    with connection.cursor() as cur:
        cur.execute(
            f"""
            UPDATE {table}
            SET owner_id     = %s,
                acquired_at  = CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ,
                heartbeat_at = CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ,
                expires_at   = DATEADD('second', %s, CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ),
                fencing_seq  = fencing_seq + 1
            WHERE lock_name = %s
              AND owner_id IS NULL
            """,
            (owner_id, int(lease_seconds), lock_name),
        )
        updated = cur.rowcount or 0

        # Always read back the single row to verify ownership & state
        cur.execute(
            f"""
            SELECT owner_id, fencing_seq, acquired_at, expires_at,
                   (expires_at IS NOT NULL AND expires_at < CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ) AS is_expired
            FROM {table}
            WHERE lock_name = %s
            """,
            (lock_name,),
        )
        rows = cur.fetchall()
        if len(rows) != 1:
            raise LockError(
                f"Expected exactly 1 lock row for '{lock_name}' in {table}, found {len(rows)}."
            )

        current_owner, fencing_seq, acquired_at, expires_at, is_expired = rows[0]

        if updated != 1 or current_owner != owner_id:
            state = "EXPIRED (requires verified recovery)" if is_expired else "HELD"
            raise LockUnavailableError(
                f"Pipeline lock '{lock_name}' is {state} by owner='{current_owner}' "
                f"(fencing_seq={fencing_seq}, expires_at={expires_at}). "
                "Fail-closed: aborting to prevent concurrent execution."
            )

        return LockLease(
            lock_name=lock_name,
            owner_id=str(current_owner),
            fencing_seq=int(fencing_seq),
            lease_seconds=int(lease_seconds),
            acquired_at=str(acquired_at) if acquired_at is not None else None,
            expires_at=str(expires_at) if expires_at is not None else None,
        )


def renew_lock(
    connection: Any,
    database: str,
    schema: str,
    lease: LockLease,
) -> bool:
    """Renew an active, non-expired lock lease matching owner_id and fencing_seq."""
    table = lock_table_fqn(database, schema)
    with connection.cursor() as cur:
        cur.execute(
            f"""
            UPDATE {table}
            SET heartbeat_at = CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ,
                expires_at   = DATEADD('second', %s, CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ)
            WHERE lock_name = %s
              AND owner_id = %s
              AND fencing_seq = %s
              AND expires_at > CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ
            """,
            (int(lease.lease_seconds), lease.lock_name, lease.owner_id, int(lease.fencing_seq)),
        )
        if (cur.rowcount or 0) != 1:
            raise LockLostError(
                f"Failed to renew lock '{lease.lock_name}' for owner='{lease.owner_id}' "
                f"(fencing_seq={lease.fencing_seq}): lease expired or ownership lost."
            )
        return True


def release_lock(
    connection: Any,
    database: str,
    schema: str,
    lease: LockLease,
) -> bool:
    """Release the lock only when owner_id and fencing_seq match."""
    table = lock_table_fqn(database, schema)
    with connection.cursor() as cur:
        cur.execute(
            f"""
            UPDATE {table}
            SET owner_id     = NULL,
                acquired_at  = NULL,
                heartbeat_at = NULL,
                expires_at   = NULL
            WHERE lock_name = %s
              AND owner_id = %s
              AND fencing_seq = %s
            """,
            (lease.lock_name, lease.owner_id, int(lease.fencing_seq)),
        )
        released = (cur.rowcount or 0) == 1
        if not released:
            logger.warning(
                "Lock '%s' was NOT released (owner='%s', fencing_seq=%s did not match current holder).",
                lease.lock_name,
                lease.owner_id,
                lease.fencing_seq,
            )
        return released


def get_lock_status(
    connection: Any,
    database: str,
    schema: str,
    lock_name: str = DEFAULT_LOCK_NAME,
) -> dict[str, Any]:
    """Read current lock state using UTC timestamps."""
    table = lock_table_fqn(database, schema)
    with connection.cursor() as cur:
        cur.execute(
            f"""
            SELECT lock_name, owner_id, acquired_at, heartbeat_at, expires_at, fencing_seq,
                   (expires_at IS NOT NULL AND expires_at < CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ) AS is_expired
            FROM {table}
            WHERE lock_name = %s
            """,
            (lock_name,),
        )
        row = cur.fetchone()
        if not row:
            raise LockError(f"Lock row '{lock_name}' not found in {table}.")
        return {
            "lock_name": str(row[0]),
            "owner_id": str(row[1]) if row[1] is not None else None,
            "acquired_at": str(row[2]) if row[2] is not None else None,
            "heartbeat_at": str(row[3]) if row[3] is not None else None,
            "expires_at": str(row[4]) if row[4] is not None else None,
            "fencing_seq": int(row[5]),
            "is_expired": bool(row[6]),
        }


def find_running_queries_for_user(
    connection: Any,
    user_name: str,
    lookback_minutes: int = 120,
) -> list[dict[str, str]]:
    """Inspect INFORMATION_SCHEMA.QUERY_HISTORY for active queries before recovery."""
    with connection.cursor() as cur:
        cur.execute(
            """
            SELECT QUERY_ID, QUERY_TYPE, EXECUTION_STATUS, START_TIME
            FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY(
                END_TIME_RANGE_START => DATEADD('minute', %s, CURRENT_TIMESTAMP()),
                RESULT_LIMIT => 100
            ))
            WHERE USER_NAME = UPPER(%s)
              AND EXECUTION_STATUS = 'RUNNING'
            """,
            (-int(lookback_minutes), user_name),
        )
        return [
            {
                "query_id": str(r[0]),
                "query_type": str(r[1]),
                "status": str(r[2]),
                "start_time": str(r[3]),
            }
            for r in cur.fetchall()
        ]


def recover_expired_lock(
    connection: Any,
    database: str,
    schema: str,
    expected_owner_id: str,
    expected_fencing_seq: int,
    service_user: str = "AIRBNB_PIPELINE_SVC",
    lock_name: str = DEFAULT_LOCK_NAME,
) -> bool:
    """Safely clear an expired lock ONLY after verifying no active Snowflake queries remain."""
    status = get_lock_status(connection, database, schema, lock_name=lock_name)
    if status["owner_id"] is None:
        return False
    if status["owner_id"] != expected_owner_id or status["fencing_seq"] != int(expected_fencing_seq):
        raise LockError("Lock owner/fencing token changed; aborting recovery.")
    if not status["is_expired"]:
        raise LockError("Refusing to recover a lock that has not expired.")

    active_queries = find_running_queries_for_user(connection, service_user)
    if active_queries:
        raise LockError(
            f"Refusing to recover lock '{lock_name}': {len(active_queries)} active "
            f"Snowflake query(ies) still running for {service_user}."
        )

    table = lock_table_fqn(database, schema)
    with connection.cursor() as cur:
        cur.execute(
            f"""
            UPDATE {table}
            SET owner_id     = NULL,
                acquired_at  = NULL,
                heartbeat_at = NULL,
                expires_at   = NULL
            WHERE lock_name = %s
              AND owner_id = %s
              AND fencing_seq = %s
              AND expires_at < CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ
            """,
            (lock_name, expected_owner_id, int(expected_fencing_seq)),
        )
        return (cur.rowcount or 0) == 1


class LockHeartbeat:
    """Background daemon thread that periodically renews a lock lease."""

    def __init__(
        self,
        connection_factory: Callable[[], Any],
        database: str,
        schema: str,
        lease: LockLease,
        interval_seconds: int = DEFAULT_HEARTBEAT_SECONDS,
        on_lost: Callable[[Exception], None] | None = None,
    ) -> None:
        self._connection_factory = connection_factory
        self._database = database
        self._schema = schema
        self._lease = lease
        self._interval_seconds = interval_seconds
        self._on_lost = on_lost
        self._stop_event = threading.Event()
        self.lost_event = threading.Event()
        self.last_error: Exception | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(
            target=self._run,
            name="pipeline-lock-heartbeat",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=5)

    def _run(self) -> None:
        while not self._stop_event.wait(self._interval_seconds):
            conn = None
            try:
                conn = self._connection_factory()
                renew_lock(conn, self._database, self._schema, self._lease)
                logger.debug(
                    "Renewed pipeline lock '%s' (owner=%s, fencing_seq=%s)",
                    self._lease.lock_name,
                    self._lease.owner_id,
                    self._lease.fencing_seq,
                )
            except Exception as exc:
                self.last_error = exc
                self.lost_event.set()
                logger.error(
                    "[LOCK LOST] Heartbeat failed for lock '%s' (owner=%s, fencing_seq=%s): %s",
                    self._lease.lock_name,
                    self._lease.owner_id,
                    self._lease.fencing_seq,
                    exc,
                )
                if self._on_lost:
                    self._on_lost(exc)
                return
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass
