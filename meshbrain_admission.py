"""SQLite-backed, bounded admission control for MeshBrain workers.

The controller is safe across threads and separate coordinator processes that
share the same SQLite database. It intentionally implements one global waiting
queue and per-node concurrency limits; it does not implement preemption or
fair-share queues.
"""

from __future__ import annotations

import math
import sqlite3
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Optional


class AdmissionRejected(RuntimeError):
    """An admission request was rejected before worker dispatch."""

    def __init__(
        self,
        message: str,
        error_code: str = "ADMISSION_REJECTED",
        status_code: int = 429,
        retry_after_seconds: Optional[float] = None,
    ):
        super().__init__(message)
        self.error_code = error_code
        self.status_code = status_code
        self.retry_after_seconds = retry_after_seconds


class AdmissionReservation:
    """A worker-slot reservation that can be renewed or released."""

    def __init__(self, controller, request_id, node_id, token, expires_at):
        self._controller = controller
        self.request_id = request_id
        self.node_id = node_id
        self.token = token
        self.expires_at = float(expires_at)
        self._released = False

    def renew(self, ttl_seconds=None):
        if self._released:
            return False
        new_expiry = self._controller.renew(
            self.request_id, self.token, ttl_seconds=ttl_seconds
        )
        if new_expiry is None:
            return False
        self.expires_at = float(new_expiry)
        return True

    def release(self):
        if self._released:
            return False
        released = self._controller.release(self.request_id, self.token)
        self._released = True
        return released

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.release()
        return False


class SQLiteAdmissionController:
    """A single bounded queue with atomic, per-node slot reservations.

    Args:
        database_path: Shared coordinator SQLite database path.
        queue_capacity: Maximum number of requests waiting globally. Requests
            that can reserve a free slot immediately do not consume queue space.
        aging_interval_seconds: Waiting-time bonus in priority units per second
            divided by this interval. Older work gradually outranks new arrivals.
        poll_interval_seconds: How often a waiting caller checks the queue.
        default_queue_timeout_seconds: Maximum queue wait when no explicit
            deadline or wait_timeout_seconds is supplied.
        reservation_ttl_seconds: Failsafe expiry if a coordinator process dies
            without releasing a reservation. Long-running dispatches should
            renew their reservation while they are still active.
    """

    TABLE_REQUESTS = "meshbrain_admission_requests"
    TABLE_LIMITS = "meshbrain_admission_node_limits"

    def __init__(
        self,
        database_path,
        queue_capacity=32,
        aging_interval_seconds=10.0,
        poll_interval_seconds=0.05,
        default_queue_timeout_seconds=300.0,
        reservation_ttl_seconds=600.0,
        terminal_retention_seconds=86400.0,
        clock=None,
        sleeper=None,
    ):
        self.database_path = Path(database_path)
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        self.queue_capacity = self._positive_int(queue_capacity, "queue_capacity", allow_zero=True)
        self.aging_interval_seconds = self._positive_float(
            aging_interval_seconds, "aging_interval_seconds"
        )
        self.poll_interval_seconds = self._positive_float(
            poll_interval_seconds, "poll_interval_seconds"
        )
        self.default_queue_timeout_seconds = self._positive_float(
            default_queue_timeout_seconds, "default_queue_timeout_seconds"
        )
        self.reservation_ttl_seconds = self._positive_float(
            reservation_ttl_seconds, "reservation_ttl_seconds"
        )
        self.terminal_retention_seconds = self._positive_float(
            terminal_retention_seconds, "terminal_retention_seconds"
        )
        self._clock = clock or time.time
        self._sleep = sleeper or time.sleep
        self._initialize()

    @staticmethod
    def _positive_int(value, name, allow_zero=False):
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"{name} must be an integer")
        if value < (0 if allow_zero else 1):
            raise ValueError(f"{name} must be {'non-negative' if allow_zero else 'positive'}")
        return value

    @staticmethod
    def _positive_float(value, name):
        number = float(value)
        if not math.isfinite(number) or number <= 0:
            raise ValueError(f"{name} must be a finite positive number")
        return number

    def _connect(self):
        connection = sqlite3.connect(
            str(self.database_path), timeout=30, isolation_level=None
        )
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout = 30000")
        connection.execute("PRAGMA foreign_keys = ON")
        return connection

    @contextmanager
    def _transaction(self):
        connection = self._connect()
        try:
            connection.execute("BEGIN IMMEDIATE")
            yield connection
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    def _initialize(self):
        connection = self._connect()
        try:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute(
                f"""CREATE TABLE IF NOT EXISTS {self.TABLE_REQUESTS} (
                    request_id TEXT PRIMARY KEY,
                    node_id TEXT NOT NULL,
                    state TEXT NOT NULL CHECK(state IN
                        ('WAITING', 'RESERVED', 'RELEASED', 'EXPIRED', 'CANCELLED')),
                    priority REAL NOT NULL,
                    enqueued_at REAL NOT NULL,
                    deadline_at REAL NOT NULL,
                    reservation_ttl_seconds REAL NOT NULL,
                    reservation_token TEXT,
                    reserved_at REAL,
                    expires_at REAL,
                    updated_at REAL NOT NULL,
                    rejection_code TEXT
                )"""
            )
            connection.execute(
                f"""CREATE TABLE IF NOT EXISTS {self.TABLE_LIMITS} (
                    node_id TEXT PRIMARY KEY,
                    max_concurrent_tasks INTEGER NOT NULL CHECK(max_concurrent_tasks >= 1),
                    updated_at REAL NOT NULL
                )"""
            )
            connection.execute(
                f"CREATE INDEX IF NOT EXISTS idx_meshbrain_admission_queue "
                f"ON {self.TABLE_REQUESTS}(state, enqueued_at)"
            )
            connection.execute(
                f"CREATE INDEX IF NOT EXISTS idx_meshbrain_admission_node_active "
                f"ON {self.TABLE_REQUESTS}(node_id, state, expires_at)"
            )
        finally:
            connection.close()

    @staticmethod
    def _validate_node(node_id):
        if not isinstance(node_id, str) or not node_id.strip():
            raise ValueError("node_id must be a non-empty string")
        return node_id.strip()

    @staticmethod
    def _effective_priority(priority, enqueued_at, now, aging_interval_seconds):
        return float(priority) + max(0.0, float(now) - float(enqueued_at)) / float(
            aging_interval_seconds
        )

    def _sweep(self, connection, now):
        connection.execute(
            f"""UPDATE {self.TABLE_REQUESTS}
                SET state = 'EXPIRED', rejection_code = 'ADMISSION_DEADLINE_EXCEEDED',
                    updated_at = ?
                WHERE state = 'WAITING' AND deadline_at <= ?""",
            (now, now),
        )
        connection.execute(
            f"""UPDATE {self.TABLE_REQUESTS}
                SET state = 'EXPIRED', rejection_code = 'RESERVATION_EXPIRED',
                    updated_at = ?
                WHERE state = 'RESERVED' AND expires_at <= ?""",
            (now, now),
        )
        cutoff = now - self.terminal_retention_seconds
        connection.execute(
            f"""DELETE FROM {self.TABLE_REQUESTS}
                WHERE state IN ('RELEASED', 'EXPIRED', 'CANCELLED')
                  AND updated_at < ?""",
            (cutoff,),
        )

    def _pump(self, connection, now):
        """Atomically grant available slots to the highest-ranked eligible waiters."""
        rows = connection.execute(
            f"""SELECT request_id, node_id, priority, enqueued_at,
                       reservation_ttl_seconds
                FROM {self.TABLE_REQUESTS}
                WHERE state = 'WAITING' AND deadline_at > ?
                ORDER BY (priority + ((? - enqueued_at) / ?)) DESC,
                         enqueued_at ASC, request_id ASC""",
            (now, now, self.aging_interval_seconds),
        ).fetchall()
        if not rows:
            return

        limits = {
            row["node_id"]: int(row["max_concurrent_tasks"])
            for row in connection.execute(
                f"SELECT node_id, max_concurrent_tasks FROM {self.TABLE_LIMITS}"
            ).fetchall()
        }
        active_counts = {
            row["node_id"]: int(row["active_count"])
            for row in connection.execute(
                f"""SELECT node_id, COUNT(*) AS active_count
                    FROM {self.TABLE_REQUESTS}
                    WHERE state = 'RESERVED' AND expires_at > ?
                    GROUP BY node_id""",
                (now,),
            ).fetchall()
        }

        for row in rows:
            node_id = row["node_id"]
            node_limit = limits.get(node_id, 1)
            active = active_counts.get(node_id, 0)
            if active >= node_limit:
                continue
            token = uuid.uuid4().hex
            expires_at = now + float(row["reservation_ttl_seconds"])
            cursor = connection.execute(
                f"""UPDATE {self.TABLE_REQUESTS}
                    SET state = 'RESERVED', reservation_token = ?, reserved_at = ?,
                        expires_at = ?, updated_at = ?
                    WHERE request_id = ? AND state = 'WAITING'""",
                (token, now, expires_at, now, row["request_id"]),
            )
            if cursor.rowcount:
                active_counts[node_id] = active + 1

    def acquire(
        self,
        node_id,
        max_concurrent_tasks,
        request_id=None,
        priority=0.0,
        deadline_at=None,
        wait_timeout_seconds=None,
        reservation_ttl_seconds=None,
    ):
        """Wait for and atomically reserve a slot on node_id.

        deadline_at is an absolute Unix timestamp. It limits queue waiting only;
        execution duration is governed by the existing MeshBrain attempt lease.
        """
        node_id = self._validate_node(node_id)
        limit = self._positive_int(max_concurrent_tasks, "max_concurrent_tasks")
        priority = float(priority)
        if not math.isfinite(priority):
            raise ValueError("priority must be finite")
        if priority < -1000 or priority > 1000:
            raise ValueError("priority must be between -1000 and 1000")

        request_id = request_id or uuid.uuid4().hex
        if not isinstance(request_id, str) or not request_id.strip():
            raise ValueError("request_id must be a non-empty string")
        request_id = request_id.strip()

        now = self._clock()
        if deadline_at is not None:
            requested_deadline = float(deadline_at)
            if not math.isfinite(requested_deadline):
                raise ValueError("deadline_at must be a finite Unix timestamp")
        else:
            requested_deadline = now + self.default_queue_timeout_seconds

        if wait_timeout_seconds is not None:
            wait_timeout = self._positive_float(wait_timeout_seconds, "wait_timeout_seconds")
            requested_deadline = min(requested_deadline, now + wait_timeout)

        ttl = (
            self.reservation_ttl_seconds
            if reservation_ttl_seconds is None
            else self._positive_float(reservation_ttl_seconds, "reservation_ttl_seconds")
        )
        if requested_deadline <= now:
            raise AdmissionRejected(
                "The admission deadline has already expired.",
                "ADMISSION_DEADLINE_EXCEEDED",
                408,
            )

        while True:
            now = self._clock()
            rejection = None
            reservation = None
            with self._transaction() as connection:
                self._sweep(connection, now)
                connection.execute(
                    f"""INSERT INTO {self.TABLE_LIMITS}
                        (node_id, max_concurrent_tasks, updated_at)
                        VALUES (?, ?, ?)
                        ON CONFLICT(node_id) DO UPDATE SET
                            max_concurrent_tasks = excluded.max_concurrent_tasks,
                            updated_at = excluded.updated_at""",
                    (node_id, limit, now),
                )
                self._pump(connection, now)

                row = connection.execute(
                    f"SELECT * FROM {self.TABLE_REQUESTS} WHERE request_id = ?",
                    (request_id,),
                ).fetchone()

                if row is None:
                    active = connection.execute(
                        f"""SELECT COUNT(*) FROM {self.TABLE_REQUESTS}
                            WHERE node_id = ? AND state = 'RESERVED' AND expires_at > ?""",
                        (node_id, now),
                    ).fetchone()[0]
                    waiting = connection.execute(
                        f"SELECT COUNT(*) FROM {self.TABLE_REQUESTS} WHERE state = 'WAITING'"
                    ).fetchone()[0]
                    if active >= limit and waiting >= self.queue_capacity:
                        rejection = AdmissionRejected(
                            "MeshBrain admission queue is full; worker capacity is exhausted.",
                            "ADMISSION_QUEUE_FULL",
                            429,
                            retry_after_seconds=self.poll_interval_seconds,
                        )
                    else:
                        connection.execute(
                            f"""INSERT INTO {self.TABLE_REQUESTS}
                                (request_id, node_id, state, priority, enqueued_at,
                                 deadline_at, reservation_ttl_seconds, updated_at)
                                VALUES (?, ?, 'WAITING', ?, ?, ?, ?, ?)""",
                            (
                                request_id,
                                node_id,
                                priority,
                                now,
                                requested_deadline,
                                ttl,
                                now,
                            ),
                        )
                        self._pump(connection, now)
                        row = connection.execute(
                            f"SELECT * FROM {self.TABLE_REQUESTS} WHERE request_id = ?",
                            (request_id,),
                        ).fetchone()
                else:
                    if row["node_id"] != node_id:
                        raise ValueError("request_id is already associated with a different node")
                    if row["state"] == "WAITING":
                        self._pump(connection, now)
                        row = connection.execute(
                            f"SELECT * FROM {self.TABLE_REQUESTS} WHERE request_id = ?",
                            (request_id,),
                        ).fetchone()

                if row is not None:
                    if row["state"] == "RESERVED":
                        reservation = AdmissionReservation(
                            self,
                            request_id,
                            node_id,
                            row["reservation_token"],
                            row["expires_at"],
                        )
                    elif row["state"] == "EXPIRED":
                        rejection = AdmissionRejected(
                            "The admission deadline expired while waiting for a worker slot.",
                            row["rejection_code"] or "ADMISSION_DEADLINE_EXCEEDED",
                            408,
                        )
                    elif row["state"] == "CANCELLED":
                        rejection = AdmissionRejected(
                            "The admission request was cancelled.",
                            "ADMISSION_CANCELLED",
                            429,
                        )
                    elif row["state"] == "RELEASED":
                        rejection = AdmissionRejected(
                            "The admission request has already been released.",
                            "ADMISSION_REQUEST_CLOSED",
                            429,
                        )

            if rejection is not None:
                raise rejection
            if reservation is not None:
                return reservation
            if self._clock() >= requested_deadline:
                self.cancel(request_id)
                raise AdmissionRejected(
                    "The admission deadline expired while waiting for a worker slot.",
                    "ADMISSION_DEADLINE_EXCEEDED",
                    408,
                )
            self._sleep(self.poll_interval_seconds)

    def release(self, request_id, reservation_token):
        """Release a reservation. The token prevents another caller releasing it."""
        now = self._clock()
        with self._transaction() as connection:
            self._sweep(connection, now)
            cursor = connection.execute(
                f"""UPDATE {self.TABLE_REQUESTS}
                    SET state = 'RELEASED', updated_at = ?, expires_at = ?
                    WHERE request_id = ? AND reservation_token = ? AND state = 'RESERVED'""",
                (now, now, request_id, reservation_token),
            )
            self._pump(connection, now)
            return cursor.rowcount == 1

    def renew(self, request_id, reservation_token, ttl_seconds=None):
        """Extend a reservation; return its new expiry, or None if no longer owned."""
        ttl = (
            self.reservation_ttl_seconds
            if ttl_seconds is None
            else self._positive_float(ttl_seconds, "ttl_seconds")
        )
        now = self._clock()
        expires_at = now + ttl
        with self._transaction() as connection:
            self._sweep(connection, now)
            cursor = connection.execute(
                f"""UPDATE {self.TABLE_REQUESTS}
                    SET expires_at = ?, updated_at = ?
                    WHERE request_id = ? AND reservation_token = ? AND state = 'RESERVED'""",
                (expires_at, now, request_id, reservation_token),
            )
            if cursor.rowcount != 1:
                return None
        return expires_at

    def cancel(self, request_id):
        """Cancel a waiting request. Active reservations must be released by token."""
        now = self._clock()
        with self._transaction() as connection:
            cursor = connection.execute(
                f"""UPDATE {self.TABLE_REQUESTS}
                    SET state = 'CANCELLED', rejection_code = 'ADMISSION_CANCELLED',
                        updated_at = ?
                    WHERE request_id = ? AND state = 'WAITING'""",
                (now, request_id),
            )
            self._pump(connection, now)
            return cursor.rowcount == 1

    def get_request(self, request_id):
        now = self._clock()
        with self._transaction() as connection:
            self._sweep(connection, now)
            self._pump(connection, now)
            row = connection.execute(
                f"SELECT * FROM {self.TABLE_REQUESTS} WHERE request_id = ?",
                (request_id,),
            ).fetchone()
            return dict(row) if row else None

    def snapshot(self):
        """Return compact queue and per-node occupancy diagnostics."""
        now = self._clock()
        with self._transaction() as connection:
            self._sweep(connection, now)
            self._pump(connection, now)
            waiting = connection.execute(
                f"SELECT COUNT(*) FROM {self.TABLE_REQUESTS} WHERE state = 'WAITING'"
            ).fetchone()[0]
            active_rows = connection.execute(
                f"""SELECT node_id, COUNT(*) AS active_count
                    FROM {self.TABLE_REQUESTS}
                    WHERE state = 'RESERVED' AND expires_at > ?
                    GROUP BY node_id ORDER BY node_id""",
                (now,),
            ).fetchall()
            node_limits = connection.execute(
                f"SELECT node_id, max_concurrent_tasks FROM {self.TABLE_LIMITS} ORDER BY node_id"
            ).fetchall()
            return {
                "queue_capacity": self.queue_capacity,
                "waiting_count": int(waiting),
                "active_reservations": {
                    row["node_id"]: int(row["active_count"]) for row in active_rows
                },
                "node_limits": {
                    row["node_id"]: int(row["max_concurrent_tasks"])
                    for row in node_limits
                },
            }
