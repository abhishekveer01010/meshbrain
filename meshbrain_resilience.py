import hashlib
import json
import math
import queue
import sqlite3
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from meshbrain_dag import (
    get_ready_tasks,
    load_workflow,
    order_ready_tasks_by_upward_rank,
    resolve_references,
)
from meshbrain_admission import AdmissionRejected, SQLiteAdmissionController



MEMBERSHIP_FENCE_CODES = {
    "NODE_MISSING",
    "NODE_JOINING",
    "NODE_NOT_ONLINE",
    "NODE_SUSPECT",
    "NODE_OFFLINE",
    "INCARNATION_CHANGED",
    "CAPABILITY_WITHDRAWN",
    "MEMBERSHIP_UNAVAILABLE",
    "INVALID_MEMBERSHIP_SNAPSHOT",
}


class MembershipFenceError(RuntimeError):
    def __init__(self, error_code, message):
        super().__init__(message)
        self.error_code = error_code


def membership_failure_code(selected_worker, task_type, registry_nodes):
    if not isinstance(registry_nodes, list):
        return "INVALID_MEMBERSHIP_SNAPSHOT"

    node_id = selected_worker.get("node_id")
    current = next(
        (node for node in registry_nodes
         if isinstance(node, dict) and node.get("node_id") == node_id),
        None,
    )
    if current is None:
        return "NODE_MISSING"

    dispatched_incarnation = selected_worker.get("incarnation")
    current_incarnation = current.get("incarnation")
    if (
        dispatched_incarnation is not None
        and current_incarnation != dispatched_incarnation
    ):
        return "INCARNATION_CHANGED"

    status = current.get("status")
    if status == "suspect":
        return "NODE_SUSPECT"
    if status == "offline":
        return "NODE_OFFLINE"
    if status == "joining":
        return "NODE_JOINING"
    if status != "online":
        return "NODE_NOT_ONLINE"

    tasks = current.get("tasks", [])
    if not isinstance(tasks, list) or task_type not in tasks:
        return "CAPABILITY_WITHDRAWN"

    return None


def validate_current_membership(selected_worker, task_type, get_registry_nodes_fn):
    if get_registry_nodes_fn is None:
        return

    try:
        registry_nodes = get_registry_nodes_fn()
    except Exception as error:
        raise MembershipFenceError(
            "MEMBERSHIP_UNAVAILABLE",
            f"Could not validate worker membership: {error}",
        ) from error

    error_code = membership_failure_code(
        selected_worker,
        task_type,
        registry_nodes,
    )
    if error_code is not None:
        raise MembershipFenceError(
            error_code,
            f"Worker {selected_worker.get('node_id')} failed membership validation ({error_code}).",
        )


def _utc_now():
    return datetime.now(timezone.utc).isoformat()


def _stable_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def _sha256_text(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _p95(values):
    if not values:
        return None
    ordered = sorted(float(value) for value in values)
    index = max(0, math.ceil(0.95 * len(ordered)) - 1)
    return ordered[index]


def calculate_lease_seconds(
    predicted_execution_seconds,
    network_rtt_seconds,
    lease_factor,
    lease_min_seconds,
    lease_max_seconds,
):
    if lease_min_seconds <= 0 or lease_max_seconds < lease_min_seconds:
        raise ValueError("Invalid resilience lease bounds.")
    estimate = lease_factor * max(0.0, predicted_execution_seconds)
    estimate += max(0.0, network_rtt_seconds)
    return min(lease_max_seconds, max(lease_min_seconds, estimate))


class ResilienceStore:
    def __init__(self, database_path):
        self.database_path = Path(database_path)
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self):
        connection = sqlite3.connect(
            str(self.database_path),
            timeout=30,
            isolation_level=None,
        )
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA busy_timeout = 30000")
        return connection

    @contextmanager
    def _db(self):
        connection = self._connect()
        try:
            yield connection
        finally:
            connection.close()

    def _initialize(self):
        with self._db() as connection:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS workflows (
                    workflow_id TEXT PRIMARY KEY,
                    definition_json TEXT NOT NULL,
                    inputs_ref TEXT NOT NULL,
                    status TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    finished_at TEXT,
                    error TEXT
                );

                CREATE TABLE IF NOT EXISTS stages (
                    logical_task_id TEXT PRIMARY KEY,
                    workflow_id TEXT NOT NULL,
                    stage_id TEXT NOT NULL,
                    task_type TEXT NOT NULL,
                    status TEXT NOT NULL,
                    winning_attempt_id TEXT,
                    output_json TEXT,
                    output_sha256 TEXT,
                    completed_at TEXT,
                    FOREIGN KEY(workflow_id) REFERENCES workflows(workflow_id)
                );

                CREATE TABLE IF NOT EXISTS attempts (
                    attempt_id TEXT PRIMARY KEY,
                    logical_task_id TEXT NOT NULL,
                    attempt_no INTEGER NOT NULL,
                    node_id TEXT NOT NULL,
                    node_incarnation TEXT,
                    status TEXT NOT NULL,
                    lease_expires_at TEXT NOT NULL,
                    dispatched_at TEXT NOT NULL,
                    finished_at TEXT,
                    error_code TEXT,
                    result_sha256 TEXT,
                    accepted INTEGER NOT NULL DEFAULT 0,
                    execution_ms REAL,
                    roundtrip_ms REAL,
                    consistency TEXT,
                    decision_json TEXT,
                    worker_metrics_json TEXT,
                    FOREIGN KEY(logical_task_id) REFERENCES stages(logical_task_id)
                );

                CREATE INDEX IF NOT EXISTS idx_stages_workflow
                    ON stages(workflow_id, status);
                CREATE INDEX IF NOT EXISTS idx_attempts_stage
                    ON attempts(logical_task_id, attempt_no);
                CREATE INDEX IF NOT EXISTS idx_attempts_history
                    ON attempts(status, execution_ms, roundtrip_ms);
                """
            )
            attempt_columns = {
                row[1] for row in connection.execute("PRAGMA table_info(attempts)").fetchall()
            }
            additive_columns = {
                "execution_ms": "REAL",
                "roundtrip_ms": "REAL",
                "consistency": "TEXT",
                "decision_json": "TEXT",
                "worker_metrics_json": "TEXT",
            }
            for column_name, column_type in additive_columns.items():
                if column_name not in attempt_columns:
                    connection.execute(
                        f'ALTER TABLE attempts ADD COLUMN "{column_name}" {column_type}'
                    )

    def create_workflow(self, workflow_id, definition, inputs):
        with self._db() as connection:
            connection.execute(
                """INSERT INTO workflows
                   (workflow_id, definition_json, inputs_ref, status, started_at)
                   VALUES (?, ?, ?, 'running', ?)""",
                (workflow_id, _stable_json(definition), _stable_json(inputs), _utc_now()),
            )
            for task in definition["tasks"]:
                logical_id = f"{workflow_id}:{task['id']}"
                connection.execute(
                    """INSERT INTO stages
                       (logical_task_id, workflow_id, stage_id, task_type, status)
                       VALUES (?, ?, ?, ?, 'pending')""",
                    (logical_id, workflow_id, task["id"], task["type"]),
                )

    def get_workflow(self, workflow_id):
        with self._db() as connection:
            row = connection.execute(
                "SELECT * FROM workflows WHERE workflow_id = ?",
                (workflow_id,),
            ).fetchone()
        if row is None:
            raise KeyError(f"Workflow not found in M1 database: {workflow_id}")
        item = dict(row)
        item["definition"] = json.loads(item.pop("definition_json"))
        item["inputs"] = json.loads(item.pop("inputs_ref"))
        return item

    def get_stage(self, logical_task_id):
        with self._db() as connection:
            row = connection.execute(
                "SELECT * FROM stages WHERE logical_task_id = ?",
                (logical_task_id,),
            ).fetchone()
        return dict(row) if row else None

    def count_consumed_attempts(self, logical_task_id):
        with self._db() as connection:
            row = connection.execute(
                """SELECT COUNT(*) AS total FROM attempts
                   WHERE logical_task_id = ?
                     AND status IN ('dispatched', 'completed', 'failed', 'expired', 'superseded')""",
                (logical_task_id,),
            ).fetchone()
        return int(row["total"])

    def get_excluded_nodes(self, logical_task_id):
        with self._db() as connection:
            rows = connection.execute(
                """SELECT DISTINCT node_id FROM attempts
                   WHERE logical_task_id = ?
                     AND status IN ('completed', 'failed', 'expired', 'superseded')""",
                (logical_task_id,),
            ).fetchall()
        return {row["node_id"] for row in rows}

    def get_workflow_stages(self, workflow_id):
        with self._db() as connection:
            rows = connection.execute(
                "SELECT * FROM stages WHERE workflow_id = ? ORDER BY rowid",
                (workflow_id,),
            ).fetchall()
        return [dict(row) for row in rows]

    def get_completed_outputs(self, workflow_id):
        output = {}
        for stage in self.get_workflow_stages(workflow_id):
            if stage["status"] == "completed" and stage["output_json"]:
                output[stage["stage_id"]] = {
                    "output": json.loads(stage["output_json"])
                }
        return output

    def mark_stage_running(self, logical_task_id):
        with self._db() as connection:
            connection.execute(
                "UPDATE stages SET status = 'running' WHERE logical_task_id = ? AND status != 'completed'",
                (logical_task_id,),
            )

    def create_attempt(
        self, attempt_id, logical_task_id, attempt_no, node_id,
        node_incarnation, lease_seconds, decision=None
    ):
        now = datetime.now(timezone.utc)
        expires = now.timestamp() + lease_seconds
        expires_at = datetime.fromtimestamp(expires, timezone.utc).isoformat()
        with self._db() as connection:
            connection.execute(
                """INSERT INTO attempts
                   (attempt_id, logical_task_id, attempt_no, node_id,
                    node_incarnation, status, lease_expires_at, dispatched_at, decision_json)
                   VALUES (?, ?, ?, ?, ?, 'dispatched', ?, ?, ?)""",
                (
                    attempt_id,
                    logical_task_id,
                    attempt_no,
                    node_id,
                    node_incarnation,
                    expires_at,
                    now.isoformat(),
                    _stable_json(decision or {}),
                ),
            )
        return expires_at

    def mark_attempt(self, attempt_id, status, error_code=None):
        with self._db() as connection:
            connection.execute(
                """UPDATE attempts
                   SET status = ?, error_code = ?, finished_at = ?
                   WHERE attempt_id = ? AND status = 'dispatched'""",
                (status, error_code, _utc_now(), attempt_id),
            )

    def fence_attempt(self, attempt_id, error_code):
        if error_code not in MEMBERSHIP_FENCE_CODES:
            raise ValueError(f"Unsupported membership fence code: {error_code}")

        now = _utc_now()
        with self._db() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT status, accepted FROM attempts WHERE attempt_id = ?",
                (attempt_id,),
            ).fetchone()
            if row is None or row["accepted"]:
                connection.commit()
                return False

            if row["status"] not in ("dispatched", "expired"):
                connection.commit()
                return False

            cursor = connection.execute(
                """UPDATE attempts
                   SET status = 'expired', error_code = ?,
                       finished_at = COALESCE(finished_at, ?)
                   WHERE attempt_id = ? AND accepted = 0
                     AND status IN ('dispatched', 'expired')""",
                (error_code, now, attempt_id),
            )
            connection.commit()
            return cursor.rowcount == 1

    def expire_dispatched_attempts(self, workflow_id):
        with self._db() as connection:
            connection.execute(
                """UPDATE attempts SET status = 'expired',
                   error_code = 'engine_restarted', finished_at = ?
                   WHERE status = 'dispatched'
                     AND logical_task_id IN (
                         SELECT logical_task_id FROM stages WHERE workflow_id = ?
                     )""",
                (_utc_now(), workflow_id),
            )

    def complete_attempt(self, attempt_id, logical_task_id, output, execution_ms, roundtrip_ms, worker_metrics=None):
        encoded = _stable_json(output)
        digest = _sha256_text(encoded)
        metrics_encoded = _stable_json(worker_metrics) if isinstance(worker_metrics, dict) else None
        now = _utc_now()
        estimated_rtt_ms = (
            max(0.0, float(roundtrip_ms) - float(execution_ms))
            if execution_ms is not None else float(roundtrip_ms)
        )
        with self._db() as connection:
            connection.execute("BEGIN IMMEDIATE")
            attempt = connection.execute(
                "SELECT status, error_code, accepted FROM attempts WHERE attempt_id = ?",
                (attempt_id,),
            ).fetchone()
            if attempt is None:
                connection.rollback()
                raise KeyError(f"Attempt not found: {attempt_id}")

            if attempt["error_code"] in MEMBERSHIP_FENCE_CODES:
                connection.execute(
                    """UPDATE attempts SET status = 'expired', accepted = 0,
                       result_sha256 = ?, execution_ms = ?, roundtrip_ms = ?,
                       worker_metrics_json = ?, consistency = 'stale_membership', finished_at = ?
                       WHERE attempt_id = ? AND accepted = 0""",
                    (digest, execution_ms, estimated_rtt_ms, metrics_encoded, now, attempt_id),
                )
                connection.commit()
                return {
                    "accepted": False,
                    "sha256": digest,
                    "consistency": "stale_membership",
                }

            cursor = connection.execute(
                """UPDATE stages
                   SET status = 'completed', winning_attempt_id = ?,
                       output_json = ?, output_sha256 = ?, completed_at = ?
                   WHERE logical_task_id = ? AND status IN ('pending', 'running')""",
                (attempt_id, encoded, digest, now, logical_task_id),
            )
            if cursor.rowcount == 1:
                connection.execute(
                    """UPDATE attempts SET status = 'completed', accepted = 1,
                       result_sha256 = ?, execution_ms = ?, roundtrip_ms = ?,
                       worker_metrics_json = ?, finished_at = ? WHERE attempt_id = ?""",
                    (digest, execution_ms, estimated_rtt_ms, metrics_encoded, now, attempt_id),
                )
                connection.commit()
                return {"accepted": True, "sha256": digest, "consistency": "winner"}

            winner = connection.execute(
                "SELECT output_sha256 FROM stages WHERE logical_task_id = ?",
                (logical_task_id,),
            ).fetchone()
            consistency = "consistent" if winner and winner["output_sha256"] == digest else "divergent"
            connection.execute(
                """UPDATE attempts SET status = 'superseded', accepted = 0,
                   result_sha256 = ?, execution_ms = ?, roundtrip_ms = ?,
                   worker_metrics_json = ?, consistency = ?, finished_at = ? WHERE attempt_id = ?""",
                (digest, execution_ms, estimated_rtt_ms, metrics_encoded, consistency, now, attempt_id),
            )
            connection.commit()
            return {"accepted": False, "sha256": digest, "consistency": consistency}

    def fail_stage(self, logical_task_id):
        with self._db() as connection:
            connection.execute(
                "UPDATE stages SET status = 'failed' WHERE logical_task_id = ? AND status != 'completed'",
                (logical_task_id,),
            )

    def finish_workflow(self, workflow_id, status, error=None):
        with self._db() as connection:
            connection.execute(
                """UPDATE workflows SET status = ?, error = ?, finished_at = ?
                   WHERE workflow_id = ?""",
                (status, error, _utc_now(), workflow_id),
            )

    def mark_resume_state(self, workflow_id):
        self.expire_dispatched_attempts(workflow_id)
        with self._db() as connection:
            connection.execute(
                "UPDATE workflows SET status = 'running', error = NULL, finished_at = NULL WHERE workflow_id = ?",
                (workflow_id,),
            )
            connection.execute(
                "UPDATE stages SET status = 'pending' WHERE workflow_id = ? AND status != 'completed'",
                (workflow_id,),
            )

    def performance_history(self, task_type, node_id):
        with self._db() as connection:
            rows = connection.execute(
                """SELECT a.execution_ms, a.roundtrip_ms
                   FROM attempts a JOIN stages s
                     ON s.logical_task_id = a.logical_task_id
                   WHERE s.task_type = ? AND a.node_id = ?
                     AND a.status IN ('completed', 'superseded')
                     AND a.execution_ms IS NOT NULL
                   ORDER BY a.finished_at DESC""",
                (task_type, node_id),
            ).fetchall()
        execution = [row["execution_ms"] for row in rows if row["execution_ms"] is not None]
        rtt = [row["roundtrip_ms"] for row in rows if row["roundtrip_ms"] is not None]
        return execution, rtt

    def dump_table(self, table):
        if table not in {"workflows", "stages", "attempts"}:
            raise ValueError("Unsupported table")
        with self._db() as connection:
            rows = connection.execute(f'SELECT * FROM "{table}"').fetchall()
        return [dict(row) for row in rows]


def _lease_seconds(store, task_type, node_id, resilience_config):
    fallback_values = resilience_config["fallback_execution_seconds"]
    fallback = fallback_values.get(task_type)
    if fallback is None:
        fallback = fallback_values["default"]
    execution_values, rtt_values = store.performance_history(task_type, node_id)
    predicted = (_p95(execution_values) / 1000.0) if execution_values else float(fallback)
    rtt = (_p95(rtt_values) / 1000.0) if rtt_values else 0.0
    return calculate_lease_seconds(
        predicted,
        rtt,
        float(resilience_config["lease_factor"]),
        float(resilience_config["lease_min_seconds"]),
        float(resilience_config["lease_max_seconds"]),
    )


def _workload_hash(task_type, resolved_input, sha256_file):
    if task_type == "ocr" and isinstance(resolved_input, dict):
        image_path = resolved_input.get("image")
        if isinstance(image_path, (str, Path)) and Path(image_path).is_file():
            return sha256_file(image_path)
    return None


def filter_workers_by_task_contract(eligible_workers, task, resolved_input):
    """Filter M3 LLM workers by declared operation and text-size limits.

    Older workers without a typed executor contract remain eligible for
    backward compatibility. This prevents a small-context mobile LLM from
    receiving a large document-consolidation prompt that exceeds its declared
    input limit.
    """
    if not isinstance(task, dict) or task.get("type") != "llm":
        return list(eligible_workers), []

    parameters = task.get("parameters", {})
    parameters = parameters if isinstance(parameters, dict) else {}
    operation = parameters.get("operation")
    text_value = resolved_input.get("text") if isinstance(resolved_input, dict) else None
    text_length = len(text_value) if isinstance(text_value, str) else None

    compatible = []
    excluded = []
    for worker in eligible_workers:
        capabilities = worker.get("capabilities", {})
        if not isinstance(capabilities, dict):
            compatible.append(worker)
            continue
        manifest = capabilities.get("manifest", {})
        executors = manifest.get("executors", {}) if isinstance(manifest, dict) else {}
        executor = executors.get("llm") if isinstance(executors, dict) else None
        if not isinstance(executor, dict):
            compatible.append(worker)
            continue

        runtime = executor.get("runtime", {})
        runtime = runtime if isinstance(runtime, dict) else {}
        operations = runtime.get("operations")
        if (
            operation is not None
            and isinstance(operations, list)
            and operations
            and operation not in operations
        ):
            excluded.append((worker.get("node_id", "unknown"), "operation_not_supported"))
            continue

        input_contract = executor.get("input", {})
        input_contract = input_contract if isinstance(input_contract, dict) else {}
        max_characters = input_contract.get("max_characters")
        if (
            text_length is not None
            and isinstance(max_characters, int)
            and not isinstance(max_characters, bool)
            and max_characters > 0
            and text_length > max_characters
        ):
            excluded.append((
                worker.get("node_id", "unknown"),
                f"input_too_large:{text_length}>{max_characters}",
            ))
            continue

        compatible.append(worker)

    return compatible, excluded


def _execute_stage(
    workflow_id,
    task,
    resolved_input,
    scheduler_policy,
    store,
    resilience_config,
    discover_workers_fn,
    select_worker_fn,
    execute_remote_task_fn,
    sha256_file,
    get_registry_nodes_fn=None,
    membership_poll_seconds=1.0,
    admission_controller=None,
    admission_config=None,
):
    logical_task_id = f"{workflow_id}:{task['id']}"
    max_attempts = int(resilience_config["max_attempts"])
    max_busy_deferrals = int(resilience_config["max_busy_deferrals"])
    busy_backoff = float(resilience_config["busy_backoff_seconds"])
    supervisor_poll = float(resilience_config["supervisor_poll_seconds"])
    admission_config = admission_config or {}
    excluded_nodes = store.get_excluded_nodes(logical_task_id)
    consumed_attempts = store.count_consumed_attempts(logical_task_id)
    busy_deferrals = 0

    while consumed_attempts < max_attempts:
        stage = store.get_stage(logical_task_id)
        if stage and stage["status"] == "completed":
            return json.loads(stage["output_json"])

        try:
            eligible = discover_workers_fn(task["type"])
        except Exception as error:
            eligible = []
            discovery_error = str(error)
        else:
            discovery_error = ""

        eligible = [node for node in eligible if node.get("node_id") not in excluded_nodes]
        contract_exclusions = []
        if task.get("type") == "llm" and eligible:
            eligible, contract_exclusions = filter_workers_by_task_contract(
                eligible, task, resolved_input
            )
            for excluded_node, reason in contract_exclusions:
                print(
                    f"[M3] Excluded {excluded_node} from LLM stage "
                    f"'{task.get('id')}' ({reason})."
                )
        if not eligible:
            if busy_deferrals and busy_deferrals <= max_busy_deferrals:
                time.sleep(busy_backoff)
                continue
            message = discovery_error or (
                f"No eligible replacement remains for stage '{task['id']}'. "
                f"Excluded nodes: {sorted(excluded_nodes)}; "
                f"contract exclusions: {contract_exclusions}"
            )
            store.fail_stage(logical_task_id)
            raise RuntimeError(message)

        selected, decision = select_worker_fn(
            eligible,
            task["type"],
            scheduler_policy,
            workload_sha256=_workload_hash(task["type"], resolved_input, sha256_file),
        )

        lease = _lease_seconds(store, task["type"], selected["node_id"], resilience_config)
        attempt_no = consumed_attempts + 1
        attempt_id = f"{task['id']}-{uuid.uuid4().hex}"
        reservation = None
        reservation_renew_interval = None

        if admission_controller is not None:
            capabilities = selected.get("capabilities", {})
            if not isinstance(capabilities, dict):
                capabilities = {}
            manifest_limit = capabilities.get("max_concurrent_tasks", 1)
            if (
                isinstance(manifest_limit, bool)
                or not isinstance(manifest_limit, int)
                or manifest_limit < 1
            ):
                print(
                    f"[M5] Invalid or missing concurrency limit for {selected['node_id']}; "
                    "using the conservative limit of 1."
                )
                manifest_limit = 1

            queue_timeout = float(
                task.get(
                    "admission_timeout_seconds",
                    admission_config.get("default_queue_timeout_seconds", 300.0),
                )
            )
            task_deadline = task.get("deadline_at")
            deadline_at = (
                float(task_deadline)
                if task_deadline is not None
                else time.time() + queue_timeout
            )
            reservation_lease_buffer = max(
                0.0,
                float(admission_config.get("reservation_lease_buffer_seconds", 30.0)),
            )
            reservation_ttl = max(
                float(admission_config.get("reservation_ttl_seconds", 60.0)),
                lease + reservation_lease_buffer,
            )
            configured_renew_interval = float(
                admission_config.get(
                    "reservation_renew_interval_seconds", reservation_ttl / 3.0
                )
            )
            reservation_renew_interval = max(
                0.01, min(configured_renew_interval, reservation_ttl / 3.0)
            )

            try:
                reservation = admission_controller.acquire(
                    node_id=selected["node_id"],
                    max_concurrent_tasks=manifest_limit,
                    request_id=f"{workflow_id}:{attempt_id}",
                    priority=float(task.get("priority", 0.0)),
                    deadline_at=deadline_at,
                    reservation_ttl_seconds=reservation_ttl,
                )
            except AdmissionRejected as error:
                print(
                    f"[M5] Admission rejected before dispatch: {error.error_code} "
                    f"(HTTP {error.status_code}) — {error}"
                )
                raise

        try:
            store.create_attempt(
            attempt_id,
            logical_task_id,
            attempt_no,
            selected["node_id"],
            selected.get("incarnation"),
            lease,
            decision=decision,
            )
        except Exception:
            if reservation is not None:
                reservation.release()
            raise
        print(
            f"[M1] Dispatch {attempt_no}/{max_attempts}: {task['id']} "
            f"-> {selected['node_id']} (lease={lease:.2f}s)"
        )

        completion = threading.Event()
        outcome = {}

        def worker_call(
            current_selected=selected,
            current_attempt_id=attempt_id,
            current_logical_task_id=logical_task_id,
            current_attempt_no=attempt_no,
            completion_event=completion,
            attempt_outcome=outcome,
            current_registry_fn=get_registry_nodes_fn,
            current_reservation=reservation,
            current_renew_interval=reservation_renew_interval,
        ):
            renewal_stop = threading.Event()
            renewal_thread = None

            def keep_reservation_alive():
                while not renewal_stop.wait(current_renew_interval):
                    try:
                        renewed = current_reservation.renew()
                    except Exception as renewal_error:
                        print("[M5] Reservation renewal temporarily failed:", renewal_error)
                        continue
                    if not renewed:
                        print(
                            "[M5] Reservation ownership was lost while dispatch remained active:",
                            current_reservation.request_id,
                        )
                        return


            try:
                if current_reservation is not None:
                    renewal_thread = threading.Thread(
                        target=keep_reservation_alive,
                        name=f"meshbrain-admission-renew-{current_attempt_id}",
                        daemon=True,
                    )
                    renewal_thread.start()
                result, roundtrip_ms, http_status, wire_task_id = execute_remote_task_fn(
                    current_selected,
                    workflow_id,
                    task,
                    resolved_input,
                    attempt_id=current_attempt_id,
                    logical_task_id=current_logical_task_id,
                    attempt_no=current_attempt_no,
                )
                validate_current_membership(
                    current_selected,
                    task["type"],
                    current_registry_fn,
                )

                worker_metrics = result.get("metrics", {})
                execution_ms = worker_metrics.get("execution_time_ms")
                persisted = store.complete_attempt(
                    current_attempt_id,
                    current_logical_task_id,
                    result["output"],
                    float(execution_ms) if isinstance(execution_ms, (int, float)) else None,
                    float(roundtrip_ms),
                    worker_metrics=worker_metrics,
                )
                attempt_outcome.update({
                    "kind": (
                        "fenced"
                        if persisted["consistency"] == "stale_membership"
                        else "completed"
                    ),
                    "accepted": persisted["accepted"],
                    "result": result,
                    "roundtrip_ms": roundtrip_ms,
                    "http_status": http_status,
                    "wire_task_id": wire_task_id,
                    "consistency": persisted["consistency"],
                })
            except Exception as error:
                if isinstance(error, MembershipFenceError):
                    store.fence_attempt(current_attempt_id, error.error_code)
                    attempt_outcome.update({
                        "kind": "fenced",
                        "error": str(error),
                        "error_code": error.error_code,
                    })
                else:
                    status_code = getattr(error, "status_code", None)
                    if status_code == 429:
                        try:
                            validate_current_membership(
                                current_selected,
                                task["type"],
                                current_registry_fn,
                            )
                        except MembershipFenceError as membership_error:
                            store.fence_attempt(
                                current_attempt_id,
                                membership_error.error_code,
                            )
                            attempt_outcome.update({
                                "kind": "fenced",
                                "error": str(membership_error),
                                "error_code": membership_error.error_code,
                            })
                        else:
                            store.mark_attempt(current_attempt_id, "deferred", "WORKER_BUSY")
                            attempt_outcome.update({"kind": "deferred", "error": str(error)})
                    else:
                        store.mark_attempt(current_attempt_id, "failed", type(error).__name__)
                        attempt_outcome.update({"kind": "failed", "error": str(error)})
            finally:
                renewal_stop.set()
                if renewal_thread is not None:
                    renewal_thread.join(timeout=max(1.0, current_renew_interval * 2))
                if current_reservation is not None:
                    try:
                        current_reservation.release()
                    except Exception as release_error:
                        print("[M5] Reservation release failed; expiry will recover the slot:", release_error)
                completion_event.set()

        dispatch_thread = threading.Thread(target=worker_call, daemon=True)
        try:
            dispatch_thread.start()
        except Exception:
            if reservation is not None:
                reservation.release()
            store.mark_attempt(attempt_id, "failed", "DISPATCH_THREAD_START_FAILED")
            raise
        deadline = time.monotonic() + lease
        membership_poll = max(0.1, float(membership_poll_seconds))
        next_membership_poll = time.monotonic()
        expired = False

        while not completion.wait(timeout=supervisor_poll):
            stage = store.get_stage(logical_task_id)
            if stage and stage["status"] == "completed":
                return json.loads(stage["output_json"])

            now_monotonic = time.monotonic()
            if (
                get_registry_nodes_fn is not None
                and now_monotonic >= next_membership_poll
            ):
                next_membership_poll = now_monotonic + membership_poll
                try:
                    current_nodes = get_registry_nodes_fn()
                except Exception as error:
                    print(
                        "[M2] Membership poll unavailable; lease remains active:",
                        error,
                    )
                else:
                    fence_code = membership_failure_code(
                        selected,
                        task["type"],
                        current_nodes,
                    )
                    if fence_code is not None:
                        expired = True
                        store.fence_attempt(attempt_id, fence_code)
                        excluded_nodes.add(selected["node_id"])
                        consumed_attempts += 1
                        print(
                            f"[M2] Attempt fenced: {task['id']} on "
                            f"{selected['node_id']} ({fence_code})"
                        )
                        break

            if now_monotonic >= deadline:
                expired = True
                store.mark_attempt(attempt_id, "expired", "LEASE_EXPIRED")
                excluded_nodes.add(selected["node_id"])
                consumed_attempts += 1
                print(f"[M1] Lease expired: {task['id']} on {selected['node_id']}")
                break

        if expired:
            continue

        if outcome.get("kind") == "completed":
            stage = store.get_stage(logical_task_id)
            if stage and stage["status"] == "completed":
                return json.loads(stage["output_json"])
            consumed_attempts += 1
            excluded_nodes.add(selected["node_id"])
            continue

        if outcome.get("kind") == "fenced":
            if not expired:
                consumed_attempts += 1
                excluded_nodes.add(selected["node_id"])
            print(
                f"[M2] Reassigning after membership fence: "
                f"{outcome.get('error_code', 'STALE_MEMBERSHIP')}"
            )
            continue

        if outcome.get("kind") == "deferred":
            busy_deferrals += 1
            if busy_deferrals > max_busy_deferrals:
                excluded_nodes.add(selected["node_id"])
            else:
                time.sleep(busy_backoff)
            continue

        consumed_attempts += 1
        excluded_nodes.add(selected["node_id"])
        print(f"[M1] Attempt failed: {outcome.get('error', 'unknown error')}")

    stage = store.get_stage(logical_task_id)
    if stage and stage["status"] == "completed":
        return json.loads(stage["output_json"])
    store.fail_stage(logical_task_id)
    raise RuntimeError(
        f"Stage '{task['id']}' could not complete after {max_attempts} attempts. "
        f"Completed stages have been preserved."
    )


def _synchronized_worker_selector(select_worker_fn):
    """Serialize scheduler read/modify/write selection across parallel DAG branches."""
    selection_lock = threading.Lock()

    def select_worker(*args, **kwargs):
        with selection_lock:
            return select_worker_fn(*args, **kwargs)

    return select_worker


def run_resilient_workflow(
    workflow_path,
    supplied_inputs,
    scheduler_policy,
    project_directory,
    resilience_config,
    resume_workflow_id,
    load_workflow_fn,
    validate_workflow_inputs_fn,
    discover_workers_fn,
    select_worker_fn,
    execute_remote_task_fn,
    sha256_file,
    save_run_record_fn,
    get_registry_nodes_fn=None,
):
    database_path = Path(project_directory) / "data" / "state" / "meshbrain.db"
    store = ResilienceStore(database_path)
    admission_config = resilience_config.get("admission", {})
    admission_controller = SQLiteAdmissionController(
        database_path,
        queue_capacity=int(admission_config.get("queue_capacity", 32)),
        aging_interval_seconds=float(admission_config.get("aging_interval_seconds", 10.0)),
        poll_interval_seconds=float(admission_config.get("poll_interval_seconds", 0.05)),
        default_queue_timeout_seconds=float(
            admission_config.get("default_queue_timeout_seconds", 300.0)
        ),
        reservation_ttl_seconds=float(admission_config.get("reservation_ttl_seconds", 60.0)),
    )

    duration_estimates = dict(
        resilience_config.get("fallback_execution_seconds", {})
    )
    configured_estimates = resilience_config.get(
        "stage_duration_estimates_seconds", {}
    )
    if not isinstance(configured_estimates, dict):
        raise ValueError(
            "resilience.stage_duration_estimates_seconds must be an object."
        )
    duration_estimates.update(configured_estimates)

    workflow_start = time.perf_counter()
    workflow_started_at = _utc_now()

    if resume_workflow_id:
        saved = store.get_workflow(resume_workflow_id)
        workflow_id = resume_workflow_id
        workflow = saved["definition"]
        supplied_inputs = saved["inputs"]
        store.mark_resume_state(workflow_id)
        print(f"[M1] Resuming workflow {workflow_id}")
    else:
        workflow = load_workflow_fn(workflow_path)
        validate_workflow_inputs_fn(workflow, supplied_inputs)
        workflow_id = f"workflow-{uuid.uuid4().hex[:16]}"
        store.create_workflow(workflow_id, workflow, supplied_inputs)

    # A workflow may request a bounded parallelism override for an intentionally
    # wide fan-out DAG (for example, one OCR stage per uploaded document).
    workflow_execution = workflow.get("execution", {})
    if not isinstance(workflow_execution, dict):
        raise ValueError("workflow.execution must be an object when supplied.")
    max_parallel_stages = workflow_execution.get(
        "max_parallel_stages", resilience_config.get("max_parallel_stages", 4)
    )
    if (
        isinstance(max_parallel_stages, bool)
        or not isinstance(max_parallel_stages, int)
        or max_parallel_stages < 1
    ):
        raise ValueError("workflow.execution.max_parallel_stages must be a positive integer.")

    # The legacy round-robin selector persists its last selected node. Without
    # serialization, simultaneous ready stages can all read the same previous
    # node and select the same next worker. A single workflow-level lock makes
    # fan-out placement deterministic while leaving remote executions parallel.
    synchronized_select_worker_fn = _synchronized_worker_selector(select_worker_fn)

    tasks_by_id = {task["id"]: task for task in workflow["tasks"]}
    task_states = {}
    for stage in store.get_workflow_stages(workflow_id):
        task_states[stage["stage_id"]] = (
            "completed" if stage["status"] == "completed" else "pending"
        )
    task_results = store.get_completed_outputs(workflow_id)
    task_records = []

    print("\n============================================")
    print("       MESHBRAIN RESILIENT WORKFLOW")
    print("============================================")
    print("Workflow:", workflow["workflow_name"])
    print("Workflow ID:", workflow_id)
    print("Scheduler policy:", scheduler_policy)
    print("State DB:", database_path)

    try:
        while any(state != "completed" for state in task_states.values()):
            ready = get_ready_tasks(workflow, task_states)
            if not ready:
                raise RuntimeError(f"No executable tasks remain: {task_states}")

            ready = order_ready_tasks_by_upward_rank(
                workflow,
                ready,
                duration_estimates=duration_estimates,
            )
            print("[M6] Ready-stage upward-rank order:", ready)

            stage_specs = []
            for task_id in ready:
                if task_states.get(task_id) == "completed":
                    continue

                task = tasks_by_id[task_id]
                logical_task_id = f"{workflow_id}:{task_id}"
                resolved_input = resolve_references(
                    task.get("input", {}),
                    supplied_inputs,
                    task_results,
                )
                record = {
                    "stage_id": task_id,
                    "logical_task_id": logical_task_id,
                    "task_type": task["type"],
                }

                stage_specs.append(
                    (task_id, task, resolved_input, logical_task_id, record)
                )

            if not stage_specs:
                continue

            active_parallelism = min(max_parallel_stages, len(stage_specs))
            print(
                f"[M6] Executing {len(stage_specs)} independent ready stages "
                f"in batches of at most {active_parallelism}"
            )

            for batch_start in range(0, len(stage_specs), active_parallelism):
                stage_batch = stage_specs[
                    batch_start:batch_start + active_parallelism
                ]

                for _, _, _, logical_task_id, record in stage_batch:
                    record["started_at"] = _utc_now()
                    store.mark_stage_running(logical_task_id)
                    task_records.append(record)

                batch_errors = []

                with ThreadPoolExecutor(
                    max_workers=len(stage_batch),
                    thread_name_prefix="meshbrain-stage",
                ) as stage_pool:
                    futures = {}

                    for task_id, task, resolved_input, logical_task_id, record in stage_batch:
                        future = stage_pool.submit(
                            _execute_stage,
                            workflow_id,
                            task,
                            resolved_input,
                            scheduler_policy,
                            store,
                            resilience_config,
                            discover_workers_fn,
                            synchronized_select_worker_fn,
                            execute_remote_task_fn,
                            sha256_file,
                            get_registry_nodes_fn=get_registry_nodes_fn,
                            membership_poll_seconds=resilience_config.get(
                                "membership_poll_seconds", 1.0
                            ),
                            admission_controller=admission_controller,
                            admission_config=admission_config,
                        )
                        futures[future] = (task_id, record)

                    for future in as_completed(futures):
                        task_id, record = futures[future]

                        try:
                            output = future.result()
                        except Exception as error:
                            task_states[task_id] = "failed"
                            record.update({
                                "status": "failed",
                                "finished_at": _utc_now(),
                                "error": str(error),
                            })
                            batch_errors.append((task_id, error))
                        else:
                            task_results[task_id] = {"output": output}
                            task_states[task_id] = "completed"
                            record.update({
                                "status": "completed",
                                "finished_at": _utc_now(),
                            })

                if batch_errors:
                    failed_ids = [task_id for task_id, _ in batch_errors]
                    raise RuntimeError(
                        "Parallel ready-stage batch failed for "
                        f"{failed_ids}; successful sibling outputs were preserved."
                    ) from batch_errors[0][1]

        workflow_output = resolve_references(
            workflow["output"],
            supplied_inputs,
            task_results,
        )
        store.finish_workflow(workflow_id, "completed")
        duration_ms = round((time.perf_counter() - workflow_start) * 1000, 2)
        run_record = {
            "record_type": "workflow",
            "workflow_id": workflow_id,
            "workflow_name": workflow["workflow_name"],
            "scheduler_policy": scheduler_policy,
            "execution_mode": "resilient",
            "status": "completed",
            "started_at": workflow_started_at,
            "finished_at": _utc_now(),
            "total_duration_ms": duration_ms,
            "task_records": task_records,
            "output": workflow_output,
        }
        run_path = save_run_record_fn(run_record)
        print("\n============================================")
        print("       MESHBRAIN RESILIENT RESULT")
        print("============================================")
        print("Workflow ID:", workflow_id)
        print("Status: COMPLETED")
        print("Total duration:", duration_ms, "ms")
        print("Database:", database_path)
        print("Execution record:", run_path)
        print(json.dumps(workflow_output, indent=4))
        return workflow_output

    except Exception as error:
        store.finish_workflow(workflow_id, "partial", str(error))
        print(f"[M1] Workflow partial: {error}")
        raise
