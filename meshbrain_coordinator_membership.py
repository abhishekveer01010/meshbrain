import copy
import threading
import time
import uuid

from meshbrain_capabilities import (
    PROTOCOL_VERSION,
    CapabilityValidationError,
    validate_capability_document,
)


class MembershipError(Exception):
    def __init__(self, status_code, error_code, message):
        super().__init__(message)
        self.status_code = int(status_code)
        self.error_code = str(error_code)


class CoordinatorMembership:
    """In-memory, leader-owned worker membership and incarnation registry."""

    def __init__(
        self,
        heartbeat_timeout_seconds=15.0,
        heartbeat_interval_seconds=5.0,
        coordinator_epoch=None,
    ):
        self.heartbeat_timeout_seconds = float(heartbeat_timeout_seconds)
        self.heartbeat_interval_seconds = float(heartbeat_interval_seconds)

        if self.heartbeat_timeout_seconds <= 0:
            raise ValueError("heartbeat_timeout_seconds must be positive")
        if self.heartbeat_interval_seconds <= 0:
            raise ValueError("heartbeat_interval_seconds must be positive")

        self.online_timeout_seconds = min(
            2.0 * self.heartbeat_interval_seconds,
            self.heartbeat_timeout_seconds,
        )
        self.coordinator_epoch = coordinator_epoch or uuid.uuid4().hex

        self._nodes = {}
        self._incarnation_counters = {}
        self._retired_sessions = {}
        self._lock = threading.RLock()

    @staticmethod
    def _validate_capabilities(node_id, capabilities, allow_unavailable=False):
        if not isinstance(capabilities, dict):
            raise MembershipError(
                400,
                "INVALID_CAPABILITIES",
                "capabilities must be an object",
            )

        if capabilities.get("node_id") != node_id:
            raise MembershipError(
                400,
                "WORKER_IDENTITY_MISMATCH",
                "Capabilities node_id does not match the registered node",
            )

        # WorkerMembership deliberately sends this small fail-closed sentinel
        # when its live capability provider raises. It is accepted only on a
        # session-aware heartbeat, never as a registration manifest. Do not
        # let this exception weaken validation of partial M3 documents.
        has_m3_marker = any(
            field in capabilities
            for field in (
                "capability_contract_version",
                "manifest",
                "runtime_profile",
            )
        )
        if (
            allow_unavailable
            and capabilities.get("capability_status") == "unavailable"
            and not has_m3_marker
        ):
            if capabilities.get("protocol_version") != PROTOCOL_VERSION:
                raise MembershipError(
                    400,
                    "INVALID_CAPABILITIES",
                    "Unavailable capability sentinel has an unsupported protocol_version",
                )
            tasks = capabilities.get("tasks")
            if tasks != []:
                raise MembershipError(
                    400,
                    "INVALID_TASK_CAPABILITIES",
                    "Unavailable capability sentinel must withdraw all tasks",
                )
            return copy.deepcopy(capabilities), []

        try:
            validated = validate_capability_document(
                capabilities,
                expected_node_id=node_id,
            )
        except CapabilityValidationError as error:
            message = str(error)
            error_code = (
                "INVALID_TASK_CAPABILITIES"
                if message.startswith("tasks")
                else "INVALID_CAPABILITIES"
            )
            raise MembershipError(400, error_code, message) from error

        return validated, list(validated["tasks"])

    def _next_incarnation(self, node_id):
        number = self._incarnation_counters.get(node_id, 0) + 1
        self._incarnation_counters[node_id] = number
        fencing_token = f"{self.coordinator_epoch}:{node_id}:{number}"
        return number, fencing_token

    def register_node(
        self,
        node_id,
        base_url,
        capabilities,
        session_id=None,
        now_epoch=None,
        now_monotonic=None,
    ):
        if not isinstance(node_id, str) or not node_id.strip():
            raise MembershipError(400, "INVALID_NODE_ID", "Valid node_id is required")
        if not isinstance(base_url, str) or not base_url.strip():
            raise MembershipError(400, "INVALID_BASE_URL", "Valid base_url is required")

        capabilities, tasks = self._validate_capabilities(node_id, capabilities)
        now_epoch = time.time() if now_epoch is None else float(now_epoch)
        now_monotonic = time.monotonic() if now_monotonic is None else float(now_monotonic)

        legacy = session_id is None
        if not legacy and (
            not isinstance(session_id, str)
            or not session_id.strip()
            or len(session_id) > 128
        ):
            raise MembershipError(
                400,
                "INVALID_SESSION_ID",
                "session_id must be a non-empty string of at most 128 characters",
            )

        with self._lock:
            previous = self._nodes.get(node_id)
            retired = self._retired_sessions.setdefault(node_id, set())

            if legacy:
                if previous and previous["protocol_mode"] != "legacy":
                    raise MembershipError(
                        409,
                        "STALE_INCARNATION",
                        "This node is registered with a session-aware client; legacy registration is fenced",
                    )
                if previous:
                    active_session_id = previous["session_id"]
                    incarnation_number = previous["incarnation_number"]
                    incarnation = previous["incarnation"]
                    coordinator_epoch = previous["coordinator_epoch"]
                    is_new_session = False
                else:
                    active_session_id = f"legacy-{uuid.uuid4().hex}"
                    incarnation_number, incarnation = self._next_incarnation(node_id)
                    coordinator_epoch = self.coordinator_epoch
                    is_new_session = True
                protocol_mode = "legacy"
            else:
                if session_id in retired:
                    raise MembershipError(
                        409,
                        "STALE_INCARNATION",
                        "This worker session has been superseded and cannot register again",
                    )

                if previous and previous["session_id"] == session_id:
                    active_session_id = session_id
                    incarnation_number = previous["incarnation_number"]
                    incarnation = previous["incarnation"]
                    coordinator_epoch = previous["coordinator_epoch"]
                    is_new_session = False
                else:
                    if previous:
                        retired.add(previous["session_id"])
                    active_session_id = session_id
                    incarnation_number, incarnation = self._next_incarnation(node_id)
                    coordinator_epoch = self.coordinator_epoch
                    is_new_session = True
                protocol_mode = "session_v1"

            first_seen = previous["first_seen"] if previous else now_epoch
            metrics = copy.deepcopy(previous.get("metrics", {})) if previous else {}
            registered_at = (
                previous["registered_at"]
                if previous and not is_new_session
                else now_epoch
            )
            last_seen = (
                previous["last_seen"]
                if previous and not is_new_session
                else now_epoch
            )
            last_seen_monotonic = (
                previous.get("last_seen_monotonic")
                if previous and not is_new_session
                else None
            )
            last_heartbeat_at = (
                previous.get("last_heartbeat_at")
                if previous and not is_new_session
                else None
            )

            node = {
                "node_id": node_id,
                "base_url": base_url.rstrip("/"),
                "tasks": tasks,
                "capabilities": capabilities,
                "first_seen": first_seen,
                "registered_at": registered_at,
                "last_seen": last_seen,
                "last_seen_monotonic": last_seen_monotonic,
                "last_heartbeat_at": last_heartbeat_at,
                "metrics": metrics,
                "capabilities_sampled_at": now_epoch,
                "session_id": active_session_id,
                "protocol_mode": protocol_mode,
                "incarnation": incarnation,
                "incarnation_number": incarnation_number,
                "coordinator_epoch": coordinator_epoch,
            }
            self._nodes[node_id] = node
            return self._public_registration(node)

    @staticmethod
    def _public_registration(node):
        return {
            "node_id": node["node_id"],
            "tasks": list(node["tasks"]),
            "incarnation": node["incarnation"],
            "incarnation_number": node["incarnation_number"],
            "coordinator_epoch": node["coordinator_epoch"],
        }

    def heartbeat(
        self,
        node_id,
        metrics,
        session_id=None,
        incarnation=None,
        capabilities=None,
        now_epoch=None,
        now_monotonic=None,
    ):
        if not isinstance(node_id, str) or not node_id:
            raise MembershipError(400, "INVALID_NODE_ID", "Valid node_id is required")
        if not isinstance(metrics, dict):
            raise MembershipError(400, "INVALID_METRICS", "metrics must be an object")

        now_epoch = time.time() if now_epoch is None else float(now_epoch)
        now_monotonic = time.monotonic() if now_monotonic is None else float(now_monotonic)

        with self._lock:
            node = self._nodes.get(node_id)
            if node is None:
                raise MembershipError(404, "NODE_NOT_REGISTERED", "Node not registered")

            if node["protocol_mode"] == "legacy":
                if session_id is not None or incarnation is not None or capabilities is not None:
                    raise MembershipError(
                        409,
                        "STALE_INCARNATION",
                        "Heartbeat identity does not match the active legacy session",
                    )
            else:
                if (
                    session_id != node["session_id"]
                    or incarnation != node["incarnation"]
                ):
                    raise MembershipError(
                        409,
                        "STALE_INCARNATION",
                        "Heartbeat belongs to a superseded worker session or incarnation",
                    )
                if capabilities is None:
                    raise MembershipError(
                        400,
                        "MISSING_CAPABILITIES",
                        "Session-aware heartbeats must include current capabilities",
                    )
                capabilities, tasks = self._validate_capabilities(
                    node_id,
                    capabilities,
                    allow_unavailable=True,
                )
                node["capabilities"] = capabilities
                node["tasks"] = tasks
                node["capabilities_sampled_at"] = now_epoch

            node["metrics"] = copy.deepcopy(metrics)
            node["last_seen"] = now_epoch
            node["last_seen_monotonic"] = now_monotonic
            node["last_heartbeat_at"] = now_epoch

            return {
                "status": "heartbeat_received",
                "node_id": node_id,
                "incarnation": node["incarnation"],
            }

    def snapshot(self, now_epoch=None, now_monotonic=None):
        now_epoch = time.time() if now_epoch is None else float(now_epoch)
        now_monotonic = time.monotonic() if now_monotonic is None else float(now_monotonic)

        result = []
        with self._lock:
            nodes = [copy.deepcopy(node) for node in self._nodes.values()]

        for node in nodes:
            last_seen_monotonic = node.get("last_seen_monotonic")
            if last_seen_monotonic is None:
                status = "joining"
                heartbeat_age = None
            else:
                heartbeat_age = max(0.0, now_monotonic - last_seen_monotonic)
                if heartbeat_age <= self.online_timeout_seconds:
                    status = "online"
                elif heartbeat_age <= self.heartbeat_timeout_seconds:
                    status = "suspect"
                else:
                    status = "offline"

            metrics = node.get("metrics", {})
            sampled_at = metrics.get("metrics_sampled_at")
            metrics_age = None
            if isinstance(sampled_at, (int, float)):
                metrics_age = round(max(0.0, now_epoch - sampled_at), 2)

            registration_age = max(0.0, now_epoch - node["registered_at"])
            result.append({
                "node_id": node["node_id"],
                "base_url": node["base_url"],
                "tasks": list(node["tasks"]),
                "capabilities": copy.deepcopy(node["capabilities"]),
                "status": status,
                "incarnation": node["incarnation"],
                "incarnation_number": node["incarnation_number"],
                "coordinator_epoch": node["coordinator_epoch"],
                "first_seen": node["first_seen"],
                "last_seen_seconds_ago": (
                    round(heartbeat_age, 2)
                    if heartbeat_age is not None
                    else None
                ),
                "registration_age_seconds": round(registration_age, 2),
                "metrics_age_seconds": metrics_age,
                "capabilities_age_seconds": round(
                    max(0.0, now_epoch - node["capabilities_sampled_at"]),
                    2,
                ),
                "metrics": copy.deepcopy(metrics),
            })

        return {"node_count": len(result), "nodes": result}
