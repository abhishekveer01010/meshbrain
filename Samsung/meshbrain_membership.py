import copy
import threading
import time
import uuid

import requests

from meshbrain_config import get_worker_base_url
from meshbrain_discovery import resolve_coordinator_url


class StaleIncarnationError(RuntimeError):
    pass


class WorkerMembership:

    def __init__(
        self,
        config,
        metrics_provider,
        heartbeat_interval=5,
        metrics_refresh_interval=5,
        capabilities_provider=None,
    ):
        self.config = config
        self.metrics_provider = metrics_provider
        self.capabilities_provider = capabilities_provider

        self.heartbeat_interval = heartbeat_interval
        self.metrics_refresh_interval = metrics_refresh_interval

        self.node_id = config["worker"]["node_id"]
        self.api_token = config["cluster"]["api_token"]

        self.session_id = (
            uuid.uuid4().hex if capabilities_provider is not None else None
        )
        self.incarnation = None
        self.coordinator_epoch = None
        self.incarnation_number = None

        self.coordinator_url = None
        self.worker_base_url = None

        self.session = requests.Session()
        self.stop_event = threading.Event()
        self.stale_event = threading.Event()
        self.thread = None
        self.metrics_thread = None
        self.state_lock = threading.RLock()
        self.metrics_lock = threading.RLock()
        self.metrics = {}
        self.metrics_sampled_at = None

    def start(self):
        if self.thread and self.thread.is_alive():
            return

        self.stop_event.clear()
        self.stale_event.clear()

        self.metrics_thread = threading.Thread(
            target=self._metrics_loop,
            name=f"metrics-{self.node_id}",
            daemon=True
        )
        self.metrics_thread.start()

        self.thread = threading.Thread(
            target=self._run,
            name=f"membership-{self.node_id}",
            daemon=True
        )
        self.thread.start()

    def stop(self):
        self.stop_event.set()

        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=5)

        if self.metrics_thread and self.metrics_thread.is_alive():
            self.metrics_thread.join(timeout=5)

        self.session.close()

    def _metrics_loop(self):
        while not self.stop_event.is_set():
            started = time.monotonic()

            try:
                new_metrics = self.metrics_provider()

                if not isinstance(new_metrics, dict):
                    raise ValueError(
                        "Metrics provider must return a dictionary."
                    )

                with self.metrics_lock:
                    self.metrics = new_metrics
                    self.metrics_sampled_at = time.time()

                print(
                    "[MeshBrain Membership] Resource sample:",
                    new_metrics
                )

            except Exception as error:
                print(
                    "[MeshBrain Membership] Resource sampling failed:",
                    error
                )

            elapsed = time.monotonic() - started
            wait_seconds = max(
                0.1,
                self.metrics_refresh_interval - elapsed
            )
            self.stop_event.wait(wait_seconds)

    def _get_metrics_snapshot(self):
        with self.metrics_lock:
            return copy.deepcopy(self.metrics)

    def _get_capabilities_snapshot(self):
        if self.capabilities_provider is None:
            return None

        try:
            capabilities = self.capabilities_provider()
            if not isinstance(capabilities, dict):
                raise ValueError("Capabilities provider must return a dictionary.")
            if capabilities.get("node_id") != self.node_id:
                raise ValueError("Capabilities provider returned the wrong node_id.")
            tasks = capabilities.get("tasks")
            if (
                not isinstance(tasks, list)
                or not all(isinstance(task, str) and task.strip() for task in tasks)
            ):
                raise ValueError("Capabilities provider returned an invalid tasks list.")
            return copy.deepcopy(capabilities)
        except Exception as error:
            print(
                "[MeshBrain Membership] Capability refresh failed; "
                "withdrawing task capabilities:",
                type(error).__name__
            )
            return {
                "protocol_version": "1.0",
                "node_id": self.node_id,
                "tasks": [],
                "capability_status": "unavailable",
            }

    @staticmethod
    def _raise_for_stale_incarnation(response, operation):
        if response.status_code != 409:
            return
        try:
            body = response.json()
        except (ValueError, AttributeError):
            body = {}
        if isinstance(body, dict) and body.get("code") == "STALE_INCARNATION":
            raise StaleIncarnationError(
                f"Coordinator rejected this worker session during {operation}. "
                "This process has been superseded; it will stop heartbeating."
            )

    def _register(self, coordinator_url, worker_base_url):
        payload = {
            "node_id": self.node_id,
            "base_url": worker_base_url,
        }
        if self.session_id is not None:
            payload["session_id"] = self.session_id

        response = self.session.post(
            f"{coordinator_url}/register",
            headers={
                "X-MeshBrain-Token": self.api_token
            },
            json=payload,
            timeout=5
        )
        self._raise_for_stale_incarnation(response, "registration")
        response.raise_for_status()

        result = response.json()
        if result.get("status") != "registered":
            raise RuntimeError(
                f"Unexpected registration response: {result}"
            )

        if self.session_id is not None:
            incarnation = result.get("incarnation")
            if not isinstance(incarnation, str) or not incarnation:
                raise RuntimeError(
                    "Session-aware registration response omitted incarnation."
                )
            self.incarnation = incarnation
            self.incarnation_number = result.get("incarnation_number")
            self.coordinator_epoch = result.get("coordinator_epoch")

        with self.state_lock:
            self.coordinator_url = coordinator_url
            self.worker_base_url = worker_base_url

        print("[MeshBrain Membership] Registration successful.")
        print("[MeshBrain Membership] Node:", self.node_id)
        print("[MeshBrain Membership] Coordinator:", coordinator_url)
        print("[MeshBrain Membership] Worker address:", worker_base_url)
        print("[MeshBrain Membership] Tasks:", result.get("tasks", []))
        if self.session_id is not None:
            print(
                "[MeshBrain Membership] Session incarnation:",
                self.incarnation_number
            )

    def _discover_and_register(self):
        coordinator_url = resolve_coordinator_url(
            self.config,
            timeout=15
        )
        worker_base_url = get_worker_base_url(
            self.config,
            coordinator_url=coordinator_url
        )
        self._register(coordinator_url, worker_base_url)

    def _send_heartbeat(self, coordinator_url, worker_base_url):
        payload = {
            "node_id": self.node_id,
            "metrics": self._get_metrics_snapshot(),
        }

        if self.session_id is not None:
            if not self.incarnation:
                raise RuntimeError(
                    "Cannot send a session-aware heartbeat before registration."
                )
            payload.update({
                "session_id": self.session_id,
                "incarnation": self.incarnation,
                "capabilities": self._get_capabilities_snapshot(),
            })

        response = self.session.post(
            f"{coordinator_url}/heartbeat",
            headers={
                "X-MeshBrain-Token": self.api_token
            },
            json=payload,
            timeout=5
        )
        self._raise_for_stale_incarnation(response, "heartbeat")

        if response.status_code == 404:
            print(
                "[MeshBrain Membership] Registry entry missing. "
                "Re-registering the current process session."
            )
            self._register(coordinator_url, worker_base_url)
            return "re_registered"

        response.raise_for_status()
        return "acknowledged"

    def _run(self):
        registered = False

        while not self.stop_event.is_set():
            if not registered:
                try:
                    print(
                        "[MeshBrain Membership] Discovering coordinator..."
                    )
                    self._discover_and_register()
                    registered = True

                except StaleIncarnationError as error:
                    print("[MeshBrain Membership] FATAL:", error)
                    self.stale_event.set()
                    self.stop_event.set()
                    break

                except Exception as error:
                    print(
                        "[MeshBrain Membership] Discovery or registration failed:",
                        error
                    )
                    self.stop_event.wait(5)
                    continue

            with self.state_lock:
                coordinator_url = self.coordinator_url
                worker_base_url = self.worker_base_url

            if not coordinator_url:
                registered = False
                self.stop_event.wait(self.heartbeat_interval)
                continue

            try:
                heartbeat_status = self._send_heartbeat(
                    coordinator_url,
                    worker_base_url
                )
                if heartbeat_status == "re_registered":
                    print(
                        "[MeshBrain Membership] Re-registration completed."
                    )
                else:
                    print(
                        "[MeshBrain Membership] Heartbeat acknowledged."
                    )

            except StaleIncarnationError as error:
                print("[MeshBrain Membership] FATAL:", error)
                self.stale_event.set()
                self.stop_event.set()
                break

            except requests.RequestException as error:
                print(
                    "[MeshBrain Membership] Coordinator connection lost:",
                    error
                )
                with self.state_lock:
                    self.coordinator_url = None
                    self.worker_base_url = None
                registered = False

            except Exception as error:
                print(
                    "[MeshBrain Membership] Heartbeat error:",
                    error
                )
                registered = False

            self.stop_event.wait(self.heartbeat_interval)
