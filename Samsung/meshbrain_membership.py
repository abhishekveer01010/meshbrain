import threading
import time
import requests

from meshbrain_config import get_worker_base_url
from meshbrain_discovery import resolve_coordinator_url


class WorkerMembership:

    def __init__(
        self,
        config,
        metrics_provider,
        heartbeat_interval=5,
        metrics_refresh_interval=5
    ):
        self.config = config
        self.metrics_provider = metrics_provider

        self.heartbeat_interval = heartbeat_interval
        self.metrics_refresh_interval = metrics_refresh_interval

        self.node_id = config["worker"]["node_id"]
        self.api_token = config["cluster"]["api_token"]

        self.coordinator_url = None
        self.worker_base_url = None

        self.session = requests.Session()
        self.stop_event = threading.Event()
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
            return dict(self.metrics)

    def _register(self, coordinator_url, worker_base_url):
        response = self.session.post(
            f"{coordinator_url}/register",
            headers={
                "X-MeshBrain-Token": self.api_token
            },
            json={
                "node_id": self.node_id,
                "base_url": worker_base_url
            },
            timeout=5
        )
        response.raise_for_status()

        result = response.json()
        if result.get("status") != "registered":
            raise RuntimeError(
                f"Unexpected registration response: {result}"
            )

        with self.state_lock:
            self.coordinator_url = coordinator_url
            self.worker_base_url = worker_base_url

        print("[MeshBrain Membership] Registration successful.")
        print("[MeshBrain Membership] Node:", self.node_id)
        print("[MeshBrain Membership] Coordinator:", coordinator_url)
        print("[MeshBrain Membership] Worker address:", worker_base_url)
        print("[MeshBrain Membership] Tasks:", result.get("tasks", []))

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
                response = self.session.post(
                    f"{coordinator_url}/heartbeat",
                    headers={
                        "X-MeshBrain-Token": self.api_token
                    },
                    json={
                        "node_id": self.node_id,
                        "metrics": self._get_metrics_snapshot()
                    },
                    timeout=5
                )

                if response.status_code == 404:
                    print(
                        "[MeshBrain Membership] Registry entry missing. "
                        "Re-registering."
                    )
                    self._register(
                        coordinator_url,
                        worker_base_url
                    )
                else:
                    response.raise_for_status()
                    print(
                        "[MeshBrain Membership] Heartbeat acknowledged."
                    )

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
